//! Durable identifier and sequence allocation.
//!
//! The wall-clock milliseconds passed to `SysIdAllocator` and `AutoIdCache`
//! are coarse refill hints only. Durable ordering, CAS arbitration and lease
//! expiry come from PD TSO timestamps, never from the caller's wall clock.

use core::{future::ready, num::NonZeroU32};
use std::sync::LazyLock;

use anydb_catalog::{AdvisoryKind, AdvisoryLockId, LockMode, LockReq};
use anydb_pg_sysview::{
  AdvisoryCall, AdvisoryKey, AdvisoryOp, AdvisoryReply, Error as SysviewError, SequenceRefill,
};
use hio::Either;

use super::*;
use crate::sql::exec_bridge::EngineHooks;

/// Consumed control-plane watermark of every core in this process.
///
/// Cores of one compute node run on separate pinned threads, so the node lease
/// publisher aggregates their watermarks here and reports the minimum instead
/// of treating one core's consumption as the whole node's state.
#[expect(
  clippy::disallowed_types,
  reason = "node watermark registry spans the pinned cores of one compute node"
)]
static NODE_CORE_APPLIED: LazyLock<std::sync::Mutex<HashMap<(u64, u64), u64>>> =
  LazyLock::new(|| std::sync::Mutex::new(HashMap::default()));

/// Locks the per-core watermark registry, recovering a poisoned lock.
#[expect(
  clippy::disallowed_types,
  reason = "node watermark registry spans the pinned cores of one compute node"
)]
fn node_core_applied() -> std::sync::MutexGuard<'static, HashMap<(u64, u64), u64>> {
  NODE_CORE_APPLIED
    .lock()
    .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Consumed control-plane watermark recorded for one core, or zero.
fn core_applied_ts(node_id: u64, core_id: u64) -> u64 {
  node_core_applied()
    .get(&(node_id, core_id))
    .copied()
    .unwrap_or(0)
}

/// Advances one registered core watermark without registering new entries.
fn advance_registered_core(node_id: u64, core_id: u64, ts: u64) {
  if let Some(slot) = node_core_applied().get_mut(&(node_id, core_id)) {
    *slot = (*slot).max(ts);
  }
}

/// Minimum watermark across every registered core of one node.
fn registered_node_min(node_id: u64) -> Option<u64> {
  node_core_applied()
    .iter()
    .filter(|((node, _), _)| *node == node_id)
    .map(|(_, ts)| *ts)
    .min()
}

/// Registration guard of one core in the node watermark registry.
pub(crate) struct NodeCoreSlot {
  node_id: u64,
  core_id: u64,
}

impl Drop for NodeCoreSlot {
  fn drop(&mut self) {
    node_core_applied().remove(&(self.node_id, self.core_id));
  }
}

impl<B: KvClient> EngineCtx<B> {
  /// Control-plane CDC watermark applied by this core.
  ///
  /// This is the highest consumed CDC commit TSO, comparable across databases
  /// and reported in `SYS_NODE_LEASE.applied_control_ts`. A DDL phase this core
  /// committed itself is applied locally, so its commit TSO advances this core
  /// immediately instead of waiting for the echoed CDC row.
  pub(crate) fn applied_control_ts(&self) -> u64 {
    let local = self.lease.applied_control_ts.get();
    let ddl = self
      .catalog
      .ddl_exec
      .borrow()
      .as_ref()
      .map_or(0, |executor| executor.local_commit_watermark());
    let slot = core_applied_ts(self.node_id.get(), self.cluster.core_id.get() as u64);
    local.max(ddl).max(slot)
  }

  /// Registers this core for node-wide watermark aggregation.
  pub(crate) fn register_applied_control_watermark(&self) -> NodeCoreSlot {
    let node_id = self.node_id.get();
    let core_id = self.cluster.core_id.get() as u64;
    let initial = self.applied_control_ts();
    node_core_applied().insert((node_id, core_id), initial);
    NodeCoreSlot { node_id, core_id }
  }

  /// Publishes this core's latest applied control watermark to the node board.
  pub(crate) fn report_applied_control_ts(&self) {
    let ts = self.applied_control_ts();
    advance_registered_core(self.node_id.get(), self.cluster.core_id.get() as u64, ts);
  }

  /// Node lease watermark: the minimum applied control TSO across all cores.
  ///
  /// An unregistered engine (single-core direct construction) falls back to its
  /// own applied watermark.
  pub(crate) fn node_applied_control_ts(&self) -> u64 {
    registered_node_min(self.node_id.get()).unwrap_or_else(|| self.applied_control_ts())
  }

  /// Shared online DDL executor of this core, created on first use.
  ///
  /// Every executor carries a process-unique durable DDL shard lease owner, so
  /// reusing one executor lets consecutive statements renew the same lease
  /// instead of colliding with the still-live lease of the previous one.
  ///
  /// # Errors
  ///
  /// Returns the executor configuration failure.
  pub(crate) fn ddl_executor(&self) -> anydb_ddl::Result<Rc<DdlExecutor<B>>> {
    if let Some(executor) = self.catalog.ddl_exec.borrow().clone() {
      return Ok(executor);
    }
    let node_id = self.node_id.get();
    let core_id = self.cluster.core_id.get() as u64;
    let executor = Rc::new(
      DdlExecutor::new(
        self.backend.clone(),
        DEFAULT_DDL_SHARD_CNT,
        self.applied_control_ts(),
      )?
      .with_sys_backend(self.store.sys_backend.clone())?
      .with_commit_hook(move |ts| advance_registered_core(node_id, core_id, ts)),
    );
    *self.catalog.ddl_exec.borrow_mut() = Some(Rc::clone(&executor));
    Ok(executor)
  }

  /// Allocates one distributed user schema identifier (never colliding with `public`).
  pub async fn alloc_schema_id(&self, budget: TimeoutBudget) -> Result<SchemaId> {
    let now = now_ms();
    loop {
      let id = self
        .catalog
        .sys_id
        .next_schema_id(now, budget)
        .await
        .map_err(Error::from)?;
      if id != DEFAULT_SCHEMA_ID {
        return Ok(id);
      }
    }
  }

  /// Allocates one distributed view identifier inside `(org_id, db_id)`.
  pub async fn alloc_view_id(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    budget: TimeoutBudget,
  ) -> Result<u32> {
    let raw = self
      .catalog
      .sys_id
      .next_view_id(org_id, db_id, now_ms(), budget)
      .await
      .map_err(Error::from)?;
    u32::try_from(raw).map_err(|_| {
      Error::AutoId(Box::new(AutoIdErr::Overflow {
        max: i64::from(u32::MAX),
      }))
    })
  }

  /// Allocates one distributed PostgreSQL OID inside `(org_id, db_id)`.
  pub async fn alloc_oid(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    budget: TimeoutBudget,
  ) -> Result<u32> {
    self
      .catalog
      .sys_id
      .next_oid(org_id, db_id, now_ms(), budget)
      .await
      .map_err(Error::from)
  }

  /// Allocates one distributed PostgreSQL OID that is never zero.
  ///
  /// # Errors
  ///
  /// Returns the identifier allocation failure or a zero result, which the
  /// allocator contract forbids.
  pub async fn alloc_nonzero_oid(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    budget: TimeoutBudget,
  ) -> Result<NonZeroU32> {
    let oid = self.alloc_oid(org_id, db_id, budget).await?;
    NonZeroU32::new(oid)
      .ok_or_else(|| Error::Runtime(Box::new(String::from("allocated OID is zero"))))
  }

  /// Allocates one distributed synthetic row handle inside `(org_id, db_id)`.
  pub async fn alloc_row_id(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    budget: TimeoutBudget,
  ) -> Result<i64> {
    self
      .catalog
      .sys_id
      .next_row_id(org_id, db_id, now_ms(), budget)
      .await
      .map_err(Error::from)
  }

  /// Builds the shared sequence allocation handles of this core.
  fn sequence_runtime(&self) -> SequenceRuntime<B> {
    self.sequence_runtime_for(Rc::clone(&self.catalog.sequence))
  }

  /// Builds sequence allocation handles targeting a caller-provided sequence state.
  fn sequence_runtime_for(&self, sequence: Rc<RefCell<SequenceState>>) -> SequenceRuntime<B> {
    let runtime = SequenceRuntime::new(
      Rc::clone(&self.catalog.auto_id),
      Rc::clone(&self.catalog.kv),
      Rc::clone(&self.catalog.dir),
      Rc::clone(&sequence),
    );
    if Rc::ptr_eq(&sequence, &self.catalog.sequence) {
      runtime
    } else {
      runtime.with_core_sequence(Rc::clone(&self.catalog.sequence))
    }
  }

  /// Resolves the distributed key of one sequence.
  pub(crate) fn sequence_auto_key(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    name: &str,
    pg_oid: NonZeroU32,
  ) -> Result<(AutoIdKey, AutoIdKind)> {
    self
      .sequence_runtime()
      .auto_key(org_id, db_id, schema_id, name, pg_oid)
  }

  /// Reserves the next value of one sequence into a session-scoped sequence state.
  pub(crate) async fn alloc_sequence_nextval_for(
    &self,
    sequence: &Rc<RefCell<SequenceState>>,
    key: (OrgId, DatabaseId, SchemaId, &str),
    budget: TimeoutBudget,
  ) -> Result<i64> {
    self.ensure_db_loaded(key.0, key.1, budget).await?;
    self
      .sequence_runtime_for(Rc::clone(sequence))
      .alloc_nextval(key.0, key.1, key.2, key.3, budget)
      .await
  }

  /// Reserves every sequence value requested by a failed synchronous `nextval` on `sequence`.
  pub(crate) async fn refill_sequence_pending_for(
    &self,
    sequence: &Rc<RefCell<SequenceState>>,
    budget: TimeoutBudget,
  ) -> Result<()> {
    self
      .sequence_runtime_for(Rc::clone(sequence))
      .refill_pending(
        |org_id, db_id| {
          Box::pin(async move {
            self
              .ensure_db_loaded(org_id, db_id, budget)
              .await
              .map(|_| ())
          })
        },
        budget,
      )
      .await
  }

  /// Reserves every sequence value requested by a failed synchronous `nextval`.
  pub async fn refill_sequence_pending(&self, budget: TimeoutBudget) -> Result<()> {
    self
      .sequence_runtime()
      .refill_pending(
        |org_id, db_id| {
          Box::pin(async move {
            self
              .ensure_db_loaded(org_id, db_id, budget)
              .await
              .map(|_| ())
          })
        },
        budget,
      )
      .await
  }

  /// Persists and rebases a sequence watermark to `(value, is_called)`.
  pub async fn reset_sequence(&self, req: &SetvalRequest, budget: TimeoutBudget) -> Result<()> {
    self.ensure_db_loaded(req.org_id, req.db_id, budget).await?;
    self.sequence_runtime().apply_setval(req, budget).await
  }

  /// Records the worker core index of this engine inside its compute node.
  ///
  /// # Errors
  ///
  /// Returns a configuration failure when `core_id` exceeds the wire core
  /// field; silently truncating it would alias two sibling cores.
  pub fn set_core_id(&self, core_id: usize) -> Result<()> {
    if core_id > PID_CORE_MAX {
      return Err(Error::Config(Box::new(String::from(
        "core id must stay inside the wire core field",
      ))));
    }
    self.cluster.core_id.set(core_id);
    Ok(())
  }

  /// Whether the wire `pid` was allocated by the server core `core`.
  ///
  /// The frozen pid layout stores the owning core in its own bit field, so a
  /// listener claims only the cancel rows of its own listener core regardless
  /// of the hub width of any node.
  pub(crate) fn owns_wire_pid(&self, core: usize, pid: u32) -> bool {
    pid_core(pid) == core
  }

  /// Cancel token of the local backend `pid`, when it is still registered.
  pub(crate) fn session_cancel_token(&self, pid: u32) -> Option<AbortToken> {
    self
      .cluster
      .cancel_map
      .borrow()
      .get(&pid)
      .map(|reg| reg.source.token())
  }
}

/// Result alias of the system-view host.
type SysResult<T> = anydb_pg_sysview::Result<T>;

/// Session and namespace of one parked advisory request.
#[derive(Debug, Clone, Copy)]
struct AdvisoryScope {
  org: OrgId,
  db: DatabaseId,
  session: u64,
  budget: TimeoutBudget,
}

impl<B: KvClient> EngineHooks for EngineCtx<B> {
  type Advisory = EngineAdvisoryCall<B>;
  type Refill = EngineSequenceRefill<B>;

  fn advisory_call(
    &self,
    org: OrgId,
    db: DatabaseId,
    session: u64,
    budget: TimeoutBudget,
  ) -> Self::Advisory {
    EngineAdvisoryCall {
      manager: Rc::clone(&self.cluster.advisory),
      wake: Rc::clone(&self.cluster.lock_wake),
      activity: Rc::clone(&self.cluster.advisory_activity),
      cancel: u32::try_from(session)
        .ok()
        .and_then(|pid| self.session_cancel_token(pid)),
      scope: AdvisoryScope {
        org,
        db,
        session,
        budget,
      },
    }
  }

  fn sequence_refill(
    &self,
    sequence: &Rc<RefCell<SequenceState>>,
    budget: TimeoutBudget,
  ) -> Self::Refill {
    EngineSequenceRefill {
      runtime: self.sequence_runtime_for(Rc::clone(sequence)),
      budget,
    }
  }
}

/// Lease-store callback of one session, monomorphized into the system host.
#[derive(Clone)]
pub(crate) struct EngineAdvisoryCall<B: KvClient> {
  manager: Rc<AdvisoryLockManager<B>>,
  wake: Rc<MeshLockWake>,
  activity: Rc<Notify>,
  cancel: Option<AbortToken>,
  scope: AdvisoryScope,
}

impl<B: KvClient> AdvisoryCall for EngineAdvisoryCall<B> {
  async fn call(&self, op: AdvisoryOp) -> SysResult<AdvisoryReply> {
    run_advisory(
      &self.manager,
      self.wake.as_ref(),
      self.activity.as_ref(),
      self.cancel.as_ref(),
      self.scope,
      op,
    )
    .await
  }
}

/// Sequence reservation callback of one session.
#[derive(Clone)]
pub(crate) struct EngineSequenceRefill<B: KvClient> {
  runtime: SequenceRuntime<B>,
  budget: TimeoutBudget,
}

impl<B: KvClient> SequenceRefill for EngineSequenceRefill<B> {
  async fn refill(&self) -> SysResult<()> {
    self
      .runtime
      .refill_pending(|_, _| ready(Ok(())), self.budget)
      .await
      .map_err(sequence_error)
  }
}

/// Maps one runtime failure of a sequence refill onto its exact SQLSTATE.
fn sequence_error(err: Error) -> SysviewError {
  match err {
    Error::Catalog(inner) => SysviewError::Catalog(*inner),
    Error::Kv(inner) => SysviewError::Backend {
      sqlstate: inner.sqlstate(),
      message: inner.to_string(),
    },
    Error::Store(inner) => SysviewError::Backend {
      sqlstate: inner.sqlstate(),
      message: inner.to_string(),
    },
    Error::AutoId(inner) => SysviewError::Backend {
      sqlstate: inner.sqlstate(),
      message: inner.to_string(),
    },
    other => SysviewError::Backend {
      sqlstate: "XX000",
      message: other.to_string(),
    },
  }
}

/// Executes one parked advisory request against the unified lock manager.
async fn run_advisory<B: KvClient>(
  manager: &AdvisoryLockManager<B>,
  wake: &MeshLockWake,
  activity: &Notify,
  cancel: Option<&AbortToken>,
  scope: AdvisoryScope,
  op: anydb_pg_sysview::AdvisoryOp,
) -> SysResult<anydb_pg_sysview::AdvisoryReply> {
  use anydb_pg_sysview::{AdvisoryOp, AdvisoryReply};

  match op {
    AdvisoryOp::Acquire {
      key,
      xact,
      blocking,
      shared,
    } => {
      let mode = if xact {
        LockMode::Transaction
      } else {
        LockMode::Session
      };
      let id = advisory_lock_id(key);
      let req = advisory_req(scope, id, mode, shared);
      let granted = if blocking {
        match cancel {
          Some(token) => {
            let fut = manager.acquire_blocking(req, wake, scope.budget);
            match hio::select(fut, token.aborted()).await {
              Either::Left(result) => result.map_err(advisory_error)?,
              Either::Right(()) => return Err(SysviewError::Cancelled),
            }
          }
          None => manager
            .acquire_blocking(req, wake, scope.budget)
            .await
            .map_err(advisory_error)?,
        }
      } else {
        manager
          .try_acquire(req, scope.budget)
          .await
          .map_err(advisory_error)?
      };
      Ok(if granted {
        // A fresh hold is the only edge that needs the renewal loop to run.
        activity.notify_one();
        AdvisoryReply::Granted
      } else {
        AdvisoryReply::Denied
      })
    }
    AdvisoryOp::Unlock { key, shared } => {
      let id = advisory_lock_id(key);
      let req = advisory_req(scope, id, LockMode::Session, shared);
      let released = manager
        .release(req, scope.budget)
        .await
        .map_err(advisory_error)?;
      wake.signal();
      // A release may drop the held count back to zero, letting the renewal
      // loop park instead of waking on a stale deadline.
      activity.notify_one();
      Ok(AdvisoryReply::Unlocked(released))
    }
    AdvisoryOp::UnlockAll => {
      manager
        .release_session(scope.org.get(), scope.db.get(), scope.session, scope.budget)
        .await
        .map_err(advisory_error)?;
      wake.signal();
      activity.notify_one();
      Ok(AdvisoryReply::Unlocked(true))
    }
  }
}

/// Builds one lock request of the selected acquisition class.
fn advisory_req(
  scope: AdvisoryScope,
  id: anydb_catalog::AdvisoryLockId,
  mode: anydb_catalog::LockMode,
  shared: bool,
) -> anydb_catalog::LockReq {
  if shared {
    LockReq::shared(scope.org.get(), scope.db.get(), id, mode, scope.session)
  } else {
    LockReq::new(scope.org.get(), scope.db.get(), id, mode, scope.session)
  }
}

/// Maps one sysview advisory key onto its durable identity.
fn advisory_lock_id(key: anydb_pg_sysview::AdvisoryKey) -> anydb_catalog::AdvisoryLockId {
  match key {
    AdvisoryKey::Big(value) => AdvisoryLockId::new(AdvisoryKind::Big, value as u64),
    AdvisoryKey::Pair(left, right) => AdvisoryLockId::new(
      AdvisoryKind::Pair,
      (u64::from(left as u32) << 32) | u64::from(right as u32),
    ),
  }
}

/// Converts one catalog advisory failure into a sysview error.
fn advisory_error(err: anydb_catalog::Error) -> SysviewError {
  SysviewError::Catalog(err)
}

#[cfg(test)]
mod tests {
  use std::rc::Rc;

  use anydb_base::{OrgId, TimeoutBudget, Tso};
  use anydb_catalog::MeshLockWake;
  use anydb_cdc::InvalidationKey;
  use anydb_kv_mock::{MockCluster, MockTiKvClient};
  use anydb_runtime::AnyDbConfig;
  use hio::MockRuntime;

  use super::*;

  fn test_engine(
    cluster: &MockCluster,
    codec: &anydb_kv::KeyspaceCodec,
    node_id: u32,
    core_id: usize,
  ) -> anydb_runtime::Result<EngineCtx<MockTiKvClient>> {
    let client = MockTiKvClient::new(cluster.clone(), codec.clone());
    let engine = EngineCtx::from_backend_with_wake(
      client,
      &AnyDbConfig::default(),
      node_id,
      Rc::new(MeshLockWake::new()?),
    )?;
    engine.set_core_id(core_id)?;
    Ok(engine)
  }

  fn advance(engine: &EngineCtx<MockTiKvClient>, ts: u64) {
    let _ = engine.apply_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::Org {
        org_id: OrgId::new(1),
      },
      Tso::new(ts),
    ));
    engine.report_applied_control_ts();
  }

  #[test]
  fn node_lease_publishes_minimum_applied_watermark_of_all_cores() -> anydb_runtime::Result<()> {
    let rt = MockRuntime::new()
      .map_err(|err| anydb_runtime::Error::runtime(err.to_string()))?;
    rt.block_on(async {
      let cluster = MockCluster::new();
      let codec = cluster.codec("anydb")?;
      let core0 = test_engine(&cluster, &codec, 7, 0)?;
      let core1 = test_engine(&cluster, &codec, 7, 1)?;
      let core2 = test_engine(&cluster, &codec, 7, 2)?;
      let _slot0 = core0.register_applied_control_watermark();
      let _slot1 = core1.register_applied_control_watermark();
      let _slot2 = core2.register_applied_control_watermark();

      advance(&core0, 100);
      advance(&core1, 50);
      advance(&core2, 80);
      assert_eq!(core0.node_applied_control_ts(), 50);
      core0.publish_node_lease(TimeoutBudget::empty()).await?;
      let lease = core0
        .probe()
        .kv
        .get_node_lease(7, TimeoutBudget::empty())
        .await?
        .ok_or_else(|| anydb_runtime::Error::runtime("node lease missing"))?;
      assert_eq!(
        lease.applied_control_ts, 50,
        "the node lease must report the slowest core's applied watermark"
      );

      // Advancing the two lagging cores lets the published watermark move.
      advance(&core1, 120);
      advance(&core2, 110);
      assert_eq!(core0.node_applied_control_ts(), 100);
      core0.publish_node_lease(TimeoutBudget::empty()).await?;
      let lease = core0
        .probe()
        .kv
        .get_node_lease(7, TimeoutBudget::empty())
        .await?
        .ok_or_else(|| anydb_runtime::Error::runtime("node lease missing"))?;
      assert_eq!(lease.applied_control_ts, 100);
      Ok(())
    })
  }
}
