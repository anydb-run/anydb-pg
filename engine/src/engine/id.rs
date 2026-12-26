//! Durable identifier and sequence allocation.
//!
//! The wall-clock milliseconds passed to `SysIdAllocator` and `AutoIdCache`
//! are coarse refill hints only. Durable ordering, CAS arbitration and lease
//! expiry come from PD TSO timestamps, never from the caller's wall clock.

use core::{future::ready, num::NonZeroU32};

use anydb_catalog::{AdvisoryKind, AdvisoryLockId, LockMode, LockReq};
use anydb_pg_sysview::{
  AdvisoryCall, AdvisoryKey, AdvisoryOp, AdvisoryReply, Error as SysviewError, SequenceRefill,
};
use anydb_spi_type::EngineId;
use anydb_store::Error as StoreError;
use hio::Either;

use super::*;
pub(crate) use crate::instance::{
  node_oldest_snapshot_ts, register_node_snapshot, release_node_snapshot,
};
use crate::{
  cluster::NODE_LEASE_TTL_MS,
  instance::{
    cached_node_lease, drop_core_client, engine_key_of, local_node_min_with_commit,
    next_snapshot_reg_id, release_node_snapshot_proof,
  },
  sql::exec_bridge::EngineHooks,
};

/// Minimum remaining TTL required to reuse a published lease proof for SSI.
const SSI_LEASE_REUSE_MARGIN_MS: u64 = NODE_LEASE_TTL_MS / 3;
/// Advisory lock bit for session-scoped acquisitions.
const ADV_SESSION: u8 = 1;
/// Advisory lock bit for transaction-scoped acquisitions.
const ADV_XACT: u8 = 2;

/// Per-core session key to advisory lock class bitmask (`ADV_SESSION` | `ADV_XACT`).
type AdvisorySessionMap = HashMap<(usize, u64), u8>;

thread_local! {
  /// Sessions on this core holding at least one advisory lock (`ADV_SESSION` | `ADV_XACT`).
  static ADVISORY_SESSIONS: RefCell<AdvisorySessionMap> =
    RefCell::new(HashMap::default());
}

fn mark_advisory_held(engine_key: usize, session: u64, bit: u8) {
  ADVISORY_SESSIONS.with(|cell| {
    let mut map = cell.borrow_mut();
    *map.entry((engine_key, session)).or_insert(0) |= bit;
  });
}

fn clear_advisory_bit(engine_key: usize, session: u64, bit: u8) {
  ADVISORY_SESSIONS.with(|cell| {
    let mut map = cell.borrow_mut();
    let key = (engine_key, session);
    let empty = match map.get_mut(&key) {
      Some(bits) => {
        *bits &= !bit;
        *bits == 0
      }
      None => false,
    };
    if empty {
      map.remove(&key);
    }
  });
}

fn clear_advisory_all(engine_key: usize, session: u64) {
  ADVISORY_SESSIONS.with(|cell| {
    if !cell.borrow().is_empty() {
      cell.borrow_mut().remove(&(engine_key, session));
    }
  });
}

/// Snapshot registration slot reserved for active keyspace safe-point barriers.
const SAFE_POINT_BARRIER_REG_ID: u64 = 1_u64 << 62;

/// Synchronizes the core's active safe-point barrier floor into `CoreSnapshotState`.
pub(crate) fn on_safe_point_floor_change(engine_key: usize, floor: Option<u64>) {
  match floor {
    Some(ts) if ts != 0 => register_node_snapshot(engine_key, SAFE_POINT_BARRIER_REG_ID, ts),
    _ => release_node_snapshot(engine_key, SAFE_POINT_BARRIER_REG_ID),
  }
}

/// Registration guard of one core in its per-instance watermark client table.
pub(crate) struct NodeCoreSlot {
  pub(crate) engine_key: usize,
}

impl Drop for NodeCoreSlot {
  fn drop(&mut self) {
    drop_core_client(self.engine_key);
  }
}

/// Registration identity of one serializable snapshot before publication.
struct SnapshotReg {
  node_id: u64,
  engine_key: usize,
  reg_id: u64,
  owner_id: LeaseOwnerId,
  start_ts: u64,
}

pub(crate) type PgWatermarkSource = Box<dyn Fn(Option<u64>) -> Option<u64>>;
pub(crate) type PgDdlExecutor<B> = DdlExecutor<B, PgWatermarkSource>;

impl<B: KvStore + Clone + 'static> EngineCtx<B> {
  /// Returns the durable incarnation generation of this node for the process.
  ///
  /// The generation is bumped once at process initialization and cached locally
  /// thereafter so periodic lease heartbeats avoid extra TSO/Get round trips.
  pub(crate) async fn ensure_node_generation(&self, budget: TimeoutBudget) -> Result<u64> {
    if let Some(generation) = self.cached_node_generation().await {
      return Ok(generation);
    }
    let node_id = self.node_id.get();
    let bumped = self
      .catalog
      .kv
      .bump_node_generation(node_id, budget)
      .await?;
    Ok(self.store_node_generation(bumped).await)
  }

  /// Registers and publishes one serializable snapshot before it may be used.
  ///
  /// Publishing synchronously is required: a periodic heartbeat would let the
  /// GC scan an older node lease and reclaim epoch keys the new snapshot still
  /// needs. The reader also checks the published safe point boundary and keeps
  /// the returned proof alive until the transaction ends.
  pub(crate) async fn attach_ssi_snapshot_proof(
    &self,
    txn: &mut SqlTxn<B>,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let start_ts = txn.start_ts();
    let node_id = self.node_id.get();
    let engine_key = engine_key_of(self);
    let core_id = self.cluster.core_id.get() as u64;
    let reg_id = next_snapshot_reg_id(core_id);
    let owner_id = LeaseOwnerId::new(self.node_owner_raw());
    let reg = SnapshotReg {
      node_id,
      engine_key,
      reg_id,
      owner_id,
      start_ts,
    };
    register_node_snapshot(engine_key, reg_id, start_ts);
    let result = self
      .finish_attach_ssi_snapshot_proof(txn, &reg, budget)
      .await;
    if result.is_err() {
      release_node_snapshot(engine_key, reg_id);
    }
    result
  }

  async fn finish_attach_ssi_snapshot_proof(
    &self,
    txn: &mut SqlTxn<B>,
    reg: &SnapshotReg,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let generation = match cached_node_lease(reg.engine_key) {
      Some((lease, generation))
        if lease.node_id.get() == reg.node_id
          && lease.owner_id == reg.owner_id
          && lease.oldest_active_start_ts != 0
          && lease.oldest_active_start_ts <= reg.start_ts
          && lease.expire_ts_ms
            > self
              .lease_now_ms()
              .saturating_add(SSI_LEASE_REUSE_MARGIN_MS) =>
      {
        generation
      }
      _ => {
        // Multi-core workers delegate lease publication to the Infra core; single-core
        // embedded, Infra and Local clients publish directly inside this helper.
        let (committed, generation) = self.publish_worker_snapshot(budget).await?;
        let Some(lease) = committed else {
          return Err(Error::Store(Box::new(StoreError::Serialization(
            "snapshot registration lost",
          ))));
        };
        let now_ms = lease.expire_ts_ms.saturating_sub(NODE_LEASE_TTL_MS);
        if !(lease.is_live(now_ms)
          && lease.owner_id == reg.owner_id
          && lease.oldest_active_start_ts != 0
          && lease.oldest_active_start_ts <= reg.start_ts)
        {
          return Err(Error::Store(Box::new(StoreError::Serialization(
            "snapshot registration lost",
          ))));
        }
        generation
      }
    };
    let keyspace_id = self.store.keyspace.id().get();
    if self
      .catalog
      .kv
      .get_ssi_safe_point(keyspace_id, budget)
      .await?
      > reg.start_ts
    {
      return Err(Error::Store(Box::new(StoreError::Serialization(
        "snapshot below GC safe point",
      ))));
    }
    txn.attach_ssi_snapshot_reg(
      (reg.node_id, reg.engine_key as u64, reg.reg_id),
      (generation, reg.owner_id, reg.start_ts),
      release_node_snapshot_proof as fn(u64, u64, u64),
    );
    Ok(())
  }

  /// Whether `session` currently holds a transaction-scoped advisory lock.
  #[inline]
  pub(crate) fn has_xact_advisory_lock(&self, session: u64) -> bool {
    if self.cluster.advisory.held_cnt() == 0 {
      return false;
    }
    ADVISORY_SESSIONS.with(|cell| {
      cell
        .borrow()
        .get(&(engine_key_of(self), session))
        .is_some_and(|bits| bits & ADV_XACT != 0)
    })
  }

  /// Clears transaction advisory tracking after a successful `release_transaction`.
  pub(crate) fn finish_xact_advisory(&self, org: u64, db: u64, session: u64) {
    let key = engine_key_of(self);
    if !self.cluster.advisory.session_holds(org, db, session) {
      clear_advisory_all(key, session);
    } else {
      clear_advisory_bit(key, session, ADV_XACT);
    }
  }

  /// Takes whether `session` holds any advisory lock on disconnect.
  pub(crate) fn take_advisory_on_drop(&self, session: u64) -> bool {
    let key = engine_key_of(self);
    if self.cluster.advisory.held_cnt() == 0 {
      clear_advisory_all(key, session);
      return false;
    }
    ADVISORY_SESSIONS.with(|cell| {
      if cell.borrow().is_empty() {
        return false;
      }
      cell.borrow_mut().remove(&(key, session)).is_some()
    })
  }

  /// Control-plane CDC watermark applied by this core.
  ///
  /// This is the highest consumed CDC commit TSO, comparable across databases
  /// and reported in `SYS_NODE_LEASE.applied_control_ts`. Only applied
  /// invalidations advance it; a local DDL commit proves one exact fence but
  /// never raises the node's consumed watermark over earlier unseen changes.
  pub(crate) fn applied_control_ts(&self) -> u64 {
    self.lease.applied_control_ts.get()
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
  pub(crate) fn ddl_executor(&self) -> anydb_ddl::Result<Rc<PgDdlExecutor<B>>> {
    if let Some(executor) = self.catalog.ddl_exec.borrow().clone() {
      return Ok(executor);
    }
    let node_id = self.node_id.get();
    let engine_key = engine_key_of(self);
    let applied: PgWatermarkSource =
      Box::new(move |commit_ts| local_node_min_with_commit(engine_key, commit_ts));
    let executor = Rc::new(
      DdlExecutor::new(
        self.backend.clone(),
        DEFAULT_DDL_SHARD_CNT,
        self.applied_control_ts(),
      )?
      .with_keyspace_slot(KeyspaceSlot::Engine(EngineId::PG))
      .with_meta_usage(self.runtime.meta_usage.clone())
      .with_sys_backend(self.store.sys_backend.clone())?
      .with_local_watermark(node_id, applied),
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
  engine_key: usize,
  org: OrgId,
  db: DatabaseId,
  session: u64,
  budget: TimeoutBudget,
}

impl<B: KvStore + Clone + 'static> EngineHooks for EngineCtx<B> {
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
        engine_key: engine_key_of(self),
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
pub(crate) struct EngineAdvisoryCall<B: KvStore + Clone + 'static> {
  manager: Rc<AdvisoryLockManager<B>>,
  wake: Rc<MeshLockWake>,
  activity: Rc<Notify>,
  cancel: Option<AbortToken>,
  scope: AdvisoryScope,
}

impl<B: KvStore + Clone + 'static> AdvisoryCall for EngineAdvisoryCall<B> {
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
pub(crate) struct EngineSequenceRefill<B: KvStore + Clone + 'static> {
  runtime: SequenceRuntime<B>,
  budget: TimeoutBudget,
}

impl<B: KvStore + Clone + 'static> SequenceRefill for EngineSequenceRefill<B> {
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
      sqlstate: anydb_spi_kv::kv_err_sqlstate(&inner),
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
async fn run_advisory<B: KvStore + Clone + 'static>(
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
      let was_empty = manager.held_cnt() == 0;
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
        mark_advisory_held(
          scope.engine_key,
          scope.session,
          if xact { ADV_XACT } else { ADV_SESSION },
        );
        // Only the 0 -> >0 edge needs to wake the idle renewal loop.
        if was_empty && manager.held_cnt() > 0 {
          activity.notify_one();
        }
        AdvisoryReply::Granted
      } else {
        AdvisoryReply::Denied
      })
    }
    AdvisoryOp::Unlock { key, shared } => {
      let id = advisory_lock_id(key);
      let req = advisory_req(scope, id, LockMode::Session, shared);
      let was_held = manager.held_cnt() > 0;
      let released = manager
        .release(req, scope.budget)
        .await
        .map_err(advisory_error)?;
      if !manager.session_holds(scope.org.get(), scope.db.get(), scope.session) {
        clear_advisory_all(scope.engine_key, scope.session);
      }
      wake.signal();
      // Only the >0 -> 0 edge needs to wake the renewal loop so it can park.
      if was_held && manager.held_cnt() == 0 {
        activity.notify_one();
      }
      Ok(AdvisoryReply::Unlocked(released))
    }
    AdvisoryOp::UnlockAll => {
      let was_held = manager.held_cnt() > 0;
      manager
        .release_session(scope.org.get(), scope.db.get(), scope.session, scope.budget)
        .await
        .map_err(advisory_error)?;
      if !manager.session_holds(scope.org.get(), scope.db.get(), scope.session) {
        clear_advisory_all(scope.engine_key, scope.session);
      } else {
        clear_advisory_bit(scope.engine_key, scope.session, ADV_SESSION);
      }
      wake.signal();
      if was_held && manager.held_cnt() == 0 {
        activity.notify_one();
      }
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
