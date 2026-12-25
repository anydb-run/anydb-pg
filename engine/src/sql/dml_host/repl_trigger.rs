//! Reusable trigger firing for logical replication apply rows.

use core::cell::RefCell;
use std::rc::Rc;

use anydb_base::{ColId, DatabaseId, TimeoutBudget, now_us};
use anydb_catalog::{GeneratedKind, TableMeta};
use anydb_pg_sysview::GucWrite;
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::SessionIdentity;
use anydb_store::{IsolationLevel, SqlTxn};
use anydb_trigger::{Action, Event, Level, ReplRole, RowImage, Timing, TransitionCapture};
use hio_sync::{AbortSource, AbortToken, Mutex};
use hipstr::LocalHipStr;
use ihash::HashMap;

use super::{FkRefCache, HnswBuffer};
use crate::{
  engine::{EngineCtx, OrgId, RoleId},
  pl_host::{EmbedRoutineHost, HostReq, RoutineTrampoline},
  tier2::{
    AfterPhaseReq, AfterTriggerState, BeforeRowReq, DeferredFireReq, GinOp, GinPending, HioSpill,
    StmtTriggerReq, Tier2Error, recompute_generated_with_host,
  },
};

/// Trigger execution state of one inbound replication transaction.
pub(crate) struct ReplTriggerRunner<B: KvStore + Clone + 'static> {
  engine: Rc<EngineCtx<B>>,
  host: EmbedRoutineHost<B>,
  after_trigger: Rc<RefCell<AfterTriggerState>>,
  role: ReplRole,
  budget: TimeoutBudget,
  abort: AbortToken,
  work_mem: usize,
}

impl<B: KvStore + Clone + 'static> ReplTriggerRunner<B> {
  /// Builds the trigger host over the shared inbound transaction.
  pub(crate) async fn new(
    engine: Rc<EngineCtx<B>>,
    auth: SessionIdentity,
    txn: Rc<Mutex<SqlTxn<B>>>,
    role: ReplRole,
    session_id: u64,
  ) -> Result<Self, String> {
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new().token();
    let org_id = OrgId::new(auth.tenant_id.get());
    let db_id = DatabaseId::new(auth.db_id.get());
    engine
      .ensure_db_loaded(org_id, db_id, budget)
      .await
      .map_err(|err| err.to_string())?;
    let database = engine
      .catalog
      .dir
      .borrow()
      .database_meta(org_id, db_id)
      .cloned()
      .ok_or_else(|| String::from("inbound trigger host database is not loaded"))?;
    let snapshot = engine
      .org_snapshot(org_id, budget)
      .await
      .map_err(|err| err.to_string())?;
    let mut catalog = engine.build_catalog_snapshot(
      org_id,
      db_id,
      database,
      RoleId::new(auth.principal_id.get()),
      None,
    );
    let mut role_name_by_id: HashMap<RoleId, hipstr::LocalHipStr<'static>> = HashMap::default();
    for role in &snapshot.role_li {
      role_name_by_id.insert(role.role_id, LocalHipStr::from(role.name.as_str()));
    }
    catalog.role_member_li = snapshot
      .role_member_li
      .iter()
      .filter_map(|member| {
        Some((
          role_name_by_id.get(&member.role_id)?.clone(),
          role_name_by_id.get(&member.member_id)?.clone(),
        ))
      })
      .collect();
    catalog.role_li = snapshot.role_li.clone();
    let catalog = Rc::new(catalog);
    let work_mem = engine.runtime.work_mem;
    let mut guc = HashMap::default();
    guc.insert(
      String::from("session_replication_role"),
      role.name().to_owned(),
    );
    let txn_start_ts = txn.lock().await.start_ts();
    let login_role_name = auth.principal_name.as_ref().to_owned();
    let bypass_rls = auth.is_superuser;
    let after_trigger = Rc::new(RefCell::new(AfterTriggerState::new(work_mem)));
    let host = EmbedRoutineHost::new(HostReq {
      engine: Rc::clone(&engine),
      auth,
      login_role_name,
      bypass_rls,
      catalog,
      txn,
      gin_pending: Rc::new(RefCell::new(GinPending::default())),
      hnsw_pending: Rc::new(RefCell::new(HnswBuffer::default())),
      fk_ref_cache: Rc::new(RefCell::new(FkRefCache::default())),
      index_undo_li: Rc::new(RefCell::new(Vec::new())),
      explicit_txn: true,
      sequence: Rc::new(RefCell::new(Default::default())),
      guc,
      guc_update_li: Rc::new(RefCell::new(Vec::<GucWrite>::new())),
      effect: Rc::new(RefCell::new(Default::default())),
      listening_channel_li: Vec::new(),
      backend_pid: 0,
      tier2_id: session_id,
      stmt_now_micro: now_us(),
      budget,
      abort: abort.clone(),
      lock_timeout_ms: 0,
      isolation: IsolationLevel::ReadCommitted,
      txn_start_ts,
      overlay_empty: true,
      after_trigger: Rc::clone(&after_trigger),
      trampoline: RoutineTrampoline::default(),
    });
    Ok(Self {
      engine,
      host,
      after_trigger,
      role,
      budget,
      abort,
      work_mem,
    })
  }

  /// Recomputes every stored generated column of `image` through the inbound
  /// routine host, matching local DML write semantics.
  pub(crate) fn recompute_generated(
    &mut self,
    meta: &TableMeta,
    image: &mut RowImage,
  ) -> Result<(), String> {
    if !meta
      .column_li
      .iter()
      .any(|column| !column.dropped && column.attgenerated != GeneratedKind::None)
    {
      return Ok(());
    }
    recompute_generated_with_host(meta, image, &mut self.host).map_err(trigger_err)
  }

  /// Applies the effective replication role to trigger filtering and nested SQL.
  pub(crate) fn set_role(&mut self, role: ReplRole) {
    self.role = role;
    self.host.guc.borrow_mut().insert(
      String::from("session_replication_role"),
      role.name().to_owned(),
    );
  }

  /// Fires the `BEFORE` row trigger chain of one replicated row change.
  pub(crate) async fn before_row(
    &mut self,
    meta: &TableMeta,
    event: Event,
    old: Option<&RowImage>,
    new: RowImage,
    target_col_li: &[ColId],
  ) -> Result<Action, String> {
    let Some(set) = self.engine.tier2.trigger_set(meta.table_id.get()) else {
      return Ok(Action::Continue);
    };
    if !set.mask().has(Timing::Before, Level::Row, event) {
      return Ok(Action::Continue);
    }
    let engine = Rc::clone(&self.engine);
    engine
      .tier2
      .fire_before_row(BeforeRowReq {
        set: &set,
        meta,
        event,
        old,
        new,
        target_col_li,
        host: &mut self.host,
        engine: engine.as_ref(),
        budget: self.budget,
        abort: &self.abort,
      })
      .await
      .map_err(trigger_err)
  }

  /// Fires the `AFTER ROW` trigger queue for one replicated row change.
  pub(crate) async fn after_row(
    &mut self,
    meta: &TableMeta,
    event: Event,
    old: Option<RowImage>,
    new: Option<RowImage>,
    target_col_li: &[ColId],
  ) -> Result<(), String> {
    let Some(set) = self.engine.tier2.trigger_set(meta.table_id.get()) else {
      return Ok(());
    };
    if !set.mask().has(Timing::After, Level::Row, event) {
      return Ok(());
    }
    let frame_idx = self.after_trigger.borrow_mut().push_query();
    let target_col_li_idx = if event == Event::Update && !target_col_li.is_empty() {
      self
        .after_trigger
        .borrow_mut()
        .intern_target_col_li(frame_idx, target_col_li)
    } else {
      0
    };
    AfterTriggerState::push_query_row(
      &self.after_trigger,
      frame_idx,
      event,
      target_col_li_idx,
      old,
      new,
    )
    .await
    .map_err(trigger_err)?;
    let Some(frame) = self.after_trigger.borrow_mut().pop_query(frame_idx) else {
      return Err(String::from("missing after-trigger query frame"));
    };
    let capture_spill = HioSpill::default();
    let engine = Rc::clone(&self.engine);
    engine
      .tier2
      .fire_after_phase_li(
        AfterPhaseReq {
          table_id: meta.table_id.get(),
          meta,
          target_col_set_li: frame.target_col_set_li,
          after_queue: frame.queue,
          after_spill: frame.spill,
          capture: TransitionCapture::new(false, false, self.work_mem),
          capture_spill,
          host: &mut self.host,
          after_trigger: &self.after_trigger,
          role: self.role,
          engine: engine.as_ref(),
          budget: self.budget,
          abort: &self.abort,
        },
        &[],
      )
      .await
      .map_err(trigger_err)
  }

  /// Fires one statement-trigger phase for a replicated table operation.
  pub(crate) async fn statement(
    &mut self,
    meta: &TableMeta,
    event: Event,
    timing: Timing,
  ) -> Result<u64, String> {
    let Some(set) = self.engine.tier2.trigger_set(meta.table_id.get()) else {
      return Ok(0);
    };
    if !set.mask().has(timing, Level::Statement, event) {
      return Ok(0);
    }
    let mut spill = HioSpill::default();
    let engine = Rc::clone(&self.engine);
    engine
      .tier2
      .fire_statement_with_host(StmtTriggerReq {
        table_id: meta.table_id.get(),
        meta,
        event,
        timing,
        host: &mut self.host,
        capture: None,
        spill: &mut spill,
        engine: engine.as_ref(),
        budget: self.budget,
        abort: &self.abort,
      })
      .await
      .map_err(trigger_err)
  }

  /// Fires pending deferred constraint triggers before commit.
  pub(crate) async fn fire_deferred(&mut self) -> Result<(), String> {
    if !self.after_trigger.borrow().has_pending_deferred() {
      return Ok(());
    }
    let engine = Rc::clone(&self.engine);
    engine
      .tier2
      .fire_deferred_triggers(
        engine.as_ref(),
        DeferredFireReq {
          after_trigger: &self.after_trigger,
          filter_key_li: None,
          host: &mut self.host,
          budget: self.budget,
          abort: &self.abort,
        },
      )
      .await
      .map_err(trigger_err)
  }

  /// Opens a savepoint covering one replicated row change and its triggers.
  pub(crate) async fn push_row_savepoint(&mut self) -> Result<(), String> {
    self
      .host
      .push_live_sp()
      .await
      .map_err(|err| err.to_string())
  }

  /// Releases the savepoint of one successful replicated row change.
  pub(crate) async fn release_row_savepoint(&mut self) -> Result<(), String> {
    self
      .host
      .release_live_sp()
      .await
      .map_err(|err| err.to_string())
  }

  /// Rolls back the savepoint of one failed replicated row change.
  pub(crate) async fn rollback_row_savepoint(&mut self) -> Result<(), String> {
    self
      .host
      .rollback_live_sp()
      .await
      .map_err(|err| err.to_string())
  }

  /// Takes the GIN mutations staged by trigger bodies.
  pub(crate) fn take_gin_pending(&mut self) -> Vec<GinOp> {
    self.host.gin_pending.borrow_mut().take()
  }
}

fn trigger_err(err: Tier2Error) -> String {
  err.to_string()
}
