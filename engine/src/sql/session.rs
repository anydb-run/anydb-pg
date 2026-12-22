//! Session construction, timeouts and usage accounting.

use anydb_base::{RawUsageDelta, UserId, now_ms};
use anydb_kv_spi::KvStore;
use anydb_usage::HOUR_MS;

use super::{prelude::*, *};
use crate::{auth::role_member_pair_li, engine::temp_schema_name, sql::dml_host::FkRefCache};

mod catalog;
mod guc;
#[doc(hidden)]
pub use catalog::sql_reads_replication_slots;

impl<B: KvStore + Clone + 'static> EmbedSqlSession<B> {
  /// Opens a session for one authenticated login.
  #[must_use]
  pub fn new(engine: Rc<EngineCtx<B>>, auth: SessionIdentity) -> Self {
    Self::admitted(engine, auth, Tso::ZERO)
  }

  pub(crate) fn admitted(engine: Rc<EngineCtx<B>>, auth: SessionIdentity, admitted: Tso) -> Self {
    let defer_autoid = engine.runtime.on_conflict_defer_autoid;
    let metric = Rc::clone(&engine.metric);
    let tier2_id = engine.tier2.new_session();
    let notify_wake = engine.tier2.wake_handle(tier2_id);
    // The login baseline is captured before any startup role widens
    // `bypass_rls`, so `RESET ROLE` and `SET ROLE NONE` restore the privilege
    // of the authenticated user rather than the startup role.
    let login_bypass_rls = auth.is_superuser;
    let mut bypass_rls = login_bypass_rls;
    let login_auth = auth.clone();
    let session_pid = embedded_pid(engine.node_id, engine.cluster.core_id.get(), tier2_id);
    let activity = SessionActivity {
      admitted,
      org_id: auth.org_id,
      db_id: auth.db_id,
      datid: u32::try_from(auth.db_id.get()).unwrap_or(u32::MAX),
      datname: auth.db_name.to_string(),
      usename: auth.role_name.to_string(),
      usesysid: u32::try_from(auth.role_id.get()).unwrap_or(u32::MAX),
      user_id: auth.user_id,
      application_name: String::new(),
      backend_start: now_us() / 1_000_000,
      query: None,
      state: String::from("idle"),
    };
    let cancel = Some(SessionCancel::register(&engine, session_pid, activity));
    // `session_user` is rewritten to this setting so it survives `SET ROLE`.
    let mut guc = HashMap::new();
    guc.insert(
      String::from("session_authorization"),
      login_auth.role_name.to_string(),
    );
    // Temporary relations are searched before every explicit `search_path`
    // entry, matching PostgreSQL's implicit `pg_temp` position.
    guc.insert(
      String::from("search_path"),
      format!("{}, \"$user\", public", temp_schema_name(session_pid)),
    );
    let mut effective_auth = auth;
    // `validate_session_access` rejects a configured startup role that lost its
    // membership or database scope, so an opened session only re-applies a role
    // that survived that recheck. A direct constructor still verifies the same
    // invariants before it can widen the login identity.
    if let Some((target_id, _)) = engine.catalog.acl.borrow().role_default_role(
      effective_auth.org_id,
      effective_auth.role_id,
      effective_auth.db_id,
    ) && let Some(snapshot) = engine
      .cached_org_snapshot(effective_auth.org_id)
      .filter(|snapshot| snapshot.pg_role_of(target_id).is_some())
      .or_else(|| engine.cached_pg_role_snapshot(effective_auth.org_id, effective_auth.role_id))
      && let Some(target) = snapshot.pg_role_of(target_id)
    {
      let member_ok = login_auth.is_superuser
        || (target.scope != RoleScope::ClusterSuperuser
          && resolve_role_member(
            role_member_pair_li(&snapshot),
            login_auth.role_name.as_str(),
            target.name.as_str(),
          ));
      let db_ok = target.allowed_db_id.is_none_or(|allowed| {
        allowed == effective_auth.db_id || target.scope == RoleScope::ClusterSuperuser
      });
      if member_ok && db_ok {
        effective_auth.role_id = target.role_id;
        effective_auth.role_name = target.name.clone();
        effective_auth.scope = target.scope;
        effective_auth.is_superuser = target.scope == RoleScope::ClusterSuperuser;
        effective_auth.can_replicate = target.can_replicate;
        effective_auth.role_ceiling = target.timeout_ceiling;
        bypass_rls = target.bypass_rls || effective_auth.is_superuser;
        guc.insert(String::from("role"), target.name.to_string());
      }
    }
    let after_work_mem = engine.runtime.work_mem;
    engine.pin_db(effective_auth.org_id, effective_auth.db_id);
    Self {
      engine,
      identity: IdentityPlane {
        auth: effective_auth,
        login_auth,
        login_bypass_rls,
        bypass_rls,
      },
      txn: TxnPlane {
        shared: None,
        start: None,
        state: TransactionStatus::Idle,
        explicit: false,
        defer_autocommit: false,
        stale_schema_hit: false,
        read_only: false,
        default_isolation: None,
        simple_batch_budget: TimeoutBudget::empty(),
        notify_buf: NotifyBuffer::new(),
        gin_pending: Rc::new(RefCell::new(GinPending::default())),
        hnsw_pending: Rc::new(RefCell::new(HnswBuffer::default())),
        fk_ref_cache: Rc::new(RefCell::new(FkRefCache::default())),
        plugin_txn: None,
        plugin_savepoint_li: Vec::new(),
        pending_routine_li: Vec::new(),
        routine_savepoint_li: Vec::new(),
        after_trigger: Rc::new(RefCell::new(AfterTriggerState::new(after_work_mem))),
      },
      env: EnvPlane {
        stmt_now_micro: now_us(),
        backend_pid: 0,
        admitted,
        tier2_id,
        notify_wake,
        metric,
        cancel,
        session_timeout: TimeoutCfg::default(),
        _reserved: (),
      },
      guc: GucPlane {
        baseline: guc.clone(),
        map: guc,
        undo_li: Vec::new(),
        savepoint_li: Vec::new(),
        defer_autoid,
      },
      plan: PlanPlane {
        cached_epoch: 0,
        cached_catalog: None,
        has_temp_table: false,
        prepared: HashMap::new(),
        portal: HashMap::new(),
        active_portal: RefCell::new(None),
        cursor: HashMap::new(),
      },
      output: OutputPlane {
        col_name_li: None,
        col_ty_li: None,
        col_tymod_li: None,
        col_fmt_li: Vec::new(),
        out_row_li: Vec::new(),
        out_flat_buf: Vec::new(),
        out_flat_span_li: Vec::new(),
        out_flat_row_cnt: 0,
        out_flat_col_cnt: 0,
        out_tag: String::new(),
        out_copy: None,
        out_copy_in: None,
        copy_out_stream: None,
        copy_in_state: None,
        out_suspended: false,
        multi_out: Vec::new(),
      },
      usage: UsagePlane {
        pending_read_rows: 0,
        stmt_since_flush: 0,
        auto_id_fetch_cnt: 0,
      },
      sequence: Rc::new(RefCell::new(SequenceState::new())),
    }
  }

  /// Overrides the row-level security bypass privilege resolved at login.
  ///
  /// The direct constructor derives it from the superuser flag, which matches
  /// a seeded superuser; the wire server always passes the explicit catalog
  /// privilege so a non-superuser role with `BYPASSRLS` keeps its exemption.
  #[must_use]
  pub fn with_bypass_rls(mut self, bypass_rls: bool) -> Self {
    self.identity.login_bypass_rls = bypass_rls;
    if self.identity.auth.role_id == self.identity.login_auth.role_id {
      self.identity.bypass_rls = bypass_rls;
    }
    self
  }

  /// Routes one key through the partition directory of `table`.
  pub fn partition_for(&self, table: &str, key: i64) -> Option<Result<i64, String>> {
    let table_id = self
      .engine
      .catalog
      .dir
      .borrow()
      .table(self.identity.auth.org_id, self.identity.auth.db_id, table)
      .map(|embed| embed.meta.table_id)?;
    self.engine.tier2.partition_for(
      self.identity.auth.org_id,
      self.identity.auth.db_id,
      table_id,
      key,
    )
  }

  /// Evaluates the row-security policies of `table` for the session role.
  pub fn rls_visible(
    &self,
    table: &str,
    cmd: RlsCmd,
    pred_li: &[(&str, bool)],
  ) -> Option<Result<bool, String>> {
    let table_id = self
      .engine
      .catalog
      .dir
      .borrow()
      .table(self.identity.auth.org_id, self.identity.auth.db_id, table)
      .map(|embed| embed.meta.table_id.get())?;
    Some(
      self
        .engine
        .tier2
        .rls_visible(table_id, self.identity.auth.role_id, cmd, pred_li),
    )
  }

  /// Authentication facts of the session.
  #[inline]
  pub const fn auth(&self) -> &SessionIdentity {
    &self.identity.auth
  }

  /// Durable auto-increment reservations issued by this session.
  #[inline]
  pub const fn auto_id_fetch_cnt(&self) -> u64 {
    self.usage.auto_id_fetch_cnt
  }

  /// Records the current statement's read rows and bytes together at the
  /// statement hour, then folds metadata every 64 statements.
  pub(super) fn note_statement_done(&mut self) {
    if !self.engine.has_usage_output() {
      let _ = self.engine.take_read_usage();
      return;
    }
    let (rows, read_byte) = self.engine.take_read_usage();
    if rows > 0 || read_byte > 0 {
      let hour = now_ms() / HOUR_MS;
      let user = self.identity.auth.user_id.unwrap_or_else(|| UserId::new(0));
      self.engine.record_local_usage_delta(
        self.identity.auth.org_id,
        self.identity.auth.db_id,
        user,
        hour,
        RawUsageDelta::new(rows, 0, 0).with_io_byte(read_byte, 0),
      );
    }
    self.usage.stmt_since_flush = self.usage.stmt_since_flush.saturating_add(1);
    if self.usage.stmt_since_flush >= 64 {
      self.flush_usage();
    }
  }

  /// Effective deadlines after the org, database, role and session layers.
  #[must_use]
  pub fn effective_timeout(&self) -> EffectiveTimeout {
    EffectiveTimeout::resolve(
      self.env.session_timeout,
      self.identity.auth.org_ceiling,
      self.identity.auth.db_ceiling,
      self.identity.auth.role_ceiling,
    )
  }

  /// Budget from the effective policy, anchoring `transaction_timeout` at `BEGIN`.
  ///
  /// `lock_timeout` only counts while a statement is waiting on a lock, so it
  /// stays `None` on the general statement budget and is armed around
  /// `SqlTxn::lock_key_li` via [`SqlTxnCfg::with_lock_wait_ms`].
  #[must_use]
  pub fn budget_at(&self, now: Instant) -> TimeoutBudget {
    let eff = self.effective_timeout();
    let txn_anchor = self.txn.start.unwrap_or(now);
    TimeoutBudget::new(
      deadline(eff.statement_ms, now),
      deadline(eff.transaction_ms, txn_anchor),
      None,
    )
  }

  /// Per-statement budget, skipping the clock read when no deadline applies.
  pub(super) fn statement_budget(&self, timeout: TimeoutBudget) -> TimeoutBudget {
    let eff = self.effective_timeout();
    if timeout.effective_deadline().is_none() && eff.statement_ms == 0 && eff.transaction_ms == 0 {
      return timeout;
    }
    stricter(timeout, self.budget_at(Instant::now()))
  }

  /// Isolation level applied to an implicit or explicit transaction.
  #[inline]
  pub(super) const fn default_isolation_level(&self) -> IsolationLevel {
    match self.txn.default_isolation {
      Some(level) => level,
      None => IsolationLevel::ReadCommitted,
    }
  }

  pub(super) fn flush_usage(&mut self) {
    if !self.engine.has_usage_output() {
      self.usage.pending_read_rows = 0;
      self.usage.stmt_since_flush = 0;
      let _ = self.engine.take_read_usage();
      self.engine.flush_local_meta_usage();
      return;
    }
    let (new_rows, read_byte) = self.engine.take_read_usage();
    let rows = self.usage.pending_read_rows.saturating_add(new_rows);
    self.usage.pending_read_rows = 0;
    self.usage.stmt_since_flush = 0;
    if rows > 0 || read_byte > 0 {
      let hour = now_ms() / HOUR_MS;
      let user = self.identity.auth.user_id.unwrap_or_else(|| UserId::new(0));
      self.engine.record_local_usage_delta(
        self.identity.auth.org_id,
        self.identity.auth.db_id,
        user,
        hour,
        RawUsageDelta::new(rows, 0, 0).with_io_byte(read_byte, 0),
      );
      self.env.metric.record_usage_flush();
    }
    self.engine.flush_local_meta_usage();
  }

  /// Marks one statement complete for usage accounting (test hook).
  #[doc(hidden)]
  pub fn note_statement_done_for_test(&mut self) {
    self.note_statement_done();
  }
}

impl<B: KvStore + Clone + 'static> EngineCtx<B> {
  /// Overrides the backend read-row counter hook (test hook).
  #[doc(hidden)]
  pub fn set_read_row_take_fn_for_test(&mut self, f: fn(&B) -> u64) {
    self.read_row_take_fn = f;
  }
}
