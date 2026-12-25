//! Session construction, timeouts and usage accounting.

use anydb_base::{DatabaseId, RawUsageDelta, TimeoutCeiling, UserId, now_ms};
use anydb_spi_kv::KvStore;
use anydb_spi_type::PrincipalId;
use anydb_usage::HOUR_MS;

use super::{prelude::*, *};
use crate::{
  auth::role_member_pair_li,
  engine::{OrgId, RoleId, temp_schema_name},
  sql::{
    dml_host::FkRefCache,
    plane::SavepointStack,
    text::{ReadOnlyViolation, ast_read_only_violation, plan_read_only_violation},
  },
};

mod catalog;
mod guc;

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
    let auth_org_id = OrgId::new(auth.tenant_id.get());
    let auth_role_id = RoleId::new(auth.principal_id.get());
    let activity = SessionActivity {
      admitted,
      org_id: auth_org_id,
      db_id: DatabaseId::new(auth.db_id.get()),
      datid: u32::try_from(auth.db_id.get()).unwrap_or(u32::MAX),
      datname: auth.db_name.to_string(),
      usename: auth.principal_name.to_string(),
      usesysid: u32::try_from(auth.principal_id.get()).unwrap_or(u32::MAX),
      user_id: Some(UserId::new(auth.principal_id.get())),
      application_name: String::new(),
      backend_start: now_us() / 1_000_000,
      query: None,
      state: String::from("idle"),
    };
    let cancel = Some(SessionCancel::register(&engine, session_pid, activity));
    let mut guc = HashMap::new();
    guc.insert(
      String::from("session_authorization"),
      login_auth.principal_name.to_string(),
    );
    guc.insert(
      String::from("search_path"),
      format!("{}, \"$user\", public", temp_schema_name(session_pid)),
    );
    let mut effective_auth = auth;
    if let Some((target_id, _)) = engine.catalog.acl.borrow().role_default_role(
      auth_org_id,
      auth_role_id,
      DatabaseId::new(effective_auth.db_id.get()),
    ) && let Some(snapshot) = engine
      .cached_org_snapshot(auth_org_id)
      .filter(|snapshot| snapshot.pg_role_of(target_id).is_some())
      .or_else(|| engine.cached_pg_role_snapshot(auth_org_id, auth_role_id))
      && let Some(target) = snapshot.pg_role_of(target_id)
    {
      let member_ok = login_auth.is_superuser
        || (!target.superuser
          && resolve_role_member(
            role_member_pair_li(&snapshot),
            login_auth.principal_name.as_ref(),
            target.name.as_str(),
          ));
      let db_ok = target.allowed_db_id.is_none_or(|allowed| {
        allowed == DatabaseId::new(effective_auth.db_id.get()) || target.superuser
      });
      if member_ok && db_ok {
        if let Some(pid) = PrincipalId::new(target.role_id.get()) {
          effective_auth.principal_id = pid;
        }
        effective_auth.principal_name = Box::from(target.name.as_str());
        effective_auth.is_superuser = target.superuser;
        effective_auth.can_replicate = target.can_replicate;
        if target.timeout_ceiling.statement_ms != 0
          && target.timeout_ceiling.statement_ms != u64::MAX
        {
          effective_auth.timeout_ceiling_ms = target.timeout_ceiling.statement_ms;
        }
        bypass_rls = target.bypass_rls || effective_auth.is_superuser;
        guc.insert(String::from("role"), target.name.to_string());
      }
    }
    let after_work_mem = engine.runtime.work_mem;
    engine.pin_db(auth_org_id, DatabaseId::new(effective_auth.db_id.get()));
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
        static_rel_txn: Rc::new(Mutex::new(None)),
        start: None,
        state: TransactionStatus::Idle,
        explicit: false,
        defer_autocommit: false,
        stale_schema_hit: false,
        read_only: false,
        force_read_only: false,
        default_isolation: None,
        simple_batch_budget: TimeoutBudget::empty(),
        notify_buf: NotifyBuffer::new(),
        gin_pending: Rc::new(RefCell::new(GinPending::default())),
        hnsw_pending: Rc::new(RefCell::new(HnswBuffer::default())),
        fk_ref_cache: Rc::new(RefCell::new(FkRefCache::default())),
        plugin_txn: None,
        plugin_savepoint_li: SavepointStack::default(),
        pending_routine_li: Vec::new(),
        routine_savepoint_li: SavepointStack::default(),
        index_overlay: Rc::new(RefCell::new(Default::default())),
        index_savepoint_li: SavepointStack::default(),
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
        savepoint_li: SavepointStack::default(),
        defer_autoid,
      },
      plan: PlanPlane {
        cached_epoch: 0,
        cached_org_epoch: 0,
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
    if RoleId::new(self.identity.auth.principal_id.get())
      == RoleId::new(self.identity.login_auth.principal_id.get())
    {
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
      .table(
        OrgId::new(self.identity.auth.tenant_id.get()),
        DatabaseId::new(self.identity.auth.db_id.get()),
        table,
      )
      .map(|embed| embed.meta.table_id)?;
    self.engine.tier2.partition_for(
      OrgId::new(self.identity.auth.tenant_id.get()),
      DatabaseId::new(self.identity.auth.db_id.get()),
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
      .table(
        OrgId::new(self.identity.auth.tenant_id.get()),
        DatabaseId::new(self.identity.auth.db_id.get()),
        table,
      )
      .map(|embed| embed.meta.table_id.get())?;
    Some(self.engine.tier2.rls_visible(
      table_id,
      RoleId::new(self.identity.auth.principal_id.get()),
      cmd,
      pred_li,
    ))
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

  /// Records the current statement's read rows together at the statement hour,
  /// then folds metadata every 64 statements.
  pub(super) fn note_statement_done(&mut self) {
    if !self.engine.has_usage_output() {
      self.usage.pending_read_rows = 0;
      return;
    }
    let rows = self.usage.pending_read_rows;
    self.usage.pending_read_rows = 0;
    if rows > 0 {
      let hour = now_ms() / HOUR_MS;
      let user = UserId::new(self.identity.auth.principal_id.get());
      self.engine.record_local_usage_delta(
        OrgId::new(self.identity.auth.tenant_id.get()),
        DatabaseId::new(self.identity.auth.db_id.get()),
        user,
        hour,
        RawUsageDelta::new(rows, 0, 0),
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
    let ceiling = if self.identity.auth.timeout_ceiling_ms == u64::MAX {
      TimeoutCeiling::default()
    } else {
      TimeoutCeiling {
        statement_ms: self.identity.auth.timeout_ceiling_ms,
        ..TimeoutCeiling::default()
      }
    };
    EffectiveTimeout::resolve(
      self.env.session_timeout,
      ceiling,
      TimeoutCeiling::default(),
      TimeoutCeiling::default(),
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

  /// Enables or checks the immutable host-enforced read-only mode.
  #[inline]
  pub(crate) fn set_force_read_only(&mut self, force: bool) {
    self.txn.force_read_only = force;
    if force {
      self.txn.read_only = true;
      self.guc.map.insert(
        String::from("default_transaction_read_only"),
        String::from("on"),
      );
    }
  }

  /// Whether this session is permanently locked read-only by its host.
  #[inline]
  pub(crate) const fn force_read_only(&self) -> bool {
    self.txn.force_read_only
  }

  /// Default read-only flag configured via `default_transaction_read_only`.
  pub(super) fn default_transaction_read_only(&self) -> bool {
    if self.txn.force_read_only {
      return true;
    }
    self
      .guc
      .map
      .get("default_transaction_read_only")
      .is_some_and(|val| {
        val.eq_ignore_ascii_case("on") || val.eq_ignore_ascii_case("true") || val == "1"
      })
  }

  /// Checks whether the active or default transaction mode is read-only.
  #[inline]
  pub(super) fn is_read_only_txn(&self) -> bool {
    if self.txn.force_read_only {
      return true;
    }
    if self.txn.state == TransactionStatus::Idle {
      self.default_transaction_read_only()
    } else {
      self.txn.read_only
    }
  }

  /// Rejects read-only violations detected on the parsed AST.
  pub(super) fn check_read_only_ast(
    &self,
    parsed: &anydb_pg_parser::Parsed<'_>,
    stmt_id: anydb_pg_parser::StmtId,
  ) -> PgResult<()> {
    if !self.is_read_only_txn() {
      return Ok(());
    }
    if let Some(violation) = ast_read_only_violation(parsed, stmt_id) {
      return Err(read_only_diag(violation));
    }
    Ok(())
  }

  /// Rejects read-only violations detected on the bound plan.
  pub(super) fn check_read_only_plan(&self, plan: &anydb_plan::PlanIr) -> PgResult<()> {
    if !self.is_read_only_txn() {
      return Ok(());
    }
    if let Some(violation) = plan_read_only_violation(plan) {
      return Err(read_only_diag(violation));
    }
    Ok(())
  }
}

fn read_only_diag(violation: ReadOnlyViolation) -> Box<PgDiag> {
  match violation {
    ReadOnlyViolation::Write => pg_error(
      anydb_pg_err::SQLSTATE_READ_ONLY_SQL_TRANSACTION,
      "cannot execute INSERT/UPDATE/DELETE/DDL in a read-only transaction",
    ),
    ReadOnlyViolation::RowLock => pg_error(
      anydb_pg_err::SQLSTATE_READ_ONLY_SQL_TRANSACTION,
      "cannot execute SELECT FOR UPDATE/SHARE in a read-only transaction",
    ),
    ReadOnlyViolation::Sequence(fn_name) => pg_error(
      anydb_pg_err::SQLSTATE_READ_ONLY_SQL_TRANSACTION,
      format!("cannot execute {fn_name}() in a read-only transaction"),
    ),
  }
}

impl<B: KvStore + Clone + 'static> EmbedSqlSession<B> {
  pub(super) fn flush_usage(&mut self) {
    if !self.engine.has_usage_output() {
      self.usage.pending_read_rows = 0;
      self.usage.stmt_since_flush = 0;
      self.engine.flush_local_meta_usage();
      return;
    }
    let rows = self.usage.pending_read_rows;
    self.usage.pending_read_rows = 0;
    self.usage.stmt_since_flush = 0;
    if rows > 0 {
      let hour = now_ms() / HOUR_MS;
      let user = UserId::new(self.identity.auth.principal_id.get());
      self.engine.record_local_usage_delta(
        OrgId::new(self.identity.auth.tenant_id.get()),
        DatabaseId::new(self.identity.auth.db_id.get()),
        user,
        hour,
        RawUsageDelta::new(rows, 0, 0),
      );
      self.env.metric.record_usage_flush();
    }
    self.engine.flush_local_meta_usage();
  }
}
