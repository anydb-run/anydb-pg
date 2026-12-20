//! Session construction, timeouts and usage accounting.

use core::num::NonZeroU32;

use anydb_base::UserId;
use anydb_kv::KvClient;

use super::{prelude::*, *};
use crate::{auth::role_member_pair_li, engine::temp_schema_name, sql::dml_host::FkRefCache};

mod catalog;
mod guc;

impl<B: KvClient> EmbedSqlSession<B> {
  /// Resolves the login's group CPU limit with the shared outage handling.
  async fn resolve_cpu_limit(&mut self) -> PgResult<Option<NonZeroU32>> {
    let login = &self.identity.login_auth;
    let limit = self
      .engine
      .cpu_policy()
      .resolve(login.org_id, login.role_id, login.user_id)
      .await;
    match limit {
      Ok(ms) => Ok(ms),
      Err(err) => {
        // The policy outage also blocks a client-issued ROLLBACK. Release locks now.
        if self.txn.state != TransactionStatus::Idle {
          pinned(|| self.abort_and_rollback()).await?;
        }
        Err(diag::cpu_diag(err))
      }
    }
  }

  pub(super) async fn cpu_meter(&mut self) -> PgResult<CpuMeter> {
    if self.env.wire_meter_open {
      if let Some(parent) = self.env.wire_meter.as_mut() {
        return Ok(parent.child());
      }
      // Lazily allocate a shared parent only when a nested executor meter spawns.
      let mut parent = CpuMeter::from_scalar(
        self.env.wire_budget_used_ns,
        self.env.wire_budget_limit_ns,
      );
      let child = parent.child();
      self.env.wire_meter = Some(parent);
      return Ok(child);
    }
    let limit = self.resolve_cpu_limit().await?;
    Ok(CpuMeter::new(limit))
  }

  /// Opens a wire meter for one request or pipelined extended batch.
  ///
  /// Uses inline scalar tracking on steady connections and allocates
  /// `Rc<SharedBudget>` only while a child meter shares the budget.
  pub(super) async fn open_wire_meter(&mut self) -> PgResult<CpuMeter> {
    if self.wire_budget_retained() {
      self.env.wire_meter_open = true;
      if let Some(parent) = self.env.wire_meter.as_mut() {
        return Ok(parent.child());
      }
      return Ok(CpuMeter::from_scalar(
        self.env.wire_budget_used_ns,
        self.env.wire_budget_limit_ns,
      ));
    }
    self.env.wire_meter = None;
    let limit = self.resolve_cpu_limit().await?;
    let limit_ns = limit.map_or(u64::MAX, |n| u64::from(n.get()) * 1_000_000);
    self.env.wire_budget_used_ns = 0;
    self.env.wire_budget_limit_ns = limit_ns;
    self.env.wire_meter_open = true;
    Ok(CpuMeter::from_scalar(0, limit_ns))
  }

  /// Whether an open COPY stream or suspended portal still owns the budget.
  fn wire_budget_retained(&self) -> bool {
    self.output.copy_in_state.is_some()
      || self.output.copy_out_stream.is_some()
      || self.plan.portal.values().any(|portal| portal.cpu.is_some())
  }

  /// Settles wire CPU into billing and releases any idle shared budget handle.
  pub(super) fn close_wire_meter(&mut self, meter: CpuMeter) -> bool {
    let used = meter.used_ns();
    let meter_shared = meter.has_shared();
    let meter_total = meter.budget_used_ns();
    let limit_ns = self.env.wire_budget_limit_ns;
    self.usage.cpu_ns = self.usage.cpu_ns.saturating_add(used);
    self.usage.accum.record_sql_cpu_ns(used);
    let retained = self.wire_budget_retained();
    let exhausted = if meter_shared {
      let total = meter_total;
      if retained {
        self.env.wire_budget_used_ns = total;
      }
      total >= limit_ns
    } else if let Some(parent) = self.env.wire_meter.as_mut() {
      let total = parent.budget_used_ns().saturating_add(used);
      if retained {
        parent.charge_external(used);
        self.env.wire_budget_used_ns = parent.budget_used_ns();
      }
      total >= limit_ns
    } else {
      let total = self.env.wire_budget_used_ns.saturating_add(used);
      if retained {
        self.env.wire_budget_used_ns = total;
      }
      total >= limit_ns
    };
    drop(meter);
    if !retained {
      // Release any `Rc<SharedBudget>` handle immediately when idle.
      self.env.wire_meter = None;
      self.env.wire_budget_used_ns = 0;
    }
    if exhausted && self.txn.state == TransactionStatus::InTransaction {
      self.txn.state = TransactionStatus::FailedTransaction;
    }
    self.env.wire_meter_open = false;
    self.flush_usage();
    exhausted
  }

  /// Attribute failed statements too. Explicit transactions retain their savepoints.
  pub(super) fn finish_cpu<T>(
    &mut self,
    meter: &CpuMeter,
    before: u64,
    result: anydb_base::Result<PgResult<T>>,
  ) -> PgResult<T> {
    let elapsed = meter.used_ns().saturating_sub(before);
    self.usage.cpu_ns = self.usage.cpu_ns.saturating_add(elapsed);
    self.usage.accum.record_sql_cpu_ns(elapsed);
    let outcome = result.map_err(diag::cpu_diag).and_then(|inner| inner);
    self.flush_usage();
    if outcome.is_err()
      && meter.check().is_err()
      && self.txn.state == TransactionStatus::InTransaction
    {
      self.txn.state = TransactionStatus::FailedTransaction;
    }
    outcome
  }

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
      query: String::new(),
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
    ) && let Some(snapshot) = engine.cached_org_snapshot(effective_auth.org_id)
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
        wire_budget_used_ns: 0,
        wire_budget_limit_ns: u64::MAX,
        wire_meter: None,
        wire_meter_open: false,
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
        col_name_li: Vec::new(),
        col_ty_li: Vec::new(),
        col_tymod_li: Vec::new(),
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
        accum: UsageAccumulator::new(),
        cpu_ns: 0,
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

  /// Drains the billing slice accumulated since the previous call and folds
  /// every non-zero delta into the worker core's local aggregation table.
  pub fn take_usage(&mut self, node_id: u64) -> UsageSlice {
    let delta = self
      .usage
      .accum
      .commit(self.identity.auth.org_id, self.identity.auth.db_id);
    let mut slice = UsageSlice::new(
      EngineKind::Pg,
      node_id,
      self.identity.auth.org_id,
      self.identity.auth.db_id,
      self.identity.login_auth.role_id,
    );
    slice.user_id = self.identity.login_auth.user_id.map_or(0, UserId::get);
    slice.cpu_ns = self.usage.cpu_ns;
    slice.sql_cpu_us = delta.sql_cpu_us;
    slice.tikv_cpu_us = delta.tikv_cpu_us;
    slice.read_op_cnt = delta.processed_key_cnt;
    slice.processed_byte_cnt = delta.processed_byte_cnt;
    slice.write_byte_cnt = delta.write_byte_cnt;
    slice.window_start_ms = util::unix_now_ms();
    self.usage.cpu_ns = 0;
    if !slice.is_zero() {
      self.engine.record_local_usage_slice(slice);
    }
    self.env.metric.record_usage_flush();
    slice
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
      return;
    }
    let _ = self.take_usage(self.engine.node_id.get());
  }
}
