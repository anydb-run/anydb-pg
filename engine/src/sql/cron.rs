//! `pg_cron`-compatible SQL functions (`cron.schedule`, `cron.schedule_in_database`,
//! `cron.unschedule`) backed natively by R03 `anydb.cron_job` and `anydb.cron_run`.

use std::time::Instant;

use anydb_base::{DatabaseId, TimeoutBudget, TimeoutKind, now_ms, now_us};
use anydb_pg_err::{
  SQLSTATE_INTERNAL_ERROR, SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_LOCK_NOT_AVAILABLE,
  SQLSTATE_QUERY_CANCELED, SQLSTATE_TRANSACTION_TIMEOUT, SQLSTATE_UNDEFINED_DATABASE,
};
use anydb_pg_parser::{Expr, Literal, Node, Parsed, SetExpr, Stmt};
use anydb_pg_proto::{PgResult, pg_error};
use anydb_rel_sys::{
  CRON_JOB_IDX_NAME, CRON_RUN_FAILED, CRON_RUN_RUNNING, CRON_RUN_SCHEMA, CRON_RUN_SUCCEEDED,
  CronDbCmdPayload, CronJobRow, CronJobRowKey, CronRunRow, CronRunRowKey, CronWireAction,
  CronWorkerFnPayload,
};
use anydb_spi_cron::{
  CronAction, CronErr, CronJobMeta, CronResult, parse_action, validate_cron_job_spec,
};
use anydb_spi_kv::{KvErr, KvStore};
use anydb_spi_rel::{RelErr, RelKey, RelStaticTable, RelTxn, ShardKey};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{
  DatabaseId as SpiDatabaseId, Datum, JobId, SchemaId as SpiSchemaId, TenantId,
};
use anydb_store::{KvRelCatalogTemplate, KvRelEngine};
use cron_tick::CronExpr;

use super::{EmbedSqlSession, pinned, store_diag};
use crate::engine::OrgId;

fn wire_from_action(action: &CronAction) -> CronWireAction {
  match action {
    CronAction::DbCmd { db_name, cmd } => CronWireAction::DbCmd(CronDbCmdPayload {
      db_name: db_name.as_ref().to_owned(),
      cmd: cmd.as_ref().to_owned(),
    }),
    CronAction::WorkerFn { target, payload } => CronWireAction::WorkerFn(CronWorkerFnPayload {
      target: target.as_ref().to_owned(),
      payload: payload.clone(),
    }),
  }
}

fn action_from_wire(wire: CronWireAction) -> CronAction {
  match wire {
    CronWireAction::DbCmd(CronDbCmdPayload { db_name, cmd }) => CronAction::DbCmd {
      db_name: db_name.into_boxed_str(),
      cmd: cmd.into_boxed_str(),
    },
    CronWireAction::WorkerFn(CronWorkerFnPayload { target, payload }) => CronAction::WorkerFn {
      target: target.into_boxed_str(),
      payload,
    },
  }
}

fn check_cron_budget(budget: TimeoutBudget) -> PgResult<()> {
  match budget.check(Instant::now()) {
    Ok(()) => Ok(()),
    Err(anydb_base::Error::Timeout(kind)) => {
      let state = match kind {
        TimeoutKind::Lock => SQLSTATE_LOCK_NOT_AVAILABLE,
        TimeoutKind::Transaction => SQLSTATE_TRANSACTION_TIMEOUT,
        _ => SQLSTATE_QUERY_CANCELED,
      };
      Err(pg_error(
        state,
        format!("cron operation timed out ({kind:?})"),
      ))
    }
    Err(other) => Err(pg_error(SQLSTATE_INTERNAL_ERROR, other.to_string())),
  }
}

/// Validates a `CronJobRow` before a `ControlledDirect` DML mutation inside `RelTxn`.
pub(crate) fn validate_cron_job_row(row: &CronJobRow) -> CronResult<CronJobMeta> {
  let job_id =
    JobId::new(row.job_id).ok_or_else(|| CronErr::Store("cron job_id must be non-zero".into()))?;
  let tenant_id = TenantId::new(row.tenant_id)
    .ok_or_else(|| CronErr::Store("cron tenant_id must be non-zero".into()))?;
  validate_cron_job_spec(job_id, tenant_id, &row.name, &row.expr)?;
  let wire =
    CronWireAction::decode(&row.action).map_err(|err| CronErr::Store(err.to_string().into()))?;
  Ok(CronJobMeta {
    job_id,
    tenant_id,
    name: row.name.clone().into_boxed_str(),
    expr: row.expr.clone().into_boxed_str(),
    tz_offset_sec: row.tz_offset_sec,
    action: action_from_wire(wire),
    enabled: row.enabled,
    next_fire_sec: row.next_fire_sec,
  })
}

async fn lookup_job_key_by_name<B: KvStore + Clone, T: RelTxn>(
  rel: &KvRelEngine<B>,
  txn: &T,
  tenant_id: TenantId,
  name: &str,
) -> PgResult<Option<CronJobRowKey>> {
  let shard = ShardKey::from_u64(tenant_id.get());
  let handle_li = rel
    .lookup_in_shard(
      txn,
      sys_table_id::CRON_JOB,
      &shard,
      CRON_JOB_IDX_NAME,
      &[Datum::Uint8(tenant_id.get()), Datum::Text(name)],
    )
    .await
    .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
  let Some(handle) = handle_li.into_iter().next() else {
    return Ok(None);
  };
  let mut pk = CronJobRowKey::decode(handle.as_slice())
    .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
  pk.tenant_id = tenant_id.get();
  Ok(Some(pk))
}

/// Execution history record written into `anydb.cron_run` (table ID 21).
#[derive(Debug, Clone)]
pub struct StoredCronRun {
  pub job_id: u64,
  pub run_id: u64,
  pub tenant_id: u64,
  pub job_pid: i32,
  pub db_name: String,
  pub username: String,
  pub command: String,
  pub status: String,
  pub return_message: Option<String>,
  pub start_time: i64,
  pub end_time: i64,
}

/// Upper bound (exclusive) for Unix second inputs (< year 5138 AD).
const UNIX_SEC_LIMIT: i64 = 100_000_000_000;
/// Upper bound (exclusive) for Unix millisecond inputs (< year 5138 AD).
const UNIX_MS_LIMIT: i64 = 100_000_000_000_000;
/// Maximum attempts for concurrent same-name `upsert_cron_job` convergence.
const MAX_UPSERT_ATTEMPTS: usize = 8;

/// Normalizes a positive epoch timestamp provided in seconds, milliseconds, or
/// microseconds into Unix seconds.
const fn normalize_epoch_sec(ts: i64) -> i64 {
  if ts >= UNIX_MS_LIMIT {
    ts / 1_000_000
  } else if ts >= UNIX_SEC_LIMIT {
    ts / 1_000
  } else {
    ts
  }
}

/// Persists a `cron.job_run_details` history record into `anydb.cron_run` scoped to `tenant_id`.
pub async fn record_cron_run<B: KvStore + Clone + 'static>(
  backend: B,
  run: &StoredCronRun,
  budget: TimeoutBudget,
) -> PgResult<()> {
  check_cron_budget(budget)?;
  let Some(job_id) = JobId::new(run.job_id) else {
    return Err(pg_error(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "cron job_id must be positive",
    ));
  };
  let Some(tenant_id) = TenantId::new(run.tenant_id) else {
    return Err(pg_error(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "cron tenant_id must be positive",
    ));
  };
  if run.start_time <= 0 {
    return Err(pg_error(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "cron run start_time must be positive",
    ));
  }
  let state = if run.status.eq_ignore_ascii_case("running") {
    CRON_RUN_RUNNING
  } else if run.status.eq_ignore_ascii_case("succeeded") {
    CRON_RUN_SUCCEEDED
  } else {
    CRON_RUN_FAILED
  };
  if state != CRON_RUN_RUNNING && run.end_time < 0 {
    return Err(pg_error(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "cron run end_time must not be negative",
    ));
  }
  let fire_sec = normalize_epoch_sec(run.start_time);
  let finished_sec = if state == CRON_RUN_RUNNING || run.end_time == 0 {
    0
  } else {
    normalize_epoch_sec(run.end_time)
  };

  thread_local! {
    static CRON_RUN_TEMPLATE: KvRelCatalogTemplate = KvRelCatalogTemplate::from_static_tables(&[(
      &CRON_RUN_SCHEMA,
      CRON_RUN_SCHEMA.to_table_meta(),
    )]);
  }
  let rel = CRON_RUN_TEMPLATE.with(|tpl| tpl.instantiate(backend));
  let mut txn = rel
    .begin(
      tenant_id,
      SpiDatabaseId::new(0),
      SpiSchemaId::new(0),
      sys_table_id::CRON_RUN,
    )
    .await
    .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
  let existing = CronRunRow::get(
    &txn,
    &CronRunRowKey {
      tenant_id: tenant_id.get(),
      job_id: job_id.get(),
      fire_sec,
    },
  )
  .await
  .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;

  let (node_id, claim_gen, attempt, lease_until_ms) = match existing {
    Some(prev) if prev.state == CRON_RUN_RUNNING && state == CRON_RUN_RUNNING => {
      txn
        .rollback()
        .await
        .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
      return Err(pg_error(
        SQLSTATE_LOCK_NOT_AVAILABLE,
        "cron run already has an active lease",
      ));
    }
    Some(prev) if prev.state == CRON_RUN_RUNNING => (prev.node_id, prev.claim_gen, prev.attempt, 0),
    Some(prev) => (
      prev.node_id,
      prev.claim_gen.saturating_add(1),
      prev.attempt,
      0,
    ),
    None => (0, 1, 1, 0),
  };

  let row = CronRunRow {
    job_id: job_id.get(),
    fire_sec,
    tenant_id: tenant_id.get(),
    node_id,
    state,
    claim_gen,
    lease_until_ms,
    attempt,
    finished_sec,
    err_msg: run.return_message.clone(),
  };
  check_cron_budget(budget)?;
  CronRunRow::put(&mut txn, &row)
    .await
    .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
  txn
    .commit()
    .await
    .map(|_| ())
    .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))
}

enum CronArg {
  Str(String),
  Int(i64),
}

struct CronCall {
  func: String,
  alias: String,
  arg_li: Vec<CronArg>,
}

fn parse_cron_call(
  parsed: &Parsed<'_>,
  stmt_id: anydb_pg_parser::StmtId,
) -> PgResult<Option<CronCall>> {
  let Stmt::Select(sel) = parsed.stmt(stmt_id) else {
    return Ok(None);
  };
  let Node::SetExpr(SetExpr::Select(core)) = parsed.arena.node(sel.body) else {
    return Ok(None);
  };
  if !core.from_li.is_empty() || core.where_clause.is_some() {
    return Ok(None);
  }
  let targets = parsed.arena.list_slice(core.target_li);
  if targets.len() != 1 {
    return Ok(None);
  }
  let Node::Target(target) = parsed.arena.node(targets[0]) else {
    return Ok(None);
  };
  let Expr::Func { name, arg_li, .. } = parsed.arena.expr(target.expr) else {
    return Ok(None);
  };
  let parts = parsed.arena.list_slice(*name);
  if parts.len() != 2 {
    return Ok(None);
  }
  let Node::Ident(schema) = parsed.arena.node(parts[0]) else {
    return Ok(None);
  };
  let Node::Ident(func_ident) = parsed.arena.node(parts[1]) else {
    return Ok(None);
  };
  if !schema.as_str().eq_ignore_ascii_case("cron") {
    return Ok(None);
  }
  let func = func_ident.as_str().to_ascii_lowercase();
  if !matches!(
    func.as_str(),
    "schedule" | "schedule_in_database" | "unschedule"
  ) {
    return Ok(None);
  }
  let alias = target
    .alias
    .as_ref()
    .map_or_else(|| func.clone(), |id| id.as_str().to_owned());
  let mut args = Vec::new();
  for &id in parsed.arena.list_slice(*arg_li) {
    let Node::Expr(expr) = parsed.arena.node(id) else {
      return Err(pg_error(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        format!("cron.{func}() expects literal arguments"),
      ));
    };
    let Expr::Literal { lit, .. } = expr else {
      return Err(pg_error(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        format!("cron.{func}() expects literal arguments"),
      ));
    };
    match lit {
      Literal::String { value, .. } => args.push(CronArg::Str(value.as_str().to_owned())),
      Literal::Number { text, .. } => {
        let val = text.parse::<i64>().map_err(|_| {
          pg_error(
            SQLSTATE_INVALID_PARAMETER_VALUE,
            format!("invalid integer argument \"{text}\" for cron.{func}()"),
          )
        })?;
        args.push(CronArg::Int(val));
      }
      _ => {
        return Err(pg_error(
          SQLSTATE_INVALID_PARAMETER_VALUE,
          format!("cron.{func}() expects string or integer literal arguments"),
        ));
      }
    }
  }
  Ok(Some(CronCall {
    func,
    alias,
    arg_li: args,
  }))
}

/// Returns whether `err` reflects a concurrent unique-name race eligible for retry.
fn is_retryable_upsert_err(err: &RelErr) -> bool {
  matches!(
    err,
    RelErr::UniqueViolation { .. } | RelErr::AlreadyExists(_)
  ) || matches!(
    err,
    RelErr::Kv(kv)
      if matches!(
        kv.as_ref(),
        KvErr::Conflict | KvErr::AlreadyExists | KvErr::LockTimeout
      )
  )
}

struct CronUpsertReq<'a> {
  name: Option<&'a str>,
  expr_str: &'a str,
  command: &'a str,
  db_name: &'a str,
  budget: TimeoutBudget,
}

impl<B: KvStore + Clone + 'static> EmbedSqlSession<B> {
  /// Intercepts and executes `SELECT cron.schedule/schedule_in_database/unschedule(...)`.
  pub(super) async fn try_exec_cron_select(
    &mut self,
    parsed: &Parsed<'_>,
    stmt_id: anydb_pg_parser::StmtId,
    budget: TimeoutBudget,
  ) -> PgResult<bool> {
    let Some(call) = parse_cron_call(parsed, stmt_id)? else {
      return Ok(false);
    };
    let out = match call.func.as_str() {
      "schedule" => pinned(|| self.exec_cron_schedule(&call.arg_li, budget)).await?,
      "schedule_in_database" => {
        pinned(|| self.exec_cron_schedule_in_db(&call.arg_li, budget)).await?
      }
      "unschedule" => pinned(|| self.exec_cron_unschedule(&call.arg_li, budget)).await?,
      _ => return Ok(false),
    };
    self.set_single_text_column(&call.alias, &out);
    self.output.out_tag = String::from("SELECT 1");
    Ok(true)
  }

  fn current_db_name(&self) -> PgResult<String> {
    let dir = self.engine.catalog.dir.borrow();
    if let Some((name, _)) = dir
      .database_li(OrgId::new(self.identity.auth.tenant_id.get()))
      .find(|(_, id)| *id == DatabaseId::new(self.identity.auth.db_id.get()))
    {
      return Ok(name.to_string());
    }
    let db_name = self.identity.auth.db_name.trim();
    if db_name.is_empty() {
      return Err(pg_error(
        SQLSTATE_UNDEFINED_DATABASE,
        format!(
          "current database {} is not registered in catalog",
          self.identity.auth.db_id.get()
        ),
      ));
    }
    Ok(db_name.to_owned())
  }

  async fn upsert_cron_job(&self, req: CronUpsertReq<'_>) -> PgResult<u64> {
    let CronUpsertReq {
      name,
      expr_str,
      command,
      db_name,
      budget,
    } = req;
    check_cron_budget(budget)?;
    let expr = CronExpr::parse(expr_str)
      .map_err(|e| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, e.to_string()))?;
    let tenant_id = self.identity.auth.tenant_id;
    let action = parse_action(db_name, command)
      .map_err(|e| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, e.to_string()))?;
    let now_sec = now_us() / 1_000_000;
    let next_fire_sec = expr
      .next_fire_sec(now_sec, 0)
      .map_err(|e| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, e.to_string()))?;

    let rel = self.engine.rel_catalog();
    let max_attempts = if name.is_some() {
      MAX_UPSERT_ATTEMPTS
    } else {
      1
    };
    for attempt in 0..max_attempts {
      check_cron_budget(budget)?;
      let mut txn = rel
        .begin(
          tenant_id,
          SpiDatabaseId::new(0),
          SpiSchemaId::new(0),
          sys_table_id::CRON_JOB,
        )
        .await
        .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
      let existing_job_id = if let Some(target_name) = name {
        match lookup_job_key_by_name(rel, &txn, tenant_id, target_name).await {
          Ok(found) => found.map(|pk| pk.job_id),
          Err(err) => {
            let _ = txn.rollback().await;
            return Err(err);
          }
        }
      } else {
        None
      };
      let job_id_raw = match existing_job_id {
        Some(id) => id,
        None => match self
          .engine
          .alloc_oid(
            OrgId::new(tenant_id.get()),
            DatabaseId::new(self.identity.auth.db_id.get()),
            budget,
          )
          .await
        {
          Ok(id) => u64::from(id),
          Err(err) => {
            let _ = txn.rollback().await;
            return Err(store_diag(err));
          }
        },
      };
      let Some(job_id) = JobId::new(job_id_raw) else {
        let _ = txn.rollback().await;
        return Err(pg_error(
          SQLSTATE_INTERNAL_ERROR,
          "allocated cron job_id was zero",
        ));
      };
      let final_name = name.map_or_else(|| format!("job_{job_id_raw}"), str::to_owned);
      if let Err(err) = validate_cron_job_spec(job_id, tenant_id, &final_name, expr_str) {
        let _ = txn.rollback().await;
        return Err(pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, err.to_string()));
      }
      let existing = match CronJobRow::get(
        &txn,
        &CronJobRowKey {
          tenant_id: tenant_id.get(),
          job_id: job_id.get(),
        },
      )
      .await
      {
        Ok(row) => row,
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()));
        }
      };
      let ts = now_ms();
      let owner_epoch = rel.kv().epoch().get();
      let row = CronJobRow {
        job_id: job_id.get(),
        tenant_id: tenant_id.get(),
        name: final_name,
        expr: expr_str.to_owned(),
        tz_offset_sec: 0,
        action: wire_from_action(&action).encode(),
        enabled: true,
        next_fire_sec,
        owner_epoch: existing
          .as_ref()
          .map_or(owner_epoch, |old| old.owner_epoch.max(owner_epoch)),
        lease_until_ms: existing.as_ref().map_or(0, |old| old.lease_until_ms),
        created_ms: existing.as_ref().map_or(ts, |old| old.created_ms),
        updated_ms: ts,
      };
      if let Err(err) = CronJobRow::put(&mut txn, &row).await {
        let should_retry = attempt + 1 < max_attempts && is_retryable_upsert_err(&err);
        let _ = txn.rollback().await;
        if should_retry {
          continue;
        }
        return Err(pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, err.to_string()));
      }
      match txn.commit().await {
        Ok(_) => return Ok(job_id_raw),
        Err(err) => {
          if attempt + 1 < max_attempts && is_retryable_upsert_err(&err) {
            continue;
          }
          return Err(pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()));
        }
      }
    }
    Err(pg_error(
      SQLSTATE_LOCK_NOT_AVAILABLE,
      "concurrent cron.schedule retry limit exceeded",
    ))
  }

  async fn exec_cron_schedule(&self, args: &[CronArg], budget: TimeoutBudget) -> PgResult<String> {
    let db_name = self.current_db_name()?;
    let job_id = match args {
      [CronArg::Str(expr), CronArg::Str(cmd)] => {
        self
          .upsert_cron_job(CronUpsertReq {
            name: None,
            expr_str: expr,
            command: cmd,
            db_name: &db_name,
            budget,
          })
          .await?
      }
      [CronArg::Str(name), CronArg::Str(expr), CronArg::Str(cmd)] => {
        self
          .upsert_cron_job(CronUpsertReq {
            name: Some(name),
            expr_str: expr,
            command: cmd,
            db_name: &db_name,
            budget,
          })
          .await?
      }
      _ => {
        return Err(pg_error(
          SQLSTATE_INVALID_PARAMETER_VALUE,
          "cron.schedule() expects (schedule, command) or (jobname, schedule, command)",
        ));
      }
    };
    Ok(job_id.to_string())
  }

  async fn exec_cron_schedule_in_db(
    &self,
    args: &[CronArg],
    budget: TimeoutBudget,
  ) -> PgResult<String> {
    let [
      CronArg::Str(name),
      CronArg::Str(expr),
      CronArg::Str(cmd),
      CronArg::Str(db_name),
    ] = args
    else {
      return Err(pg_error(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        "cron.schedule_in_database() expects (jobname, schedule, command, database)",
      ));
    };
    let job_id = self
      .upsert_cron_job(CronUpsertReq {
        name: Some(name),
        expr_str: expr,
        command: cmd,
        db_name,
        budget,
      })
      .await?;
    Ok(job_id.to_string())
  }

  async fn exec_cron_unschedule(
    &self,
    args: &[CronArg],
    budget: TimeoutBudget,
  ) -> PgResult<String> {
    check_cron_budget(budget)?;
    let tenant_id = self.identity.auth.tenant_id;
    let rel = self.engine.rel_catalog();
    let key = match args {
      [CronArg::Int(id)] => {
        let Some(job_id) = u64::try_from(*id).ok().and_then(JobId::new) else {
          return Ok(String::from("f"));
        };
        Some(CronJobRowKey {
          tenant_id: tenant_id.get(),
          job_id: job_id.get(),
        })
      }
      [CronArg::Str(_)] => None,
      _ => {
        return Err(pg_error(
          SQLSTATE_INVALID_PARAMETER_VALUE,
          "cron.unschedule() expects (jobid) or (jobname)",
        ));
      }
    };

    let mut txn = rel
      .begin(
        tenant_id,
        SpiDatabaseId::new(0),
        SpiSchemaId::new(0),
        sys_table_id::CRON_JOB,
      )
      .await
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
    let target_key = match (key, args) {
      (Some(k), _) => Some(k),
      (None, [CronArg::Str(name)]) => lookup_job_key_by_name(rel, &txn, tenant_id, name).await?,
      _ => None,
    };
    let Some(target_key) = target_key else {
      txn
        .rollback()
        .await
        .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
      return Ok(String::from("f"));
    };
    if CronJobRow::get(&txn, &target_key)
      .await
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?
      .is_none()
    {
      txn
        .rollback()
        .await
        .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
      return Ok(String::from("f"));
    }
    CronJobRow::remove(&mut txn, &target_key)
      .await
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
    txn
      .commit()
      .await
      .map(|_| String::from("t"))
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))
  }
}
