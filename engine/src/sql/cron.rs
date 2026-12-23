//! `pg_cron`-compatible SQL functions (`cron.schedule`, `cron.schedule_in_database`,
//! `cron.unschedule`) backed natively by R03 `anydb.cron_job` and `anydb.cron_run`.

use std::borrow::Cow;

use anydb_base::{DatabaseId, TimeoutBudget, now_us};
use anydb_cron_sched::KvCronStore;
use anydb_pg_err::{SQLSTATE_INTERNAL_ERROR, SQLSTATE_INVALID_PARAMETER_VALUE};
use anydb_pg_parser::{Expr, Literal, Node, Parsed, SetExpr, Stmt};
use anydb_pg_proto::{PgResult, pg_error};
use anydb_rel_sys::{CRON_RUN_FAILED, CRON_RUN_SCHEMA, CRON_RUN_SUCCEEDED, CronRunRow};
use anydb_spi_cron::{CronJobMeta, CronStore, parse_action};
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{ColumnMeta, IndexMeta, RelStaticTable, RelTxn, TableMeta, TableSchema};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{
  DatabaseId as SpiDatabaseId, JobId, OrgId as SpiOrgId, SchemaId as SpiSchemaId, SchemaVer,
  TenantId,
};
use anydb_store::KvRelEngine;
use cron_tick::CronExpr;

use super::{EmbedSqlSession, pinned, store_diag};
use crate::engine::OrgId;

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

fn schema_to_table_meta(schema: &TableSchema) -> TableMeta {
  let column_li = schema
    .col_li
    .iter()
    .map(|col| {
      let mut meta = ColumnMeta::new(col.col_id, Cow::Borrowed(col.name), col.ty);
      meta.not_null = col.not_null;
      meta
    })
    .collect();
  let index_li = schema
    .index_li
    .iter()
    .map(|idx| {
      IndexMeta::new(idx.index_id, idx.name, idx.key_col_li.to_vec()).with_unique(idx.unique)
    })
    .collect();
  TableMeta {
    org_id: SpiOrgId::new(0),
    db_id: SpiDatabaseId::new(0),
    schema_id: SpiSchemaId::new(0),
    table_id: schema.table_id,
    name: schema.name.to_owned(),
    kind: schema.kind,
    version: SchemaVer::new(1),
    handle: schema.handle.to_handle_layout(),
    shard_by: schema.shard_by.to_vec(),
    colocation_group: None,
    column_li,
    index_li,
    partition: None,
    rls: false,
    force_rls: false,
  }
}

/// Persists a `cron.job_run_details` history record into `anydb.cron_run` scoped to `tenant_id`.
pub async fn record_cron_run<B: KvStore + Clone + 'static>(
  backend: B,
  run: &StoredCronRun,
  _budget: TimeoutBudget,
) -> PgResult<()> {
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
  let ok = run.status.eq_ignore_ascii_case("succeeded");
  let state = if ok {
    CRON_RUN_SUCCEEDED
  } else {
    CRON_RUN_FAILED
  };
  let rel = KvRelEngine::new(backend);
  rel.register_static_table(&CRON_RUN_SCHEMA);
  rel.register_table(schema_to_table_meta(&CRON_RUN_SCHEMA));
  let mut txn = rel
    .begin(
      tenant_id,
      SpiDatabaseId::new(0),
      SpiSchemaId::new(0),
      sys_table_id::CRON_RUN,
    )
    .await
    .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
  let row = CronRunRow {
    job_id: job_id.get(),
    fire_sec: i64::try_from(run.run_id).unwrap_or(run.start_time / 1_000_000),
    tenant_id: tenant_id.get(),
    node_id: 0,
    state,
    claim_gen: 1,
    lease_until_ms: 0,
    attempt: 1,
    finished_sec: run.end_time / 1_000_000,
    ok,
    err_msg: run.return_message.clone(),
  };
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

fn parse_cron_call(parsed: &Parsed<'_>, stmt_id: anydb_pg_parser::StmtId) -> Option<CronCall> {
  let Stmt::Select(sel) = parsed.stmt(stmt_id) else {
    return None;
  };
  let Node::SetExpr(SetExpr::Select(core)) = parsed.arena.node(sel.body) else {
    return None;
  };
  if !core.from_li.is_empty() || core.where_clause.is_some() {
    return None;
  }
  let targets = parsed.arena.list_slice(core.target_li);
  if targets.len() != 1 {
    return None;
  }
  let Node::Target(target) = parsed.arena.node(targets[0]) else {
    return None;
  };
  let Expr::Func { name, arg_li, .. } = parsed.arena.expr(target.expr) else {
    return None;
  };
  let parts = parsed.arena.list_slice(*name);
  if parts.len() != 2 {
    return None;
  }
  let Node::Ident(schema) = parsed.arena.node(parts[0]) else {
    return None;
  };
  let Node::Ident(func_ident) = parsed.arena.node(parts[1]) else {
    return None;
  };
  if !schema.as_str().eq_ignore_ascii_case("cron") {
    return None;
  }
  let func = func_ident.as_str().to_ascii_lowercase();
  if !matches!(
    func.as_str(),
    "schedule" | "schedule_in_database" | "unschedule"
  ) {
    return None;
  }
  let alias = target
    .alias
    .as_ref()
    .map_or_else(|| func.clone(), |id| id.as_str().to_owned());
  let mut args = Vec::new();
  for &id in parsed.arena.list_slice(*arg_li) {
    let Node::Expr(expr) = parsed.arena.node(id) else {
      return None;
    };
    let Expr::Literal { lit, .. } = expr else {
      return None;
    };
    match lit {
      Literal::String { value, .. } => args.push(CronArg::Str(value.as_str().to_owned())),
      Literal::Number { text, .. } => {
        let val = text.parse::<i64>().ok()?;
        args.push(CronArg::Int(val));
      }
      _ => return None,
    }
  }
  Some(CronCall {
    func,
    alias,
    arg_li: args,
  })
}

impl<B: KvStore + Clone + 'static> EmbedSqlSession<B> {
  /// Intercepts and executes `SELECT cron.schedule/schedule_in_database/unschedule(...)`.
  pub(super) async fn try_exec_cron_select(
    &mut self,
    parsed: &Parsed<'_>,
    stmt_id: anydb_pg_parser::StmtId,
    budget: TimeoutBudget,
  ) -> PgResult<bool> {
    let Some(call) = parse_cron_call(parsed, stmt_id) else {
      return Ok(false);
    };
    let out = match call.func.as_str() {
      "schedule" => pinned(|| self.exec_cron_schedule(&call.arg_li, budget)).await?,
      "schedule_in_database" => {
        pinned(|| self.exec_cron_schedule_in_db(&call.arg_li, budget)).await?
      }
      "unschedule" => pinned(|| self.exec_cron_unschedule(&call.arg_li)).await?,
      _ => return Ok(false),
    };
    self.set_single_text_column(&call.alias, &out);
    self.output.out_tag = String::from("SELECT 1");
    Ok(true)
  }

  fn current_db_name(&self) -> String {
    let dir = self.engine.catalog.dir.borrow();
    dir
      .database_li(OrgId::new(self.identity.auth.tenant_id.get()))
      .find(|(_, id)| *id == DatabaseId::new(self.identity.auth.db_id.get()))
      .map_or_else(|| String::from("postgres"), |(name, _)| name.to_string())
  }

  async fn upsert_cron_job(
    &self,
    name: Option<&str>,
    expr_str: &str,
    command: &str,
    db_name: &str,
    budget: TimeoutBudget,
  ) -> PgResult<u64> {
    let expr = CronExpr::parse(expr_str)
      .map_err(|e| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, e.to_string()))?;
    let tenant_id = self.identity.auth.tenant_id;
    let action = parse_action(db_name, command)
      .map_err(|e| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, e.to_string()))?;
    let now_sec = now_us() / 1_000_000;
    let next_fire_sec = expr
      .next_fire_sec(now_sec, 0)
      .map_err(|e| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, e.to_string()))?;

    let store = KvCronStore::new(self.engine.kv_backend());
    let mut existing_job_id = None;
    if let Some(target_name) = name {
      let existing = store
        .list_job(tenant_id)
        .await
        .map_err(|e| pg_error(SQLSTATE_INTERNAL_ERROR, e.to_string()))?;
      if let Some(found) = existing
        .into_iter()
        .find(|job| job.name.as_ref() == target_name)
      {
        existing_job_id = Some(found.job_id.get());
      }
    }
    let job_id_raw = match existing_job_id {
      Some(id) => id,
      None => u64::from(
        self
          .engine
          .alloc_oid(
            OrgId::new(tenant_id.get()),
            DatabaseId::new(self.identity.auth.db_id.get()),
            budget,
          )
          .await
          .map_err(store_diag)?,
      ),
    };
    let Some(job_id) = JobId::new(job_id_raw) else {
      return Err(pg_error(
        SQLSTATE_INTERNAL_ERROR,
        "allocated cron job_id was zero",
      ));
    };
    let final_name = name.map_or_else(|| format!("job_{job_id_raw}"), str::to_owned);
    let job = CronJobMeta {
      job_id,
      tenant_id,
      name: Box::from(final_name),
      expr: Box::from(expr_str),
      tz_offset_sec: 0,
      action,
      enabled: true,
      next_fire_sec,
    };
    store
      .upsert_job(job)
      .await
      .map_err(|e| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, e.to_string()))?;
    Ok(job_id_raw)
  }

  async fn exec_cron_schedule(&self, args: &[CronArg], budget: TimeoutBudget) -> PgResult<String> {
    let db_name = self.current_db_name();
    let job_id = match args {
      [CronArg::Str(expr), CronArg::Str(cmd)] => {
        self
          .upsert_cron_job(None, expr, cmd, &db_name, budget)
          .await?
      }
      [CronArg::Str(name), CronArg::Str(expr), CronArg::Str(cmd)] => {
        self
          .upsert_cron_job(Some(name), expr, cmd, &db_name, budget)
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
      .upsert_cron_job(Some(name), expr, cmd, db_name, budget)
      .await?;
    Ok(job_id.to_string())
  }

  async fn exec_cron_unschedule(&self, args: &[CronArg]) -> PgResult<String> {
    let tenant_id = self.identity.auth.tenant_id;
    let store = KvCronStore::new(self.engine.kv_backend());
    let removed = match args {
      [CronArg::Int(id)] => {
        let Some(job_id) = u64::try_from(*id).ok().and_then(JobId::new) else {
          return Ok(String::from("f"));
        };
        store
          .remove_job(tenant_id, job_id)
          .await
          .map_err(|e| pg_error(SQLSTATE_INTERNAL_ERROR, e.to_string()))?
      }
      [CronArg::Str(name)] => {
        let jobs = store
          .list_job(tenant_id)
          .await
          .map_err(|e| pg_error(SQLSTATE_INTERNAL_ERROR, e.to_string()))?;
        if let Some(found) = jobs
          .into_iter()
          .find(|job| job.name.as_ref() == name.as_str())
        {
          store
            .remove_job(tenant_id, found.job_id)
            .await
            .map_err(|e| pg_error(SQLSTATE_INTERNAL_ERROR, e.to_string()))?
        } else {
          false
        }
      }
      _ => {
        return Err(pg_error(
          SQLSTATE_INVALID_PARAMETER_VALUE,
          "cron.unschedule() expects (jobid) or (jobname)",
        ));
      }
    };
    Ok(String::from(if removed { "t" } else { "f" }))
  }
}
