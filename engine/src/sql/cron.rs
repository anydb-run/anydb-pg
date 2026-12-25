//! `pg_cron`-compatible SQL functions (`cron.schedule`, `cron.schedule_in_database`,
//! `cron.unschedule`) backed natively by R03 `anydb.cron_job` and `anydb.cron_run`.

use std::borrow::Cow;

use anydb_base::{DatabaseId, TimeoutBudget, now_ms, now_us};
use anydb_pg_err::{SQLSTATE_INTERNAL_ERROR, SQLSTATE_INVALID_PARAMETER_VALUE};
use anydb_pg_parser::{Expr, Literal, Node, Parsed, SetExpr, Stmt};
use anydb_pg_proto::{PgResult, pg_error};
use anydb_rel_sys::{
  CRON_RUN_FAILED, CRON_RUN_SCHEMA, CRON_RUN_SUCCEEDED, CronJobRow, CronJobRowKey, CronRunRow,
};
use anydb_spi_cron::{
  CronAction, CronClaim, CronClaimReq, CronErr, CronJobMeta, CronResult, CronRunRecord,
  CronRunStatus, CronStore, parse_action, validate_cron_job_spec,
};
use anydb_spi_kv::{KvErr, KvStore};
use anydb_spi_rel::{
  ColumnMeta, IndexMeta, RelErr, RelScan, RelStaticTable, RelTxn, RowBatch, RowRange, ShardKey,
  TableMeta, TableSchema, decode_static_row_with,
};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{
  DatabaseId as SpiDatabaseId, JobId, OrgId as SpiOrgId, RowScratch, SchemaId as SpiSchemaId,
  SchemaVer, TenantId,
};
use anydb_store::KvRelEngine;
use cron_tick::CronExpr;

use super::{EmbedSqlSession, pinned, store_diag};
use crate::engine::OrgId;

#[derive(Debug, icode::Encode, icode::Decode)]
enum CronWireAction {
  DbCmd { db_name: String, cmd: String },
  WorkerFn { target: String, payload: Vec<u8> },
}

impl From<&CronAction> for CronWireAction {
  fn from(action: &CronAction) -> Self {
    match action {
      CronAction::DbCmd { db_name, cmd } => Self::DbCmd {
        db_name: db_name.as_ref().to_owned(),
        cmd: cmd.as_ref().to_owned(),
      },
      CronAction::WorkerFn { target, payload } => Self::WorkerFn {
        target: target.as_ref().to_owned(),
        payload: payload.clone(),
      },
    }
  }
}

impl From<CronWireAction> for CronAction {
  fn from(wire: CronWireAction) -> Self {
    match wire {
      CronWireAction::DbCmd { db_name, cmd } => Self::DbCmd {
        db_name: db_name.into_boxed_str(),
        cmd: cmd.into_boxed_str(),
      },
      CronWireAction::WorkerFn { target, payload } => Self::WorkerFn {
        target: target.into_boxed_str(),
        payload,
      },
    }
  }
}

fn map_rel_err(err: RelErr) -> CronErr {
  match err {
    RelErr::Kv(ref kv_err) if matches!(kv_err.as_ref(), KvErr::StaleEpoch { .. }) => {
      CronErr::EpochFenced
    }
    RelErr::Kv(ref kv_err) if matches!(kv_err.as_ref(), KvErr::KeyLocked) => CronErr::KeyLocked,
    other => CronErr::Store(other.to_string().into()),
  }
}

fn row_to_job(row: CronJobRow) -> CronResult<CronJobMeta> {
  let (job_id, tenant_id) =
    validate_cron_job_spec(row.job_id, row.tenant_id, &row.name, &row.expr)?;
  let wire: CronWireAction = icode::decode(&row.action)
    .map_err(|err| CronErr::Store(format!("invalid cron action: {err}").into()))?;
  Ok(CronJobMeta {
    job_id,
    tenant_id,
    name: row.name.into_boxed_str(),
    expr: row.expr.into_boxed_str(),
    tz_offset_sec: row.tz_offset_sec,
    action: CronAction::from(wire),
    enabled: row.enabled,
    next_fire_sec: row.next_fire_sec,
  })
}

/// Validates a `CronJobRow` before a `ControlledDirect` DML mutation inside `RelTxn`.
pub(crate) fn validate_cron_job_row(row: &CronJobRow) -> CronResult<CronJobMeta> {
  row_to_job(row.clone())
}

/// Engine-local [`CronStore`] adapter over `KvRelEngine` preserving the `spi/cron` boundary.
struct RelCronStore<'a, B> {
  rel: &'a KvRelEngine<B>,
}

impl<'a, B: KvStore + Clone> RelCronStore<'a, B> {
  const fn new(rel: &'a KvRelEngine<B>) -> Self {
    Self { rel }
  }
}

impl<B: KvStore + Clone> CronStore for RelCronStore<'_, B> {
  async fn upsert_job(&self, job: CronJobMeta) -> CronResult<()> {
    let mut txn = self
      .rel
      .begin(
        job.tenant_id,
        SpiDatabaseId::new(0),
        SpiSchemaId::new(0),
        sys_table_id::CRON_JOB,
      )
      .await
      .map_err(map_rel_err)?;
    let existing = CronJobRow::get(
      &txn,
      &CronJobRowKey {
        tenant_id: job.tenant_id.get(),
        job_id: job.job_id.get(),
      },
    )
    .await
    .map_err(map_rel_err)?;
    let ts = now_ms();
    let owner_epoch = self.rel.kv().epoch().get();
    let row = CronJobRow {
      job_id: job.job_id.get(),
      tenant_id: job.tenant_id.get(),
      name: job.name.as_ref().to_owned(),
      expr: job.expr.as_ref().to_owned(),
      tz_offset_sec: job.tz_offset_sec,
      action: icode::encode(&CronWireAction::from(&job.action)),
      enabled: job.enabled,
      next_fire_sec: job.next_fire_sec,
      owner_epoch: existing
        .as_ref()
        .map_or(owner_epoch, |old| old.owner_epoch.max(owner_epoch)),
      lease_until_ms: existing.as_ref().map_or(0, |old| old.lease_until_ms),
      created_ms: existing.as_ref().map_or(ts, |old| old.created_ms),
      updated_ms: ts,
    };
    CronJobRow::put(&mut txn, &row).await.map_err(map_rel_err)?;
    txn.commit().await.map(|_| ()).map_err(map_rel_err)
  }

  async fn remove_job(&self, tenant_id: TenantId, job_id: JobId) -> CronResult<bool> {
    let mut txn = self
      .rel
      .begin(
        tenant_id,
        SpiDatabaseId::new(0),
        SpiSchemaId::new(0),
        sys_table_id::CRON_JOB,
      )
      .await
      .map_err(map_rel_err)?;
    let key = CronJobRowKey {
      tenant_id: tenant_id.get(),
      job_id: job_id.get(),
    };
    if CronJobRow::get(&txn, &key)
      .await
      .map_err(map_rel_err)?
      .is_none()
    {
      txn.rollback().await.map_err(map_rel_err)?;
      return Ok(false);
    }
    CronJobRow::remove(&mut txn, &key)
      .await
      .map_err(map_rel_err)?;
    txn.commit().await.map(|_| true).map_err(map_rel_err)
  }

  async fn get_job(&self, tenant_id: TenantId, job_id: JobId) -> CronResult<Option<CronJobMeta>> {
    let txn = self
      .rel
      .begin(
        tenant_id,
        SpiDatabaseId::new(0),
        SpiSchemaId::new(0),
        sys_table_id::CRON_JOB,
      )
      .await
      .map_err(map_rel_err)?;
    let row = CronJobRow::get(
      &txn,
      &CronJobRowKey {
        tenant_id: tenant_id.get(),
        job_id: job_id.get(),
      },
    )
    .await
    .map_err(map_rel_err)?;
    txn.rollback().await.map_err(map_rel_err)?;
    row.map(row_to_job).transpose()
  }

  async fn list_job(&self, tenant_id: TenantId) -> CronResult<Vec<CronJobMeta>> {
    let txn = self
      .rel
      .begin(
        tenant_id,
        SpiDatabaseId::new(0),
        SpiSchemaId::new(0),
        sys_table_id::CRON_JOB,
      )
      .await
      .map_err(map_rel_err)?;
    let shard = ShardKey::from_u64(tenant_id.get());
    let range = RowRange::all_in_shard(shard, usize::MAX);
    let mut scan = txn
      .scan(sys_table_id::CRON_JOB, &range)
      .await
      .map_err(map_rel_err)?;
    let mut batch = RowBatch::new();
    let mut scratch = RowScratch::new();
    let mut out = Vec::new();
    while scan
      .next_batch(&mut batch, 256)
      .await
      .map_err(map_rel_err)?
      > 0
    {
      for row_bytes in batch.iter() {
        let row: CronJobRow = decode_static_row_with::<CronJobRow>(row_bytes.val, &mut scratch)
          .map_err(|err| CronErr::Store(err.to_string().into()))?;
        out.push(row_to_job(row)?);
      }
    }
    txn.rollback().await.map_err(map_rel_err)?;
    out.sort_by_key(|job| job.job_id);
    Ok(out)
  }

  async fn poll_due(&self, _now_sec: i64, _limit: usize) -> CronResult<Vec<CronJobMeta>> {
    Err(CronErr::Store(Box::from(
      "poll_due is only supported on shard cron scheduler",
    )))
  }

  async fn poll_expired_run(&self, _now_ms: u64, _limit: usize) -> CronResult<Vec<CronRunRecord>> {
    Err(CronErr::Store(Box::from(
      "poll_expired_run is only supported on shard cron scheduler",
    )))
  }

  async fn claim_due(&self, _req: CronClaimReq) -> CronResult<Option<CronClaim>> {
    Err(CronErr::Store(Box::from(
      "claim_due is only supported on shard cron scheduler",
    )))
  }

  async fn complete_run(
    &self,
    _claim: &CronClaim,
    _finished_sec: i64,
    _status: CronRunStatus,
    _err_msg: Option<Box<str>>,
  ) -> CronResult<()> {
    Err(CronErr::Store(Box::from(
      "complete_run is only supported on shard cron scheduler",
    )))
  }

  async fn list_run(
    &self,
    _tenant_id: TenantId,
    _job_id: JobId,
    _before_fire_sec: Option<i64>,
    _limit: usize,
  ) -> CronResult<Vec<CronRunRecord>> {
    Err(CronErr::Store(Box::from(
      "list_run is only supported on shard cron scheduler",
    )))
  }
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

  async fn upsert_cron_job(&self, req: CronUpsertReq<'_>) -> PgResult<u64> {
    let store = RelCronStore::new(self.engine.rel_catalog());
    self.upsert_cron_job_in_store(&store, req).await
  }

  async fn upsert_cron_job_in_store<C: CronStore>(
    &self,
    store: &C,
    req: CronUpsertReq<'_>,
  ) -> PgResult<u64> {
    let CronUpsertReq {
      name,
      expr_str,
      command,
      db_name,
      budget,
    } = req;
    let expr = CronExpr::parse(expr_str)
      .map_err(|e| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, e.to_string()))?;
    let tenant_id = self.identity.auth.tenant_id;
    let action = parse_action(db_name, command)
      .map_err(|e| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, e.to_string()))?;
    let now_sec = now_us() / 1_000_000;
    let next_fire_sec = expr
      .next_fire_sec(now_sec, 0)
      .map_err(|e| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, e.to_string()))?;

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

  async fn exec_cron_unschedule(&self, args: &[CronArg]) -> PgResult<String> {
    let store = RelCronStore::new(self.engine.rel_catalog());
    self.exec_cron_unschedule_in_store(&store, args).await
  }

  async fn exec_cron_unschedule_in_store<C: CronStore>(
    &self,
    store: &C,
    args: &[CronArg],
  ) -> PgResult<String> {
    let tenant_id = self.identity.auth.tenant_id;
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
