//! `pg_cron`-compatible SQL functions (`cron.schedule`, `cron.schedule_in_database`,
//! `cron.unschedule`) and tenant-scoped `cron.job` / `cron.job_run_details` loaders.

use anydb_base::{OwnedDatum, TimeoutBudget, now_us};
use anydb_spi_cron::{CronAction, parse_action};
use anydb_spi_kv::KvStore;
use anydb_pg_err::SQLSTATE_INVALID_PARAMETER_VALUE;
use anydb_pg_parser::{Expr, Literal, Node, Parsed, SetExpr, Stmt};
use anydb_pg_proto::{PgResult, pg_error};
use anydb_store::{SqlTxn, SqlTxnCfg};
use cron_tick::CronExpr;
use serde::{Deserialize, Serialize};

use super::{EmbedSqlSession, pinned, store_diag};

const CRON_JOB_PREFIX: &str = "cron/job/";
const CRON_RUN_PREFIX: &str = "cron/run/";
const DEFAULT_NODE: &str = "localhost";
const DEFAULT_PORT: i32 = 5432;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoredCronJob {
  pub job_id: u64,
  pub org_id: u64,
  pub db_name: String,
  pub username: String,
  pub name: String,
  pub schedule: String,
  pub command: String,
  pub is_worker: bool,
  pub active: bool,
  pub next_fire_sec: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoredCronRun {
  pub job_id: u64,
  pub run_id: u64,
  pub org_id: u64,
  pub job_pid: i32,
  pub db_name: String,
  pub username: String,
  pub command: String,
  pub status: String,
  pub return_message: Option<String>,
  pub start_time: i64,
  pub end_time: i64,
}

fn job_org_prefix(org_id: u64) -> Vec<u8> {
  format!("{CRON_JOB_PREFIX}{org_id:020}/").into_bytes()
}

fn job_org_end(org_id: u64) -> Vec<u8> {
  format!("{CRON_JOB_PREFIX}{:020}/", org_id.saturating_add(1)).into_bytes()
}

fn job_key(org_id: u64, job_id: u64) -> Vec<u8> {
  format!("{CRON_JOB_PREFIX}{org_id:020}/{job_id:020}").into_bytes()
}

fn run_org_prefix(org_id: u64) -> Vec<u8> {
  format!("{CRON_RUN_PREFIX}{org_id:020}/").into_bytes()
}

fn run_org_end(org_id: u64) -> Vec<u8> {
  format!("{CRON_RUN_PREFIX}{:020}/", org_id.saturating_add(1)).into_bytes()
}

fn run_key(org_id: u64, job_id: u64, run_id: u64) -> Vec<u8> {
  format!("{CRON_RUN_PREFIX}{org_id:020}/{job_id:020}/{run_id:020}").into_bytes()
}

/// Persists a `cron.job_run_details` history record for `org_id`.
pub async fn record_cron_run<B: KvStore + Clone + 'static>(
  backend: B,
  run: &StoredCronRun,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let key = run_key(run.org_id, run.job_id, run.run_id);
  let val =
    sonic_rs::to_vec(run).map_err(|e| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, e.to_string()))?;
  let mut txn = SqlTxn::begin(backend, SqlTxnCfg::new().with_budget(budget))
    .await
    .map_err(store_diag)?;
  txn.put(&key, &val).map_err(store_diag)?;
  txn.commit().await.map_err(store_diag)?;
  Ok(())
}

/// Loads `cron.job` rows strictly scoped to `org_id`.
pub(super) async fn load_job_row_li<B: KvStore + Clone + 'static>(
  backend: B,
  org_id: u64,
  budget: TimeoutBudget,
) -> PgResult<Vec<Vec<OwnedDatum>>> {
  let mut txn = SqlTxn::begin(backend, SqlTxnCfg::new().with_budget(budget))
    .await
    .map_err(store_diag)?;
  let raw_li = txn
    .scan(&job_org_prefix(org_id), &job_org_end(org_id), 1024)
    .await
    .map_err(store_diag)?;
  txn.rollback().await.map_err(store_diag)?;
  let mut out = Vec::with_capacity(raw_li.len());
  for (_, val) in raw_li {
    let Ok(job) = sonic_rs::from_slice::<StoredCronJob>(&val) else {
      continue;
    };
    out.push(vec![
      OwnedDatum::Int8(job.job_id as i64),
      OwnedDatum::Text(job.schedule.into()),
      OwnedDatum::Text(job.command.into()),
      OwnedDatum::Text(DEFAULT_NODE.into()),
      OwnedDatum::Int4(DEFAULT_PORT),
      OwnedDatum::Text(job.db_name.into()),
      OwnedDatum::Text(job.username.into()),
      OwnedDatum::Bool(job.active),
      OwnedDatum::Text(job.name.into()),
    ]);
  }
  Ok(out)
}

/// Loads `cron.job_run_details` rows strictly scoped to `org_id`.
pub(super) async fn load_run_row_li<B: KvStore + Clone + 'static>(
  backend: B,
  org_id: u64,
  budget: TimeoutBudget,
) -> PgResult<Vec<Vec<OwnedDatum>>> {
  let mut txn = SqlTxn::begin(backend, SqlTxnCfg::new().with_budget(budget))
    .await
    .map_err(store_diag)?;
  let raw_li = txn
    .scan(&run_org_prefix(org_id), &run_org_end(org_id), 1024)
    .await
    .map_err(store_diag)?;
  txn.rollback().await.map_err(store_diag)?;
  let mut out = Vec::with_capacity(raw_li.len());
  for (_, val) in raw_li {
    let Ok(rec) = sonic_rs::from_slice::<StoredCronRun>(&val) else {
      continue;
    };
    out.push(vec![
      OwnedDatum::Int8(rec.job_id as i64),
      OwnedDatum::Int8(rec.run_id as i64),
      OwnedDatum::Int4(rec.job_pid),
      OwnedDatum::Text(rec.db_name.into()),
      OwnedDatum::Text(rec.username.into()),
      OwnedDatum::Text(rec.command.into()),
      OwnedDatum::Text(rec.status.into()),
      rec
        .return_message
        .map_or(OwnedDatum::Null, |m| OwnedDatum::Text(m.into())),
      OwnedDatum::Int8(rec.start_time),
      OwnedDatum::Int8(rec.end_time),
    ]);
  }
  Ok(out)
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
      "unschedule" => pinned(|| self.exec_cron_unschedule(&call.arg_li, budget)).await?,
      _ => return Ok(false),
    };
    self.set_single_text_column(&call.alias, &out);
    self.output.out_tag = String::from("SELECT 1");
    Ok(true)
  }

  fn current_db_name(&self) -> String {
    let dir = self.engine.catalog.dir.borrow();
    dir
      .database_li(self.identity.auth.org_id)
      .find(|(_, id)| *id == self.identity.auth.db_id)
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
    let org_id = self.identity.auth.org_id.get();
    let action = parse_action(db_name, command, org_id)
      .map_err(|e| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, e.to_string()))?;
    let is_worker = matches!(action, CronAction::WorkerFn { .. });
    let now_sec = now_us() / 1_000_000;
    let next_fire_sec = expr
      .next_fire_sec(now_sec, 0)
      .map_err(|e| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, e.to_string()))?;
    let username = self.identity.auth.role_name.to_string();

    let mut txn = SqlTxn::begin(
      self.engine.kv_backend(),
      SqlTxnCfg::new().with_budget(budget),
    )
    .await
    .map_err(store_diag)?;
    let mut job_id = None;
    if let Some(target_name) = name {
      let existing = txn
        .scan(&job_org_prefix(org_id), &job_org_end(org_id), 1024)
        .await
        .map_err(store_diag)?;
      for (_, val) in existing {
        if let Ok(job) = sonic_rs::from_slice::<StoredCronJob>(&val)
          && job.name == target_name
        {
          job_id = Some(job.job_id);
          break;
        }
      }
    }
    let job_id = match job_id {
      Some(id) => id,
      None => u64::from(
        self
          .engine
          .alloc_oid(self.identity.auth.org_id, self.identity.auth.db_id, budget)
          .await
          .map_err(store_diag)?,
      ),
    };
    let final_name = name.map_or_else(|| format!("job_{job_id}"), str::to_owned);
    let job = StoredCronJob {
      job_id,
      org_id,
      db_name: db_name.to_owned(),
      username,
      name: final_name,
      schedule: expr_str.to_owned(),
      command: command.to_owned(),
      is_worker,
      active: true,
      next_fire_sec,
    };
    let val = sonic_rs::to_vec(&job)
      .map_err(|e| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, e.to_string()))?;
    txn
      .put(&job_key(org_id, job_id), &val)
      .map_err(store_diag)?;
    txn.commit().await.map_err(store_diag)?;
    Ok(job_id)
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

  async fn exec_cron_unschedule(
    &self,
    args: &[CronArg],
    budget: TimeoutBudget,
  ) -> PgResult<String> {
    let org_id = self.identity.auth.org_id.get();
    let mut txn = SqlTxn::begin(
      self.engine.kv_backend(),
      SqlTxnCfg::new().with_budget(budget),
    )
    .await
    .map_err(store_diag)?;
    let removed = match args {
      [CronArg::Int(id)] => {
        let Ok(job_id) = u64::try_from(*id) else {
          txn.rollback().await.map_err(store_diag)?;
          return Ok(String::from("f"));
        };
        let key = job_key(org_id, job_id);
        if txn.get(&key).await.map_err(store_diag)?.is_some() {
          txn.delete(&key).map_err(store_diag)?;
          txn.commit().await.map_err(store_diag)?;
          true
        } else {
          txn.rollback().await.map_err(store_diag)?;
          false
        }
      }
      [CronArg::Str(name)] => {
        let raw_li = txn
          .scan(&job_org_prefix(org_id), &job_org_end(org_id), 1024)
          .await
          .map_err(store_diag)?;
        let mut hit = None;
        for (k, v) in raw_li {
          if let Ok(job) = sonic_rs::from_slice::<StoredCronJob>(&v)
            && job.name == *name
          {
            hit = Some(k);
            break;
          }
        }
        if let Some(key) = hit {
          txn.delete(&key).map_err(store_diag)?;
          txn.commit().await.map_err(store_diag)?;
          true
        } else {
          txn.rollback().await.map_err(store_diag)?;
          false
        }
      }
      _ => {
        txn.rollback().await.map_err(store_diag)?;
        return Err(pg_error(
          SQLSTATE_INVALID_PARAMETER_VALUE,
          "cron.unschedule() expects (jobid) or (jobname)",
        ));
      }
    };
    Ok(String::from(if removed { "t" } else { "f" }))
  }
}
