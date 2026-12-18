//! System function dispatch for `SELECT anydb.usage_gap_recover(...)`.

use std::rc::Rc;

use anydb_admin_core::UsageAdminSpi;
use anydb_base::{EngineKind, OwnedDatum, SqlType, TimeoutBudget};
use anydb_kv::KvClient;
use anydb_pg_err::SQLSTATE_INVALID_PARAMETER_VALUE;
use anydb_pg_parser::{Expr, ExprAstId, Node, Parsed, SetExpr, Stmt, StmtId};
use anydb_pg_proto::{FormatCode, PgResult, TransactionStatus, pg_error};
use anydb_usage::{GapEvidence, UsageRow, UsageTarget};
use hio_sync::AbortToken;
use serde::Deserialize;

use super::{admin_err_diag, admin_identity_of, ast::eval_scalar};
use crate::sql::EmbedSqlSession;

/// Request bundle for checking and executing an `anydb.*` system call.
pub(crate) struct AdminFuncReq<'a> {
  pub(crate) parsed: &'a Parsed<'a>,
  pub(crate) stmt_id: StmtId,
  pub(crate) param_li: &'a [OwnedDatum],
  pub(crate) budget: TimeoutBudget,
  pub(crate) abort: &'a AbortToken,
  pub(crate) result_fmt_li: &'a [FormatCode],
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawUsageRowJson {
  #[serde(default)]
  control: bool,
  key: Vec<u8>,
  value: Vec<u8>,
}

impl<B: KvClient + Clone + 'static> EmbedSqlSession<B> {
  /// Executes `SELECT anydb.usage_gap_recover(...)`. Returns `Ok(false)` when not matched.
  pub(in crate::sql) async fn try_exec_admin_func(
    &mut self,
    req: AdminFuncReq<'_>,
  ) -> PgResult<bool> {
    let AdminFuncReq {
      parsed,
      stmt_id,
      param_li,
      budget,
      abort,
      result_fmt_li,
    } = req;
    let Stmt::Select(sel) = parsed.stmt(stmt_id) else {
      return Ok(false);
    };
    let Node::SetExpr(SetExpr::Select(core)) = parsed.arena.node(sel.body) else {
      return Ok(false);
    };
    if !core.from_li.is_empty() || core.where_clause.is_some() || core.target_li.len() != 1 {
      return Ok(false);
    }
    let Some(&target_id) = parsed.arena.list_slice(core.target_li).first() else {
      return Ok(false);
    };
    let Node::Target(target) = parsed.arena.node(target_id) else {
      return Ok(false);
    };
    let Expr::Func { name, arg_li, .. } = parsed.expr(target.expr) else {
      return Ok(false);
    };
    let name_slice = parsed.arena.list_slice(*name);
    if name_slice.len() != 2 {
      return Ok(false);
    }
    let (Node::Ident(schema), Node::Ident(func_name)) = (
      parsed.arena.node(name_slice[0]),
      parsed.arena.node(name_slice[1]),
    ) else {
      return Ok(false);
    };
    if !schema.as_str().eq_ignore_ascii_case("anydb")
      || !func_name.as_str().eq_ignore_ascii_case("usage_gap_recover")
    {
      return Ok(false);
    }

    let identity = admin_identity_of(&self.identity.auth);
    identity.require_platform().map_err(admin_err_diag)?;
    if self.txn.read_only && self.txn.state == TransactionStatus::InTransaction {
      return Err(pg_error(
        "25006",
        "cannot execute recovery in a read-only transaction",
      ));
    }

    let arg_slice = parsed.arena.list_slice(*arg_li);
    if !(5..=6).contains(&arg_slice.len()) {
      return Err(pg_error(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        "anydb.usage_gap_recover expects 5 or 6 arguments: (engine, node_id, boot_epoch, seq, end_hour [, rows_json])",
      ));
    }
    let engine_name = eval_scalar(parsed, ExprAstId(arg_slice[0].0), param_li)?;
    let engine_kind = EngineKind::from_name(engine_name.as_str()?)
      .ok_or_else(|| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, "unknown engine name"))?;
    let node_id = eval_scalar(parsed, ExprAstId(arg_slice[1].0), param_li)?.as_u64()?;
    let boot_epoch = eval_scalar(parsed, ExprAstId(arg_slice[2].0), param_li)?.as_u64()?;
    let seq = eval_scalar(parsed, ExprAstId(arg_slice[3].0), param_li)?.as_u64()?;
    let end_hour = eval_scalar(parsed, ExprAstId(arg_slice[4].0), param_li)?.as_u64()?;
    let row_li = if let Some(&raw_node) = arg_slice.get(5) {
      let json_str = eval_scalar(parsed, ExprAstId(raw_node.0), param_li)?;
      let parsed_rows: Vec<RawUsageRowJson> =
        sonic_rs::from_str(json_str.as_str()?).map_err(|err| admin_err_diag(err.into()))?;
      parsed_rows
        .into_iter()
        .map(|item| {
          let target = if item.control {
            UsageTarget::Sys
          } else {
            UsageTarget::Engine(engine_kind)
          };
          UsageRow::from_parts(target, &item.key, &item.value)
        })
        .collect()
    } else {
      Vec::new()
    };

    let evidence = GapEvidence {
      engine: engine_kind,
      node_id,
      boot_epoch,
      seq,
      end_hour,
      row_li,
    };
    let plane = self.engine.admin_plane();
    let report = plane
      .recover_usage_gap(&identity, engine_kind, evidence, budget, abort)
      .await
      .map_err(admin_err_diag)?;

    let col_name = target.alias.as_ref().map_or_else(
      || String::from("usage_gap_recover"),
      |a| a.name.as_str().to_owned(),
    );
    let summary = format!(
      "{}:{}:{}:{}",
      report.engine.as_str(),
      report.node_id,
      report.recovered_commit_chunk_cnt,
      report.already_confirmed
    );
    let _ = col_name;
    let mut rows = vec![vec![
      OwnedDatum::Text(report.engine.as_str().into()),
      OwnedDatum::Int8(report.node_id as i64),
      OwnedDatum::Int4(report.recovered_commit_chunk_cnt as i32),
      OwnedDatum::Int4(report.total_chunk_cnt as i32),
      OwnedDatum::Bool(report.already_confirmed),
    ]];
    let _ = summary;
    self.encode_flat_row_li(
      &mut rows,
      Rc::new(vec![
        String::from("engine"),
        String::from("node_id"),
        String::from("recovered_commit_chunk_cnt"),
        String::from("total_chunk_cnt"),
        String::from("already_confirmed"),
      ]),
      Rc::new(vec![
        SqlType::Text,
        SqlType::Int8,
        SqlType::Int4,
        SqlType::Int4,
        SqlType::Bool,
      ]),
      Rc::new(vec![-1; 5]),
      result_fmt_li,
    )?;
    self.output.out_tag = String::from("SELECT 1");
    Ok(true)
  }
}
