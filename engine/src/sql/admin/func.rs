//! System function dispatch for `SELECT anydb.usage_gap_recover(...)`.

use std::rc::Rc;

use anydb_admin_core::UsageAdminSpi;
use anydb_base::{EngineKind, OwnedDatum, SqlType, TimeoutBudget};
use anydb_kv::KvClient;
use anydb_pg_err::SQLSTATE_INVALID_PARAMETER_VALUE;
use anydb_pg_parser::{Expr, ExprAstId, Node, NodeList, Parsed, SetExpr, Stmt, StmtId};
use anydb_pg_proto::{FormatCode, PgResult, pg_error};
use anydb_usage::{GapEvidence, UsageRow, UsageTarget};
use hio_sync::AbortToken;
use serde::Deserialize;

use super::{AdminStmtDesc, admin_err_diag, admin_identity_of, ast::{ParamTyCollector, eval_scalar}};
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

/// Result column names of `anydb.usage_gap_recover`.
const USAGE_GAP_COL_LI: [&str; 5] = [
  "engine",
  "node_id",
  "recovered_commit_chunk_cnt",
  "total_chunk_cnt",
  "already_confirmed",
];
/// Result column types of `anydb.usage_gap_recover`.
const USAGE_GAP_TY_LI: [SqlType; 5] = [
  SqlType::Text,
  SqlType::Int8,
  SqlType::Int4,
  SqlType::Int4,
  SqlType::Bool,
];
/// Inferred parameter types of the five leading `usage_gap_recover` arguments.
const USAGE_GAP_ARG_TY_LI: [SqlType; 5] = [
  SqlType::Text,
  SqlType::Int8,
  SqlType::Int8,
  SqlType::Int8,
  SqlType::Int8,
];

/// Returns the argument list when `stmt_id` is `SELECT anydb.usage_gap_recover(...)`.
pub(super) fn usage_gap_recover_args(parsed: &Parsed<'_>, stmt_id: StmtId) -> Option<NodeList> {
  let Stmt::Select(sel) = parsed.stmt(stmt_id) else {
    return None;
  };
  let Node::SetExpr(SetExpr::Select(core)) = parsed.arena.node(sel.body) else {
    return None;
  };
  if !core.from_li.is_empty() || core.where_clause.is_some() || core.target_li.len() != 1 {
    return None;
  }
  let &target_id = parsed.arena.list_slice(core.target_li).first()?;
  let Node::Target(target) = parsed.arena.node(target_id) else {
    return None;
  };
  let Expr::Func { name, arg_li, .. } = parsed.expr(target.expr) else {
    return None;
  };
  let name_slice = parsed.arena.list_slice(*name);
  if name_slice.len() != 2 {
    return None;
  }
  let (Node::Ident(schema), Node::Ident(func_name)) = (
    parsed.arena.node(name_slice[0]),
    parsed.arena.node(name_slice[1]),
  ) else {
    return None;
  };
  if schema.as_str().eq_ignore_ascii_case("anydb")
    && func_name.as_str().eq_ignore_ascii_case("usage_gap_recover")
  {
    Some(*arg_li)
  } else {
    None
  }
}

/// Builds the extended-protocol description of `SELECT anydb.usage_gap_recover(...)`.
pub(super) fn describe_admin_func(
  parsed: &Parsed<'_>,
  stmt_id: StmtId,
) -> PgResult<Option<AdminStmtDesc>> {
  let Some(arg_li) = usage_gap_recover_args(parsed, stmt_id) else {
    return Ok(None);
  };
  let arg_slice = parsed.arena.list_slice(arg_li);
  if !(5..=6).contains(&arg_slice.len()) {
    return Err(pg_error(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "anydb.usage_gap_recover expects 5 or 6 arguments: (engine, node_id, boot_epoch, seq, end_hour [, rows_json])",
    ));
  }
  let mut params = ParamTyCollector::new();
  for (idx, &node_id) in arg_slice.iter().enumerate() {
    let ty = USAGE_GAP_ARG_TY_LI.get(idx).copied().unwrap_or(SqlType::Text);
    params.assign(parsed, ExprAstId(node_id.0), ty)?;
  }
  Ok(Some(AdminStmtDesc {
    param_oid_li: params.finish(),
    col_name_li: USAGE_GAP_COL_LI.iter().map(|name| (*name).to_owned()).collect(),
    col_ty_li: USAGE_GAP_TY_LI.to_vec(),
  }))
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
    let Some(arg_li) = usage_gap_recover_args(parsed, stmt_id) else {
      return Ok(false);
    };

    let identity = admin_identity_of(&self.identity.auth);
    identity.require_platform().map_err(admin_err_diag)?;
    if self.admin_read_only() {
      return Err(pg_error(
        "25006",
        "cannot execute recovery in a read-only transaction",
      ));
    }
    if self.txn.explicit {
      return Err(pg_error(
        "25001",
        "usage_gap_recover cannot run inside a transaction block",
      ));
    }

    let arg_slice = parsed.arena.list_slice(arg_li);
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
      let parsed_row_li: Vec<RawUsageRowJson> =
        sonic_rs::from_str(json_str.as_str()?).map_err(|err| admin_err_diag(err.into()))?;
      parsed_row_li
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

    let mut row_li = vec![vec![
      OwnedDatum::Text(report.engine.as_str().into()),
      OwnedDatum::Int8(report.node_id as i64),
      OwnedDatum::Int4(report.recovered_commit_chunk_cnt as i32),
      OwnedDatum::Int4(report.total_chunk_cnt as i32),
      OwnedDatum::Bool(report.already_confirmed),
    ]];
    self.encode_flat_row_li(
      &mut row_li,
      Rc::new(USAGE_GAP_COL_LI.iter().map(|name| (*name).to_owned()).collect()),
      Rc::new(USAGE_GAP_TY_LI.to_vec()),
      Rc::new(vec![-1; 5]),
      result_fmt_li,
    )?;
    self.output.out_tag = String::from("SELECT 1");
    Ok(true)
  }
}
