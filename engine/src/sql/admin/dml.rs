//! Direct DML execution (`INSERT` / `UPDATE` / `DELETE` + `RETURNING`) on `anydb.*`.

use std::rc::Rc;

use anydb_admin_core::{
  AdminIdentity, FrozenAdminSpi, GroupAdminSpi, MutationCommit, OrgAdminSpi, TiKvAdminPlane,
  UserAdminSpi,
  spi::{DbCreateReq, UserBindReq, UserRotateReq},
};
use anydb_base::{
  DatabaseId, EngineKind, OrgId, OwnedDatum, RoleId, SqlType, TimeoutBudget, Tso, UserId,
};
use anydb_catalog::CatalogInvalidation;
use anydb_kv::KvClient;
use anydb_org::{DbRequest, OrgInvalidation};
use anydb_pg_err::{
  SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_INTERNAL_ERROR, SQLSTATE_INVALID_PARAMETER_VALUE,
  SQLSTATE_UNDEFINED_COLUMN,
};
use anydb_pg_parser::{
  DeleteStmt, InsertStmt, NodeList, Parsed, Stmt, StmtId, UpdateStmt, WithClause,
};
use anydb_pg_proto::{FormatCode, PgResult, pg_error};
use anydb_pg_sysview::{ANYDB_SCHEMA, RelationSpec, relation_in};

use super::{
  AdminStmtDesc, admin_err_diag, admin_identity_of,
  ast::{
    ExprPair, InsertShape, ParamTyCollector, ScalarVal, delete_where_shape,
    eval_expr_pair_li, eval_insert_row, find_col, insert_shape, project_returning, require_col,
    resolve_admin_relation, returning_col_li, update_shape,
  },
  dml_billing::{
    exec_bill_update, exec_bill_write, exec_payment_update, exec_payment_write, exec_usage_update,
    exec_usage_write,
  },
};
use crate::sql::{EmbedSqlSession, util};

mod write;

/// Maximum accepted cleartext password length for provisioned database logins.
const DB_PASSWORD_MAX_LEN: usize = 1024;

/// Execution inputs for intercepting an `anydb.*` DML statement.
pub(crate) struct AdminDmlReq<'a> {
  pub(crate) parsed: &'a Parsed<'a>,
  pub(crate) stmt_id: StmtId,
  pub(crate) param_li: &'a [OwnedDatum],
  pub(crate) budget: TimeoutBudget,
  pub(crate) result_fmt_li: &'a [FormatCode],
}

struct AdminUpdateReq<'a, B: KvClient + Clone + 'static> {
  plane: &'a TiKvAdminPlane<B>,
  identity: &'a AdminIdentity,
  table: &'a str,
  set_pair_li: &'a [(String, ScalarVal)],
  where_pair_li: &'a [(String, ScalarVal)],
  org_user_change: Option<OrgUserChange>,
  budget: TimeoutBudget,
}

/// Single validated mutation of one `anydb.org_user` row.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum OrgUserChange {
  Enabled,
  RoleId,
  Credential,
}

struct UpdatePlan {
  set_li: Vec<ExprPair>,
  where_li: Vec<ExprPair>,
  org_user_change: Option<OrgUserChange>,
}

enum AdminWriteOp<'a> {
  Insert(&'a InsertStmt<'a>),
  Update(&'a UpdateStmt<'a>),
  Delete(&'a DeleteStmt<'a>),
}

impl AdminWriteOp<'_> {
  fn relation(&self) -> NodeList {
    match self {
      Self::Insert(s) => s.relation,
      Self::Update(s) => s.relation,
      Self::Delete(s) => s.relation,
    }
  }

  fn returning_li(&self) -> NodeList {
    match self {
      Self::Insert(s) => s.returning_li,
      Self::Update(s) => s.returning_li,
      Self::Delete(s) => s.returning_li,
    }
  }

  const fn cmd_verb(&self) -> &'static str {
    match self {
      Self::Insert(_) => "INSERT",
      Self::Update(_) => "UPDATE",
      Self::Delete(_) => "DELETE",
    }
  }
}

/// Returns the explicit `WITH` clause carried by `stmt`, if any.
fn stmt_with<'a, 'b>(stmt: &'b Stmt<'a>) -> Option<&'b WithClause> {
  match stmt {
    Stmt::Select(s) => s.with.as_ref(),
    Stmt::Insert(s) => s.with.as_ref(),
    Stmt::Update(s) => s.with.as_ref(),
    Stmt::Delete(s) => s.with.as_ref(),
    Stmt::Merge(s) => s.with.as_ref(),
    _ => None,
  }
}

/// Virtual control columns that do not appear in the read-only relation spec.
fn virtual_col_type(table: &str, col: &str) -> Option<SqlType> {
  match (table, col) {
    ("db", "ticket" | "source" | "binding") => Some(SqlType::Int8),
    ("db", "password") => Some(SqlType::Text),
    ("org_user", "role_id" | "dedicated_db") => Some(SqlType::Int8),
    ("org_user", "engine" | "password" | "verifier") => Some(SqlType::Text),
    ("account_frozen", "org_id") => Some(SqlType::Int8),
    _ => None,
  }
}

fn col_type(spec: &RelationSpec, table: &str, col: &str) -> Option<SqlType> {
  spec
    .column(col)
    .map(|column| column.sql_type)
    .or_else(|| virtual_col_type(table, col))
}

fn insert_allowed(table: &str) -> &'static [&'static str] {
  match table {
    "org" => &["source", "binding"],
    "db" => &[
      "org_id",
      "namespace",
      "engine",
      "name",
      "ticket",
      "password",
      "source",
      "binding",
    ],
    "org_user" => &["org_id", "name", "dedicated_db"],
    "db_grant" => &["org_id", "db_id", "user_id"],
    "cpu_group" => &["group_id", "cpu_ms"],
    "org_cpu_group" => &["org_id", "group_id"],
    "user_cpu_group" => &["org_id", "user_id", "group_id"],
    "account_frozen" => &["login", "frozen", "org_id"],
    "usage" => &["org_id", "month", "user_id", "field", "value"],
    "bill" | "payment" => &["org_id", "month", "field", "value"],
    _ => &[],
  }
}

fn update_allowed(table: &str) -> &'static [&'static str] {
  match table {
    "org" => &["status"],
    "org_user" => &["enabled", "role_id", "password", "verifier", "engine"],
    "cpu_group" => &["cpu_ms"],
    "usage" | "bill" | "payment" => &["value"],
    _ => &[],
  }
}

fn where_allowed(table: &str) -> &'static [&'static str] {
  match table {
    "org" => &["org_id", "source", "binding"],
    "org_user" => &["user_id", "org_id"],
    "cpu_group" => &["group_id"],
    "org_cpu_group" => &["org_id", "group_id"],
    "user_cpu_group" => &["org_id", "user_id", "group_id"],
    "db_grant" => &["org_id", "db_id", "user_id"],
    "account_frozen" => &["login", "org_id"],
    "usage" => &["org_id", "month", "user_id", "field"],
    "bill" | "payment" => &["org_id", "month", "field"],
    _ => &[],
  }
}

fn validate_col_list(
  spec: &RelationSpec,
  table: &str,
  col_li: &[String],
  allowed: &[&str],
  clause: &str,
) -> PgResult<()> {
  if let Some(pos) = col_li
    .iter()
    .enumerate()
    .find_map(|(idx, col)| col_li[..idx].contains(col).then_some(idx))
  {
    return Err(pg_error(
      SQLSTATE_FEATURE_NOT_SUPPORTED,
      format!("duplicate {clause} column `{}`", col_li[pos]),
    ));
  }
  for col in col_li {
    if allowed.contains(&col.as_str()) {
      continue;
    }
    if col_type(spec, table, col).is_some() {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        format!("column `{col}` is not supported in {clause} on anydb.{table}"),
      ));
    }
    return Err(pg_error(
      SQLSTATE_UNDEFINED_COLUMN,
      format!("column \"{col}\" of relation \"{table}\" does not exist"),
    ));
  }
  Ok(())
}

fn validate_where_shape(spec: &RelationSpec, table: &str, where_li: &[ExprPair]) -> PgResult<()> {
  let col_li: Vec<String> = where_li.iter().map(|(col, _)| col.clone()).collect();
  validate_col_list(spec, table, &col_li, where_allowed(table), "WHERE")?;
  let has = |name: &str| where_li.iter().any(|(col, _)| col == name);
  match table {
    "org" => {
      let has_source = has("source");
      let has_binding = has("binding");
      if has_source || has_binding {
        if !(has_source && has_binding) {
          return Err(pg_error(
            SQLSTATE_FEATURE_NOT_SUPPORTED,
            "WHERE anydb.org requires both source and binding",
          ));
        }
        if has("org_id") {
          return Err(pg_error(
            SQLSTATE_FEATURE_NOT_SUPPORTED,
            "WHERE anydb.org must use org_id or source and binding, not both",
          ));
        }
      } else if !has("org_id") {
        return Err(pg_error(
          SQLSTATE_FEATURE_NOT_SUPPORTED,
          "WHERE anydb.org requires org_id or source and binding",
        ));
      }
    }
    "org_user" if !has("user_id") => {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "WHERE anydb.org_user requires user_id",
      ));
    }
    "cpu_group" if !has("group_id") => {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "WHERE anydb.cpu_group requires group_id",
      ));
    }
    "org_cpu_group" if !(has("org_id") && has("group_id")) => {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "WHERE anydb.org_cpu_group requires org_id and group_id",
      ));
    }
    "user_cpu_group" if !(has("user_id") && has("group_id")) => {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "WHERE anydb.user_cpu_group requires user_id and group_id",
      ));
    }
    "db_grant" if !(has("db_id") && has("user_id")) => {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "WHERE anydb.db_grant requires db_id and user_id",
      ));
    }
    "account_frozen" if !has("login") => {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "WHERE anydb.account_frozen requires login",
      ));
    }
    "usage" | "bill" | "payment" if !(has("org_id") && has("month") && has("field")) => {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        format!("WHERE anydb.{table} requires org_id, month and field"),
      ));
    }
    _ => {}
  }
  Ok(())
}

fn analyze_insert(
  parsed: &Parsed<'_>,
  ins: &InsertStmt<'_>,
  table: &str,
  spec: &RelationSpec,
) -> PgResult<InsertShape> {
  if ins.on_conflict.is_some() {
    return Err(pg_error(
      SQLSTATE_FEATURE_NOT_SUPPORTED,
      "ON CONFLICT is not supported on anydb.*",
    ));
  }
  let default_col_li: Vec<&str> = spec.col_li.iter().map(|col| col.name).collect();
  let (col_li, row_li) = insert_shape(parsed, ins, &default_col_li)?;
  validate_col_list(spec, table, &col_li, insert_allowed(table), "INSERT")?;
  if row_li.len() > 1 {
    return Err(pg_error(
      SQLSTATE_FEATURE_NOT_SUPPORTED,
      format!("multi-row INSERT on anydb.{table} is not supported; issue one row per statement"),
    ));
  }
  Ok((col_li, row_li))
}

fn analyze_update(
  parsed: &Parsed<'_>,
  upd: &UpdateStmt<'_>,
  table: &str,
  spec: &RelationSpec,
) -> PgResult<UpdatePlan> {
  let (set_li, where_li) = update_shape(parsed, upd)?;
  let set_col_li: Vec<String> = set_li.iter().map(|(col, _)| col.clone()).collect();
  validate_col_list(spec, table, &set_col_li, update_allowed(table), "SET")?;
  validate_where_shape(spec, table, &where_li)?;
  let has_set = |name: &str| set_li.iter().any(|(col, _)| col == name);
  let mut org_user_change = None;
  match table {
    "org" if !has_set("status") => {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "UPDATE anydb.org requires SET status",
      ));
    }
    "org_user" => {
      let mut mutation_cnt = 0_u32;
      let mut password_seen = false;
      for (col, _) in &set_li {
        match col.as_str() {
          "enabled" => {
            mutation_cnt += 1;
            org_user_change = Some(OrgUserChange::Enabled);
          }
          "role_id" => {
            mutation_cnt += 1;
            org_user_change = Some(OrgUserChange::RoleId);
          }
          "password" | "verifier" => {
            if password_seen {
              return Err(pg_error(
                SQLSTATE_FEATURE_NOT_SUPPORTED,
                "duplicate credential assignment in UPDATE anydb.org_user",
              ));
            }
            password_seen = true;
            mutation_cnt += 1;
            org_user_change = Some(OrgUserChange::Credential);
          }
          "engine" => {}
          _ => {
            return Err(pg_error(
              SQLSTATE_FEATURE_NOT_SUPPORTED,
              format!("column `{col}` is not supported in SET on anydb.org_user"),
            ));
          }
        }
      }
      if mutation_cnt == 0 {
        return Err(pg_error(
          SQLSTATE_FEATURE_NOT_SUPPORTED,
          "UPDATE anydb.org_user requires SET enabled, role_id, password or verifier",
        ));
      }
      if mutation_cnt > 1 {
        return Err(pg_error(
          SQLSTATE_FEATURE_NOT_SUPPORTED,
          "multiple mutations in one UPDATE anydb.org_user are not atomic; issue one per statement",
        ));
      }
    }
    "cpu_group" if !has_set("cpu_ms") => {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "UPDATE anydb.cpu_group requires SET cpu_ms",
      ));
    }
    "user_cpu_group" => {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "UPDATE anydb.user_cpu_group is not supported; use DELETE + INSERT",
      ));
    }
    "usage" | "bill" | "payment" if !has_set("value") => {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        format!("UPDATE anydb.{table} requires SET value"),
      ));
    }
    "org" | "cpu_group" | "usage" | "bill" | "payment" => {}
    _ => {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        format!("UPDATE on anydb.{table} is not supported"),
      ));
    }
  }
  Ok(UpdatePlan {
    set_li,
    where_li,
    org_user_change,
  })
}

fn analyze_delete(
  parsed: &Parsed<'_>,
  del: &DeleteStmt<'_>,
  table: &str,
  spec: &RelationSpec,
) -> PgResult<Vec<ExprPair>> {
  let where_li = delete_where_shape(parsed, del)?;
  if !matches!(
    table,
    "db_grant" | "cpu_group" | "org_cpu_group" | "user_cpu_group" | "account_frozen"
  ) {
    return Err(pg_error(
      SQLSTATE_FEATURE_NOT_SUPPORTED,
      format!("DELETE on anydb.{table} is not supported"),
    ));
  }
  validate_where_shape(spec, table, &where_li)?;
  Ok(where_li)
}

impl<B: KvClient + Clone + 'static> EmbedSqlSession<B> {
  /// Resolves one DML relation against this session's `search_path`.
  fn resolve_admin_dml_relation(
    &self,
    arena: &anydb_pg_parser::AstArena<'_>,
    relation: NodeList,
  ) -> Option<String> {
    let search_li = util::effective_search_path(Some(&self.guc.map));
    let auth = &self.identity.auth;
    let org_id = auth.org_id;
    let db_id = auth.db_id;
    let role_name = auth.role_name.as_str();
    resolve_admin_relation(arena, relation, &search_li, |schema, name| {
      let candidate = if schema == "$user" { role_name } else { schema };
      let dir = self.engine.catalog.dir.borrow();
      dir.schema(org_id, db_id, candidate).is_some_and(|schema| {
        dir
          .table_in(org_id, db_id, schema.schema_id, name)
          .is_some()
      })
    })
  }

  /// Rejects writes to `anydb.*` hidden inside a CTE.
  pub(in crate::sql) fn reject_admin_cte_write(
    &self,
    parsed: &Parsed<'_>,
    stmt_id: StmtId,
  ) -> PgResult<()> {
    let Some(with) = stmt_with(parsed.stmt(stmt_id)) else {
      return Ok(());
    };
    for &node_id in parsed.arena.list_slice(with.cte_li) {
      let anydb_pg_parser::Node::Cte(cte) = parsed.arena.node(node_id) else {
        continue;
      };
      if self.stmt_writes_admin(parsed, cte.query) {
        return Err(pg_error(
          SQLSTATE_FEATURE_NOT_SUPPORTED,
          "anydb.* writes inside a CTE are not supported",
        ));
      }
    }
    Ok(())
  }

  fn stmt_writes_admin(&self, parsed: &Parsed<'_>, stmt_id: StmtId) -> bool {
    if let Some(with) = stmt_with(parsed.stmt(stmt_id)) {
      for &node_id in parsed.arena.list_slice(with.cte_li) {
        if let anydb_pg_parser::Node::Cte(cte) = parsed.arena.node(node_id)
          && self.stmt_writes_admin(parsed, cte.query)
        {
          return true;
        }
      }
    }
    match parsed.stmt(stmt_id) {
      Stmt::Insert(s) => self
        .resolve_admin_dml_relation(&parsed.arena, s.relation)
        .is_some(),
      Stmt::Update(s) => self
        .resolve_admin_dml_relation(&parsed.arena, s.relation)
        .is_some(),
      Stmt::Delete(s) => self
        .resolve_admin_dml_relation(&parsed.arena, s.relation)
        .is_some(),
      _ => false,
    }
  }

  /// Builds the extended-protocol description of one `anydb.*` DML statement.
  pub(in crate::sql) fn describe_admin_dml(
    &self,
    parsed: &Parsed<'_>,
    stmt_id: StmtId,
  ) -> PgResult<Option<AdminStmtDesc>> {
    match parsed.stmt(stmt_id) {
      Stmt::Insert(ins) => {
        let Some(table) = self.resolve_admin_dml_relation(&parsed.arena, ins.relation) else {
          return Ok(None);
        };
        let Some(spec) = relation_in(ANYDB_SCHEMA, &table) else {
          return Ok(None);
        };
        let (col_li, row_li) = analyze_insert(parsed, ins, &table, spec)?;
        let mut params = ParamTyCollector::new();
        for row in &row_li {
          for (col, expr_id) in col_li.iter().zip(row) {
            let ty = col_type(spec, &table, col).ok_or_else(|| {
              pg_error(
                SQLSTATE_INTERNAL_ERROR,
                format!("missing column type for anydb.{table}.{col}"),
              )
            })?;
            params.assign(parsed, *expr_id, ty)?;
          }
        }
        let (_, col_name_li, col_ty_li) = returning_col_li(parsed, spec, ins.returning_li)?;
        Ok(Some(AdminStmtDesc {
          param_oid_li: params.finish(),
          col_name_li,
          col_ty_li,
        }))
      }
      Stmt::Update(upd) => {
        let Some(table) = self.resolve_admin_dml_relation(&parsed.arena, upd.relation) else {
          return Ok(None);
        };
        let Some(spec) = relation_in(ANYDB_SCHEMA, &table) else {
          return Ok(None);
        };
        let UpdatePlan {
          set_li, where_li, ..
        } = analyze_update(parsed, upd, &table, spec)?;
        let mut params = ParamTyCollector::new();
        for (col, expr_id) in set_li.iter().chain(where_li.iter()) {
          let ty = col_type(spec, &table, col).ok_or_else(|| {
            pg_error(
              SQLSTATE_INTERNAL_ERROR,
              format!("missing column type for anydb.{table}.{col}"),
            )
          })?;
          params.assign(parsed, *expr_id, ty)?;
        }
        let (_, col_name_li, col_ty_li) = returning_col_li(parsed, spec, upd.returning_li)?;
        Ok(Some(AdminStmtDesc {
          param_oid_li: params.finish(),
          col_name_li,
          col_ty_li,
        }))
      }
      Stmt::Delete(del) => {
        let Some(table) = self.resolve_admin_dml_relation(&parsed.arena, del.relation) else {
          return Ok(None);
        };
        let Some(spec) = relation_in(ANYDB_SCHEMA, &table) else {
          return Ok(None);
        };
        let where_li = analyze_delete(parsed, del, &table, spec)?;
        let mut params = ParamTyCollector::new();
        for (col, expr_id) in &where_li {
          let ty = col_type(spec, &table, col).ok_or_else(|| {
            pg_error(
              SQLSTATE_INTERNAL_ERROR,
              format!("missing column type for anydb.{table}.{col}"),
            )
          })?;
          params.assign(parsed, *expr_id, ty)?;
        }
        let (_, col_name_li, col_ty_li) = returning_col_li(parsed, spec, del.returning_li)?;
        Ok(Some(AdminStmtDesc {
          param_oid_li: params.finish(),
          col_name_li,
          col_ty_li,
        }))
      }
      _ => Ok(None),
    }
  }

  fn notify_admin_org(&self, org_id: OrgId, commit_ts: Tso) {
    self.engine.invalidate_sys_org_cache(org_id);
    self.engine.invalidate_org_cache(org_id);
    self
      .engine
      .invalidate_org_plane_li(OrgInvalidation::org(org_id, commit_ts));
    self.engine.forward_invalidation(CatalogInvalidation::Org {
      org_id: org_id.get(),
    });
  }

  fn notify_admin_commit(&self, commit: MutationCommit) {
    self.notify_admin_org(commit.org_id, commit.commit_ts.unwrap_or(Tso::ZERO));
  }

  /// Intercepts DML statements whose target schema is `anydb`. Returns `Ok(false)` for other tables.
  pub(in crate::sql) async fn try_exec_admin_dml(
    &mut self,
    req: AdminDmlReq<'_>,
  ) -> PgResult<bool> {
    let AdminDmlReq {
      parsed,
      stmt_id,
      param_li,
      budget,
      result_fmt_li,
    } = req;
    let op = match parsed.stmt(stmt_id) {
      Stmt::Insert(s) => AdminWriteOp::Insert(s),
      Stmt::Update(s) => AdminWriteOp::Update(s),
      Stmt::Delete(s) => AdminWriteOp::Delete(s),
      _ => return Ok(false),
    };
    let Some(table_name) = self.resolve_admin_dml_relation(&parsed.arena, op.relation()) else {
      return Ok(false);
    };
    let Some(spec) = relation_in(ANYDB_SCHEMA, &table_name) else {
      return Ok(false);
    };
    let verb = op.cmd_verb();
    if self.admin_read_only() {
      return Err(pg_error(
        "25006",
        "cannot execute a write statement in a read-only transaction",
      ));
    }
    if self.txn.explicit {
      return Err(pg_error(
        "25001",
        format!("{verb} cannot run inside a transaction block"),
      ));
    }
    let identity = admin_identity_of(&self.identity.auth);
    let plane = self.engine.admin_plane();
    let returning_li = op.returning_li();

    let mut out_row_li = Vec::new();
    match op {
      AdminWriteOp::Insert(ins) => {
        let (col_li, row_li) = analyze_insert(parsed, ins, &table_name, spec)?;
        let Some(expr_row) = row_li.first() else {
          return Err(pg_error(
            SQLSTATE_INVALID_PARAMETER_VALUE,
            "anydb INSERT requires at least one VALUES row",
          ));
        };
        let val_row = eval_insert_row(parsed, expr_row, param_li)?;
        let pair_li: Vec<(String, ScalarVal)> = col_li.into_iter().zip(val_row).collect();
        if let Some(row) = self
          .exec_admin_insert(&plane, &identity, &table_name, &pair_li, budget)
          .await?
        {
          out_row_li.push(row);
        }
      }
      AdminWriteOp::Update(upd) => {
        let UpdatePlan {
          set_li: set_shape,
          where_li: where_shape_li,
          org_user_change,
        } = analyze_update(parsed, upd, &table_name, spec)?;
        let set_pair_li = eval_expr_pair_li(parsed, &set_shape, param_li)?;
        let where_pair_li = eval_expr_pair_li(parsed, &where_shape_li, param_li)?;
        if let Some(row) = self
          .exec_admin_update(AdminUpdateReq {
            plane: &plane,
            identity: &identity,
            table: &table_name,
            set_pair_li: &set_pair_li,
            where_pair_li: &where_pair_li,
            org_user_change,
            budget,
          })
          .await?
        {
          out_row_li.push(row);
        }
      }
      AdminWriteOp::Delete(del) => {
        let where_shape_li = analyze_delete(parsed, del, &table_name, spec)?;
        let where_pair_li = eval_expr_pair_li(parsed, &where_shape_li, param_li)?;
        if let Some(row) = self
          .exec_admin_delete(&plane, &identity, &table_name, &where_pair_li, budget)
          .await?
        {
          out_row_li.push(row);
        }
      }
    }

    let affected = out_row_li.len();
    if !returning_li.is_empty() {
      let (name_li, ty_li, mut projected) =
        project_returning(parsed, spec, returning_li, out_row_li)?;
      let tymod_li = vec![-1; ty_li.len()];
      self.encode_flat_row_li(
        &mut projected,
        Rc::new(name_li),
        Rc::new(ty_li),
        Rc::new(tymod_li),
        result_fmt_li,
      )?;
    }
    self.output.out_tag = match verb {
      "INSERT" => format!("INSERT 0 {affected}"),
      _ => format!("{verb} {affected}"),
    };
    Ok(true)
  }
}
