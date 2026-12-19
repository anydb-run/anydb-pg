//! Direct DML execution (`INSERT` / `UPDATE` / `DELETE` + `RETURNING`) on `anydb.*`.

use std::rc::Rc;

use anydb_admin_core::{
  AdminIdentity, FrozenAdminSpi, GroupAdminSpi, MutationCommit, OrgAdminSpi, TiKvAdminPlane,
  UserAdminSpi,
};
use anydb_base::{DatabaseId, EngineKind, OrgId, OwnedDatum, RoleId, TimeoutBudget, UserId};
use anydb_kv::KvClient;
use anydb_org::{DbRequest, OrgInvalidation};
use anydb_pg_err::{
  SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_INTERNAL_ERROR, SQLSTATE_INVALID_PARAMETER_VALUE,
};
use anydb_pg_parser::{DeleteStmt, InsertStmt, NodeList, Parsed, Stmt, StmtId, UpdateStmt};
use anydb_pg_proto::{FormatCode, PgResult, TransactionStatus, pg_error};
use anydb_pg_sysview::{ANYDB_SCHEMA, relation_in};

use super::{
  admin_err_diag, admin_identity_of,
  ast::{
    ScalarVal, extract_insert_rows, extract_update_sets, extract_where_eq, find_col,
    project_returning, require_col, resolve_admin_relation,
  },
  dml_billing::{exec_bill_write, exec_payment_write, exec_usage_write},
};
use crate::sql::EmbedSqlSession;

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

fn merge_pairs(a: &[(String, ScalarVal)], b: &[(String, ScalarVal)]) -> Vec<(String, ScalarVal)> {
  let mut out = a.to_vec();
  for (k, v) in b {
    if !out.iter().any(|(ok, _)| ok == k) {
      out.push((k.clone(), v.clone()));
    }
  }
  out
}

impl<B: KvClient + Clone + 'static> EmbedSqlSession<B> {
  fn notify_admin_commit(&self, commit: MutationCommit) {
    if let Some(ts) = commit.commit_ts {
      self
        .engine
        .invalidate_org_plane_li(OrgInvalidation::org(commit.org_id, ts));
    }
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
    let Some(table_name) = resolve_admin_relation(&parsed.arena, op.relation()) else {
      return Ok(false);
    };
    let Some(spec) = relation_in(ANYDB_SCHEMA, &table_name) else {
      return Ok(false);
    };
    if self.txn.read_only && self.txn.state == TransactionStatus::InTransaction {
      return Err(pg_error(
        "25006",
        "cannot execute a write statement in a read-only transaction",
      ));
    }
    let identity = admin_identity_of(&self.identity.auth);
    let plane = self.engine.admin_plane();
    let returning_li = op.returning_li();
    let verb = op.cmd_verb();

    let mut out_rows = Vec::new();
    match op {
      AdminWriteOp::Insert(ins) => {
        let default_cols: Vec<&str> = spec.col_li.iter().map(|c| c.name).collect();
        let (col_li, val_rows) = extract_insert_rows(parsed, ins, &default_cols, param_li)?;
        for row in val_rows {
          let pairs: Vec<(String, ScalarVal)> = col_li.iter().cloned().zip(row).collect();
          out_rows.push(
            self
              .exec_admin_insert(&plane, &identity, &table_name, &pairs, budget)
              .await?,
          );
        }
      }
      AdminWriteOp::Update(upd) => {
        let set_pairs = extract_update_sets(parsed, upd, param_li)?;
        let where_pairs = extract_where_eq(parsed, upd.where_clause, param_li)?;
        let merged = merge_pairs(&set_pairs, &where_pairs);
        out_rows.push(
          self
            .exec_admin_update(
              &plane,
              &identity,
              &table_name,
              &set_pairs,
              &where_pairs,
              &merged,
              budget,
            )
            .await?,
        );
      }
      AdminWriteOp::Delete(del) => {
        let where_pairs = extract_where_eq(parsed, del.where_clause, param_li)?;
        out_rows.push(
          self
            .exec_admin_delete(&plane, &identity, &table_name, &where_pairs, budget)
            .await?,
        );
      }
    }

    let affected = out_rows.len();
    if !returning_li.is_empty() {
      let (name_li, ty_li, mut projected) =
        project_returning(parsed, spec, returning_li, out_rows)?;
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

  async fn exec_admin_insert(
    &self,
    plane: &TiKvAdminPlane<B>,
    identity: &AdminIdentity,
    table: &str,
    pairs: &[(String, ScalarVal)],
    budget: TimeoutBudget,
  ) -> PgResult<Vec<OwnedDatum>> {
    match table {
      "org" => {
        let source = require_col(pairs, "source")?.as_u64()?;
        let binding = require_col(pairs, "binding")?.as_u64()?;
        let org_id = plane
          .org_ensure(identity, source, binding, budget)
          .await
          .map_err(admin_err_diag)?;
        let view = plane
          .org_view(identity, org_id, budget)
          .await
          .map_err(admin_err_diag)?
          .ok_or_else(|| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, "created org not found"))?;
        Ok(vec![
          OwnedDatum::Int8(view.org_id as i64),
          view
            .source
            .map_or(OwnedDatum::Null, |v| OwnedDatum::Int8(v as i64)),
          view
            .binding
            .map_or(OwnedDatum::Null, |v| OwnedDatum::Int8(v as i64)),
          OwnedDatum::Text(view.name.clone().into()),
          OwnedDatum::Text(view.status_str().into()),
        ])
      }
      "db" => {
        let opt_org = find_col(pairs, "org_id")
          .map(ScalarVal::as_opt_u64)
          .transpose()?
          .flatten()
          .map(OrgId::new);
        let target_org = identity.resolve_org(opt_org).map_err(admin_err_diag)?;
        let org_view = plane
          .org_view(identity, target_org, budget)
          .await
          .map_err(admin_err_diag)?;
        let source = find_col(pairs, "source")
          .map(ScalarVal::as_u64)
          .transpose()?
          .or_else(|| org_view.as_ref().and_then(|o| o.source))
          .ok_or_else(|| {
            pg_error(
              SQLSTATE_INVALID_PARAMETER_VALUE,
              "organization lacks source/binding; specify `source` and `binding`",
            )
          })?;
        let binding = find_col(pairs, "binding")
          .map(ScalarVal::as_u64)
          .transpose()?
          .or_else(|| org_view.as_ref().and_then(|o| o.binding))
          .ok_or_else(|| {
            pg_error(
              SQLSTATE_INVALID_PARAMETER_VALUE,
              "organization lacks source/binding; specify `source` and `binding`",
            )
          })?;
        let namespace = find_col(pairs, "namespace")
          .map(ScalarVal::as_u64)
          .transpose()?
          .unwrap_or(1);
        let ticket = match find_col(pairs, "ticket") {
          Some(v) => {
            let ticket = v.as_u64()?;
            if ticket == 0 {
              return Err(pg_error(
                SQLSTATE_INVALID_PARAMETER_VALUE,
                "database ticket must be positive",
              ));
            }
            ticket
          }
          None => self
            .engine
            .store
            .tso
            .tso()
            .await
            .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?,
        };
        let engine_kind = match find_col(pairs, "engine") {
          Some(v) => EngineKind::from_name(v.as_str()?)
            .ok_or_else(|| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, "unknown engine name"))?,
          None => EngineKind::Pg,
        };
        if engine_kind != EngineKind::Pg {
          return Err(pg_error(
            SQLSTATE_FEATURE_NOT_SUPPORTED,
            format!(
              "engine `{}` is not supported for database provisioning",
              engine_kind.as_str()
            ),
          ));
        }
        let name = require_col(pairs, "name")?.as_str()?;
        let password = require_col(pairs, "password")?.as_str()?;
        if password.is_empty() || password.len() > DB_PASSWORD_MAX_LEN {
          return Err(pg_error(
            SQLSTATE_INVALID_PARAMETER_VALUE,
            "database password must be 1..=1024 bytes",
          ));
        }
        let req = DbRequest {
          source,
          binding,
          namespace,
          ticket,
        };
        let receipt = plane
          .db_create(
            identity,
            req,
            &self.engine.admin_pg_engine(),
            name,
            password.as_bytes(),
            budget,
          )
          .await
          .map_err(admin_err_diag)?;
        let view = plane
          .db_view(identity, receipt.resource.db_id, budget)
          .await
          .map_err(admin_err_diag)?;
        match view {
          Some(v) => Ok(vec![
            OwnedDatum::Int8(v.db_id as i64),
            OwnedDatum::Int8(v.org_id as i64),
            OwnedDatum::Int8(v.namespace as i64),
            OwnedDatum::Text(v.engine.as_str().into()),
            OwnedDatum::Text(v.name.clone().into()),
            OwnedDatum::Text(v.status_str().into()),
            v.default_user
              .map_or(OwnedDatum::Null, |u| OwnedDatum::Int8(u as i64)),
          ]),
          None => Ok(vec![
            OwnedDatum::Int8(receipt.resource.db_id.get() as i64),
            OwnedDatum::Int8(target_org.get() as i64),
            OwnedDatum::Int8(namespace as i64),
            OwnedDatum::Text(engine_kind.as_str().into()),
            OwnedDatum::Text(name.into()),
            OwnedDatum::Text("unpublished".into()),
            OwnedDatum::Int8(receipt.resource.user_id.get() as i64),
          ]),
        }
      }
      "org_user" => {
        let opt_org = find_col(pairs, "org_id")
          .map(ScalarVal::as_opt_u64)
          .transpose()?
          .flatten()
          .map(OrgId::new);
        let dedicated_db = find_col(pairs, "dedicated_db")
          .map(ScalarVal::as_opt_u64)
          .transpose()?
          .flatten()
          .map(DatabaseId::new);
        let name = require_col(pairs, "name")?.as_str()?;
        let (uid, commit) = plane
          .user_create(identity, opt_org, name, dedicated_db, budget)
          .await
          .map_err(admin_err_diag)?;
        self.notify_admin_commit(commit);
        let view = plane
          .user_view(identity, uid, budget)
          .await
          .map_err(admin_err_diag)?;
        match view {
          Some(u) => Ok(vec![
            OwnedDatum::Int8(u.user_id as i64),
            OwnedDatum::Int8(u.org_id as i64),
            OwnedDatum::Text(u.name.into()),
            OwnedDatum::Bool(u.enabled),
            OwnedDatum::Bool(u.effective),
          ]),
          None => Ok(vec![
            OwnedDatum::Int8(uid.get() as i64),
            OwnedDatum::Int8(commit.org_id.get() as i64),
            OwnedDatum::Text(name.into()),
            OwnedDatum::Bool(false),
            OwnedDatum::Bool(false),
          ]),
        }
      }
      "db_grant" => {
        let opt_org = find_col(pairs, "org_id")
          .map(ScalarVal::as_opt_u64)
          .transpose()?
          .flatten()
          .map(OrgId::new);
        let db_id = DatabaseId::new(require_col(pairs, "db_id")?.as_u64()?);
        let user_id = UserId::new(require_col(pairs, "user_id")?.as_u64()?);
        let commit = plane
          .db_grant(identity, opt_org, db_id, user_id, budget)
          .await
          .map_err(admin_err_diag)?;
        self.notify_admin_commit(commit);
        Ok(vec![
          OwnedDatum::Int8(commit.org_id.get() as i64),
          OwnedDatum::Int8(db_id.get() as i64),
          OwnedDatum::Int8(user_id.get() as i64),
        ])
      }
      "cpu_group" => {
        let group_id = require_col(pairs, "group_id")?.as_u32()?;
        let cpu_ms = require_col(pairs, "cpu_ms")?.as_u32()?;
        let _ = plane
          .set_group(identity, group_id, cpu_ms, budget)
          .await
          .map_err(admin_err_diag)?;
        Ok(vec![
          OwnedDatum::Int4(group_id as i32),
          OwnedDatum::Int4(cpu_ms as i32),
        ])
      }
      "org_cpu_group" => {
        let org_id = OrgId::new(require_col(pairs, "org_id")?.as_u64()?);
        let group_id = require_col(pairs, "group_id")?.as_u32()?;
        let _ = plane
          .grant_org_group(identity, org_id, group_id, budget)
          .await
          .map_err(admin_err_diag)?;
        Ok(vec![
          OwnedDatum::Int8(org_id.get() as i64),
          OwnedDatum::Int4(group_id as i32),
        ])
      }
      "user_cpu_group" => {
        let opt_org = find_col(pairs, "org_id")
          .map(ScalarVal::as_opt_u64)
          .transpose()?
          .flatten()
          .map(OrgId::new);
        let target_org = identity.resolve_org(opt_org).map_err(admin_err_diag)?;
        let user_id = UserId::new(require_col(pairs, "user_id")?.as_u64()?);
        let group_id = require_col(pairs, "group_id")?.as_u32()?;
        let _ = plane
          .add_user_group(identity, opt_org, user_id, group_id, budget)
          .await
          .map_err(admin_err_diag)?;
        Ok(vec![
          OwnedDatum::Int8(target_org.get() as i64),
          OwnedDatum::Int8(user_id.get() as i64),
          OwnedDatum::Int4(group_id as i32),
        ])
      }
      "account_frozen" => {
        let login = require_col(pairs, "login")?.as_str()?;
        let frozen = match find_col(pairs, "frozen") {
          Some(v) => v.as_bool()?,
          None => true,
        };
        if frozen {
          let org_id = find_col(pairs, "org_id")
            .map(ScalarVal::as_u64)
            .transpose()?
            .unwrap_or_else(|| identity.org_id.get());
          let _ = plane
            .freeze_account(identity, login, OrgId::new(org_id), budget)
            .await
            .map_err(admin_err_diag)?;
        } else {
          let _ = plane
            .unfreeze_account(identity, login, budget)
            .await
            .map_err(admin_err_diag)?;
        }
        Ok(vec![
          OwnedDatum::Text(login.into()),
          OwnedDatum::Bool(frozen),
        ])
      }
      "usage" => exec_usage_write(plane, identity, pairs, budget).await,
      "bill" => exec_bill_write(plane, identity, pairs, budget).await,
      "payment" => exec_payment_write(plane, identity, pairs, budget).await,
      _ => Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        format!("INSERT on anydb.{table} is not supported"),
      )),
    }
  }

  #[allow(clippy::too_many_arguments)]
  async fn exec_admin_update(
    &self,
    plane: &TiKvAdminPlane<B>,
    identity: &AdminIdentity,
    table: &str,
    set_pairs: &[(String, ScalarVal)],
    where_pairs: &[(String, ScalarVal)],
    merged: &[(String, ScalarVal)],
    budget: TimeoutBudget,
  ) -> PgResult<Vec<OwnedDatum>> {
    match table {
      "org" => {
        let suspended = match find_col(set_pairs, "status") {
          Some(val) => match val.as_str()?.to_ascii_lowercase().as_str() {
            "suspended" => true,
            "active" => false,
            other => {
              return Err(pg_error(
                SQLSTATE_INVALID_PARAMETER_VALUE,
                format!("unsupported org status `{other}`"),
              ));
            }
          },
          None => require_col(set_pairs, "suspended")?.as_bool()?,
        };
        let (source, binding) = match (
          find_col(where_pairs, "source"),
          find_col(where_pairs, "binding"),
        ) {
          (Some(s), Some(b)) => (s.as_u64()?, b.as_u64()?),
          _ => {
            let org_id = OrgId::new(require_col(where_pairs, "org_id")?.as_u64()?);
            let view = plane
              .org_view(identity, org_id, budget)
              .await
              .map_err(admin_err_diag)?
              .ok_or_else(|| {
                pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, "organization not found")
              })?;
            (
              view.source.ok_or_else(|| {
                pg_error(
                  SQLSTATE_INVALID_PARAMETER_VALUE,
                  "organization has no source binding",
                )
              })?,
              view.binding.ok_or_else(|| {
                pg_error(
                  SQLSTATE_INVALID_PARAMETER_VALUE,
                  "organization has no binding id",
                )
              })?,
            )
          }
        };
        let commit = plane
          .org_set_suspended(identity, source, binding, suspended, budget)
          .await
          .map_err(admin_err_diag)?;
        self.notify_admin_commit(commit);
        let view = plane
          .org_view(identity, commit.org_id, budget)
          .await
          .map_err(admin_err_diag)?
          .ok_or_else(|| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, "organization not found"))?;
        Ok(vec![
          OwnedDatum::Int8(view.org_id as i64),
          view
            .source
            .map_or(OwnedDatum::Null, |v| OwnedDatum::Int8(v as i64)),
          view
            .binding
            .map_or(OwnedDatum::Null, |v| OwnedDatum::Int8(v as i64)),
          OwnedDatum::Text(view.name.clone().into()),
          OwnedDatum::Text(view.status_str().into()),
        ])
      }
      "org_user" => {
        let opt_org = find_col(merged, "org_id")
          .map(ScalarVal::as_opt_u64)
          .transpose()?
          .flatten()
          .map(OrgId::new);
        let user_id = find_col(merged, "user_id")
          .map(ScalarVal::as_u64)
          .transpose()?;
        let role_id = find_col(merged, "role_id")
          .map(ScalarVal::as_u64)
          .transpose()?;
        let engine_kind = match find_col(merged, "engine") {
          Some(v) => EngineKind::from_name(v.as_str()?)
            .ok_or_else(|| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, "unknown engine name"))?,
          None => EngineKind::Pg,
        };
        if let Some(enabled_val) = find_col(set_pairs, "enabled") {
          let uid = UserId::new(user_id.ok_or_else(|| {
            pg_error(
              SQLSTATE_INVALID_PARAMETER_VALUE,
              "WHERE user_id = ... required",
            )
          })?);
          let commit = plane
            .user_set_disabled(identity, opt_org, uid, !enabled_val.as_bool()?, budget)
            .await
            .map_err(admin_err_diag)?;
          self.notify_admin_commit(commit);
        }
        if let Some(bind_role) = find_col(set_pairs, "role_id") {
          let uid = UserId::new(user_id.ok_or_else(|| {
            pg_error(
              SQLSTATE_INVALID_PARAMETER_VALUE,
              "WHERE user_id = ... required",
            )
          })?);
          let rid = RoleId::new(bind_role.as_u64()?);
          let commit = plane
            .user_bind(identity, opt_org, uid, engine_kind, rid, budget)
            .await
            .map_err(admin_err_diag)?;
          self.notify_admin_commit(commit);
        }
        if let Some(pw) =
          find_col(set_pairs, "password").or_else(|| find_col(set_pairs, "verifier"))
        {
          if engine_kind != EngineKind::Pg {
            return Err(pg_error(
              SQLSTATE_FEATURE_NOT_SUPPORTED,
              format!(
                "engine `{}` is not supported for credential rotation",
                engine_kind.as_str()
              ),
            ));
          }
          let password = pw.as_str()?;
          if password.is_empty() || password.len() > DB_PASSWORD_MAX_LEN {
            return Err(pg_error(
              SQLSTATE_INVALID_PARAMETER_VALUE,
              "database password must be 1..=1024 bytes",
            ));
          }
          let resolved_rid = match role_id {
            Some(rid) => rid,
            None => {
              let uid_val = user_id.ok_or_else(|| {
                pg_error(
                  SQLSTATE_INVALID_PARAMETER_VALUE,
                  "WHERE role_id = ... or user_id = ... required for credential rotation",
                )
              })?;
              let target_org = identity.resolve_org(opt_org).map_err(admin_err_diag)?;
              let roles = plane
                .org_store()
                .list_role_li(target_org, budget)
                .await
                .map_err(|err| admin_err_diag(err.into()))?;
              roles
                .into_iter()
                .find(|r| {
                  r.user_id == Some(UserId::new(uid_val))
                    && (r.engine == engine_kind || find_col(merged, "engine").is_none())
                })
                .map(|r| r.role_id.get())
                .ok_or_else(|| {
                  pg_error(
                    SQLSTATE_INVALID_PARAMETER_VALUE,
                    "no bound role found for user credential rotation",
                  )
                })?
            }
          };
          let rid = RoleId::new(resolved_rid);
          let commit = plane
            .user_rotate(
              identity,
              opt_org,
              &self.engine.admin_pg_engine(),
              rid,
              password.as_bytes(),
              budget,
            )
            .await
            .map_err(admin_err_diag)?;
          self.notify_admin_commit(commit);
        }
        if let Some(uid_raw) = user_id {
          let uid = UserId::new(uid_raw);
          if let Some(u) = plane
            .user_view(identity, uid, budget)
            .await
            .map_err(admin_err_diag)?
          {
            return Ok(vec![
              OwnedDatum::Int8(u.user_id as i64),
              OwnedDatum::Int8(u.org_id as i64),
              OwnedDatum::Text(u.name.into()),
              OwnedDatum::Bool(u.enabled),
              OwnedDatum::Bool(u.effective),
            ]);
          }
        }
        let target_org = identity.resolve_org(opt_org).map_err(admin_err_diag)?;
        Ok(vec![
          OwnedDatum::Int8(user_id.unwrap_or(0) as i64),
          OwnedDatum::Int8(target_org.get() as i64),
          OwnedDatum::Text("".into()),
          OwnedDatum::Bool(true),
          OwnedDatum::Bool(true),
        ])
      }
      "cpu_group" => {
        let group_id = require_col(where_pairs, "group_id")?.as_u32()?;
        let cpu_ms = require_col(set_pairs, "cpu_ms")?.as_u32()?;
        let _ = plane
          .set_group(identity, group_id, cpu_ms, budget)
          .await
          .map_err(admin_err_diag)?;
        Ok(vec![
          OwnedDatum::Int4(group_id as i32),
          OwnedDatum::Int4(cpu_ms as i32),
        ])
      }
      "user_cpu_group" => {
        let opt_org = find_col(merged, "org_id")
          .map(ScalarVal::as_opt_u64)
          .transpose()?
          .flatten()
          .map(OrgId::new);
        let target_org = identity.resolve_org(opt_org).map_err(admin_err_diag)?;
        let user_id = UserId::new(require_col(where_pairs, "user_id")?.as_u64()?);
        let group_id = require_col(set_pairs, "group_id")?.as_u32()?;
        let _ = plane
          .add_user_group(identity, opt_org, user_id, group_id, budget)
          .await
          .map_err(admin_err_diag)?;
        Ok(vec![
          OwnedDatum::Int8(target_org.get() as i64),
          OwnedDatum::Int8(user_id.get() as i64),
          OwnedDatum::Int4(group_id as i32),
        ])
      }
      "usage" => exec_usage_write(plane, identity, merged, budget).await,
      "bill" => exec_bill_write(plane, identity, merged, budget).await,
      "payment" => exec_payment_write(plane, identity, merged, budget).await,
      _ => Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        format!("UPDATE on anydb.{table} is not supported"),
      )),
    }
  }

  async fn exec_admin_delete(
    &self,
    plane: &TiKvAdminPlane<B>,
    identity: &AdminIdentity,
    table: &str,
    where_pairs: &[(String, ScalarVal)],
    budget: TimeoutBudget,
  ) -> PgResult<Vec<OwnedDatum>> {
    match table {
      "db_grant" => {
        let opt_org = find_col(where_pairs, "org_id")
          .map(ScalarVal::as_opt_u64)
          .transpose()?
          .flatten()
          .map(OrgId::new);
        let db_id = DatabaseId::new(require_col(where_pairs, "db_id")?.as_u64()?);
        let user_id = UserId::new(require_col(where_pairs, "user_id")?.as_u64()?);
        let commit = plane
          .db_revoke(identity, opt_org, db_id, user_id, budget)
          .await
          .map_err(admin_err_diag)?;
        self.notify_admin_commit(commit);
        Ok(vec![
          OwnedDatum::Int8(commit.org_id.get() as i64),
          OwnedDatum::Int8(db_id.get() as i64),
          OwnedDatum::Int8(user_id.get() as i64),
        ])
      }
      "cpu_group" => {
        let group_id = require_col(where_pairs, "group_id")?.as_u32()?;
        let _ = plane
          .delete_group(identity, group_id, budget)
          .await
          .map_err(admin_err_diag)?;
        Ok(vec![OwnedDatum::Int4(group_id as i32), OwnedDatum::Null])
      }
      "org_cpu_group" => {
        let org_id = OrgId::new(require_col(where_pairs, "org_id")?.as_u64()?);
        let group_id = require_col(where_pairs, "group_id")?.as_u32()?;
        let _ = plane
          .revoke_org_group(identity, org_id, group_id, budget)
          .await
          .map_err(admin_err_diag)?;
        Ok(vec![
          OwnedDatum::Int8(org_id.get() as i64),
          OwnedDatum::Int4(group_id as i32),
        ])
      }
      "user_cpu_group" => {
        let opt_org = find_col(where_pairs, "org_id")
          .map(ScalarVal::as_opt_u64)
          .transpose()?
          .flatten()
          .map(OrgId::new);
        let target_org = identity.resolve_org(opt_org).map_err(admin_err_diag)?;
        let user_id = UserId::new(require_col(where_pairs, "user_id")?.as_u64()?);
        let group_id = require_col(where_pairs, "group_id")?.as_u32()?;
        let _ = plane
          .remove_user_group(identity, opt_org, user_id, group_id, budget)
          .await
          .map_err(admin_err_diag)?;
        Ok(vec![
          OwnedDatum::Int8(target_org.get() as i64),
          OwnedDatum::Int8(user_id.get() as i64),
          OwnedDatum::Int4(group_id as i32),
        ])
      }
      "account_frozen" => {
        let login = require_col(where_pairs, "login")?.as_str()?;
        let _ = plane
          .unfreeze_account(identity, login, budget)
          .await
          .map_err(admin_err_diag)?;
        Ok(vec![
          OwnedDatum::Text(login.into()),
          OwnedDatum::Bool(false),
        ])
      }
      _ => Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        format!("DELETE on anydb.{table} is not supported"),
      )),
    }
  }
}
