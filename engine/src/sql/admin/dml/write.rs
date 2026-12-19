//! Direct admin INSERT, UPDATE and DELETE execution.

use super::*;

impl<B: KvClient + Clone + 'static> EmbedSqlSession<B> {
  pub(super) async fn exec_admin_insert(
    &self,
    plane: &TiKvAdminPlane<B>,
    identity: &AdminIdentity,
    table: &str,
    pair_li: &[(String, ScalarVal)],
    budget: TimeoutBudget,
  ) -> PgResult<Option<Vec<OwnedDatum>>> {
    match table {
      "org" => {
        let source = require_col(pair_li, "source")?.as_u64()?;
        let binding = require_col(pair_li, "binding")?.as_u64()?;
        let org_id = plane
          .org_ensure(identity, source, binding, budget)
          .await
          .map_err(admin_err_diag)?;
        self.notify_admin_org(org_id, Tso::ZERO);
        let view = plane
          .org_view(identity, org_id, budget)
          .await
          .map_err(admin_err_diag)?
          .ok_or_else(|| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, "created org not found"))?;
        Ok(Some(vec![
          OwnedDatum::Int8(view.org_id as i64),
          view
            .source
            .map_or(OwnedDatum::Null, |v| OwnedDatum::Int8(v as i64)),
          view
            .binding
            .map_or(OwnedDatum::Null, |v| OwnedDatum::Int8(v as i64)),
          OwnedDatum::Text(view.name.clone().into()),
          OwnedDatum::Text(view.status_str().into()),
        ]))
      }
      "db" => {
        let opt_org = find_col(pair_li, "org_id")
          .map(ScalarVal::as_opt_u64)
          .transpose()?
          .flatten()
          .map(OrgId::new);
        let target_org = identity.resolve_org(opt_org).map_err(admin_err_diag)?;
        let org_view = plane
          .org_view(identity, target_org, budget)
          .await
          .map_err(admin_err_diag)?;
        let source = find_col(pair_li, "source")
          .map(ScalarVal::as_u64)
          .transpose()?
          .or_else(|| org_view.as_ref().and_then(|o| o.source))
          .ok_or_else(|| {
            pg_error(
              SQLSTATE_INVALID_PARAMETER_VALUE,
              "organization lacks source/binding; specify `source` and `binding`",
            )
          })?;
        let binding = find_col(pair_li, "binding")
          .map(ScalarVal::as_u64)
          .transpose()?
          .or_else(|| org_view.as_ref().and_then(|o| o.binding))
          .ok_or_else(|| {
            pg_error(
              SQLSTATE_INVALID_PARAMETER_VALUE,
              "organization lacks source/binding; specify `source` and `binding`",
            )
          })?;
        let namespace = find_col(pair_li, "namespace")
          .map(ScalarVal::as_u64)
          .transpose()?
          .unwrap_or(1);
        let ticket = match find_col(pair_li, "ticket") {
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
        let engine_kind = match find_col(pair_li, "engine") {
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
        let name = require_col(pair_li, "name")?.as_str()?;
        let password = require_col(pair_li, "password")?.as_str()?;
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
          .db_create(DbCreateReq {
            identity,
            req,
            engine: &self.engine.admin_pg_engine(),
            name,
            verifier: password.as_bytes(),
            budget,
          })
          .await
          .map_err(admin_err_diag)?;
        let receipt_org = receipt.resource.reservation.org_id;
        self.notify_admin_org(receipt_org, Tso::ZERO);
        let view = plane
          .db_view(identity, receipt.resource.db_id, budget)
          .await
          .map_err(admin_err_diag)?;
        match view {
          Some(v) => Ok(Some(vec![
            OwnedDatum::Int8(v.db_id as i64),
            OwnedDatum::Int8(v.org_id as i64),
            OwnedDatum::Int8(v.namespace as i64),
            OwnedDatum::Text(v.engine.as_str().into()),
            OwnedDatum::Text(v.name.clone().into()),
            OwnedDatum::Text(v.status_str().into()),
            v.default_user
              .map_or(OwnedDatum::Null, |u| OwnedDatum::Int8(u as i64)),
          ])),
          None => Ok(Some(vec![
            OwnedDatum::Int8(receipt.resource.db_id.get() as i64),
            OwnedDatum::Int8(receipt_org.get() as i64),
            OwnedDatum::Int8(namespace as i64),
            OwnedDatum::Text(engine_kind.as_str().into()),
            OwnedDatum::Text(name.into()),
            OwnedDatum::Text("unpublished".into()),
            OwnedDatum::Int8(receipt.resource.user_id.get() as i64),
          ])),
        }
      }
      "org_user" => {
        let opt_org = find_col(pair_li, "org_id")
          .map(ScalarVal::as_opt_u64)
          .transpose()?
          .flatten()
          .map(OrgId::new);
        let dedicated_db = find_col(pair_li, "dedicated_db")
          .map(ScalarVal::as_opt_u64)
          .transpose()?
          .flatten()
          .map(DatabaseId::new);
        let name = require_col(pair_li, "name")?.as_str()?;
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
          Some(u) => Ok(Some(vec![
            OwnedDatum::Int8(u.user_id as i64),
            OwnedDatum::Int8(u.org_id as i64),
            OwnedDatum::Text(u.name.into()),
            OwnedDatum::Bool(u.enabled),
            OwnedDatum::Bool(u.effective),
          ])),
          None => Ok(Some(vec![
            OwnedDatum::Int8(uid.get() as i64),
            OwnedDatum::Int8(commit.org_id.get() as i64),
            OwnedDatum::Text(name.into()),
            OwnedDatum::Bool(false),
            OwnedDatum::Bool(false),
          ])),
        }
      }
      "db_grant" => {
        let opt_org = find_col(pair_li, "org_id")
          .map(ScalarVal::as_opt_u64)
          .transpose()?
          .flatten()
          .map(OrgId::new);
        let db_id = DatabaseId::new(require_col(pair_li, "db_id")?.as_u64()?);
        let user_id = UserId::new(require_col(pair_li, "user_id")?.as_u64()?);
        let commit = plane
          .db_grant(identity, opt_org, db_id, user_id, budget)
          .await
          .map_err(admin_err_diag)?;
        self.notify_admin_commit(commit);
        Ok(Some(vec![
          OwnedDatum::Int8(commit.org_id.get() as i64),
          OwnedDatum::Int8(db_id.get() as i64),
          OwnedDatum::Int8(user_id.get() as i64),
        ]))
      }
      "cpu_group" => {
        let group_id = require_col(pair_li, "group_id")?.as_u32()?;
        let cpu_ms = require_col(pair_li, "cpu_ms")?.as_u32()?;
        plane
          .set_group(identity, group_id, cpu_ms, budget)
          .await
          .map_err(admin_err_diag)?;
        Ok(Some(vec![
          OwnedDatum::Int4(group_id as i32),
          OwnedDatum::Int4(cpu_ms as i32),
        ]))
      }
      "org_cpu_group" => {
        let org_id = OrgId::new(require_col(pair_li, "org_id")?.as_u64()?);
        let group_id = require_col(pair_li, "group_id")?.as_u32()?;
        let inserted = plane
          .grant_org_group(identity, org_id, group_id, budget)
          .await
          .map_err(admin_err_diag)?;
        if !inserted {
          return Ok(None);
        }
        self.notify_admin_org(org_id, Tso::ZERO);
        Ok(Some(vec![
          OwnedDatum::Int8(org_id.get() as i64),
          OwnedDatum::Int4(group_id as i32),
        ]))
      }
      "user_cpu_group" => {
        let opt_org = find_col(pair_li, "org_id")
          .map(ScalarVal::as_opt_u64)
          .transpose()?
          .flatten()
          .map(OrgId::new);
        let target_org = identity.resolve_org(opt_org).map_err(admin_err_diag)?;
        let user_id = UserId::new(require_col(pair_li, "user_id")?.as_u64()?);
        let group_id = require_col(pair_li, "group_id")?.as_u32()?;
        let added = plane
          .add_user_group(identity, opt_org, user_id, group_id, budget)
          .await
          .map_err(admin_err_diag)?;
        if !added {
          return Ok(None);
        }
        self.notify_admin_org(target_org, Tso::ZERO);
        Ok(Some(vec![
          OwnedDatum::Int8(target_org.get() as i64),
          OwnedDatum::Int8(user_id.get() as i64),
          OwnedDatum::Int4(group_id as i32),
        ]))
      }
      "account_frozen" => {
        identity.require_platform().map_err(admin_err_diag)?;
        let login = require_col(pair_li, "login")?.as_str()?;
        let frozen = match find_col(pair_li, "frozen") {
          Some(v) => v.as_bool()?,
          None => true,
        };
        let org_id = find_col(pair_li, "org_id")
          .map(ScalarVal::as_u64)
          .transpose()?
          .map(OrgId::new)
          .ok_or_else(|| {
            pg_error(
              SQLSTATE_INVALID_PARAMETER_VALUE,
              "INSERT on anydb.account_frozen requires org_id",
            )
          })?;
        let changed = if frozen {
          plane
            .freeze_account(identity, login, org_id, budget)
            .await
            .map_err(admin_err_diag)?
        } else {
          plane
            .unfreeze_account(identity, login, org_id, budget)
            .await
            .map_err(admin_err_diag)?
        };
        if !changed {
          return Ok(None);
        }
        self.notify_admin_org(org_id, Tso::ZERO);
        Ok(Some(vec![
          OwnedDatum::Text(login.into()),
          OwnedDatum::Bool(frozen),
        ]))
      }
      "usage" => exec_usage_write(plane, identity, pair_li, budget)
        .await
        .map(Some),
      "bill" => exec_bill_write(plane, identity, pair_li, budget)
        .await
        .map(Some),
      "payment" => exec_payment_write(plane, identity, pair_li, budget)
        .await
        .map(Some),
      _ => Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        format!("INSERT on anydb.{table} is not supported"),
      )),
    }
  }

  pub(super) async fn exec_admin_update(
    &self,
    req: AdminUpdateReq<'_, B>,
  ) -> PgResult<Option<Vec<OwnedDatum>>> {
    let AdminUpdateReq {
      plane,
      identity,
      table,
      set_pair_li,
      where_pair_li,
      org_user_change,
      budget,
    } = req;
    match table {
      "org" => {
        let status = require_col(set_pair_li, "status")?.as_str()?;
        let suspended = match status.to_ascii_lowercase().as_str() {
          "suspended" => true,
          "active" => false,
          other => {
            return Err(pg_error(
              SQLSTATE_INVALID_PARAMETER_VALUE,
              format!("unsupported org status `{other}`"),
            ));
          }
        };
        let (source, binding) = match (
          find_col(where_pair_li, "source"),
          find_col(where_pair_li, "binding"),
        ) {
          (Some(s), Some(b)) => {
            let source = s.as_u64()?;
            let binding = b.as_u64()?;
            if plane
              .org_get(identity, source, binding, budget)
              .await
              .map_err(admin_err_diag)?
              .is_none()
            {
              return Ok(None);
            }
            (source, binding)
          }
          _ => {
            let org_id = OrgId::new(require_col(where_pair_li, "org_id")?.as_u64()?);
            let Some(view) = plane
              .org_view(identity, org_id, budget)
              .await
              .map_err(admin_err_diag)?
            else {
              return Ok(None);
            };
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
        Ok(Some(vec![
          OwnedDatum::Int8(view.org_id as i64),
          view
            .source
            .map_or(OwnedDatum::Null, |v| OwnedDatum::Int8(v as i64)),
          view
            .binding
            .map_or(OwnedDatum::Null, |v| OwnedDatum::Int8(v as i64)),
          OwnedDatum::Text(view.name.clone().into()),
          OwnedDatum::Text(view.status_str().into()),
        ]))
      }
      "org_user" => {
        let Some(change) = org_user_change else {
          return Err(pg_error(
            SQLSTATE_INTERNAL_ERROR,
            "UPDATE anydb.org_user missing validated change kind",
          ));
        };
        let opt_org = find_col(where_pair_li, "org_id")
          .map(ScalarVal::as_opt_u64)
          .transpose()?
          .flatten()
          .map(OrgId::new);
        let uid = UserId::new(require_col(where_pair_li, "user_id")?.as_u64()?);
        let engine_kind = match find_col(set_pair_li, "engine") {
          Some(v) => EngineKind::from_name(v.as_str()?)
            .ok_or_else(|| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, "unknown engine name"))?,
          None => EngineKind::Pg,
        };
        let Some(view) = plane
          .user_view(identity, uid, budget)
          .await
          .map_err(admin_err_diag)?
        else {
          return Ok(None);
        };
        if let Some(org) = opt_org
          && view.org_id != org.get()
        {
          return Ok(None);
        }
        let org_scope = Some(opt_org.unwrap_or(OrgId::new(view.org_id)));
        match change {
          OrgUserChange::Enabled => {
            let enabled_val = find_col(set_pair_li, "enabled")
              .ok_or_else(|| pg_error(SQLSTATE_INTERNAL_ERROR, "missing SET enabled value"))?;
            let commit = plane
              .user_set_disabled(identity, org_scope, uid, !enabled_val.as_bool()?, budget)
              .await
              .map_err(admin_err_diag)?;
            self.notify_admin_commit(commit);
          }
          OrgUserChange::RoleId => {
            let bind_role = find_col(set_pair_li, "role_id")
              .ok_or_else(|| pg_error(SQLSTATE_INTERNAL_ERROR, "missing SET role_id value"))?;
            let rid = RoleId::new(bind_role.as_u64()?);
            let commit = plane
              .user_bind(UserBindReq {
                identity,
                org_id: org_scope,
                user_id: uid,
                engine: engine_kind,
                role_id: rid,
                budget,
              })
              .await
              .map_err(admin_err_diag)?;
            self.notify_admin_commit(commit);
          }
          OrgUserChange::Credential => {
            let pw = find_col(set_pair_li, "password")
              .or_else(|| find_col(set_pair_li, "verifier"))
              .ok_or_else(|| pg_error(SQLSTATE_INTERNAL_ERROR, "missing SET credential value"))?;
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
            let target_org = identity.resolve_org(org_scope).map_err(admin_err_diag)?;
            let role_li = plane
              .org_store()
              .list_role_li(target_org, budget)
              .await
              .map_err(|err| admin_err_diag(err.into()))?;
            let mut matched = role_li
              .into_iter()
              .filter(|role| role.user_id == Some(uid) && role.engine == engine_kind);
            let role = matched.next().ok_or_else(|| {
              pg_error(
                SQLSTATE_INVALID_PARAMETER_VALUE,
                "no bound role found for user credential rotation",
              )
            })?;
            if matched.next().is_some() {
              return Err(pg_error(
                SQLSTATE_INVALID_PARAMETER_VALUE,
                "multiple bound roles found for user credential rotation",
              ));
            }
            let commit = plane
              .user_rotate(UserRotateReq {
                identity,
                org_id: org_scope,
                engine: &self.engine.admin_pg_engine(),
                role_id: RoleId::new(role.role_id.get()),
                verifier: password.as_bytes(),
                budget,
              })
              .await
              .map_err(admin_err_diag)?;
            self.notify_admin_commit(commit);
          }
        }
        let updated = plane
          .user_view(identity, uid, budget)
          .await
          .map_err(admin_err_diag)?
          .ok_or_else(|| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, "user not found"))?;
        Ok(Some(vec![
          OwnedDatum::Int8(updated.user_id as i64),
          OwnedDatum::Int8(updated.org_id as i64),
          OwnedDatum::Text(updated.name.into()),
          OwnedDatum::Bool(updated.enabled),
          OwnedDatum::Bool(updated.effective),
        ]))
      }
      "cpu_group" => {
        let group_id = require_col(where_pair_li, "group_id")?.as_u32()?;
        let cpu_ms = require_col(set_pair_li, "cpu_ms")?.as_u32()?;
        if plane
          .get_group(group_id, budget)
          .await
          .map_err(admin_err_diag)?
          .is_none()
        {
          return Ok(None);
        }
        plane
          .set_group(identity, group_id, cpu_ms, budget)
          .await
          .map_err(admin_err_diag)?;
        Ok(Some(vec![
          OwnedDatum::Int4(group_id as i32),
          OwnedDatum::Int4(cpu_ms as i32),
        ]))
      }
      "user_cpu_group" => Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "UPDATE on anydb.user_cpu_group is not supported; use DELETE + INSERT",
      )),
      "usage" => exec_usage_update(plane, identity, where_pair_li, set_pair_li, budget).await,
      "bill" => exec_bill_update(plane, identity, where_pair_li, set_pair_li, budget).await,
      "payment" => exec_payment_update(plane, identity, where_pair_li, set_pair_li, budget).await,
      _ => Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        format!("UPDATE on anydb.{table} is not supported"),
      )),
    }
  }

  pub(super) async fn exec_admin_delete(
    &self,
    plane: &TiKvAdminPlane<B>,
    identity: &AdminIdentity,
    table: &str,
    where_pair_li: &[(String, ScalarVal)],
    budget: TimeoutBudget,
  ) -> PgResult<Option<Vec<OwnedDatum>>> {
    match table {
      "db_grant" => {
        let opt_org = find_col(where_pair_li, "org_id")
          .map(ScalarVal::as_opt_u64)
          .transpose()?
          .flatten()
          .map(OrgId::new);
        let db_id = DatabaseId::new(require_col(where_pair_li, "db_id")?.as_u64()?);
        let user_id = UserId::new(require_col(where_pair_li, "user_id")?.as_u64()?);
        let grant_li = plane
          .db_grant_list(identity, opt_org, budget)
          .await
          .map_err(admin_err_diag)?;
        if !grant_li
          .iter()
          .any(|grant| grant.db_id == db_id.get() && grant.user_id == user_id.get())
        {
          return Ok(None);
        }
        let commit = plane
          .db_revoke(identity, opt_org, db_id, user_id, budget)
          .await
          .map_err(admin_err_diag)?;
        self.notify_admin_commit(commit);
        Ok(Some(vec![
          OwnedDatum::Int8(commit.org_id.get() as i64),
          OwnedDatum::Int8(db_id.get() as i64),
          OwnedDatum::Int8(user_id.get() as i64),
        ]))
      }
      "cpu_group" => {
        let group_id = require_col(where_pair_li, "group_id")?.as_u32()?;
        let deleted = plane
          .delete_group(identity, group_id, budget)
          .await
          .map_err(admin_err_diag)?;
        if !deleted {
          return Ok(None);
        }
        Ok(Some(vec![
          OwnedDatum::Int4(group_id as i32),
          OwnedDatum::Null,
        ]))
      }
      "org_cpu_group" => {
        let org_id = OrgId::new(require_col(where_pair_li, "org_id")?.as_u64()?);
        let group_id = require_col(where_pair_li, "group_id")?.as_u32()?;
        let revoked = plane
          .revoke_org_group(identity, org_id, group_id, budget)
          .await
          .map_err(admin_err_diag)?;
        if !revoked {
          return Ok(None);
        }
        self.notify_admin_org(org_id, Tso::ZERO);
        Ok(Some(vec![
          OwnedDatum::Int8(org_id.get() as i64),
          OwnedDatum::Int4(group_id as i32),
        ]))
      }
      "user_cpu_group" => {
        let opt_org = find_col(where_pair_li, "org_id")
          .map(ScalarVal::as_opt_u64)
          .transpose()?
          .flatten()
          .map(OrgId::new);
        let target_org = identity.resolve_org(opt_org).map_err(admin_err_diag)?;
        let user_id = UserId::new(require_col(where_pair_li, "user_id")?.as_u64()?);
        let group_id = require_col(where_pair_li, "group_id")?.as_u32()?;
        let removed = plane
          .remove_user_group(identity, opt_org, user_id, group_id, budget)
          .await
          .map_err(admin_err_diag)?;
        if !removed {
          return Ok(None);
        }
        self.notify_admin_org(target_org, Tso::ZERO);
        Ok(Some(vec![
          OwnedDatum::Int8(target_org.get() as i64),
          OwnedDatum::Int8(user_id.get() as i64),
          OwnedDatum::Int4(group_id as i32),
        ]))
      }
      "account_frozen" => {
        identity.require_platform().map_err(admin_err_diag)?;
        let login = require_col(where_pair_li, "login")?.as_str()?;
        let org_id = find_col(where_pair_li, "org_id")
          .map(ScalarVal::as_u64)
          .transpose()?
          .map(OrgId::new)
          .ok_or_else(|| {
            pg_error(
              SQLSTATE_INVALID_PARAMETER_VALUE,
              "DELETE on anydb.account_frozen requires org_id",
            )
          })?;
        let removed = plane
          .unfreeze_account(identity, login, org_id, budget)
          .await
          .map_err(admin_err_diag)?;
        if !removed {
          return Ok(None);
        }
        self.notify_admin_org(org_id, Tso::ZERO);
        Ok(Some(vec![
          OwnedDatum::Text(login.into()),
          OwnedDatum::Bool(false),
        ]))
      }
      _ => Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        format!("DELETE on anydb.{table} is not supported"),
      )),
    }
  }
}
