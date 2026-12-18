//! Billing, usage, and payment writes routed from `anydb.{usage,bill,payment}` DML.

use anydb_admin_core::{
  AdminIdentity, Bill, BillAdminSpi, OrgAdminSpi, Payment, TiKvAdminPlane, UsageAdminSpi,
  UsageField, UsageReading,
};
use anydb_base::{OrgId, OwnedDatum, RoleId, TimeoutBudget, UserId};
use anydb_kv::KvClient;
use anydb_org::{DbInstall, DbReceipt, DbReservation};
use anydb_pg_err::SQLSTATE_INVALID_PARAMETER_VALUE;
use anydb_pg_proto::{PgResult, pg_error};
use hipstr::LocalHipStr;
use serde::Deserialize;

use super::{
  admin_err_diag,
  ast::{ScalarVal, find_col, require_col},
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PendingUsageJson {
  name: String,
  source: u64,
  #[serde(default)]
  pending: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ConfirmedUsageJson {
  #[serde(default)]
  name: Option<String>,
  #[serde(default)]
  source: Option<u64>,
  #[serde(default)]
  binding: Option<u64>,
  #[serde(default = "default_namespace")]
  namespace: u64,
  #[serde(default = "default_ticket")]
  ticket: u64,
  share_li: Vec<(u64, UsageReading)>,
}

const fn default_namespace() -> u64 {
  1
}

const fn default_ticket() -> u64 {
  1
}

fn parse_field(raw: &str) -> PgResult<UsageField> {
  UsageField::parse(raw).ok_or_else(|| {
    pg_error(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      format!("invalid usage/bill field `{raw}`; expected `<engine>:<db_id>`"),
    )
  })
}

pub(super) async fn exec_usage_write<B: KvClient + Clone + 'static>(
  plane: &TiKvAdminPlane<B>,
  identity: &AdminIdentity,
  pairs: &[(String, ScalarVal)],
  budget: TimeoutBudget,
) -> PgResult<Vec<OwnedDatum>> {
  let org_val = require_col(pairs, "org_id")?.as_u64()?;
  let org_id = OrgId::new(org_val);
  let month = require_col(pairs, "month")?.as_u32()?;
  let user_col = find_col(pairs, "user_id").and_then(|v| match v {
    ScalarVal::Null => None,
    _ => Some(v),
  });
  let field_str = require_col(pairs, "field")?.as_str()?;
  let value_str = require_col(pairs, "value")?.as_str()?;
  let uf = parse_field(field_str)?;

  if user_col.is_some() {
    return Err(pg_error(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "confirmed per-user details must be published at database scope (user_id NULL) via share_li",
    ));
  }

  if let Ok(pending) = sonic_rs::from_str::<PendingUsageJson>(value_str)
    && pending.pending
  {
    let _ = plane
      .publish_pending_usage(
        identity,
        org_id,
        month,
        uf.engine,
        uf.db_id,
        &pending.name,
        pending.source,
        budget,
      )
      .await
      .map_err(admin_err_diag)?;
  } else if let Ok(confirmed) = sonic_rs::from_str::<ConfirmedUsageJson>(value_str) {
    let org_view = plane
      .org_view(identity, org_id, budget)
      .await
      .map_err(admin_err_diag)?;
    let db_view = plane
      .db_view(identity, uf.db_id, budget)
      .await
      .map_err(admin_err_diag)?;
    let source = confirmed
      .source
      .or_else(|| org_view.as_ref().and_then(|o| o.source))
      .unwrap_or(1);
    let binding = confirmed
      .binding
      .or_else(|| org_view.as_ref().and_then(|o| o.binding))
      .unwrap_or(org_id.get());
    let name = confirmed
      .name
      .or_else(|| db_view.as_ref().map(|d| d.name.clone()))
      .ok_or_else(|| {
        pg_error(
          SQLSTATE_INVALID_PARAMETER_VALUE,
          "usage payload missing database `name`",
        )
      })?;
    let org_name = org_view.map_or_else(|| format!("org_{}", org_id.get()), |o| o.name);
    let role_id = RoleId::new(1);
    let user_id = db_view
      .and_then(|d| d.default_user)
      .or_else(|| confirmed.share_li.first().map(|(uid, _)| *uid))
      .unwrap_or(1);
    let receipt = DbReceipt {
      resource: DbInstall {
        reservation: DbReservation {
          org_id,
          token: 1,
          engine: uf.engine,
          name: LocalHipStr::from(name),
          source,
          binding,
          namespace: confirmed.namespace,
          ticket: confirmed.ticket,
        },
        db_id: uf.db_id,
        user_id: UserId::new(user_id),
        role_id,
        ready: true,
      },
      org_name: LocalHipStr::from(org_name),
      login: LocalHipStr::from("anydb"),
    };
    let mut shares = confirmed.share_li;
    shares.sort_by_key(|(uid, _)| *uid);
    let _ = plane
      .publish_database_usage(identity, &receipt, month, &shares, budget)
      .await
      .map_err(admin_err_diag)?;
  } else if let Ok(pending) = sonic_rs::from_str::<PendingUsageJson>(value_str) {
    let _ = plane
      .publish_pending_usage(
        identity,
        org_id,
        month,
        uf.engine,
        uf.db_id,
        &pending.name,
        pending.source,
        budget,
      )
      .await
      .map_err(admin_err_diag)?;
  } else {
    return Err(pg_error(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "invalid usage JSON value",
    ));
  }

  let manifest = plane
    .get_usage_manifest(identity, Some(org_id), month, uf.engine, uf.db_id, budget)
    .await
    .map_err(admin_err_diag)?;
  let out_val = match manifest {
    Some(m) => sonic_rs::to_string(&m).map_err(|err| admin_err_diag(err.into()))?,
    None => value_str.to_owned(),
  };
  Ok(vec![
    OwnedDatum::Int8(org_id.get() as i64),
    OwnedDatum::Int4(month as i32),
    OwnedDatum::Null,
    OwnedDatum::Text(field_str.into()),
    OwnedDatum::Text(out_val.into()),
  ])
}

pub(super) async fn exec_bill_write<B: KvClient + Clone + 'static>(
  plane: &TiKvAdminPlane<B>,
  identity: &AdminIdentity,
  pairs: &[(String, ScalarVal)],
  budget: TimeoutBudget,
) -> PgResult<Vec<OwnedDatum>> {
  let org_id = OrgId::new(require_col(pairs, "org_id")?.as_u64()?);
  let month = require_col(pairs, "month")?.as_u32()?;
  let field_str = require_col(pairs, "field")?.as_str()?;
  let value_str = require_col(pairs, "value")?.as_str()?;
  let uf = parse_field(field_str)?;
  let bill: Bill = sonic_rs::from_str(value_str).map_err(|err| admin_err_diag(err.into()))?;
  let _ = plane
    .publish_bill(identity, org_id, month, uf.engine, uf.db_id, &bill, budget)
    .await
    .map_err(admin_err_diag)?;
  let encoded = sonic_rs::to_string(&bill).map_err(|err| admin_err_diag(err.into()))?;
  Ok(vec![
    OwnedDatum::Int8(org_id.get() as i64),
    OwnedDatum::Int4(month as i32),
    OwnedDatum::Text(field_str.into()),
    OwnedDatum::Text(encoded.into()),
  ])
}

pub(super) async fn exec_payment_write<B: KvClient + Clone + 'static>(
  plane: &TiKvAdminPlane<B>,
  identity: &AdminIdentity,
  pairs: &[(String, ScalarVal)],
  budget: TimeoutBudget,
) -> PgResult<Vec<OwnedDatum>> {
  let org_id = OrgId::new(require_col(pairs, "org_id")?.as_u64()?);
  let month = require_col(pairs, "month")?.as_u32()?;
  let field_str = require_col(pairs, "field")?.as_str()?;
  let value_str = require_col(pairs, "value")?.as_str()?;
  let payment: Payment = sonic_rs::from_str(value_str).map_err(|err| admin_err_diag(err.into()))?;
  if payment.transaction != field_str {
    return Err(pg_error(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "payment `field` must equal `payment.transaction`",
    ));
  }
  let _ = plane
    .publish_payment(identity, org_id, month, &payment, budget)
    .await
    .map_err(admin_err_diag)?;
  let encoded = sonic_rs::to_string(&payment).map_err(|err| admin_err_diag(err.into()))?;
  Ok(vec![
    OwnedDatum::Int8(org_id.get() as i64),
    OwnedDatum::Int4(month as i32),
    OwnedDatum::Text(field_str.into()),
    OwnedDatum::Text(encoded.into()),
  ])
}
