//! Billing, usage, and payment writes routed from `anydb.{usage,bill,payment}` DML.

use anydb_admin_core::{
  AdminIdentity, Bill, BillAdminSpi, OrgAdminSpi, Payment, TiKvAdminPlane, UsageAdminSpi,
  UsageField, UsageReading,
};
use anydb_admin_core::spi::{BillPublishReq, UsageKeyReq, UsagePendingReq};
use anydb_base::{DatabaseId, EngineKind, OrgId, OwnedDatum, TimeoutBudget};
use anydb_kv::KvClient;
use anydb_org::{BillingResource, DbReceipt, DbRequest};
use anydb_pg_err::{PgDiag, SQLSTATE_INVALID_PARAMETER_VALUE};
use anydb_pg_proto::{PgResult, pg_error};
use serde::Deserialize;

use super::{
  admin_err_diag,
  ast::{ScalarVal, find_col, require_col},
};

/// Page size used when scanning the trusted billing resource directory.
const BILLING_PAGE_LIMIT: u32 = 256;

/// Single parsed payload of an `anydb.usage` value.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UsageWriteJson {
  #[serde(default)]
  pending: bool,
  name: Option<String>,
  source: Option<u64>,
  binding: Option<u64>,
  namespace: Option<u64>,
  ticket: Option<u64>,
  share_li: Option<Vec<(u64, UsageReading)>>,
}

fn parse_field(raw: &str) -> PgResult<UsageField> {
  UsageField::parse(raw).ok_or_else(|| {
    pg_error(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      format!("invalid usage/bill field `{raw}`; expected `<engine>:<db_id>`"),
    )
  })
}

struct BillingTarget<'a> {
  org_id: OrgId,
  month: u32,
  field_str: &'a str,
  uf: &'a UsageField,
}

struct PaymentTarget<'a> {
  org_id: OrgId,
  month: u32,
  field_str: &'a str,
}

/// Finds one persisted directory entry for the exact organization, engine and
/// database identifiers.
async fn find_billing_resource<B: KvClient + Clone + 'static>(
  plane: &TiKvAdminPlane<B>,
  org_id: OrgId,
  engine_kind: EngineKind,
  db_id: DatabaseId,
  budget: TimeoutBudget,
) -> PgResult<BillingResource> {
  let mut after = None;
  loop {
    let page = plane
      .org_store()
      .list_billing_resource_li(after, BILLING_PAGE_LIMIT, budget)
      .await
      .map_err(|err| admin_err_diag(err.into()))?;
    if let Some(entry) = page.entry_li.into_iter().find(|entry| {
      entry.org_id == org_id && entry.db_id == db_id && entry.engine == engine_kind
    }) {
      return Ok(entry);
    }
    match page.next_after {
      Some(cursor) => after = Some(cursor),
      None => break,
    }
  }
  Err(pg_error(
    SQLSTATE_INVALID_PARAMETER_VALUE,
    "database is not provisioned in the directory",
  ))
}

/// Loads the authoritative persisted database receipt for usage publication.
async fn trusted_db_receipt<B: KvClient + Clone + 'static>(
  plane: &TiKvAdminPlane<B>,
  identity: &AdminIdentity,
  org_id: OrgId,
  engine_kind: EngineKind,
  db_id: DatabaseId,
  budget: TimeoutBudget,
) -> PgResult<DbReceipt> {
  let entry = find_billing_resource(plane, org_id, engine_kind, db_id, budget).await?;
  let req = DbRequest {
    source: entry.source,
    binding: entry.binding,
    namespace: entry.namespace,
    ticket: entry.ticket,
  };
  let receipt = plane
    .db_get(identity, req, budget)
    .await
    .map_err(admin_err_diag)?
    .ok_or_else(|| {
      pg_error(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        "database receipt is not published",
      )
    })?;
  let reservation = &receipt.resource.reservation;
  if receipt.resource.db_id != db_id
    || reservation.org_id != org_id
    || reservation.engine != engine_kind
    || reservation.token != entry.generation
    || reservation.source != entry.source
    || reservation.binding != entry.binding
    || reservation.namespace != entry.namespace
    || reservation.ticket != entry.ticket
  {
    return Err(pg_error(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "database receipt does not match the directory",
    ));
  }
  Ok(receipt)
}

fn check_optional<T: Copy + PartialEq>(field: &str, given: Option<T>, trusted: T) -> PgResult<()> {
  if let Some(value) = given
    && value != trusted
  {
    return Err(pg_error(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      format!("usage `{field}` does not match the database directory"),
    ));
  }
  Ok(())
}

pub(super) async fn exec_usage_write<B: KvClient + Clone + 'static>(
  plane: &TiKvAdminPlane<B>,
  identity: &AdminIdentity,
  pair_li: &[(String, ScalarVal)],
  budget: TimeoutBudget,
) -> PgResult<Vec<OwnedDatum>> {
  let org_val = require_col(pair_li, "org_id")?.as_u64()?;
  let org_id = OrgId::new(org_val);
  let month = require_col(pair_li, "month")?.as_u32()?;
  let user_col = find_col(pair_li, "user_id").and_then(|v| match v {
    ScalarVal::Null => None,
    _ => Some(v),
  });
  let field_str = require_col(pair_li, "field")?.as_str()?;
  let value_str = require_col(pair_li, "value")?.as_str()?;
  let uf = parse_field(field_str)?;

  if user_col.is_some() {
    return Err(usage_user_scope_err());
  }
  write_usage(
    plane,
    identity,
    BillingTarget {
      org_id,
      month,
      field_str,
      uf: &uf,
    },
    value_str,
    budget,
  )
  .await
}

pub(super) async fn exec_usage_update<B: KvClient + Clone + 'static>(
  plane: &TiKvAdminPlane<B>,
  identity: &AdminIdentity,
  where_pair_li: &[(String, ScalarVal)],
  set_pair_li: &[(String, ScalarVal)],
  budget: TimeoutBudget,
) -> PgResult<Option<Vec<OwnedDatum>>> {
  let org_id = OrgId::new(require_col(where_pair_li, "org_id")?.as_u64()?);
  let month = require_col(where_pair_li, "month")?.as_u32()?;
  let field_str = require_col(where_pair_li, "field")?.as_str()?;
  let value_str = require_col(set_pair_li, "value")?.as_str()?;
  let user_col = find_col(where_pair_li, "user_id").and_then(|v| match v {
    ScalarVal::Null => None,
    _ => Some(v),
  });
  let uf = parse_field(field_str)?;
  if user_col.is_some() {
    return Err(usage_user_scope_err());
  }
  let exists = plane
    .get_usage_manifest(UsageKeyReq {
      identity,
      org_id: Some(org_id),
      month,
      engine: uf.engine,
      db_id: uf.db_id,
      budget,
    })
    .await
    .map_err(admin_err_diag)?
    .is_some();
  if !exists {
    return Ok(None);
  }
  write_usage(
    plane,
    identity,
    BillingTarget {
      org_id,
      month,
      field_str,
      uf: &uf,
    },
    value_str,
    budget,
  )
  .await
  .map(Some)
}

fn usage_user_scope_err() -> Box<PgDiag> {
  pg_error(
    SQLSTATE_INVALID_PARAMETER_VALUE,
    "confirmed per-user details must be published at database scope (user_id NULL) via share_li",
  )
}

async fn write_usage<B: KvClient + Clone + 'static>(
  plane: &TiKvAdminPlane<B>,
  identity: &AdminIdentity,
  target: BillingTarget<'_>,
  value_str: &str,
  budget: TimeoutBudget,
) -> PgResult<Vec<OwnedDatum>> {
  let BillingTarget {
    org_id,
    month,
    field_str,
    uf,
  } = target;
  identity.require_platform().map_err(admin_err_diag)?;

  let payload: UsageWriteJson =
    sonic_rs::from_str(value_str).map_err(|err| admin_err_diag(err.into()))?;

  let db_view = plane
    .db_view(identity, uf.db_id, budget)
    .await
    .map_err(admin_err_diag)?
    .ok_or_else(|| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, "database not found"))?;
  if db_view.org_id != org_id.get() || db_view.engine != uf.engine {
    return Err(pg_error(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "database does not belong to the target organization or engine",
    ));
  }

  if payload.pending {
    if payload.share_li.is_some()
      || payload.binding.is_some()
      || payload.namespace.is_some()
      || payload.ticket.is_some()
    {
      return Err(pg_error(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        "pending usage payload must not carry confirmed fields",
      ));
    }
    let name = payload
      .name
      .as_deref()
      .filter(|name| !name.is_empty())
      .ok_or_else(|| {
        pg_error(
          SQLSTATE_INVALID_PARAMETER_VALUE,
          "pending usage payload requires database `name`",
        )
      })?;
    if name != db_view.name {
      return Err(pg_error(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        "usage name does not match the database directory",
      ));
    }
    let source = payload.source.filter(|source| *source != 0).ok_or_else(|| {
      pg_error(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        "pending usage payload requires a positive `source`",
      )
    })?;
    let org_view = plane
      .org_view(identity, org_id, budget)
      .await
      .map_err(admin_err_diag)?;
    if org_view.and_then(|view| view.source) != Some(source) {
      return Err(pg_error(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        "usage source does not match the organization binding",
      ));
    }
    plane
      .publish_pending_usage(UsagePendingReq {
        identity,
        org_id,
        month,
        engine: uf.engine,
        db_id: uf.db_id,
        name,
        source,
        budget,
      })
      .await
      .map_err(admin_err_diag)?;
  } else {
    let mut share_li = payload.share_li.ok_or_else(|| {
      pg_error(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        "confirmed usage payload requires `share_li`",
      )
    })?;
    let receipt = trusted_db_receipt(plane, identity, org_id, uf.engine, uf.db_id, budget).await?;
    let reservation = &receipt.resource.reservation;
    if let Some(name) = payload.name.as_deref()
      && name != reservation.name.as_str()
    {
      return Err(pg_error(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        "usage name does not match the database directory",
      ));
    }
    check_optional("source", payload.source, reservation.source)?;
    check_optional("binding", payload.binding, reservation.binding)?;
    check_optional("namespace", payload.namespace, reservation.namespace)?;
    check_optional("ticket", payload.ticket, reservation.ticket)?;
    share_li.sort_by_key(|(uid, _)| *uid);
    plane
      .publish_database_usage(identity, &receipt, month, &share_li, budget)
      .await
      .map_err(admin_err_diag)?;
  }

  let manifest = plane
    .get_usage_manifest(UsageKeyReq {
      identity,
      org_id: Some(org_id),
      month,
      engine: uf.engine,
      db_id: uf.db_id,
      budget,
    })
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
  pair_li: &[(String, ScalarVal)],
  budget: TimeoutBudget,
) -> PgResult<Vec<OwnedDatum>> {
  let org_id = OrgId::new(require_col(pair_li, "org_id")?.as_u64()?);
  let month = require_col(pair_li, "month")?.as_u32()?;
  let field_str = require_col(pair_li, "field")?.as_str()?;
  let value_str = require_col(pair_li, "value")?.as_str()?;
  let uf = parse_field(field_str)?;
  write_bill(
    plane,
    identity,
    BillingTarget {
      org_id,
      month,
      field_str,
      uf: &uf,
    },
    value_str,
    budget,
  )
  .await
}

pub(super) async fn exec_bill_update<B: KvClient + Clone + 'static>(
  plane: &TiKvAdminPlane<B>,
  identity: &AdminIdentity,
  where_pair_li: &[(String, ScalarVal)],
  set_pair_li: &[(String, ScalarVal)],
  budget: TimeoutBudget,
) -> PgResult<Option<Vec<OwnedDatum>>> {
  let org_id = OrgId::new(require_col(where_pair_li, "org_id")?.as_u64()?);
  let month = require_col(where_pair_li, "month")?.as_u32()?;
  let field_str = require_col(where_pair_li, "field")?.as_str()?;
  let value_str = require_col(set_pair_li, "value")?.as_str()?;
  let uf = parse_field(field_str)?;
  // A stale bill may fail validation against a newer usage manifest while the
  // row still exists; only a successful miss means UPDATE matched no row.
  let exists = !matches!(
    plane
      .get_bill(UsageKeyReq {
        identity,
        org_id: Some(org_id),
        month,
        engine: uf.engine,
        db_id: uf.db_id,
        budget,
      })
      .await,
    Ok(None)
  );
  if !exists {
    return Ok(None);
  }
  write_bill(
    plane,
    identity,
    BillingTarget {
      org_id,
      month,
      field_str,
      uf: &uf,
    },
    value_str,
    budget,
  )
  .await
  .map(Some)
}

async fn write_bill<B: KvClient + Clone + 'static>(
  plane: &TiKvAdminPlane<B>,
  identity: &AdminIdentity,
  target: BillingTarget<'_>,
  value_str: &str,
  budget: TimeoutBudget,
) -> PgResult<Vec<OwnedDatum>> {
  let BillingTarget {
    org_id,
    month,
    field_str,
    uf,
  } = target;
  let bill: Bill = sonic_rs::from_str(value_str).map_err(|err| admin_err_diag(err.into()))?;
  let _ = plane
    .publish_bill(BillPublishReq {
      identity,
      org_id,
      month,
      engine: uf.engine,
      db_id: uf.db_id,
      bill: &bill,
      budget,
    })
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
  pair_li: &[(String, ScalarVal)],
  budget: TimeoutBudget,
) -> PgResult<Vec<OwnedDatum>> {
  let org_id = OrgId::new(require_col(pair_li, "org_id")?.as_u64()?);
  let month = require_col(pair_li, "month")?.as_u32()?;
  let field_str = require_col(pair_li, "field")?.as_str()?;
  let value_str = require_col(pair_li, "value")?.as_str()?;
  write_payment(
    plane,
    identity,
    PaymentTarget {
      org_id,
      month,
      field_str,
    },
    value_str,
    budget,
  )
  .await
}

pub(super) async fn exec_payment_update<B: KvClient + Clone + 'static>(
  plane: &TiKvAdminPlane<B>,
  identity: &AdminIdentity,
  where_pair_li: &[(String, ScalarVal)],
  set_pair_li: &[(String, ScalarVal)],
  budget: TimeoutBudget,
) -> PgResult<Option<Vec<OwnedDatum>>> {
  let org_id = OrgId::new(require_col(where_pair_li, "org_id")?.as_u64()?);
  let month = require_col(where_pair_li, "month")?.as_u32()?;
  let field_str = require_col(where_pair_li, "field")?.as_str()?;
  let value_str = require_col(set_pair_li, "value")?.as_str()?;
  let exists = plane
    .get_payment(identity, Some(org_id), month, field_str, budget)
    .await
    .map_err(admin_err_diag)?
    .is_some();
  if !exists {
    return Ok(None);
  }
  write_payment(
    plane,
    identity,
    PaymentTarget {
      org_id,
      month,
      field_str,
    },
    value_str,
    budget,
  )
  .await
  .map(Some)
}

async fn write_payment<B: KvClient + Clone + 'static>(
  plane: &TiKvAdminPlane<B>,
  identity: &AdminIdentity,
  target: PaymentTarget<'_>,
  value_str: &str,
  budget: TimeoutBudget,
) -> PgResult<Vec<OwnedDatum>> {
  let PaymentTarget {
    org_id,
    month,
    field_str,
  } = target;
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
