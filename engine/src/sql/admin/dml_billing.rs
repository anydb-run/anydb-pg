//! Usage writes routed from `anydb.usage` DML.

use anydb_admin_core::{
  AdminIdentity, OrgAdminSpi, TiKvAdminPlane, UsageAdminSpi, UsageField, UsageReading,
  spi::{UsageKeyReq, UsagePendingReq},
};
use anydb_base::{DatabaseId, EngineKind, OrgId, OwnedDatum, TimeoutBudget};
use anydb_kv::KvClient;
use anydb_org::{
  BillingResource, DbInstall, DbReceipt, DbReservation, Error as OrgError,
};
use anydb_pg_err::{PgDiag, SQLSTATE_INVALID_PARAMETER_VALUE};
use anydb_pg_proto::{PgResult, pg_error};
use serde::Deserialize;

use super::{
  admin_err_diag,
  ast::{ScalarVal, find_col, require_col},
};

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

/// Maps one org directory point-lookup failure to the SQL validation surface
/// expected by `anydb.usage` writes.
fn billing_resource_err(err: OrgError) -> Box<PgDiag> {
  match err {
    OrgError::ProvisionPending => pg_error(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "database install record is pending or malformed",
    ),
    OrgError::CorruptValue => pg_error(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "database install record does not match the directory",
    ),
    OrgError::CorruptKey => pg_error(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "database binding does not match the organization",
    ),
    OrgError::UnknownOrg => pg_error(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "organization is not present in the directory",
    ),
    OrgError::Retired => pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, "database is retired"),
    other => admin_err_diag(other.into()),
  }
}

/// Finds one persisted directory entry for the exact organization, engine and
/// database identifiers using one anydb_org snapshot point lookup.
async fn find_billing_resource<B: KvClient + Clone + 'static>(
  plane: &TiKvAdminPlane<B>,
  org_id: OrgId,
  engine_kind: EngineKind,
  db_id: DatabaseId,
  budget: TimeoutBudget,
) -> PgResult<BillingResource> {
  let resource = plane
    .org_store()
    .get_billing_resource(org_id, db_id, budget)
    .await
    .map_err(billing_resource_err)?
    .ok_or_else(|| {
      pg_error(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        "database is not provisioned in the directory",
      )
    })?;
  if resource.engine != engine_kind {
    return Err(pg_error(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "database does not belong to the requested engine",
    ));
  }
  if resource.retired {
    return Err(pg_error(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "database is retired",
    ));
  }
  Ok(resource)
}

/// Rebuilds the trusted database receipt from one verified billing resource.
fn billing_receipt(resource: BillingResource) -> DbReceipt {
  let BillingResource {
    org_id,
    org_name,
    db_id,
    engine,
    name,
    namespace,
    source,
    binding,
    ticket,
    generation,
    user_id,
    role_id,
    retired: _,
  } = resource;
  let job = DbInstall {
    reservation: DbReservation {
      org_id,
      token: generation,
      engine,
      name,
      source,
      binding,
      namespace,
      ticket,
    },
    db_id,
    user_id,
    role_id,
    ready: true,
  };
  let login = job.physical_name();
  DbReceipt {
    resource: job,
    org_name,
    login,
  }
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

  if payload.pending {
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
    let source = payload
      .source
      .filter(|source| *source != 0)
      .ok_or_else(|| {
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
    let resource = find_billing_resource(plane, org_id, uf.engine, uf.db_id, budget).await?;
    if let Some(name) = payload.name.as_deref()
      && name != resource.name.as_str()
    {
      return Err(pg_error(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        "usage name does not match the database directory",
      ));
    }
    let receipt = billing_receipt(resource);
    let reservation = &receipt.resource.reservation;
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
