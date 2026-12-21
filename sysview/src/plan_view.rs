//! Planner-facing view of the static system catalog.
//!
//! [`RELATION_LI`](crate::RELATION_LI) is the single source of truth for
//! PostgreSQL virtual relations. [`virtual_relation`] materializes one of those
//! specs as the [`TableSnapshot`] the shared planner resolves names through,
//! and [`PgSysCatalog`] injects it through the `anydb_plan` SPI. Keeping the
//! definitions here leaves `sql/plan` free of PostgreSQL catalog tables.

use core::num::NonZeroU32;

use anydb_base::{ColId, RoleId, SchemaId, TableId, TierPolicy};
use anydb_catalog::{ColumnMeta, ConstraintMeta, FIRST_USER_OID, ReplicaIdentity, TableMeta};
use anydb_plan::{OFFLINE_DB_ID, OFFLINE_ORG_ID, SysCatalogProvider, TableSnapshot};
use anydb_sql_dialect::SysViewProviderSpi;

use crate::{
  ANYDB_SCHEMA, ANYDB_SCHEMA_ID, CRON_SCHEMA, CRON_SCHEMA_ID, INFORMATION_SCHEMA,
  INFORMATION_SCHEMA_ID, PG_CATALOG,
  PG_CATALOG_SCHEMA_ID, is_admin_view, is_billing_view, is_org_scope_view, is_readonly_system_id,
  is_system_schema, relation_in, system_schema_of,
};

/// Base logical table identifier assigned to a synthesized relation.
const VIRTUAL_TABLE_BASE: u64 = 9_000_000;
/// First constraint OID reserved for virtual `NOT NULL` constraints.
const VIRTUAL_CONSTRAINT_BASE: u32 = 100_000;
/// Column stride of one relation's virtual constraint OID block.
const VIRTUAL_CONSTRAINT_STRIDE: u32 = 64;

/// Builds one synthesized system relation from the static registry.
pub fn virtual_relation(schema: &str, name: &str) -> Option<TableSnapshot> {
  let spec = relation_in(schema, name)?;
  let schema_id = if spec.schema.eq_ignore_ascii_case(PG_CATALOG) {
    PG_CATALOG_SCHEMA_ID
  } else if spec.schema.eq_ignore_ascii_case(INFORMATION_SCHEMA) {
    INFORMATION_SCHEMA_ID
  } else if spec.schema.eq_ignore_ascii_case(ANYDB_SCHEMA) {
    ANYDB_SCHEMA_ID
  } else if spec.schema.eq_ignore_ascii_case(CRON_SCHEMA) {
    CRON_SCHEMA_ID
  } else {
    return None;
  };
  let table_id = TableId::new(VIRTUAL_TABLE_BASE.saturating_add(u64::from(spec.oid)));
  let mut column_li = Vec::with_capacity(spec.col_li.len());
  let mut constraint_li = Vec::new();
  for (index, col) in spec.col_li.iter().enumerate() {
    let col_id = ColId::new(u32::try_from(index + 1).ok()?);
    let mut column = ColumnMeta::new(col_id, col.name, col.sql_type);
    column.not_null = col.not_null;
    if col.not_null {
      let con_oid = FIRST_USER_OID
        .saturating_add(VIRTUAL_CONSTRAINT_BASE)
        .saturating_add(spec.oid.saturating_mul(VIRTUAL_CONSTRAINT_STRIDE))
        .saturating_add(col_id.get());
      constraint_li.push(ConstraintMeta::not_null(
        &format!("{}_{}_not_null", spec.name, col.name),
        NonZeroU32::new(con_oid)?,
        vec![col_id],
      ));
    }
    column_li.push(column);
  }
  let meta = TableMeta {
    org_id: OFFLINE_ORG_ID,
    db_id: OFFLINE_DB_ID,
    schema_id,
    table_id,
    name: spec.name.into(),
    pg_oid: spec.oid,
    phys_table_id: table_id.get() as i64,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li,
    constraint_li,
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  };
  Some(TableSnapshot::from_meta(meta))
}

/// Zero-cost provider injected into the shared planner for PostgreSQL.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PgSysCatalog;

impl SysViewProviderSpi for PgSysCatalog {
  fn is_system_schema(schema: &str) -> bool {
    is_system_schema(schema)
  }

  fn implicit_system_schema() -> Option<&'static str> {
    Some(PG_CATALOG)
  }

  fn system_schema_id() -> SchemaId {
    PG_CATALOG_SCHEMA_ID
  }

  fn system_schema_name() -> &'static str {
    PG_CATALOG
  }

  fn system_schema_of(schema: &str) -> Option<SchemaId> {
    system_schema_of(schema)
  }

  fn system_schema_name_of(schema: &str) -> Option<&'static str> {
    if schema.eq_ignore_ascii_case(PG_CATALOG) {
      Some(PG_CATALOG)
    } else if schema.eq_ignore_ascii_case(INFORMATION_SCHEMA) {
      Some(INFORMATION_SCHEMA)
    } else if schema.eq_ignore_ascii_case(ANYDB_SCHEMA) {
      Some(ANYDB_SCHEMA)
    } else if schema.eq_ignore_ascii_case(CRON_SCHEMA) {
      Some(CRON_SCHEMA)
    } else {
      None
    }
  }

  fn system_schema_name_of_id(schema_id: SchemaId) -> Option<&'static str> {
    if schema_id == PG_CATALOG_SCHEMA_ID {
      Some(PG_CATALOG)
    } else if schema_id == INFORMATION_SCHEMA_ID {
      Some(INFORMATION_SCHEMA)
    } else if schema_id == ANYDB_SCHEMA_ID {
      Some(ANYDB_SCHEMA)
    } else if schema_id == CRON_SCHEMA_ID {
      Some(CRON_SCHEMA)
    } else {
      None
    }
  }

  fn is_system_relation(schema: &str, name: &str) -> bool {
    relation_in(schema, name).is_some()
  }

  fn is_billing_view(view_id: u32) -> bool {
    is_billing_view(view_id)
  }

  fn is_org_scope_view(view_id: u32) -> bool {
    is_org_scope_view(view_id)
  }

  fn is_readonly_system_id(id: u32) -> bool {
    is_readonly_system_id(id) || is_billing_view(id) || is_admin_view(id)
  }

  fn is_typeof_fn(name: &str) -> bool {
    name.eq_ignore_ascii_case("pg_typeof") || name.eq_ignore_ascii_case("typeof")
  }
}

impl SysCatalogProvider for PgSysCatalog {
  fn relation(schema: &str, name: &str) -> Option<TableSnapshot> {
    virtual_relation(schema, name)
  }
}
