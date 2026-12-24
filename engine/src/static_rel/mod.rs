//! R14 native isomorphic static table mounting, schema translation, and policy checks.
//!
//! All reserved static `TableSchema` descriptors (`anydb_rel_sys` core tables,
//! PG `database_ext` table ID 22, and any registered `ServerModule` schemas)
//! are mounted natively in the PostgreSQL `anydb` schema with `hidden_col_li`
//! filtered out. `cron.job` and `cron.job_run_details` are mounted as SQL
//! `VIEW`s over `anydb.cron_job` and `anydb.cron_run`.

use anydb_base::{JsonbDoc, SqlArray};
use anydb_spi_rel::{ColumnMeta as AnydbSpiRelColumnMeta, IndexKind, IndexState};
use anydb_spi_type::{
  ArrayRef, DatabaseId as AnydbSpiTypeDatabaseId, Datum as SpiDatum, DecimalRef, InetAddr,
  JsonbRef, OrgId as AnydbSpiTypeOrgId, OwnedArray, OwnedDecimal, OwnedJsonb,
  SqlType as AnydbSpiTypeSqlType,
};
use ipnet::{IpNet, Ipv4Net, Ipv6Net};
mod dml;
mod scan;

use core::num::NonZeroU32;

use anydb_base::{
  DatabaseId, OrgId, RoleId, SqlType, StorageTier, TableId, TierPolicy, TierWritePolicy,
};
use anydb_catalog::{
  ColumnMeta, ConstraintKind, ConstraintMeta, GeneratedKind, ReplicaIdentity, SchemaState,
  TableMeta,
};
use anydb_pg_err::SQLSTATE_INSUFFICIENT_PRIVILEGE;
use anydb_pg_proto::{PgResult, pg_error};
use anydb_pg_sysview::{ANYDB_SCHEMA_ID, CRON_SCHEMA_ID};
use anydb_plan::{TableSnapshot, ViewColumn, ViewMeta};
use anydb_rel_sys::CONTROL_PLANE_SCHEMA_LI;
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{
  RelCatalog, StaticHandleLayout, TableKind as RelTableKind, TableMeta as RelTableMeta,
  TableSchema, WritePolicy,
};
use anydb_spi_tenant::{SessionIdentity, sys_table_id};
use anydb_spi_type::{SchemaId, SchemaVer, TenantId};
use anydb_store::KvRelEngine;
pub(crate) use dml::try_run_static_dml;
use hipstr::LocalHipStr;
pub(crate) use scan::{StaticRowChunkSource, StaticScanMap, preload_static_scans};

use crate::{database_ext::PG_STATIC_SCHEMA_LI, engine::ViewEntry};

/// Reserved view OID for `cron.job` (`SELECT ... FROM anydb.cron_job`).
pub(crate) const CRON_JOB_VIEW_ID: u32 = 16_100;
/// Reserved view OID for `cron.job_run_details` (`SELECT ... FROM anydb.cron_run`).
pub(crate) const CRON_RUN_DETAILS_VIEW_ID: u32 = 16_101;
/// Base PG OID offset reserved for static control-plane tables (`12_001..=16_095`).
const STATIC_OID_BASE: u32 = 12_000;

/// Registry of all compiled static table schemas mounted by this engine.
#[derive(Clone)]
pub(crate) struct StaticSchemaRegistry {
  schema_li: Vec<&'static TableSchema>,
}

impl Default for StaticSchemaRegistry {
  fn default() -> Self {
    Self::new(&[])
  }
}

impl StaticSchemaRegistry {
  /// Builds the registry with core `anydb_rel_sys`, PG `database_ext`, and optional module schemas.
  pub(crate) fn new(extra_li: &[&'static [TableSchema]]) -> Self {
    let mut schema_li =
      Vec::with_capacity(CONTROL_PLANE_SCHEMA_LI.len() + PG_STATIC_SCHEMA_LI.len() + 24);
    for schema in CONTROL_PLANE_SCHEMA_LI {
      push_unique_schema(&mut schema_li, schema);
    }
    for schema in PG_STATIC_SCHEMA_LI {
      push_unique_schema(&mut schema_li, schema);
    }
    for slice in extra_li {
      for schema in *slice {
        push_unique_schema(&mut schema_li, schema);
      }
    }
    Self { schema_li }
  }

  /// Appends individual static schema references (e.g. from `ServerModuleSet::static_schema_li()`).
  pub(crate) fn register_refs(&mut self, refs: &[&'static TableSchema]) {
    for &schema in refs {
      push_unique_schema(&mut self.schema_li, schema);
    }
  }

  /// Returns all registered static schemas in deterministic order.
  #[inline]
  pub(crate) fn as_slice(&self) -> &[&'static TableSchema] {
    &self.schema_li
  }

  /// Looks up a static schema by [`TableId`].
  #[inline]
  pub(crate) fn get(&self, table_id: TableId) -> Option<&'static TableSchema> {
    self
      .schema_li
      .iter()
      .copied()
      .find(|schema| schema.table_id.get() == table_id.get())
  }

  /// Mounts every static schema into `rel` for direct `KvRelTxn` reads and writes.
  pub(crate) fn mount_into_rel_engine<B: KvStore + Clone>(&self, rel: &KvRelEngine<B>) {
    for &schema in &self.schema_li {
      rel.register_static_table(schema);
      rel.register_table(to_rel_table_meta(schema));
    }
    let _ = Self::principal_pg_schema(rel);
  }

  /// Consumes `principal_pg` (table ID 11) via [`RelCatalog::static_schema`].
  #[inline]
  pub(crate) fn principal_pg_schema<C: RelCatalog>(catalog: &C) -> Option<&'static TableSchema> {
    catalog.static_schema(sys_table_id::PRINCIPAL_PG)
  }
}

fn push_unique_schema(out: &mut Vec<&'static TableSchema>, schema: &'static TableSchema) {
  if !out
    .iter()
    .any(|existing| existing.table_id == schema.table_id)
  {
    out.push(schema);
  }
}

/// Converts a static [`TableSchema`] to an [`anydb_spi_rel::TableMeta`] for `KvRelEngine`.
pub(crate) fn to_rel_table_meta(schema: &'static TableSchema) -> RelTableMeta {
  use std::borrow::Cow;
  let column_li = schema
    .col_li
    .iter()
    .map(|col| {
      let mut meta = AnydbSpiRelColumnMeta::new(col.col_id, Cow::Borrowed(col.name), col.ty);
      meta.not_null = col.not_null;
      meta
    })
    .collect();
  RelTableMeta {
    org_id: AnydbSpiTypeOrgId::new(1),
    db_id: AnydbSpiTypeDatabaseId::new(0),
    schema_id: SchemaId::new(0),
    table_id: schema.table_id,
    name: schema.name.to_owned(),
    kind: RelTableKind::Static,
    version: SchemaVer::new(1),
    handle: schema.handle.to_handle_layout(),
    shard_by: schema.shard_by.to_vec(),
    colocation_group: None,
    column_li,
    index_li: schema
      .index_li
      .iter()
      .map(|idx| anydb_spi_rel::IndexMeta {
        index_id: idx.index_id,
        name: idx.name.to_owned(),
        key_col_li: idx.key_col_li.to_vec(),
        include_col_li: idx.include_col_li.to_vec(),
        unique: idx.unique,
        kind: match idx.kind_tag {
          1 => IndexKind::Gin { raw: Vec::new() },
          2 => IndexKind::Hnsw { raw: Vec::new() },
          _ => IndexKind::BTree,
        },
        state: IndexState::Public,
        expr_raw: None,
        null_not_distinct: false,
        pred_raw: None,
      })
      .collect(),
    partition: None,
    rls: false,
    force_rls: false,
  }
}

/// Converts a zero-dependency `anydb_spi_type::SqlType` into `anydb_base::SqlType`.
#[inline]
pub(crate) const fn spi_to_base_sql_type(ty: anydb_spi_type::SqlType) -> SqlType {
  match SqlType::from_type_id(ty.type_id()) {
    Some(base) => base,
    None => SqlType::Unknown,
  }
}

/// Converts `anydb_base::SqlType` into zero-dependency `anydb_spi_type::SqlType`.
#[inline]
pub(crate) const fn base_to_spi_sql_type(ty: SqlType) -> anydb_spi_type::SqlType {
  match AnydbSpiTypeSqlType::from_type_id(ty.type_id()) {
    Some(spi) => spi,
    None => AnydbSpiTypeSqlType::Unknown,
  }
}

/// Converts a borrowed zero-copy `anydb_spi_type::Datum` into `anydb_base::OwnedDatum`.
pub(crate) fn spi_datum_to_base(datum: SpiDatum<'_>) -> anydb_base::OwnedDatum {
  use anydb_base::{CompactI128, CompactU128, OwnedDatum as B, SqlInterval};
  use anydb_spi_type::Datum as S;
  use uuid::Uuid;
  match datum {
    S::Null => B::Null,
    S::Bool(v) => B::Bool(v),
    S::Int1(v) => B::Int1(v),
    S::Uint1(v) => B::Uint1(v),
    S::Int2(v) => B::Int2(v),
    S::Uint2(v) => B::Uint2(v),
    S::Int4(v) => B::Int4(v),
    S::Uint4(v) => B::Uint4(v),
    S::Int8(v) => B::Int8(v),
    S::Uint8(v) => B::Uint8(v),
    S::Int128(v) => B::Int128(CompactI128::new(v.get())),
    S::Uint128(v) => B::Uint128(CompactU128::new(v.get())),
    S::Float4(v) => B::Float4(v),
    S::Float8(v) => B::Float8(v),
    S::Text(v) => B::Text(v.into()),
    S::Bytea(v) => B::Bytea(v.into()),
    S::Uuid(v) => B::Uuid(Uuid::from_bytes(v.0)),
    S::Timestamp(v) => B::timestamp_micros(v).unwrap_or(B::Null),
    S::Date(v) => B::Date(v),
    S::Time(v) => B::Time(v),
    S::TimeTz(t, z) => B::TimeTz(t, z),
    S::Interval(i) => B::Interval(SqlInterval {
      month: i.month,
      day: i.day,
      micro: i.micro,
    }),
    S::Vector(v) => B::Vector(v.to_vec()),
    S::Oid(v) => B::Oid(v),
    S::Jsonb(v) => JsonbDoc::from_vec(v.as_bytes().to_vec()).map_or(B::Null, B::Jsonb),
    S::Inet(v) => match v {
      InetAddr::V4 { addr, prefix } => {
        Ipv4Net::new(addr.into(), prefix).map_or(B::Null, |net| B::Inet(net.into()))
      }
      InetAddr::V6 { addr, prefix } => {
        Ipv6Net::new(addr.into(), prefix).map_or(B::Null, |net| B::Inet(net.into()))
      }
    },
    S::Numeric(v) => anydb_tuple::decode_decimal(v.as_bytes()).map_or(B::Null, B::Numeric),
    S::Array(v) => SqlArray::from_raw_bytes(v.as_bytes().to_vec().into()).map_or(B::Null, B::Array),
  }
}

/// Converts a zero-dependency `anydb_spi_type::OwnedDatum` into `anydb_base::OwnedDatum`.
pub(crate) fn spi_to_base_datum(datum: anydb_spi_type::OwnedDatum) -> anydb_base::OwnedDatum {
  use anydb_base::{CompactI128, CompactU128, OwnedDatum as B, SqlInterval};
  use anydb_spi_type::OwnedDatum as S;
  use uuid::Uuid;
  match datum {
    S::Null => B::Null,
    S::Bool(v) => B::Bool(v),
    S::Int1(v) => B::Int1(v),
    S::Uint1(v) => B::Uint1(v),
    S::Int2(v) => B::Int2(v),
    S::Uint2(v) => B::Uint2(v),
    S::Int4(v) => B::Int4(v),
    S::Uint4(v) => B::Uint4(v),
    S::Int8(v) => B::Int8(v),
    S::Uint8(v) => B::Uint8(v),
    S::Int128(v) => B::Int128(CompactI128::new(v.get())),
    S::Uint128(v) => B::Uint128(CompactU128::new(v.get())),
    S::Float4(v) => B::Float4(v),
    S::Float8(v) => B::Float8(v),
    S::Text(v) => B::Text(v.into_string().into()),
    S::Bytea(v) => B::Bytea(v.into_vec().into()),
    S::Uuid(v) => B::Uuid(Uuid::from_bytes(v.0)),
    S::Timestamp(v) => B::timestamp_micros(v).unwrap_or(B::Null),
    S::Date(v) => B::Date(v),
    S::Time(v) => B::Time(v),
    S::TimeTz(t, z) => B::TimeTz(t, z),
    S::Interval(i) => B::Interval(SqlInterval {
      month: i.month,
      day: i.day,
      micro: i.micro,
    }),
    S::Vector(v) => B::Vector(v.into_vec()),
    S::Oid(v) => B::Oid(v),
    S::Jsonb(v) => JsonbDoc::from_vec(v.as_bytes().to_vec()).map_or(B::Null, B::Jsonb),
    S::Inet(v) => match v {
      InetAddr::V4 { addr, prefix } => {
        Ipv4Net::new(addr.into(), prefix).map_or(B::Null, |net| B::Inet(net.into()))
      }
      InetAddr::V6 { addr, prefix } => {
        Ipv6Net::new(addr.into(), prefix).map_or(B::Null, |net| B::Inet(net.into()))
      }
    },
    S::Numeric(v) => anydb_tuple::decode_decimal(v.as_bytes()).map_or(B::Null, B::Numeric),
    S::Array(v) => SqlArray::from_raw_bytes(v.as_bytes().to_vec().into()).map_or(B::Null, B::Array),
  }
}

/// Borrows `anydb_base::OwnedDatum` zero-copy into `anydb_spi_type::Datum`.
///
/// Returns `None` only for `OwnedDatum::Numeric`, which requires encoding into
/// a caller-supplied temporary byte scratch buffer.
#[inline]
pub(crate) fn base_to_spi_datum_borrowed(datum: &anydb_base::OwnedDatum) -> Option<SpiDatum<'_>> {
  use anydb_base::OwnedDatum as B;
  use anydb_spi_type::{CompactI128, CompactU128, SqlInterval, UuidBytes};
  Some(match datum {
    B::Null => SpiDatum::Null,
    B::Bool(v) => SpiDatum::Bool(*v),
    B::Int1(v) => SpiDatum::Int1(*v),
    B::Uint1(v) => SpiDatum::Uint1(*v),
    B::Int2(v) => SpiDatum::Int2(*v),
    B::Uint2(v) => SpiDatum::Uint2(*v),
    B::Int4(v) => SpiDatum::Int4(*v),
    B::Uint4(v) => SpiDatum::Uint4(*v),
    B::Int8(v) => SpiDatum::Int8(*v),
    B::Uint8(v) => SpiDatum::Uint8(*v),
    B::Int128(v) => SpiDatum::Int128(CompactI128::from_i128(v.get())),
    B::Uint128(v) => SpiDatum::Uint128(CompactU128::from_u128(v.get())),
    B::Float4(v) => SpiDatum::Float4(*v),
    B::Float8(v) => SpiDatum::Float8(*v),
    B::Text(v) => SpiDatum::Text(v.as_str()),
    B::Bytea(v) => SpiDatum::Bytea(v.as_slice()),
    B::Uuid(v) => SpiDatum::Uuid(UuidBytes::new(*v.as_bytes())),
    B::Timestamp(v) => SpiDatum::Timestamp(v.as_microsecond()),
    B::Date(v) => SpiDatum::Date(*v),
    B::Time(v) => SpiDatum::Time(*v),
    B::TimeTz(t, z) => SpiDatum::TimeTz(*t, *z),
    B::Interval(i) => SpiDatum::Interval(SqlInterval {
      month: i.month,
      day: i.day,
      micro: i.micro,
    }),
    B::Vector(v) => SpiDatum::Vector(v.as_slice()),
    B::Oid(v) => SpiDatum::Oid(*v),
    B::Jsonb(v) => SpiDatum::Jsonb(JsonbRef::new(v.as_bytes())),
    B::Inet(v) => match v {
      IpNet::V4(net) => {
        InetAddr::v4(net.addr().octets(), net.prefix_len()).map_or(SpiDatum::Null, SpiDatum::Inet)
      }
      IpNet::V6(net) => {
        InetAddr::v6(net.addr().octets(), net.prefix_len()).map_or(SpiDatum::Null, SpiDatum::Inet)
      }
    },
    B::Numeric(_) => return None,
    B::Array(v) => SpiDatum::Array(ArrayRef::new(v.as_bytes())),
  })
}

/// Encodes any `OwnedDatum::Numeric` entries in `arg_li` into `numeric_scratch` and
/// returns `(arg_idx, start, end)` spans so the caller can populate borrowed [`SpiDatum`] views.
pub(crate) fn encode_base_numerics(
  arg_li: &[anydb_base::OwnedDatum],
  numeric_scratch: &mut Vec<u8>,
  span_li: &mut Vec<(usize, usize, usize)>,
) {
  numeric_scratch.clear();
  span_li.clear();
  for (idx, datum) in arg_li.iter().enumerate() {
    if let anydb_base::OwnedDatum::Numeric(dec) = datum {
      let start = numeric_scratch.len();
      if anydb_tuple::encode_decimal_value(dec, numeric_scratch).is_ok() {
        span_li.push((idx, start, numeric_scratch.len()));
      } else {
        numeric_scratch.truncate(start);
        span_li.push((idx, start, start));
      }
    }
  }
}

/// Builds borrowed [`SpiDatum`] views for `arg_li` into `out`, using `numeric_buf`
/// and `span_li` only when `OwnedDatum::Numeric` is present.
#[inline]
pub(crate) fn fill_borrowed_spi_args<'a>(
  arg_li: &'a [anydb_base::OwnedDatum],
  out: &mut [SpiDatum<'a>],
  numeric_buf: &'a [u8],
  span_li: &[(usize, usize, usize)],
) {
  debug_assert_eq!(arg_li.len(), out.len());
  let mut span_cursor = 0usize;
  for (idx, datum) in arg_li.iter().enumerate() {
    out[idx] = if let Some(borrowed) = base_to_spi_datum_borrowed(datum) {
      borrowed
    } else if let Some(&(span_idx, start, end)) = span_li.get(span_cursor)
      && span_idx == idx
    {
      span_cursor += 1;
      if start == end {
        SpiDatum::Null
      } else {
        SpiDatum::Numeric(DecimalRef::new(&numeric_buf[start..end]))
      }
    } else {
      SpiDatum::Null
    };
  }
}

/// Converts `anydb_base::OwnedDatum` into `anydb_spi_type::OwnedDatum`.
pub(crate) fn base_to_spi_datum(datum: anydb_base::OwnedDatum) -> anydb_spi_type::OwnedDatum {
  use anydb_base::OwnedDatum as B;
  use anydb_spi_type::{CompactI128, CompactU128, OwnedDatum as S, SqlInterval, UuidBytes};
  match datum {
    B::Null => S::Null,
    B::Bool(v) => S::Bool(v),
    B::Int1(v) => S::Int1(v),
    B::Uint1(v) => S::Uint1(v),
    B::Int2(v) => S::Int2(v),
    B::Uint2(v) => S::Uint2(v),
    B::Int4(v) => S::Int4(v),
    B::Uint4(v) => S::Uint4(v),
    B::Int8(v) => S::Int8(v),
    B::Uint8(v) => S::Uint8(v),
    B::Int128(v) => S::Int128(CompactI128::from_i128(v.get())),
    B::Uint128(v) => S::Uint128(CompactU128::from_u128(v.get())),
    B::Float4(v) => S::Float4(v),
    B::Float8(v) => S::Float8(v),
    B::Text(v) => S::Text(v.as_str().into()),
    B::Bytea(v) => S::Bytea(v.as_slice().into()),
    B::Uuid(v) => S::Uuid(UuidBytes::new(*v.as_bytes())),
    B::Timestamp(v) => S::Timestamp(v.as_microsecond()),
    B::Date(v) => S::Date(v),
    B::Time(v) => S::Time(v),
    B::TimeTz(t, z) => S::TimeTz(t, z),
    B::Interval(i) => S::Interval(SqlInterval {
      month: i.month,
      day: i.day,
      micro: i.micro,
    }),
    B::Vector(v) => S::Vector(v.into_boxed_slice()),
    B::Oid(v) => S::Oid(v),
    B::Jsonb(v) => S::Jsonb(OwnedJsonb::from(v.as_bytes().to_vec())),
    B::Inet(v) => match v {
      IpNet::V4(net) => {
        InetAddr::v4(net.addr().octets(), net.prefix_len()).map_or(S::Null, S::Inet)
      }
      IpNet::V6(net) => {
        InetAddr::v6(net.addr().octets(), net.prefix_len()).map_or(S::Null, S::Inet)
      }
    },
    B::Numeric(v) => {
      let mut raw = Vec::new();
      if anydb_tuple::encode_decimal_value(&v, &mut raw).is_ok() {
        S::Numeric(OwnedDecimal::from(raw))
      } else {
        S::Null
      }
    }
    B::Array(v) => S::Array(OwnedArray::from(v.as_bytes().to_vec())),
  }
}

/// Converts a static [`TableSchema`] into a PG [`TableMeta`] mounted under `anydb`,
/// automatically filtering out every column listed in `schema.hidden_col_li`.
pub(crate) fn to_pg_table_meta(
  schema: &TableSchema,
  org_id: OrgId,
  db_id: DatabaseId,
) -> TableMeta {
  use anydb_base::ColId;
  let pg_oid = STATIC_OID_BASE.saturating_add(schema.table_id.get() as u32);
  let mut column_li = Vec::with_capacity(schema.col_li.len());
  for col in schema.col_li {
    if schema.is_hidden(col.col_id) {
      continue;
    }
    column_li.push(ColumnMeta {
      col_id: ColId::new(col.col_id.get()),
      name: LocalHipStr::from(col.name),
      pg_type: spi_to_base_sql_type(col.ty),
      elem_type: None,
      typmod: -1,
      not_null: col.not_null,
      default_val: None,
      missing_val: None,
      attgenerated: GeneratedKind::None,
      dropped: false,
      enum_type_oid: None,
      state: SchemaState::Public,
      has_non_finite_numeric: false,
    });
  }
  let pk_cols: Vec<ColId> = match schema.handle {
    StaticHandleLayout::RowId => Vec::new(),
    StaticHandleLayout::IntPk(cid) => (!schema.is_hidden(cid))
      .then_some(ColId::new(cid.get()))
      .into_iter()
      .collect(),
    StaticHandleLayout::CommonPk(cids) => cids
      .iter()
      .copied()
      .filter(|cid| !schema.is_hidden(*cid))
      .map(|cid| ColId::new(cid.get()))
      .collect(),
  };
  let mut constraint_li = Vec::new();
  if !pk_cols.is_empty()
    && let Some(con_oid) = NonZeroU32::new(pg_oid)
  {
    constraint_li.push(ConstraintMeta {
      name: LocalHipStr::from(format!("{}_pkey", schema.name)),
      pg_oid: con_oid,
      kind: ConstraintKind::PrimaryKey,
      conenforced: true,
      convalidated: true,
      conperiod: false,
      col_li: pk_cols,
      expr_raw: None,
    });
  }
  let write_policy = match schema.write_policy {
    WritePolicy::ControlledDirect => TierWritePolicy::ReadWrite,
    WritePolicy::ReadOnly | WritePolicy::ControlPlaneOnly => TierWritePolicy::ReadOnly,
  };
  let tier_policy = TierPolicy {
    tier: StorageTier::Hot,
    write_policy,
    ..TierPolicy::default()
  };
  TableMeta {
    org_id,
    db_id,
    schema_id: ANYDB_SCHEMA_ID,
    table_id: TableId::new(schema.table_id.get()),
    name: LocalHipStr::from(schema.name),
    pg_oid,
    phys_table_id: schema.table_id.get() as i64,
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
    tier_policy,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

/// Converts a static [`TableSchema`] to a binder [`TableSnapshot`].
pub(crate) fn to_pg_table_snapshot(
  schema: &TableSchema,
  org_id: OrgId,
  db_id: DatabaseId,
) -> TableSnapshot {
  TableSnapshot::from_meta(to_pg_table_meta(schema, org_id, db_id))
}

/// Returns the standard SQL `VIEW` entries for `cron.job` and `cron.job_run_details`
/// backed by `anydb.cron_job` and `anydb.cron_run`.
pub(crate) fn cron_view_entries() -> Vec<ViewEntry> {
  vec![
    ViewEntry {
      meta: ViewMeta {
        view_id: CRON_JOB_VIEW_ID,
        schema_id: CRON_SCHEMA_ID,
        name: LocalHipStr::from("job"),
        col_li: vec![
          view_col("jobid", SqlType::Int8, false),
          view_col("schedule", SqlType::Text, false),
          view_col("command", SqlType::Text, false),
          view_col("nodename", SqlType::Text, false),
          view_col("nodeport", SqlType::Int4, false),
          view_col("database", SqlType::Text, false),
          view_col("username", SqlType::Text, false),
          view_col("active", SqlType::Bool, false),
          view_col("jobname", SqlType::Text, false),
        ],
      },
      query_sql: String::from(
        "SELECT CAST(job_id AS bigint) AS jobid, expr AS schedule, anydb_cron_cmd(action) AS command, CAST('localhost' AS text) AS nodename, 5432 AS nodeport, anydb_cron_db(action) AS database, CAST('' AS text) AS username, enabled AS active, name AS jobname FROM anydb.cron_job",
      ),
      materialized: false,
      backing_table: None,
      populated: true,
      refresh_epoch: 0,
      refresh_fence: None,
    },
    ViewEntry {
      meta: ViewMeta {
        view_id: CRON_RUN_DETAILS_VIEW_ID,
        schema_id: CRON_SCHEMA_ID,
        name: LocalHipStr::from("job_run_details"),
        col_li: vec![
          view_col("jobid", SqlType::Int8, false),
          view_col("runid", SqlType::Int8, false),
          view_col("job_pid", SqlType::Text, false),
          view_col("database", SqlType::Text, false),
          view_col("username", SqlType::Text, false),
          view_col("command", SqlType::Text, false),
          view_col("status", SqlType::Text, false),
          view_col("return_message", SqlType::Text, false),
          view_col("start_time", SqlType::Int8, false),
          view_col("end_time", SqlType::Int8, false),
        ],
      },
      query_sql: String::from(
        "SELECT CAST(job_id AS bigint) AS jobid, fire_sec AS runid, CAST('' AS text) AS job_pid, CAST('' AS text) AS database, CAST('' AS text) AS username, CAST('' AS text) AS command, CASE WHEN ok THEN 'succeeded' ELSE 'failed' END AS status, COALESCE(err_msg, '') AS return_message, CAST(fire_sec * 1000000 AS bigint) AS start_time, CAST(finished_sec * 1000000 AS bigint) AS end_time FROM anydb.cron_run",
      ),
      materialized: false,
      backing_table: None,
      populated: true,
      refresh_epoch: 0,
      refresh_fence: None,
    },
  ]
}

fn view_col(name: &'static str, sql_type: SqlType, nullable: bool) -> ViewColumn {
  ViewColumn {
    name: LocalHipStr::from(name),
    sql_type,
    nullable,
  }
}

/// Checks whether `auth` is the cluster-root administrative superuser.
#[inline]
pub(crate) fn is_root_admin(auth: &SessionIdentity) -> bool {
  (auth.is_superuser || auth.is_system) && auth.tenant_id == TenantId::ROOT
}

/// Validates read or write authorization for a static control-plane table.
pub(crate) fn check_static_table_access(
  schema: &TableSchema,
  auth: &SessionIdentity,
  is_write: bool,
) -> PgResult<()> {
  if schema.shard_by.is_empty() && !is_root_admin(auth) {
    return Err(pg_error(
      SQLSTATE_INSUFFICIENT_PRIVILEGE,
      format!(
        "permission denied for global table \"anydb.{}\"",
        schema.name
      ),
    ));
  }
  if is_write {
    match schema.write_policy {
      WritePolicy::ReadOnly => {
        return Err(pg_error(
          SQLSTATE_INSUFFICIENT_PRIVILEGE,
          format!("table \"anydb.{}\" is read-only", schema.name),
        ));
      }
      WritePolicy::ControlPlaneOnly => {
        return Err(pg_error(
          SQLSTATE_INSUFFICIENT_PRIVILEGE,
          format!(
            "table \"anydb.{}\" can only be modified through control-plane operations",
            schema.name
          ),
        ));
      }
      WritePolicy::ControlledDirect => {
        if !(auth.is_superuser || auth.is_system) {
          return Err(pg_error(
            SQLSTATE_INSUFFICIENT_PRIVILEGE,
            format!("permission denied for table \"anydb.{}\"", schema.name),
          ));
        }
      }
    }
  } else if !(auth.is_superuser || auth.is_system)
    && schema.table_id != sys_table_id::CRON_JOB
    && schema.table_id != sys_table_id::CRON_RUN
  {
    return Err(pg_error(
      SQLSTATE_INSUFFICIENT_PRIVILEGE,
      format!("permission denied for table \"anydb.{}\"", schema.name),
    ));
  }
  Ok(())
}
