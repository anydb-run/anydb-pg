//! Bounded binary encoders and decoders for object-level catalog payloads.

use core::num::NonZeroU32;

use anydb_base::{ColId, DatabaseId, LeaseOwnerId, Oid, RoleId, SchemaId, SqlType, TableId};
use anydb_catalog::{
  EnumLabelMeta, EnumTypeMeta, IndexKind, IndexMeta, MetaObject, PartitionMeta, PgTableExt,
  TableExt, TableExtList, TableMeta,
};
use anydb_fts_core::TsConfig;
use anydb_index::VectorMetric;
use anydb_partition::PartitionStrategy;
use anydb_pg_err::OidMap;
use anydb_plan::{
  ForeignKey, PolicyMeta, SchemaMeta, SequenceMeta, ViewColumn, ViewMeta, rls::RlsPolicy,
};
use anydb_runtime::Result;
use anydb_trigger::TriggerMeta;

use super::{
  acl_codec::{
    decode_obj_acl, decode_obj_owner, decode_table_acl_v2, encode_grant_li, encode_obj_acl_body,
    encode_obj_owner_body,
  },
  tier2_codec::{
    decode_fk, decode_part_snapshot, decode_policy_meta, decode_rls_policy, encode_fk,
    encode_part_snapshot, encode_policy_meta, encode_rls_policy, ts_config_from_tag, ts_config_tag,
  },
  wire::{
    PAYLOAD_VER, Reader, corrupt, expect_ver, put_bool, put_i64, put_len, put_opt_u32, put_opt_u64,
    put_str, put_u32, put_u64,
  },
};
use crate::{
  engine::{
    DefaultAclPayload, ObjAclPayload, ObjOwnerPayload, PublicationEntry, RoleDefaultPayload,
    SequenceEntry, SubscriptionEntry, TableAclGrant, TableAclPayload, ViewEntry,
    ViewRefreshLease,
  },
  plugin_host::{PersistedCFunc, PersistedExtension},
  tier2::{GinEntrySnapshot, HnswEntrySnapshot, PartEntrySnapshot},
};

/// Magic header identifying embedded table extension bytes inside `PgTableExt.reloption_raw`.
const TABLE_EXT_MAGIC: [u8; 4] = *b"ADTE";
/// Fixed tag of a registrable text-search GIN kind payload.
pub(crate) const GIN_KIND_MAGIC: [u8; 4] = *b"GIN1";
/// Fixed tag of a non-registrable GIN kind payload (`jsonb`, partition child).
pub(crate) const GIN_OPAQUE_MAGIC: [u8; 4] = *b"GIN0";
/// Fixed tag of a registrable HNSW kind payload.
pub(crate) const HNSW_KIND_MAGIC: [u8; 4] = *b"HNS1";
/// Fixed tag of a non-registrable HNSW kind payload (partition child).
pub(crate) const HNSW_CHILD_MAGIC: [u8; 4] = *b"HNS0";

/// Decoded GIN descriptor family: a registrable text index, a valid
/// non-registrable marker (`jsonb`, partition child), or a corrupt payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum GinKindDecoded {
  /// Registrable text-search index carrying its tokenizer.
  Registered(TsConfig),
  /// Valid marker of an index the runtime never registers.
  NonRegistrable,
}

/// Decoded HNSW descriptor family: a registrable vector index, a valid
/// non-registrable marker (partition child), or a corrupt payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HnswKindDecoded {
  /// Registrable vector index carrying its distance metric.
  Registered(VectorMetric),
  /// Valid marker of an index the runtime never registers.
  NonRegistrable,
}

/// Encodes the fixed kind bytes of one GIN index descriptor.
pub(crate) fn encode_gin_kind_raw(kind: GinKindDecoded) -> Vec<u8> {
  match kind {
    GinKindDecoded::Registered(tokenizer) => {
      let mut raw = Vec::with_capacity(GIN_KIND_MAGIC.len() + 1);
      raw.extend_from_slice(&GIN_KIND_MAGIC);
      raw.push(ts_config_tag(tokenizer));
      raw
    }
    GinKindDecoded::NonRegistrable => GIN_OPAQUE_MAGIC.to_vec(),
  }
}

/// Decodes GIN kind bytes, distinguishing non-registrable markers from
/// corrupt or truncated payloads.
pub(crate) fn decode_gin_kind_raw(raw: &[u8]) -> Result<GinKindDecoded> {
  if raw == GIN_OPAQUE_MAGIC {
    return Ok(GinKindDecoded::NonRegistrable);
  }
  let Some(tail) = raw.strip_prefix(&GIN_KIND_MAGIC) else {
    return Err(corrupt("invalid GIN index kind payload"));
  };
  let [tag] = tail else {
    return Err(corrupt("invalid GIN index kind payload"));
  };
  ts_config_from_tag(*tag)
    .map(GinKindDecoded::Registered)
    .map_err(|_| corrupt("invalid GIN tokenizer tag"))
}

/// Encodes the fixed kind bytes of one HNSW index descriptor.
pub(crate) fn encode_hnsw_kind_raw(kind: HnswKindDecoded) -> Vec<u8> {
  match kind {
    HnswKindDecoded::Registered(metric) => {
      let mut raw = Vec::with_capacity(HNSW_KIND_MAGIC.len() + 1);
      raw.extend_from_slice(&HNSW_KIND_MAGIC);
      raw.push(hnsw_metric_tag(metric));
      raw
    }
    HnswKindDecoded::NonRegistrable => HNSW_CHILD_MAGIC.to_vec(),
  }
}

/// Decodes HNSW kind bytes, distinguishing non-registrable markers from
/// corrupt or truncated payloads.
pub(crate) fn decode_hnsw_kind_raw(raw: &[u8]) -> Result<HnswKindDecoded> {
  if raw == HNSW_CHILD_MAGIC {
    return Ok(HnswKindDecoded::NonRegistrable);
  }
  let Some(tail) = raw.strip_prefix(&HNSW_KIND_MAGIC) else {
    return Err(corrupt("invalid HNSW index kind payload"));
  };
  let [tag] = tail else {
    return Err(corrupt("invalid HNSW index kind payload"));
  };
  hnsw_metric_from_tag(*tag)
    .map(HnswKindDecoded::Registered)
    .ok_or_else(|| corrupt("invalid HNSW metric tag"))
}

const fn hnsw_metric_tag(metric: VectorMetric) -> u8 {
  match metric {
    VectorMetric::L2 => 0,
    VectorMetric::Cosine => 1,
    VectorMetric::InnerProduct => 2,
  }
}

const fn hnsw_metric_from_tag(tag: u8) -> Option<VectorMetric> {
  match tag {
    0 => Some(VectorMetric::L2),
    1 => Some(VectorMetric::Cosine),
    2 => Some(VectorMetric::InnerProduct),
    _ => None,
  }
}
/// Discriminant tags inside `SYS_META_EXT` payloads.
pub(crate) const EXT_TAG_EXTENSION: u8 = 1;
pub(crate) const EXT_TAG_CFUNC: u8 = 2;
pub(crate) const EXT_TAG_ROUTINE: u8 = 3;
pub(crate) const EXT_TAG_TABLE_ACL: u8 = 4;
pub(crate) const EXT_TAG_DEFAULT_ACL: u8 = 5;
pub(crate) const EXT_TAG_ROLE_DEFAULT_ROLE: u8 = 6;
pub(crate) const EXT_TAG_DB_ACL_STRICT: u8 = 7;
pub(crate) const EXT_TAG_TABLE_ACL_V2: u8 = 8;
pub(crate) const EXT_TAG_OBJ_ACL: u8 = 9;
pub(crate) const EXT_TAG_OBJ_OWNER: u8 = 10;

/// Embedded per-table extension facts stored in `TableExt::Pg`.
#[derive(Default)]
pub(crate) struct DecodedTableExt {
  pub identity_col: Option<ColId>,
  pub fk_li: Vec<ForeignKey>,
  /// Session that owns a temporary table, `None` for a persistent table.
  pub temp_owner: Option<u32>,
  pub part_entry: Option<PartEntrySnapshot>,
  pub gin_snapshot_li: Vec<GinEntrySnapshot>,
  pub hnsw_snapshot_li: Vec<HnswEntrySnapshot>,
}

/// Decoded policy payload carrying both planner metadata and runtime enforcement.
pub(crate) struct DecodedPolicy {
  pub policy_meta: PolicyMeta,
  pub rls_policy: RlsPolicy,
}

/// Decoded trigger payload carrying owning table id and trigger descriptor.
pub(crate) struct DecodedTrigger {
  pub table_id: u64,
  pub meta: TriggerMeta,
}

/// Decoded `SYS_META_EXT` variant.
pub(crate) enum DecodedExtPayload {
  Extension(PersistedExtension),
  CFunc(PersistedCFunc),
  Routine {
    src: String,
    owner_role_id: Option<RoleId>,
  },
  TableAcl(TableAclPayload),
  ObjAcl(ObjAclPayload),
  ObjOwner(ObjOwnerPayload),
  DefaultAcl(DefaultAclPayload),
  RoleDefaultRole(RoleDefaultPayload),
  DbAclStrict,
}

/// Decodes one PostgreSQL type OID, rejecting values with no `SqlType` mapping.
fn decode_sql_type(raw: u32) -> Result<SqlType> {
  OidMap::from_oid(Oid::new(raw))
    .ok_or_else(|| corrupt("unknown sql type oid in catalog object payload"))
}

pub(crate) fn encode_schema_payload(owner_role_id: RoleId) -> Vec<u8> {
  let mut w = Vec::with_capacity(9);
  w.push(PAYLOAD_VER);
  put_u64(&mut w, owner_role_id.get());
  w
}

pub(crate) fn decode_schema_meta(obj: &MetaObject) -> Result<SchemaMeta> {
  let mut r = Reader::new(&obj.payload);
  expect_ver(&mut r)?;
  let owner_role_id = RoleId::new(r.u64()?);
  r.finish()?;
  Ok(SchemaMeta {
    schema_id: obj.schema_id,
    db_id: obj.db_id,
    name: obj.name.clone(),
    owner_role_id,
  })
}

pub(crate) fn encode_table_ext(
  identity_col: Option<ColId>,
  fk_li: &[ForeignKey],
  temp_owner: Option<u32>,
  part_entry: Option<&PartEntrySnapshot>,
) -> TableExtList {
  if identity_col.is_none() && fk_li.is_empty() && temp_owner.is_none() && part_entry.is_none() {
    return TableExtList::default();
  }
  let mut ext_li = Vec::with_capacity(2);
  if identity_col.is_some() || !fk_li.is_empty() || temp_owner.is_some() {
    let mut w = Vec::with_capacity(64);
    w.extend_from_slice(&TABLE_EXT_MAGIC);
    w.push(PAYLOAD_VER);
    put_opt_u32(&mut w, identity_col.map(ColId::get));
    put_len(&mut w, fk_li.len());
    for fk in fk_li {
      encode_fk(&mut w, fk);
    }
    put_opt_u32(&mut w, temp_owner);
    ext_li.push(TableExt::Pg(PgTableExt {
      reloption_raw: w,
      toast_rel_id: 0,
    }));
  }
  if let Some(part) = part_entry {
    // The routing tree is opaque to the catalog, so `tree_raw` carries the
    // canonical bound encoding while the typed columns stay directly
    // inspectable as `TableExt::Partition`.
    let mut tree_raw = Vec::with_capacity(64);
    encode_part_snapshot(&mut tree_raw, part);
    let (strategy, hash_modulus) = match part.strategy {
      PartitionStrategy::Range => (0, 0),
      PartitionStrategy::List => (1, 0),
      PartitionStrategy::Hash { modulus } => (2, modulus),
    };
    ext_li.push(TableExt::Partition(PartitionMeta::new(
      strategy,
      hash_modulus,
      part.key_col_li.clone(),
      tree_raw,
      part.schema_epoch,
    )));
  }
  TableExtList::new(ext_li)
}

/// Extracts the required key column of one registrable GIN index.
fn gin_key_col(meta: &TableMeta, index: &IndexMeta) -> Result<ColId> {
  let col_id = index
    .key_col_li
    .first()
    .copied()
    .ok_or_else(|| corrupt("GIN index descriptor is missing its key column"))?;
  let col = meta
    .column(col_id)
    .ok_or_else(|| corrupt("GIN index descriptor references a missing key column"))?;
  if col.dropped {
    return Err(corrupt(
      "GIN index descriptor references a dropped key column",
    ));
  }
  Ok(col_id)
}

/// Extracts the required single vector key column of one registrable HNSW index.
fn hnsw_key_col(meta: &TableMeta, index: &IndexMeta) -> Result<ColId> {
  let [col_id] = index.key_col_li.as_slice() else {
    return Err(corrupt(
      "HNSW index descriptor requires exactly one key column",
    ));
  };
  let col = meta
    .column(*col_id)
    .ok_or_else(|| corrupt("HNSW index descriptor references a missing key column"))?;
  if col.dropped {
    return Err(corrupt(
      "HNSW index descriptor references a dropped key column",
    ));
  }
  if col.pg_type != SqlType::Vector {
    return Err(corrupt("HNSW key column is not a vector column"));
  }
  Ok(*col_id)
}

/// Validates one partition snapshot against its owning table columns.
fn validate_partition_snapshot(meta: &TableMeta, part: &PartEntrySnapshot) -> Result<()> {
  if part.root_table_id != meta.table_id.get() {
    return Err(corrupt("partition snapshot root does not match its table"));
  }
  if part.key_col_li.len() != part.key_kind_li.len() {
    return Err(corrupt("partition snapshot key column list mismatch"));
  }
  for &col_id in &part.key_col_li {
    let col = meta
      .column(col_id)
      .ok_or_else(|| corrupt("partition snapshot references a missing key column"))?;
    if col.dropped {
      return Err(corrupt(
        "partition snapshot references a dropped key column",
      ));
    }
  }
  Ok(())
}

pub(crate) fn decode_table_ext(meta: &TableMeta, ext_li: &TableExtList) -> Result<DecodedTableExt> {
  let mut decoded = DecodedTableExt::default();
  if let Some(pg) = ext_li.pg()
    && pg.reloption_raw.starts_with(&TABLE_EXT_MAGIC)
  {
    let mut r = Reader::new(&pg.reloption_raw[TABLE_EXT_MAGIC.len()..]);
    expect_ver(&mut r)?;
    decoded.identity_col = r.opt_u32()?.map(ColId::new);
    let fk_cnt = r.bounded_len(6)?;
    decoded.fk_li.reserve(fk_cnt);
    for _ in 0..fk_cnt {
      decoded.fk_li.push(decode_fk(&mut r)?);
    }
    if r.remaining() > 0 {
      decoded.temp_owner = r.opt_u32()?;
    }
    r.finish()?;
  }
  // `TableMeta::index_li` is the single source of truth for the runtime index
  // snapshot; the extension payload carries only identity and foreign keys.
  for index in &meta.index_li {
    if !index.state.is_public() {
      continue;
    }
    match &index.kind {
      IndexKind::Gin { raw } => {
        let col_id = gin_key_col(meta, index)?;
        match decode_gin_kind_raw(raw)? {
          GinKindDecoded::Registered(tokenizer) => {
            decoded.gin_snapshot_li.push(GinEntrySnapshot {
              table_id: meta.table_id.get(),
              index_id: index.index_id.get(),
              phys_table_id: meta.phys_table_id,
              col_id,
              tokenizer,
              index_name: index.name.as_str().to_owned(),
            });
          }
          GinKindDecoded::NonRegistrable => {}
        }
      }
      IndexKind::Hnsw { raw } => {
        let col_id = hnsw_key_col(meta, index)?;
        match decode_hnsw_kind_raw(raw)? {
          HnswKindDecoded::Registered(metric) => {
            decoded.hnsw_snapshot_li.push(HnswEntrySnapshot {
              table_id: meta.table_id.get(),
              index_id: index.index_id.get(),
              phys_table_id: meta.phys_table_id,
              scope_id: meta.scope_id,
              col_id,
              metric,
              index_name: index.name.as_str().to_owned(),
            });
          }
          HnswKindDecoded::NonRegistrable => {}
        }
      }
      IndexKind::BTree => {}
    }
  }
  if let Some(part) = ext_li.partition() {
    let mut r = Reader::new(&part.tree_raw);
    let mut entry = decode_part_snapshot(&mut r)?;
    r.finish()?;
    entry.schema_epoch = part.schema_epoch;
    validate_partition_snapshot(meta, &entry)?;
    decoded.part_entry = Some(entry);
  }
  Ok(decoded)
}

pub(crate) fn encode_view_payload(entry: &ViewEntry) -> Vec<u8> {
  let mut w = Vec::with_capacity(64);
  w.push(PAYLOAD_VER);
  put_len(&mut w, entry.meta.col_li.len());
  for col in &entry.meta.col_li {
    put_str(&mut w, col.name.as_str());
    put_u32(&mut w, OidMap::oid(col.sql_type).get());
    put_bool(&mut w, col.nullable);
  }
  put_str(&mut w, &entry.query_sql);
  put_bool(&mut w, entry.materialized);
  put_opt_u64(&mut w, entry.backing_table.map(TableId::get));
  put_bool(&mut w, entry.populated);
  put_u64(&mut w, entry.refresh_epoch);
  match entry.refresh_fence {
    None => w.push(0),
    Some(lease) => {
      w.push(1);
      w.extend_from_slice(lease.owner_id.as_bytes());
      put_u64(&mut w, lease.expire_ms);
      put_u64(&mut w, lease.fence_token);
    }
  }
  w
}

pub(crate) fn decode_view_entry(obj: &MetaObject) -> Result<ViewEntry> {
  let mut r = Reader::new(&obj.payload);
  expect_ver(&mut r)?;
  let col_cnt = r.bounded_len(9)?;
  let mut col_li = Vec::with_capacity(col_cnt);
  for _ in 0..col_cnt {
    let cname = r.hip()?;
    let sql_type = decode_sql_type(r.u32()?)?;
    let nullable = r.bool()?;
    col_li.push(ViewColumn {
      name: cname,
      sql_type,
      nullable,
    });
  }
  let query_sql = r.string()?;
  let materialized = r.bool()?;
  let backing_table = r.opt_u64()?.map(TableId::new);
  let populated = r.bool()?;
  let refresh_epoch = r.u64()?;
  let refresh_fence = if r.bool()? {
    let owner = r.take_fixed::<16>()?;
    Some(ViewRefreshLease {
      owner_id: LeaseOwnerId::new(owner),
      expire_ms: r.u64()?,
      fence_token: r.u64()?,
    })
  } else {
    None
  };
  r.finish()?;
  let view_id = u32::try_from(obj.object_id).map_err(|_| corrupt("view_id overflow"))?;
  Ok(ViewEntry {
    meta: ViewMeta {
      view_id,
      schema_id: obj.schema_id,
      name: obj.name.clone(),
      col_li,
    },
    query_sql,
    materialized,
    backing_table,
    populated,
    refresh_epoch,
    refresh_fence,
  })
}

pub(crate) fn encode_seq_payload(entry: &SequenceEntry) -> Vec<u8> {
  // The version byte, three fixed counters, the start value, the called flag,
  // the cycle flag, the one-byte owner flag and the column-binding flag fit
  // exactly; an owner adds its `u64 + u32` pair, so the buffer is sized once
  // and never reallocates.
  let mut w = Vec::with_capacity(if entry.owned_by.is_some() { 57 } else { 45 });
  w.push(PAYLOAD_VER);
  put_i64(&mut w, entry.current_val);
  put_i64(&mut w, entry.meta.start);
  put_i64(&mut w, entry.meta.increment);
  put_i64(&mut w, entry.meta.min_value);
  put_i64(&mut w, entry.meta.max_value);
  put_bool(&mut w, entry.called);
  put_bool(&mut w, entry.meta.cycle);
  match entry.owned_by {
    Some((table_id, col_id)) => {
      w.push(1);
      put_u64(&mut w, table_id.get());
      put_u32(&mut w, col_id.get());
    }
    None => w.push(0),
  }
  put_bool(&mut w, entry.binds_column_auto_id);
  w
}

pub(crate) fn decode_seq_entry(obj: &MetaObject) -> Result<SequenceEntry> {
  let mut r = Reader::new(&obj.payload);
  expect_ver(&mut r)?;
  let current_val = r.i64()?;
  let start = r.i64()?;
  let increment_by = r.i64()?;
  let min_value = r.i64()?;
  let max_value = r.i64()?;
  let called = r.bool()?;
  let cycle = r.bool()?;
  let owned_by = match r.u8()? {
    0 => None,
    1 => Some((TableId::new(r.u64()?), ColId::new(r.u32()?))),
    _ => return Err(corrupt("invalid sequence owner flag")),
  };
  let binds_column_auto_id = r.bool()?;
  r.finish()?;
  let pg_oid =
    NonZeroU32::new(obj.pg_oid).ok_or_else(|| corrupt("sequence oid must be non-zero"))?;
  Ok(SequenceEntry {
    meta: SequenceMeta {
      pg_oid,
      schema_id: obj.schema_id,
      name: obj.name.clone(),
      start,
      increment: increment_by,
      min_value,
      max_value,
      cycle,
    },
    owned_by,
    binds_column_auto_id,
    current_val,
    called,
  })
}

pub(crate) fn encode_enum_payload(item: &EnumTypeMeta) -> Vec<u8> {
  let mut w = Vec::with_capacity(32);
  w.push(PAYLOAD_VER);
  put_u32(&mut w, item.array_oid);
  put_len(&mut w, item.label_li.len());
  for label in &item.label_li {
    put_str(&mut w, label.name.as_str());
    put_u32(&mut w, label.pg_oid);
    put_u32(&mut w, label.sort_order.to_bits());
  }
  w
}

pub(crate) fn decode_enum_meta(obj: &MetaObject) -> Result<EnumTypeMeta> {
  let mut r = Reader::new(&obj.payload);
  expect_ver(&mut r)?;
  let array_oid = r.u32()?;
  let label_cnt = r.bounded_len(12)?;
  let mut label_li = Vec::with_capacity(label_cnt);
  for _ in 0..label_cnt {
    label_li.push(EnumLabelMeta {
      name: r.hip()?,
      pg_oid: r.u32()?,
      sort_order: f32::from_bits(r.u32()?),
    });
  }
  r.finish()?;
  let pg_oid = if obj.pg_oid != 0 {
    obj.pg_oid
  } else {
    u32::try_from(obj.object_id).map_err(|_| corrupt("enum oid overflow"))?
  };
  Ok(EnumTypeMeta {
    pg_oid,
    array_oid,
    schema_id: obj.schema_id,
    name: obj.name.clone(),
    label_li,
  })
}

pub(crate) fn encode_policy_payload(policy: &PolicyMeta, rls: &RlsPolicy) -> Vec<u8> {
  let mut w = Vec::with_capacity(64);
  w.push(PAYLOAD_VER);
  encode_policy_meta(&mut w, policy);
  encode_rls_policy(&mut w, rls);
  w
}

pub(crate) fn decode_policy(obj: &MetaObject) -> Result<DecodedPolicy> {
  let mut r = Reader::new(&obj.payload);
  expect_ver(&mut r)?;
  let policy_meta = decode_policy_meta(&mut r)?;
  let rls_policy = decode_rls_policy(&mut r)?;
  r.finish()?;
  Ok(DecodedPolicy {
    policy_meta,
    rls_policy,
  })
}

pub(crate) fn encode_trigger_payload(table_id: u64, trig: &TriggerMeta) -> Result<Vec<u8>> {
  let raw = trig
    .encode()
    .map_err(|_| corrupt("trigger metadata exceeds wire limit"))?;
  let mut w = Vec::with_capacity(1 + 8 + raw.len());
  w.push(PAYLOAD_VER);
  put_u64(&mut w, table_id);
  w.extend_from_slice(&raw);
  Ok(w)
}

pub(crate) fn decode_trigger(obj: &MetaObject) -> Result<DecodedTrigger> {
  let mut r = Reader::new(&obj.payload);
  expect_ver(&mut r)?;
  let table_id = r.u64()?;
  let raw = r.take(r.remaining())?;
  let mut meta = TriggerMeta::decode(raw).map_err(|_| corrupt("corrupt trigger metadata"))?;
  if meta.oid == 0 {
    meta.oid = obj.object_id;
  }
  r.finish()?;
  Ok(DecodedTrigger { table_id, meta })
}

pub(crate) fn encode_publication_payload(entry: &PublicationEntry) -> Vec<u8> {
  let mut w = Vec::with_capacity(32);
  w.push(PAYLOAD_VER);
  put_bool(&mut w, entry.all_table);
  put_len(&mut w, entry.table_name_li.len());
  for tname in &entry.table_name_li {
    put_str(&mut w, tname);
  }
  w
}

pub(crate) fn decode_publication_entry(obj: &MetaObject) -> Result<PublicationEntry> {
  let mut r = Reader::new(&obj.payload);
  expect_ver(&mut r)?;
  let all_table = r.bool()?;
  let tbl_cnt = r.bounded_len(4)?;
  let mut table_name_li = Vec::with_capacity(tbl_cnt);
  for _ in 0..tbl_cnt {
    table_name_li.push(r.string()?);
  }
  r.finish()?;
  let pg_oid = if obj.pg_oid != 0 {
    obj.pg_oid
  } else {
    u32::try_from(obj.object_id).map_err(|_| corrupt("publication oid overflow"))?
  };
  Ok(PublicationEntry {
    pg_oid,
    name: obj.name.to_string(),
    all_table,
    table_name_li,
  })
}

pub(crate) fn encode_subscription_payload(entry: &SubscriptionEntry) -> Vec<u8> {
  let mut w = Vec::with_capacity(64);
  w.push(PAYLOAD_VER);
  put_str(&mut w, &entry.conninfo);
  put_len(&mut w, entry.pub_li.len());
  for pub_name in &entry.pub_li {
    put_str(&mut w, pub_name);
  }
  put_bool(&mut w, entry.enabled);
  put_bool(&mut w, entry.binary);
  put_bool(&mut w, entry.copy_data);
  put_bool(&mut w, entry.create_slot);
  put_str(&mut w, &entry.slot_name);
  w
}

pub(crate) fn decode_subscription_entry(obj: &MetaObject) -> Result<SubscriptionEntry> {
  let mut r = Reader::new(&obj.payload);
  expect_ver(&mut r)?;
  let conninfo = r.string()?;
  let p_cnt = r.bounded_len(4)?;
  let mut pub_li = Vec::with_capacity(p_cnt);
  for _ in 0..p_cnt {
    pub_li.push(r.string()?);
  }
  let enabled = r.bool()?;
  let binary = r.bool()?;
  let copy_data = r.bool()?;
  let create_slot = r.bool()?;
  let slot_name = r.string()?;
  r.finish()?;
  let pg_oid = if obj.pg_oid != 0 {
    obj.pg_oid
  } else {
    u32::try_from(obj.object_id).map_err(|_| corrupt("subscription oid overflow"))?
  };
  Ok(SubscriptionEntry {
    pg_oid,
    name: obj.name.to_string(),
    conninfo,
    pub_li,
    enabled,
    binary,
    copy_data,
    create_slot,
    slot_name,
  })
}

pub(crate) fn encode_extension_payload(ext: &PersistedExtension) -> Vec<u8> {
  let mut w = Vec::with_capacity(48);
  w.push(PAYLOAD_VER);
  w.push(EXT_TAG_EXTENSION);
  put_str(&mut w, &ext.name);
  put_str(&mut w, &ext.schema);
  put_str(&mut w, &ext.version);
  put_bool(&mut w, ext.relocatable);
  put_str(&mut w, &ext.comment);
  put_bool(&mut w, ext.from_native_abi);
  w
}

pub(crate) fn encode_c_func_payload(cf: &PersistedCFunc) -> Vec<u8> {
  let mut w = Vec::with_capacity(48);
  w.push(PAYLOAD_VER);
  w.push(EXT_TAG_CFUNC);
  put_str(&mut w, &cf.name);
  put_str(&mut w, &cf.module_path);
  put_str(&mut w, &cf.symbol);
  put_len(&mut w, cf.arg_ty_li.len());
  for ty in &cf.arg_ty_li {
    put_u32(&mut w, OidMap::oid(*ty).get());
  }
  put_u32(&mut w, OidMap::oid(cf.ret_ty).get());
  put_bool(&mut w, cf.returns_set);
  put_bool(&mut w, cf.strict);
  w.push(cf.volatility);
  w
}

pub(crate) fn encode_routine_payload(src: &str, owner_role_id: Option<RoleId>) -> Vec<u8> {
  let mut w = Vec::with_capacity(src.len() + 14);
  w.push(PAYLOAD_VER);
  w.push(EXT_TAG_ROUTINE);
  put_str(&mut w, src);
  if let Some(owner) = owner_role_id {
    put_u64(&mut w, owner.get());
  }
  w
}

pub(crate) fn encode_table_acl_payload(acl: &TableAclPayload) -> Vec<u8> {
  let mut w = Vec::with_capacity(14 + acl.grant_li.len() * 24);
  w.push(PAYLOAD_VER);
  w.push(EXT_TAG_TABLE_ACL_V2);
  put_u64(&mut w, acl.table_id.get());
  encode_grant_li(&mut w, &acl.grant_li);
  w
}

pub(crate) fn encode_obj_acl_payload(acl: &ObjAclPayload) -> Vec<u8> {
  let mut w = Vec::with_capacity(15 + acl.grant_li.len() * 24);
  w.push(PAYLOAD_VER);
  w.push(EXT_TAG_OBJ_ACL);
  encode_obj_acl_body(&mut w, acl);
  w
}

pub(crate) fn encode_obj_owner_payload(owner: &ObjOwnerPayload) -> Vec<u8> {
  let mut w = Vec::with_capacity(19);
  w.push(PAYLOAD_VER);
  w.push(EXT_TAG_OBJ_OWNER);
  encode_obj_owner_body(&mut w, owner);
  w
}

pub(crate) fn encode_default_acl_payload(acl: &DefaultAclPayload) -> Vec<u8> {
  let mut w = Vec::with_capacity(31);
  w.push(PAYLOAD_VER);
  w.push(EXT_TAG_DEFAULT_ACL);
  put_u64(&mut w, acl.owner_id.get());
  put_u64(&mut w, acl.schema_id.get());
  w.push(acl.obj_kind);
  put_u64(&mut w, acl.grantee_id.get());
  put_u32(&mut w, u32::from(acl.bits));
  w
}

pub(crate) fn encode_role_default_payload(entry: &RoleDefaultPayload) -> Vec<u8> {
  let mut w = Vec::with_capacity(31 + entry.target_name.len());
  w.push(PAYLOAD_VER);
  w.push(EXT_TAG_ROLE_DEFAULT_ROLE);
  put_u64(&mut w, entry.role_id.get());
  put_u64(&mut w, entry.target_role_id.get());
  put_str(&mut w, &entry.target_name);
  put_opt_u64(&mut w, entry.db_id.map(DatabaseId::get));
  w
}

pub(crate) fn encode_db_acl_strict_payload() -> Vec<u8> {
  vec![PAYLOAD_VER, EXT_TAG_DB_ACL_STRICT]
}

pub(crate) fn decode_ext_payload(obj: &MetaObject) -> Result<DecodedExtPayload> {
  let mut r = Reader::new(&obj.payload);
  expect_ver(&mut r)?;
  let out = match r.u8()? {
    EXT_TAG_EXTENSION => DecodedExtPayload::Extension(PersistedExtension {
      name: r.string()?,
      schema: r.string()?,
      version: r.string()?,
      relocatable: r.bool()?,
      comment: r.string()?,
      from_native_abi: r.bool()?,
    }),
    EXT_TAG_CFUNC => {
      let name = r.string()?;
      let module_path = r.string()?;
      let symbol = r.string()?;
      let arg_cnt = r.bounded_len(4)?;
      let mut arg_ty_li = Vec::with_capacity(arg_cnt);
      for _ in 0..arg_cnt {
        arg_ty_li.push(decode_sql_type(r.u32()?)?);
      }
      let ret_ty = decode_sql_type(r.u32()?)?;
      let returns_set = r.bool()?;
      let strict = r.bool()?;
      let volatility = r.u8()?;
      DecodedExtPayload::CFunc(PersistedCFunc {
        name,
        module_path,
        symbol,
        arg_ty_li,
        ret_ty,
        returns_set,
        strict,
        volatility,
      })
    }
    EXT_TAG_ROUTINE => {
      let src = r.string()?;
      let owner_role_id = (r.remaining() >= 8)
        .then(|| r.u64().map(RoleId::new))
        .transpose()?;
      DecodedExtPayload::Routine { src, owner_role_id }
    }
    EXT_TAG_TABLE_ACL => {
      let table_id = TableId::new(r.u64()?);
      let grant_cnt = r.bounded_len(12)?;
      let mut grant_li = Vec::with_capacity(grant_cnt);
      for _ in 0..grant_cnt {
        grant_li.push(TableAclGrant {
          role_id: RoleId::new(r.u64()?),
          bits: u16::try_from(r.u32()?).map_err(|_| corrupt("invalid table acl bits"))?,
          grant_option_bits: 0,
          grantor: RoleId::new(0),
        });
      }
      DecodedExtPayload::TableAcl(TableAclPayload { table_id, grant_li })
    }
    EXT_TAG_TABLE_ACL_V2 => DecodedExtPayload::TableAcl(decode_table_acl_v2(&mut r)?),
    EXT_TAG_OBJ_ACL => DecodedExtPayload::ObjAcl(decode_obj_acl(&mut r)?),
    EXT_TAG_OBJ_OWNER => DecodedExtPayload::ObjOwner(decode_obj_owner(&mut r)?),
    EXT_TAG_DEFAULT_ACL => {
      let owner_id = RoleId::new(r.u64()?);
      let schema_id = SchemaId::new(r.u64()?);
      let obj_kind = r.u8()?;
      let grantee_id = RoleId::new(r.u64()?);
      let bits = u16::try_from(r.u32()?).map_err(|_| corrupt("invalid default acl bits"))?;
      DecodedExtPayload::DefaultAcl(DefaultAclPayload {
        owner_id,
        schema_id,
        obj_kind,
        grantee_id,
        bits,
      })
    }
    EXT_TAG_ROLE_DEFAULT_ROLE => {
      let role_id = RoleId::new(r.u64()?);
      let target_role_id = RoleId::new(r.u64()?);
      let target_name = r.string()?;
      let db_id = (r.remaining() > 0)
        .then(|| r.opt_u64())
        .transpose()?
        .flatten()
        .map(DatabaseId::new);
      DecodedExtPayload::RoleDefaultRole(RoleDefaultPayload {
        role_id,
        db_id,
        target_role_id,
        target_name,
      })
    }
    EXT_TAG_DB_ACL_STRICT => DecodedExtPayload::DbAclStrict,
    _ => return Err(corrupt("invalid extension payload tag")),
  };
  r.finish()?;
  Ok(out)
}
