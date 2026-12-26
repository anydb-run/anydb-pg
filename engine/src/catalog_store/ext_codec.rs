//! `icode` codecs for `SYS_META_EXT` records and GIN/HNSW index-kind tags.

use anydb_base::{DatabaseId, OidMap, RoleId, SchemaId};
use anydb_catalog::MetaObject;
use anydb_index::VectorMetric;
use fts_kernel::TsConfig;

use super::{
  acl_codec::{
    ObjAclWire, ObjOwnerWire, TableAclWire, obj_acl_from_wire, obj_acl_to_wire,
    obj_owner_from_wire, obj_owner_to_wire, table_acl_from_wire, table_acl_to_wire,
  },
  codec::{corrupt, decode_sql_type},
  tier2_codec::{ts_config_from_tag, ts_config_tag},
};
use crate::{
  Result,
  engine::{
    DefaultAclPayload, ObjAclPayload, ObjOwnerPayload, RoleDefaultPayload, TableAclPayload,
  },
  plugin_host::{PersistedCFunc, PersistedExtension},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum GinKindDecoded {
  Registered(TsConfig),
  NonRegistrable,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HnswKindDecoded {
  Registered(VectorMetric),
  NonRegistrable,
}

#[derive(Debug, icode::Encode, icode::Decode)]
enum IndexKindWire {
  Registered(u8),
  NonRegistrable,
}

const HNSW_METRICS: [VectorMetric; 3] = [
  VectorMetric::L2,
  VectorMetric::Cosine,
  VectorMetric::InnerProduct,
];

pub(crate) fn encode_gin_kind_raw(kind: GinKindDecoded) -> Vec<u8> {
  let wire = match kind {
    GinKindDecoded::Registered(c) => IndexKindWire::Registered(ts_config_tag(c)),
    GinKindDecoded::NonRegistrable => IndexKindWire::NonRegistrable,
  };
  icode::encode(&wire)
}

pub(crate) fn decode_gin_kind_raw(raw: &[u8]) -> Result<GinKindDecoded> {
  match icode::decode::<IndexKindWire>(raw)
    .map_err(|_| corrupt("invalid GIN index kind payload"))?
  {
    IndexKindWire::Registered(tag) => ts_config_from_tag(tag).map(GinKindDecoded::Registered),
    IndexKindWire::NonRegistrable => Ok(GinKindDecoded::NonRegistrable),
  }
}

pub(crate) fn encode_hnsw_kind_raw(kind: HnswKindDecoded) -> Vec<u8> {
  let wire = match kind {
    HnswKindDecoded::Registered(m) => {
      let tag = HNSW_METRICS
        .iter()
        .position(|x| *x == m)
        .map_or(0, |i| i as u8);
      IndexKindWire::Registered(tag)
    }
    HnswKindDecoded::NonRegistrable => IndexKindWire::NonRegistrable,
  };
  icode::encode(&wire)
}

pub(crate) fn decode_hnsw_kind_raw(raw: &[u8]) -> Result<HnswKindDecoded> {
  match icode::decode::<IndexKindWire>(raw)
    .map_err(|_| corrupt("invalid HNSW index kind payload"))?
  {
    IndexKindWire::Registered(tag) => HNSW_METRICS
      .get(usize::from(tag))
      .copied()
      .map(HnswKindDecoded::Registered)
      .ok_or_else(|| corrupt("invalid HNSW metric tag")),
    IndexKindWire::NonRegistrable => Ok(HnswKindDecoded::NonRegistrable),
  }
}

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

#[derive(Debug, Default, icode::Encode, icode::Decode)]
struct ExtWire(String, String, String, bool, String, #[icode(default)] bool);

#[derive(Debug, Default, icode::Encode, icode::Decode)]
struct CFuncWire(
  String,
  String,
  String,
  Vec<u32>,
  u32,
  bool,
  bool,
  #[icode(default)] u8,
);

#[derive(Debug, Default, icode::Encode, icode::Decode)]
struct DefaultAclWire(u64, u64, u8, u64, #[icode(default)] u16);

#[derive(Debug, Default, icode::Encode, icode::Decode)]
struct RoleDefaultWire(u64, u64, String, #[icode(default)] Option<u64>);

#[derive(Debug, icode::Encode, icode::Decode)]
enum ExtPayloadWire {
  Extension(ExtWire),
  CFunc(CFuncWire),
  Routine(String, Option<u64>),
  TableAcl(TableAclWire),
  ObjAcl(ObjAclWire),
  ObjOwner(ObjOwnerWire),
  DefaultAcl(DefaultAclWire),
  RoleDefaultRole(RoleDefaultWire),
  DbAclStrict,
}

pub(crate) fn encode_extension_payload(e: &PersistedExtension) -> Vec<u8> {
  icode::encode(&ExtPayloadWire::Extension(ExtWire(
    e.name.clone(),
    e.schema.clone(),
    e.version.clone(),
    e.relocatable,
    e.comment.clone(),
    e.from_native_abi,
  )))
}

pub(crate) fn encode_c_func_payload(c: &PersistedCFunc) -> Vec<u8> {
  icode::encode(&ExtPayloadWire::CFunc(CFuncWire(
    c.name.clone(),
    c.module_path.clone(),
    c.symbol.clone(),
    c.arg_ty_li.iter().map(|t| OidMap::oid(*t).get()).collect(),
    OidMap::oid(c.ret_ty).get(),
    c.returns_set,
    c.strict,
    c.volatility,
  )))
}

pub(crate) fn encode_routine_payload(src: &str, owner_role_id: Option<RoleId>) -> Vec<u8> {
  icode::encode(&ExtPayloadWire::Routine(
    src.to_owned(),
    owner_role_id.map(RoleId::get),
  ))
}

pub(crate) fn encode_table_acl_payload(acl: &TableAclPayload) -> Vec<u8> {
  icode::encode(&ExtPayloadWire::TableAcl(table_acl_to_wire(acl)))
}

pub(crate) fn encode_obj_acl_payload(acl: &ObjAclPayload) -> Vec<u8> {
  icode::encode(&ExtPayloadWire::ObjAcl(obj_acl_to_wire(acl)))
}

pub(crate) fn encode_obj_owner_payload(owner: &ObjOwnerPayload) -> Vec<u8> {
  icode::encode(&ExtPayloadWire::ObjOwner(obj_owner_to_wire(owner)))
}

pub(crate) fn encode_default_acl_payload(a: &DefaultAclPayload) -> Vec<u8> {
  icode::encode(&ExtPayloadWire::DefaultAcl(DefaultAclWire(
    a.owner_id.get(),
    a.schema_id.get(),
    a.obj_kind,
    a.grantee_id.get(),
    a.bits,
  )))
}

pub(crate) fn encode_role_default_payload(e: &RoleDefaultPayload) -> Vec<u8> {
  icode::encode(&ExtPayloadWire::RoleDefaultRole(RoleDefaultWire(
    e.role_id.get(),
    e.target_role_id.get(),
    e.target_name.clone(),
    e.db_id.map(DatabaseId::get),
  )))
}

pub(crate) fn encode_db_acl_strict_payload() -> Vec<u8> {
  icode::encode(&ExtPayloadWire::DbAclStrict)
}

pub(crate) fn decode_ext_payload(obj: &MetaObject) -> Result<DecodedExtPayload> {
  let wire: ExtPayloadWire =
    icode::decode(&obj.payload).map_err(|_| corrupt("corrupt extension payload"))?;
  Ok(match wire {
    ExtPayloadWire::Extension(e) => DecodedExtPayload::Extension(PersistedExtension {
      name: e.0,
      schema: e.1,
      version: e.2,
      relocatable: e.3,
      comment: e.4,
      from_native_abi: e.5,
    }),
    ExtPayloadWire::CFunc(c) => DecodedExtPayload::CFunc(PersistedCFunc {
      name: c.0,
      module_path: c.1,
      symbol: c.2,
      arg_ty_li: c
        .3
        .into_iter()
        .map(decode_sql_type)
        .collect::<Result<_>>()?,
      ret_ty: decode_sql_type(c.4)?,
      returns_set: c.5,
      strict: c.6,
      volatility: c.7,
    }),
    ExtPayloadWire::Routine(src, owner) => DecodedExtPayload::Routine {
      src,
      owner_role_id: owner.map(RoleId::new),
    },
    ExtPayloadWire::TableAcl(t) => DecodedExtPayload::TableAcl(table_acl_from_wire(t)),
    ExtPayloadWire::ObjAcl(o) => DecodedExtPayload::ObjAcl(obj_acl_from_wire(o)?),
    ExtPayloadWire::ObjOwner(o) => DecodedExtPayload::ObjOwner(obj_owner_from_wire(o)?),
    ExtPayloadWire::DefaultAcl(d) => DecodedExtPayload::DefaultAcl(DefaultAclPayload {
      owner_id: RoleId::new(d.0),
      schema_id: SchemaId::new(d.1),
      obj_kind: d.2,
      grantee_id: RoleId::new(d.3),
      bits: d.4,
    }),
    ExtPayloadWire::RoleDefaultRole(r) => DecodedExtPayload::RoleDefaultRole(RoleDefaultPayload {
      role_id: RoleId::new(r.0),
      db_id: r.3.map(DatabaseId::new),
      target_role_id: RoleId::new(r.1),
      target_name: r.2,
    }),
    ExtPayloadWire::DbAclStrict => DecodedExtPayload::DbAclStrict,
  })
}
