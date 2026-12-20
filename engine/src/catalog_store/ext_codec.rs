//! Binary codecs for `SYS_META_EXT` records and GIN/HNSW index-kind tags.

use anydb_base::{DatabaseId, RoleId, SchemaId};
use anydb_catalog::MetaObject;
use anydb_fts_core::TsConfig;
use anydb_index::VectorMetric;
use anydb_pg_err::OidMap;
use anydb_runtime::Result;

use super::{
  acl_codec::{
    decode_obj_acl, decode_obj_owner, decode_table_acl_v2, encode_grant_li, encode_obj_acl_body,
    encode_obj_owner_body,
  },
  codec::decode_sql_type,
  tier2_codec::{ts_config_from_tag, ts_config_tag},
  wire::{
    PAYLOAD_VER, Reader, corrupt, expect_ver, put_bool, put_len, put_opt_u64, put_str, put_u32,
    put_u64,
  },
};
use crate::{
  engine::{
    DefaultAclPayload, ObjAclPayload, ObjOwnerPayload, RoleDefaultPayload, TableAclPayload,
  },
  plugin_host::{PersistedCFunc, PersistedExtension},
};

/// Fixed tag of a registrable text-search GIN kind payload.
pub(crate) const GIN_KIND_MAGIC: [u8; 4] = *b"GIN1";
/// Fixed tag of a non-registrable GIN kind payload (`jsonb`, partition child).
pub(crate) const GIN_OPAQUE_MAGIC: [u8; 4] = *b"GIN0";
/// Fixed tag of a registrable HNSW kind payload.
pub(crate) const HNSW_KIND_MAGIC: [u8; 4] = *b"HNS1";
/// Fixed tag of a non-registrable HNSW kind payload (partition child).
pub(crate) const HNSW_CHILD_MAGIC: [u8; 4] = *b"HNS0";

/// Discriminant tags inside `SYS_META_EXT` payloads.
pub(crate) const EXT_TAG_EXTENSION: u8 = 1;
pub(crate) const EXT_TAG_CFUNC: u8 = 2;
pub(crate) const EXT_TAG_ROUTINE: u8 = 3;
pub(crate) const EXT_TAG_DEFAULT_ACL: u8 = 5;
pub(crate) const EXT_TAG_ROLE_DEFAULT_ROLE: u8 = 6;
pub(crate) const EXT_TAG_DB_ACL_STRICT: u8 = 7;
pub(crate) const EXT_TAG_TABLE_ACL_V2: u8 = 8;
pub(crate) const EXT_TAG_OBJ_ACL: u8 = 9;
pub(crate) const EXT_TAG_OBJ_OWNER: u8 = 10;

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
  let mut w = Vec::with_capacity(src.len() + 15);
  w.push(PAYLOAD_VER);
  w.push(EXT_TAG_ROUTINE);
  put_str(&mut w, src);
  put_opt_u64(&mut w, owner_role_id.map(RoleId::get));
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
      let owner_role_id = r.opt_u64()?.map(RoleId::new);
      DecodedExtPayload::Routine { src, owner_role_id }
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
      let db_id = r.opt_u64()?.map(DatabaseId::new);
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
