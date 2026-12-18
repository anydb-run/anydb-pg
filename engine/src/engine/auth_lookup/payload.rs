//! `SYS_META_EXT` keys and payload decoders for auth records.

use core::str::from_utf8;

use anydb_base::{DatabaseId, OrgId, RoleId};
use anydb_catalog::{MetaKind, MetaObject, MetaObjectKey};
use anydb_runtime::{Error as RuntimeError, Result as RuntimeResult};
use hipstr::LocalHipStr;

use crate::engine::{ObjAclKind, SchemaId, TableAclGrant, seed_id};

const ACL_SCHEMA_ID: SchemaId = SchemaId::new(0);
/// Reserved database identifier of org-wide ACL rows in `SYS_META_EXT`.
const ORG_ACL_DB_ID: DatabaseId = DatabaseId::new(0);
/// Payload format version across `SYS_META_EXT` rows.
const EXT_PAYLOAD_VER: u8 = 1;
/// Discriminant for startup `ALTER ROLE ... SET role` payloads.
const EXT_TAG_ROLE_DEFAULT_ROLE: u8 = 6;
/// Discriminant for non-table object ACL payloads.
const EXT_TAG_OBJ_ACL: u8 = 9;
/// Builds the `SYS_META_EXT` key of one database's `ObjAclKind::Database` row.
pub(super) fn db_obj_acl_meta_key(org_id: OrgId, db_id: DatabaseId) -> MetaObjectKey {
  let name = format!("acl:o:{}:{}", ObjAclKind::Database.tag(), db_id.get());
  let object_id = u64::MAX - seed_id("acl:obj", &name);
  MetaObjectKey {
    kind: MetaKind::Extension,
    org_id,
    db_id: ORG_ACL_DB_ID,
    schema_id: ACL_SCHEMA_ID,
    object_id,
  }
}

/// Builds the `SYS_META_EXT` key of one role's startup `SET role` row.
pub(super) fn role_default_meta_key(
  org_id: OrgId,
  role_id: RoleId,
  scope_db: Option<DatabaseId>,
) -> MetaObjectKey {
  let name = format!(
    "acl:r:{}:{}",
    role_id.get(),
    scope_db.map_or(0, DatabaseId::get)
  );
  let object_id = u64::MAX - seed_id("acl:role_default", &name);
  MetaObjectKey {
    kind: MetaKind::Extension,
    org_id,
    db_id: ORG_ACL_DB_ID,
    schema_id: ACL_SCHEMA_ID,
    object_id,
  }
}

/// Decodes one persisted `ObjAclKind::Database` payload from `SYS_META_EXT`.
pub(super) fn decode_db_obj_acl_payload(obj: &MetaObject) -> RuntimeResult<Vec<TableAclGrant>> {
  let mut buf = obj.payload.as_slice();
  if take_u8(&mut buf)? != EXT_PAYLOAD_VER {
    return Err(corrupt_ext("unsupported catalog object payload version"));
  }
  if take_u8(&mut buf)? != EXT_TAG_OBJ_ACL {
    return Err(corrupt_ext("unexpected extension tag for database acl"));
  }
  if ObjAclKind::from_tag(take_u8(&mut buf)?) != Some(ObjAclKind::Database) {
    return Err(corrupt_ext("unexpected object acl kind for database"));
  }
  let _obj_id = take_u64(&mut buf)?;
  let grant_cnt = take_u32(&mut buf)? as usize;
  if grant_cnt > buf.len() / 24 {
    return Err(corrupt_ext("database acl length exceeds remaining bytes"));
  }
  let mut grant_li = Vec::with_capacity(grant_cnt);
  for _ in 0..grant_cnt {
    let role_id = RoleId::new(take_u64(&mut buf)?);
    let bits = u16::try_from(take_u32(&mut buf)?).map_err(|_| corrupt_ext("invalid acl bits"))?;
    let grant_option_bits = u16::try_from(take_u32(&mut buf)?)
      .map_err(|_| corrupt_ext("invalid acl grant option"))?
      & bits;
    let grantor = RoleId::new(take_u64(&mut buf)?);
    grant_li.push(TableAclGrant {
      role_id,
      bits,
      grant_option_bits,
      grantor,
    });
  }
  if !buf.is_empty() {
    return Err(corrupt_ext("trailing bytes in database acl payload"));
  }
  Ok(grant_li)
}

/// Decodes one persisted `RoleDefaultPayload` from `SYS_META_EXT`.
pub(super) fn decode_role_default_payload(
  obj: &MetaObject,
) -> RuntimeResult<(RoleId, LocalHipStr<'static>)> {
  let mut buf = obj.payload.as_slice();
  if take_u8(&mut buf)? != EXT_PAYLOAD_VER {
    return Err(corrupt_ext("unsupported catalog object payload version"));
  }
  if take_u8(&mut buf)? != EXT_TAG_ROLE_DEFAULT_ROLE {
    return Err(corrupt_ext("unexpected extension tag for role default"));
  }
  let _role_id = RoleId::new(take_u64(&mut buf)?);
  let target_role_id = RoleId::new(take_u64(&mut buf)?);
  let str_len = take_u32(&mut buf)? as usize;
  let str_raw = take_slice(&mut buf, str_len)?;
  let target_str =
    from_utf8(str_raw).map_err(|_| corrupt_ext("invalid utf-8 in role default payload"))?;
  let target_name = LocalHipStr::from(target_str);
  if !buf.is_empty() {
    match take_u8(&mut buf)? {
      0 => {}
      1 => {
        let _ = take_u64(&mut buf)?;
      }
      _ => return Err(corrupt_ext("invalid opt u64 tag in role default payload")),
    }
  }
  if !buf.is_empty() {
    return Err(corrupt_ext("trailing bytes in role default payload"));
  }
  Ok((target_role_id, target_name))
}

fn corrupt_ext(reason: &'static str) -> RuntimeError {
  RuntimeError::Config(Box::new(String::from(reason)))
}

fn take_slice<'a>(buf: &mut &'a [u8], len: usize) -> RuntimeResult<&'a [u8]> {
  let (head, tail) = buf
    .split_at_checked(len)
    .ok_or_else(|| corrupt_ext("truncated catalog object payload"))?;
  *buf = tail;
  Ok(head)
}

fn take_u8(buf: &mut &[u8]) -> RuntimeResult<u8> {
  Ok(take_slice(buf, 1)?[0])
}

fn take_u32(buf: &mut &[u8]) -> RuntimeResult<u32> {
  let raw: [u8; 4] = take_slice(buf, 4)?
    .try_into()
    .map_err(|_| corrupt_ext("u32 slice mismatch"))?;
  Ok(u32::from_be_bytes(raw))
}

fn take_u64(buf: &mut &[u8]) -> RuntimeResult<u64> {
  let raw: [u8; 8] = take_slice(buf, 8)?
    .try_into()
    .map_err(|_| corrupt_ext("u64 slice mismatch"))?;
  Ok(u64::from_be_bytes(raw))
}
