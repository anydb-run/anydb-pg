//! `SYS_META_EXT` keys and payload decoders for auth records.

use anydb_base::{DatabaseId, OrgId, RoleId};
use anydb_catalog::{MetaKind, MetaObject, MetaObjectKey};
use hipstr::LocalHipStr;

use crate::{
  Error as RuntimeError, Result as RuntimeResult,
  catalog_store::{DecodedExtPayload, decode_ext_payload},
  engine::{ObjAclKind, SchemaId, TableAclGrant, seed_id},
};

const ACL_SCHEMA_ID: SchemaId = SchemaId::new(0);
/// Reserved database identifier of org-wide ACL rows in `SYS_META_EXT`.
const ORG_ACL_DB_ID: DatabaseId = DatabaseId::new(0);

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
  match decode_ext_payload(obj)? {
    DecodedExtPayload::ObjAcl(acl) if acl.kind == ObjAclKind::Database => Ok(acl.grant_li),
    _ => Err(corrupt_ext("unexpected extension payload for database acl")),
  }
}

/// Decodes one persisted `RoleDefaultPayload` from `SYS_META_EXT`.
pub(super) fn decode_role_default_payload(
  obj: &MetaObject,
) -> RuntimeResult<(RoleId, LocalHipStr<'static>)> {
  match decode_ext_payload(obj)? {
    DecodedExtPayload::RoleDefaultRole(entry) => {
      Ok((entry.target_role_id, LocalHipStr::from(entry.target_name)))
    }
    _ => Err(corrupt_ext("unexpected extension payload for role default")),
  }
}

fn corrupt_ext(reason: &'static str) -> RuntimeError {
  RuntimeError::Config(Box::new(String::from(reason)))
}
