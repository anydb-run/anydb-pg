//! Persistence helpers for PG object ACLs, object owners, default privileges,
//! and startup role defaults.
//!
//! Every database-scoped ACL row lives in the reserved schema zero, which no
//! user schema drop can touch. Table ACLs are stored one record per table, so a
//! `DROP TABLE` removes the whole record with one key instead of scanning
//! the extension table.

use anydb_base::{DatabaseId, OrgId, RoleId, SchemaId, TableId, TimeoutBudget, Tso};
use anydb_catalog::{Catalog, Error as CatalogError, MetaKind, MetaObject, meta_object_key};
use anydb_spi_kv::KvStore;
use anydb_runtime::{Error, Result};

use super::{
  MetaKey,
  ext_codec::{
    DecodedExtPayload, decode_ext_payload, encode_db_acl_strict_payload,
    encode_default_acl_payload, encode_obj_acl_payload, encode_obj_owner_payload,
    encode_role_default_payload, encode_table_acl_payload,
  },
  meta_obj,
};
use crate::engine::{
  DefaultAclPayload, ObjAclKind, ObjAclPayload, ObjAclTarget, ObjOwnerPayload, RoleDefaultPayload,
  TableAclDelta, TableAclGrant, TableAclPayload, TableAclUpdate, seed_id,
};

/// Reserved schema identifier of the database-scoped ACL namespace.
const ACL_SCHEMA_ID: SchemaId = SchemaId::new(0);
/// Reserved database identifier of the org-wide ACL namespace.
const ORG_ACL_DB_ID: DatabaseId = DatabaseId::new(0);
/// Object identifier of the per-database strict ACL marker.
const ACL_STRICT_OBJECT_ID: u64 = u64::MAX;

/// Derives a stable non-table ACL object identifier.
///
/// Table ACL records use the table identifier directly. Every allocated table
/// identifier stays below the signed 64-bit bound, so the mirrored hash range
/// at the top of `u64` never collides with a table record.
fn acl_object_id(namespace: &str, name: &str) -> u64 {
  u64::MAX - seed_id(namespace, name)
}

/// Raw key of one ACL row in the reserved namespace.
fn acl_raw_key(org_id: OrgId, db_id: DatabaseId, schema_id: SchemaId, object_id: u64) -> Vec<u8> {
  meta_object_key(
    MetaKind::Extension.table_id(),
    org_id.get(),
    db_id.get(),
    schema_id.get(),
    object_id,
  )
}

/// Raw key of the single ACL record owned by `table_id`.
fn table_acl_raw_key(org_id: OrgId, db_id: DatabaseId, table_id: TableId) -> Vec<u8> {
  acl_raw_key(org_id, db_id, ACL_SCHEMA_ID, table_id.get())
}

/// Catalog name of the single ACL record owned by `table_id`.
fn table_acl_name(table_id: TableId) -> String {
  format!("acl:t:{}", table_id.get())
}

fn obj_acl_identity(db_id: DatabaseId, kind: ObjAclKind, obj_id: u64) -> (DatabaseId, String, u64) {
  let scope_db = if kind == ObjAclKind::Database {
    ORG_ACL_DB_ID
  } else {
    db_id
  };
  let name = format!("acl:o:{}:{obj_id}", kind.tag());
  let key_id = acl_object_id("acl:obj", &name);
  (scope_db, name, key_id)
}

fn obj_owner_identity(kind: ObjAclKind, obj_id: u64) -> (String, u64) {
  let name = format!("own:o:{}:{obj_id}", kind.tag());
  let key_id = acl_object_id("acl:owner", &name);
  (name, key_id)
}

/// Applies incremental `GRANT`/`REVOKE` deltas onto a committed grant list.
fn apply_grant_delta_li(grant_li: &mut Vec<TableAclGrant>, delta_li: &[TableAclDelta]) {
  for delta in delta_li {
    if delta.revoke_bits != 0 || delta.revoke_grant_option_bits != 0 {
      for stored in grant_li.iter_mut() {
        if stored.role_id == delta.role_id
          && (delta.match_any_grantor || stored.grantor == delta.grantor)
        {
          stored.bits &= !delta.revoke_bits;
          stored.grant_option_bits =
            (stored.grant_option_bits & !delta.revoke_grant_option_bits) & stored.bits;
        }
      }
    }
    if delta.grant_bits != 0 {
      match grant_li
        .iter_mut()
        .find(|stored| stored.role_id == delta.role_id && stored.grantor == delta.grantor)
      {
        Some(stored) => {
          stored.bits |= delta.grant_bits;
          stored.grant_option_bits |= delta.grant_option_bits & delta.grant_bits;
        }
        None => {
          grant_li.push(TableAclGrant {
            role_id: delta.role_id,
            bits: delta.grant_bits,
            grant_option_bits: delta.grant_option_bits & delta.grant_bits,
            grantor: delta.grantor,
          });
        }
      }
    }
  }
  grant_li.retain(|grant| grant.bits != 0);
}

/// Marks `(org_id, db_id)` as ACL-strict in the reserved namespace.
pub(crate) async fn persist_db_acl_strict<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  budget: TimeoutBudget,
) -> Result<()> {
  let key = acl_raw_key(org_id, db_id, ACL_SCHEMA_ID, ACL_STRICT_OBJECT_ID);
  let obj = strict_marker(org_id, db_id);
  catalog.put_raw(&key, &obj.encode()?, budget).await?;
  Ok(())
}

/// Applies one table-level ACL update to the table's single grant record.
pub(crate) async fn persist_table_acl<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  table_id: TableId,
  update: TableAclUpdate,
  budget: TimeoutBudget,
) -> Result<Vec<TableAclGrant>> {
  let key = table_acl_raw_key(org_id, db_id, table_id);
  let name = table_acl_name(table_id);
  let mut merged_li: Vec<TableAclGrant> = Vec::new();
  catalog
    .update_raw_with_retry(&key, budget, |current| {
      let mut grant_li = match current {
        Some(raw) => match decode_ext_payload(&MetaObject::decode(raw)?)? {
          DecodedExtPayload::TableAcl(stored) if stored.table_id == table_id => stored.grant_li,
          _ => return Err(Error::Catalog(Box::new(CatalogError::CorruptValue))),
        },
        None => Vec::new(),
      };
      match &update {
        TableAclUpdate::Full(replace_li) => grant_li.clone_from(replace_li),
        TableAclUpdate::DeltaList(delta_li) => apply_grant_delta_li(&mut grant_li, delta_li),
        TableAclUpdate::SeedAndDelta { seed_li, delta_li } => {
          if current.is_none() {
            grant_li.clone_from(seed_li);
          }
          apply_grant_delta_li(&mut grant_li, delta_li);
        }
      }
      grant_li.retain(|grant| grant.bits != 0);
      merged_li.clone_from(&grant_li);
      if grant_li.is_empty() {
        return Ok(None);
      }
      let obj = meta_obj(
        MetaKey {
          org_id,
          db_id,
          schema_id: ACL_SCHEMA_ID,
          object_id: table_id.get(),
        },
        &name,
        0,
        encode_table_acl_payload(&TableAclPayload { table_id, grant_li }),
      );
      Ok(Some(obj.encode()?))
    })
    .await?;
  Ok(merged_li)
}

/// Applies one non-table object ACL update with CAS merge.
pub(crate) async fn persist_obj_acl<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
  target: ObjAclTarget,
  update: TableAclUpdate,
  keep_empty: bool,
  budget: TimeoutBudget,
) -> Result<Vec<TableAclGrant>> {
  let ObjAclTarget {
    org_id,
    db_id,
    kind,
    obj_id,
  } = target;
  let (scope_db, name, key_id) = obj_acl_identity(db_id, kind, obj_id);
  let key = acl_raw_key(org_id, scope_db, ACL_SCHEMA_ID, key_id);
  let mut merged_li: Vec<TableAclGrant> = Vec::new();
  catalog
    .update_raw_with_retry(&key, budget, |current| {
      let mut grant_li = match current {
        Some(raw) => match decode_ext_payload(&MetaObject::decode(raw)?)? {
          DecodedExtPayload::ObjAcl(stored) if stored.kind == kind && stored.obj_id == obj_id => {
            stored.grant_li
          }
          _ => return Err(Error::Catalog(Box::new(CatalogError::CorruptValue))),
        },
        None => Vec::new(),
      };
      match &update {
        TableAclUpdate::Full(replace_li) => grant_li.clone_from(replace_li),
        TableAclUpdate::DeltaList(delta_li) => apply_grant_delta_li(&mut grant_li, delta_li),
        TableAclUpdate::SeedAndDelta { seed_li, delta_li } => {
          if current.is_none() {
            grant_li.clone_from(seed_li);
          }
          apply_grant_delta_li(&mut grant_li, delta_li);
        }
      }
      grant_li.retain(|grant| grant.bits != 0);
      merged_li.clone_from(&grant_li);
      if grant_li.is_empty() && !keep_empty {
        return Ok(None);
      }
      let obj = meta_obj(
        MetaKey {
          org_id,
          db_id: scope_db,
          schema_id: ACL_SCHEMA_ID,
          object_id: key_id,
        },
        &name,
        0,
        encode_obj_acl_payload(&ObjAclPayload {
          kind,
          obj_id,
          grant_li,
        }),
      );
      Ok(Some(obj.encode()?))
    })
    .await?;
  Ok(merged_li)
}

/// Deletes the single ACL record owned by `table_id`.
pub(crate) async fn delete_table_acl_li<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  table_id: TableId,
  budget: TimeoutBudget,
) -> Result<()> {
  let key = table_acl_raw_key(org_id, db_id, table_id);
  catalog.delete_raw_li(&[key], budget).await?;
  Ok(())
}

/// Deletes the ACL record of one non-table object.
pub(crate) async fn delete_obj_acl<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  kind: ObjAclKind,
  obj_id: u64,
  budget: TimeoutBudget,
) -> Result<()> {
  let (scope_db, _, key_id) = obj_acl_identity(db_id, kind, obj_id);
  let key = acl_raw_key(org_id, scope_db, ACL_SCHEMA_ID, key_id);
  catalog.delete_raw_li(&[key], budget).await?;
  Ok(())
}

/// Persists the owner role of one non-table object `(kind, obj_id)`.
pub(crate) async fn persist_obj_owner<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  entry: &ObjOwnerPayload,
  budget: TimeoutBudget,
) -> Result<()> {
  let (name, key_id) = obj_owner_identity(entry.kind, entry.obj_id);
  let key = acl_raw_key(org_id, db_id, ACL_SCHEMA_ID, key_id);
  let obj = meta_obj(
    MetaKey {
      org_id,
      db_id,
      schema_id: ACL_SCHEMA_ID,
      object_id: key_id,
    },
    &name,
    0,
    encode_obj_owner_payload(entry),
  );
  catalog.put_raw(&key, &obj.encode()?, budget).await?;
  Ok(())
}

/// Deletes the persisted owner record of one non-table object `(kind, obj_id)`.
pub(crate) async fn delete_obj_owner<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  kind: ObjAclKind,
  obj_id: u64,
  budget: TimeoutBudget,
) -> Result<()> {
  let (_, key_id) = obj_owner_identity(kind, obj_id);
  let key = acl_raw_key(org_id, db_id, ACL_SCHEMA_ID, key_id);
  catalog.delete_raw_li(&[key], budget).await?;
  Ok(())
}

/// Persists or deletes one `ALTER DEFAULT PRIVILEGES` entry in the reserved namespace.
pub(crate) async fn persist_default_acl<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  entry: &DefaultAclPayload,
  budget: TimeoutBudget,
) -> Result<()> {
  let name = format!(
    "acl:d:{}:{}:{}:{}",
    entry.owner_id.get(),
    entry.schema_id.get(),
    entry.obj_kind,
    entry.grantee_id.get()
  );
  let object_id = acl_object_id("acl:default", &name);
  let key = acl_raw_key(org_id, db_id, ACL_SCHEMA_ID, object_id);
  if entry.bits == 0 {
    catalog.delete_raw_li(&[key], budget).await?;
    return Ok(());
  }
  let obj = meta_obj(
    MetaKey {
      org_id,
      db_id,
      schema_id: ACL_SCHEMA_ID,
      object_id,
    },
    &name,
    0,
    encode_default_acl_payload(entry),
  );
  catalog.put_raw(&key, &obj.encode()?, budget).await?;
  Ok(())
}

/// Persists or deletes a role's startup `SET role` target under the org-level
/// ACL namespace (`db_id = 0, schema_id = 0`) so dropping user databases never
/// discards org-wide defaults.
pub(crate) async fn persist_role_default_role<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
  org_id: OrgId,
  role_id: RoleId,
  db_id: Option<DatabaseId>,
  entry: Option<&RoleDefaultPayload>,
  budget: TimeoutBudget,
) -> Result<()> {
  let name = format!(
    "acl:r:{}:{}",
    role_id.get(),
    db_id.map_or(0, DatabaseId::get)
  );
  let object_id = acl_object_id("acl:role_default", &name);
  let key = acl_raw_key(org_id, ORG_ACL_DB_ID, ACL_SCHEMA_ID, object_id);
  let Some(payload) = entry else {
    catalog.delete_raw_li(&[key], budget).await?;
    return Ok(());
  };
  let obj = meta_obj(
    MetaKey {
      org_id,
      db_id: ORG_ACL_DB_ID,
      schema_id: ACL_SCHEMA_ID,
      object_id,
    },
    &name,
    0,
    encode_role_default_payload(payload),
  );
  catalog.put_raw(&key, &obj.encode()?, budget).await?;
  Ok(())
}

/// Loads every org-level startup `SET role` and database ACL entry stored
/// under `(org_id, 0, 0)` at an existing snapshot.
pub(crate) async fn load_org_acl_li_at<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
  org_id: OrgId,
  ts: Tso,
  budget: TimeoutBudget,
) -> Result<(Vec<RoleDefaultPayload>, Vec<ObjAclPayload>)> {
  let mut role_default_li = Vec::new();
  let mut db_acl_li = Vec::new();
  for obj in catalog
    .list_meta_object_li_at(
      MetaKind::Extension,
      (org_id, ORG_ACL_DB_ID, ACL_SCHEMA_ID),
      ts,
      budget,
    )
    .await?
  {
    match decode_ext_payload(&obj)? {
      DecodedExtPayload::RoleDefaultRole(entry) => role_default_li.push(entry),
      DecodedExtPayload::ObjAcl(entry) if entry.kind == ObjAclKind::Database => {
        db_acl_li.push(entry);
      }
      _ => {}
    }
  }
  Ok((role_default_li, db_acl_li))
}

pub(crate) fn strict_marker(org_id: OrgId, db_id: DatabaseId) -> MetaObject {
  meta_obj(
    MetaKey {
      org_id,
      db_id,
      schema_id: ACL_SCHEMA_ID,
      object_id: ACL_STRICT_OBJECT_ID,
    },
    "acl:strict",
    0,
    encode_db_acl_strict_payload(),
  )
}
