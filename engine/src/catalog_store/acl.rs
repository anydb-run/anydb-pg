//! Persistence helpers for PG object ACLs, object owners, default privileges,
//! and startup role defaults.
//!
//! Every database-scoped ACL row lives in the reserved schema zero, which no
//! user schema drop can touch. Table ACLs are stored one record per table, so a
//! `DROP TABLE` removes the whole record with one key instead of scanning
//! the extension table.

use std::time::Instant;

use anydb_base::{
  DatabaseId, OrgId, RoleId, SchemaId, TableId, TimeoutBudget, Tso, tso_to_hlc_u64,
};
use anydb_catalog::{
  Catalog, CatalogMutation, Error as CatalogError, MetaKind, MetaObject, commit_txn_mutations,
  is_cas_conflict, meta_object_key, meta_object_schema_prefix, parse_meta_object_key,
};
use anydb_spi_kv::{KeyRange, KvStore, KvTxn, WriteCond};
use ihash::{HashMap, HashMapExt};
use ordkey::prefix_end;

use super::{
  MetaKey,
  ext_codec::{
    DecodedExtPayload, decode_ext_payload, encode_db_acl_strict_payload,
    encode_default_acl_payload, encode_obj_acl_payload, encode_obj_owner_payload,
    encode_role_default_payload, encode_table_acl_payload,
  },
  meta_obj,
};
use crate::{
  Error, Result,
  engine::{
    DefaultAclPayload, ObjAclKind, ObjAclPayload, ObjAclTarget, ObjOwnerPayload,
    RoleDefaultPayload, TableAclDelta, TableAclGrant, TableAclPayload, TableAclUpdate, seed_id,
  },
};

/// Reserved schema identifier of the database-scoped ACL namespace.
const ACL_SCHEMA_ID: SchemaId = SchemaId::new(0);
/// Reserved database identifier of the org-wide ACL namespace.
const ORG_ACL_DB_ID: DatabaseId = DatabaseId::new(0);
/// Object identifier of the per-database strict ACL marker.
const ACL_STRICT_OBJECT_ID: u64 = u64::MAX;
/// Maximum CAS retries for atomic multi-target ACL commits.
const ACL_CAS_RETRY_MAX: u32 = 8;

/// Target metadata record modified inside an atomic ACL transaction batch.
#[derive(Clone, Copy)]
pub(crate) enum AclWriteTarget {
  Table {
    org_id: OrgId,
    db_id: DatabaseId,
    table_id: TableId,
  },
  Obj {
    target: ObjAclTarget,
    keep_empty: bool,
  },
}

/// One pending ACL update to validate, merge, and commit inside a single `KvTxn`.
pub(crate) struct AclWriteSpec {
  pub target: AclWriteTarget,
  pub update: TableAclUpdate,
}

struct PendingAclWrite {
  target: AclWriteTarget,
  raw_key: Vec<u8>,
  org_id: OrgId,
  scope_db: DatabaseId,
  object_id: u64,
  name: String,
  keep_empty: bool,
  update: TableAclUpdate,
}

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

type AclTargetParts = (Vec<u8>, OrgId, DatabaseId, u64, String, bool);

fn acl_target_parts(target: AclWriteTarget) -> AclTargetParts {
  match target {
    AclWriteTarget::Table {
      org_id,
      db_id,
      table_id,
    } => {
      let key = table_acl_raw_key(org_id, db_id, table_id);
      (
        key,
        org_id,
        db_id,
        table_id.get(),
        table_acl_name(table_id),
        false,
      )
    }
    AclWriteTarget::Obj { target, keep_empty } => {
      let (scope_db, name, key_id) = obj_acl_identity(target.db_id, target.kind, target.obj_id);
      let key = acl_raw_key(target.org_id, scope_db, ACL_SCHEMA_ID, key_id);
      (key, target.org_id, scope_db, key_id, name, keep_empty)
    }
  }
}

/// Applies one `TableAclUpdate` onto a stored grant list and strips empty entries.
fn apply_acl_update(
  mut grant_li: Vec<TableAclGrant>,
  missing_row: bool,
  update: &TableAclUpdate,
) -> Vec<TableAclGrant> {
  match update {
    TableAclUpdate::Full(replace_li) => grant_li.clone_from(replace_li),
    TableAclUpdate::DeltaList(delta_li) => apply_grant_delta_li(&mut grant_li, delta_li),
    TableAclUpdate::SeedAndDelta { seed_li, delta_li } => {
      if missing_row {
        grant_li.clone_from(seed_li);
      }
      apply_grant_delta_li(&mut grant_li, delta_li);
    }
  }
  grant_li.retain(|grant| grant.bits != 0);
  grant_li
}

fn decode_target_acl(target: AclWriteTarget, raw: &[u8]) -> Result<Vec<TableAclGrant>> {
  let obj = MetaObject::decode(raw)?;
  match (target, decode_ext_payload(&obj)?) {
    (AclWriteTarget::Table { table_id, .. }, DecodedExtPayload::TableAcl(stored))
      if stored.table_id == table_id =>
    {
      Ok(stored.grant_li)
    }
    (AclWriteTarget::Obj { target, .. }, DecodedExtPayload::ObjAcl(stored))
      if stored.kind == target.kind && stored.obj_id == target.obj_id =>
    {
      Ok(stored.grant_li)
    }
    _ => Err(Error::Catalog(Box::new(CatalogError::CorruptValue))),
  }
}

fn encode_target_acl(
  item: &PendingAclWrite,
  grant_li: Vec<TableAclGrant>,
) -> Result<Option<Vec<u8>>> {
  if grant_li.is_empty() && !item.keep_empty {
    return Ok(None);
  }
  let payload = match item.target {
    AclWriteTarget::Table { table_id, .. } => {
      encode_table_acl_payload(&TableAclPayload { table_id, grant_li })
    }
    AclWriteTarget::Obj { target, .. } => encode_obj_acl_payload(&ObjAclPayload {
      kind: target.kind,
      obj_id: target.obj_id,
      grant_li,
    }),
  };
  let obj = meta_obj(
    MetaKey {
      org_id: item.org_id,
      db_id: item.scope_db,
      schema_id: ACL_SCHEMA_ID,
      object_id: item.object_id,
    },
    &item.name,
    0,
    payload,
  );
  Ok(Some(obj.encode()?))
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
  let target = AclWriteTarget::Table {
    org_id,
    db_id,
    table_id,
  };
  let mut merged_li: Vec<TableAclGrant> = Vec::new();
  catalog
    .update_raw_with_retry::<Error, _>(&key, budget, |current| {
      let current_grants = match current {
        Some(raw) => decode_target_acl(target, raw)?,
        None => Vec::new(),
      };
      let grant_li = apply_acl_update(current_grants, current.is_none(), &update);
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
  let write_target = AclWriteTarget::Obj { target, keep_empty };
  let mut merged_li: Vec<TableAclGrant> = Vec::new();
  catalog
    .update_raw_with_retry::<Error, _>(&key, budget, |current| {
      let current_grants = match current {
        Some(raw) => decode_target_acl(write_target, raw)?,
        None => Vec::new(),
      };
      let grant_li = apply_acl_update(current_grants, current.is_none(), &update);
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

/// Deduplicates, validates, merges, and persists `strict_db` plus all target
/// ACL updates inside one atomic `KvTxn`, returning the committed grant lists.
pub(crate) async fn persist_acl_batch<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
  strict_db: Option<(OrgId, DatabaseId)>,
  spec_li: Vec<AclWriteSpec>,
  budget: TimeoutBudget,
) -> Result<Vec<(AclWriteTarget, Vec<TableAclGrant>)>> {
  if strict_db.is_none() && spec_li.is_empty() {
    return Ok(Vec::new());
  }
  let mut pending_li: Vec<PendingAclWrite> = Vec::with_capacity(spec_li.len());
  let mut key_idx: HashMap<Vec<u8>, usize> = HashMap::with_capacity(spec_li.len());
  for spec in spec_li {
    let (raw_key, org_id, scope_db, object_id, name, keep_empty) = acl_target_parts(spec.target);
    if let Some(&idx) = key_idx.get(&raw_key) {
      match (&mut pending_li[idx].update, spec.update) {
        (
          TableAclUpdate::DeltaList(cur) | TableAclUpdate::SeedAndDelta { delta_li: cur, .. },
          TableAclUpdate::DeltaList(more) | TableAclUpdate::SeedAndDelta { delta_li: more, .. },
        ) => cur.extend(more),
        (dst, replacement) => *dst = replacement,
      }
    } else {
      let idx = pending_li.len();
      key_idx.insert(raw_key.clone(), idx);
      pending_li.push(PendingAclWrite {
        target: spec.target,
        raw_key,
        org_id,
        scope_db,
        object_id,
        name,
        keep_empty,
        update: spec.update,
      });
    }
  }
  let strict_row = strict_db
    .map(|(org_id, db_id)| {
      Ok::<_, Error>((
        acl_raw_key(org_id, db_id, ACL_SCHEMA_ID, ACL_STRICT_OBJECT_ID),
        strict_marker(org_id, db_id).encode()?,
      ))
    })
    .transpose()?;
  let backend = catalog.backend();
  let mut attempt = 0_u32;
  loop {
    let deadline = budget.effective_deadline_checked()?;
    let txn = backend.begin(deadline).await?;
    let mut read_key_li: Vec<&[u8]> =
      Vec::with_capacity(pending_li.len() + usize::from(strict_row.is_some()));
    if let Some((key, _)) = &strict_row {
      read_key_li.push(key.as_slice());
    }
    read_key_li.extend(pending_li.iter().map(|item| item.raw_key.as_slice()));
    let raw_li = match txn.batch_get(&read_key_li, deadline).await {
      Ok(v) => v,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err.into());
      }
    };
    let mut raw_iter = raw_li.into_iter();
    let strict_raw = if strict_row.is_some() {
      raw_iter.next().flatten()
    } else {
      None
    };
    let mut mutation_li = Vec::with_capacity(pending_li.len() + 1);
    if let Some((key, val)) = &strict_row
      && strict_raw.is_none()
    {
      mutation_li
        .push(CatalogMutation::put_owned(key.clone(), val.clone()).with_cond(WriteCond::IfAbsent));
    }
    let mut merged_li_out = Vec::with_capacity(pending_li.len());
    for (item, current_opt) in pending_li.iter().zip(raw_iter) {
      let current_grants = match current_opt.as_deref() {
        Some(raw) => match decode_target_acl(item.target, raw) {
          Ok(g) => g,
          Err(err) => {
            let _ = txn.rollback().await;
            return Err(err);
          }
        },
        None => Vec::new(),
      };
      let grant_li = apply_acl_update(current_grants, current_opt.is_none(), &item.update);
      let next_opt = match encode_target_acl(item, grant_li.clone()) {
        Ok(next) => next,
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err);
        }
      };
      merged_li_out.push(grant_li);
      if next_opt.as_deref() != current_opt.as_deref() {
        let cond = if current_opt.is_some() {
          WriteCond::IfPresent
        } else {
          WriteCond::IfAbsent
        };
        mutation_li.push(match next_opt {
          Some(bytes) => CatalogMutation::put_owned(item.raw_key.clone(), bytes).with_cond(cond),
          None => CatalogMutation::delete(&item.raw_key).with_cond(cond),
        });
      }
    }
    if !mutation_li.is_empty() {
      match commit_txn_mutations(backend, txn, mutation_li, budget).await {
        Ok(_) => {}
        Err(CatalogError::Kv(ref kv_err))
          if is_cas_conflict(kv_err) && attempt < ACL_CAS_RETRY_MAX =>
        {
          attempt += 1;
          hio::maybe_yield().await;
          continue;
        }
        Err(err) => return Err(err.into()),
      }
    } else {
      let _ = txn.rollback().await;
    }
    return Ok(
      pending_li
        .into_iter()
        .map(|item| item.target)
        .zip(merged_li_out)
        .collect(),
    );
  }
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
/// under `(org_id, 0, 0)` at an existing snapshot in a single bounded scan.
pub(crate) async fn load_org_acl_li_at<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
  org_id: OrgId,
  ts: Tso,
  budget: TimeoutBudget,
) -> Result<(Vec<RoleDefaultPayload>, Vec<ObjAclPayload>)> {
  let deadline = budget.effective_deadline_ms(Instant::now())?;
  let begin = meta_object_schema_prefix(
    MetaKind::Extension.table_id(),
    org_id.get(),
    ORG_ACL_DB_ID.get(),
    ACL_SCHEMA_ID.get(),
  );
  let end = prefix_end(&begin).ok_or(CatalogError::CorruptKey)?;
  let pair_li = catalog
    .backend()
    .scan(
      &KeyRange::forward(begin, end, usize::MAX),
      Some(tso_to_hlc_u64(ts.get())),
      deadline,
    )
    .await?;
  let mut role_default_li = Vec::new();
  let mut db_acl_li = Vec::new();
  for pair in pair_li {
    let Some((key_org, key_db, key_schema, _)) =
      parse_meta_object_key(MetaKind::Extension.table_id(), &pair.key)
    else {
      return Err(Error::Catalog(Box::new(CatalogError::CorruptKey)));
    };
    if key_org != org_id.get() || key_db != ORG_ACL_DB_ID.get() || key_schema != ACL_SCHEMA_ID.get()
    {
      return Err(Error::Catalog(Box::new(CatalogError::CorruptKey)));
    }
    let obj = MetaObject::decode(&pair.val)?;
    if obj.org_id != org_id || obj.db_id != ORG_ACL_DB_ID || obj.schema_id != ACL_SCHEMA_ID {
      return Err(Error::Catalog(Box::new(CatalogError::CorruptValue)));
    }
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
