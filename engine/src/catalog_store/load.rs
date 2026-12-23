//! One-database lazy load over a single consistent catalog snapshot.

use std::time::Instant;

use anydb_base::{DatabaseId, OrgId, SchemaId, TableId, TimeoutBudget, Tso};
use anydb_catalog::{
  Catalog, MetaKind, MetaObject, TableMeta, hlc_to_tso_u64, obj_key, schema_key, tso_to_hlc_u64,
};
use anydb_spi_kv::{KvStore, KvTxn};
use crate::Result;

use super::{
  DecodedPolicy, DecodedTrigger, LoadedAclState, LoadedDb, LoadedPolicy, LoadedSchema, LoadedTable,
  LoadedTrigger,
  acl::load_org_acl_li_at,
  codec::{
    DecodedTableExt, decode_enum_meta, decode_policy, decode_publication_entry, decode_schema_meta,
    decode_seq_entry, decode_subscription_entry, decode_table_ext, decode_trigger,
    decode_view_entry,
  },
  ext_codec::{DecodedExtPayload, decode_ext_payload},
};
use crate::sql::EmbedTable;

/// Loads exactly one database and every object it owns.
///
/// The scan is bounded by `(org_id, db_id)`, so a cold database costs one
/// metadata pass over its own rows and never enumerates the cluster. Every
/// sub-scan reuses the database row's `read_ts`, so a concurrent DDL can never
/// tear the snapshot across two TSOs.
pub(crate) async fn load_database<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  budget: TimeoutBudget,
) -> Result<(Option<LoadedDb>, Tso)> {
  let (db, read_ts) = catalog.get_database_with_ts(org_id, db_id, budget).await?;
  let Some(db) = db else {
    return Ok((None, read_ts));
  };
  let mut loaded = LoadedDb {
    db,
    read_ts,
    catalog_epoch: 0,
    schema_li: Vec::new(),
    table_li: Vec::new(),
    view_li: Vec::new(),
    sequence_li: Vec::new(),
    enum_li: Vec::new(),
    pub_li: Vec::new(),
    sub_li: Vec::new(),
    trigger_li: Vec::new(),
    policy_li: Vec::new(),
    part_li: Vec::new(),
    gin_li: Vec::new(),
    hnsw_li: Vec::new(),
    routine_li: Vec::new(),
    extension_li: Vec::new(),
    c_func_li: Vec::new(),
    acl: LoadedAclState::default(),
  };

  for obj in catalog
    .list_schema_li_at(org_id, db_id, read_ts, budget)
    .await?
  {
    loaded.schema_li.push(decode_schema_meta(&obj)?);
  }
  let table_start = loaded.table_li.len();
  for (meta, ext_li, catalog_epoch) in catalog
    .list_table_with_ext_li_at(org_id, db_id, read_ts, budget)
    .await?
  {
    loaded.catalog_epoch = loaded.catalog_epoch.max(catalog_epoch);
    let DecodedTableExt {
      identity_col,
      fk_li,
      temp_owner,
      part_entry,
      gin_snapshot_li,
      hnsw_snapshot_li,
    } = decode_table_ext(&meta, &ext_li)?;
    if let Some(part) = part_entry {
      loaded.part_li.push(part);
    }
    loaded.gin_li.extend(gin_snapshot_li);
    loaded.hnsw_li.extend(hnsw_snapshot_li);
    let name = meta.name.to_string();
    loaded.table_li.push((
      name,
      EmbedTable {
        meta,
        identity_col,
        temp_owner,
        policy_li: Vec::new(),
        fk_li,
      },
    ));
  }
  for obj in catalog
    .list_meta_object_db_li_at(MetaKind::View, org_id, db_id, read_ts, budget)
    .await?
  {
    loaded.view_li.push(decode_view_entry(&obj)?);
  }
  for obj in catalog
    .list_meta_object_db_li_at(MetaKind::Sequence, org_id, db_id, read_ts, budget)
    .await?
  {
    loaded.sequence_li.push(decode_seq_entry(&obj)?);
  }
  for obj in catalog
    .list_meta_object_db_li_at(MetaKind::Enum, org_id, db_id, read_ts, budget)
    .await?
  {
    loaded.enum_li.push(decode_enum_meta(&obj)?);
  }
  for obj in catalog
    .list_meta_object_db_li_at(MetaKind::Policy, org_id, db_id, read_ts, budget)
    .await?
  {
    let DecodedPolicy {
      policy_meta,
      rls_policy,
    } = decode_policy(&obj)?;
    let lower_name = policy_meta.name.as_str().to_ascii_lowercase();
    let table_id = policy_meta.table_id;
    if let Some((_, tbl)) = loaded.table_li[table_start..]
      .iter_mut()
      .find(|(_, tbl)| tbl.meta.table_id == table_id)
    {
      tbl.policy_li.push(policy_meta.clone());
    }
    loaded.policy_li.push(LoadedPolicy {
      object_id: obj.object_id,
      table_id: table_id.get(),
      lower_name,
      policy_meta,
      rls_policy,
    });
  }
  for obj in catalog
    .list_meta_object_db_li_at(MetaKind::Trigger, org_id, db_id, read_ts, budget)
    .await?
  {
    let DecodedTrigger { table_id, meta } = decode_trigger(&obj)?;
    loaded.trigger_li.push(LoadedTrigger {
      object_id: obj.object_id,
      table_id,
      meta,
    });
  }
  for obj in catalog
    .list_meta_object_db_li_at(MetaKind::Publication, org_id, db_id, read_ts, budget)
    .await?
  {
    loaded.pub_li.push(decode_publication_entry(&obj)?);
  }
  for obj in catalog
    .list_meta_object_db_li_at(MetaKind::Subscription, org_id, db_id, read_ts, budget)
    .await?
  {
    loaded.sub_li.push(decode_subscription_entry(&obj)?);
  }
  for obj in catalog
    .list_meta_object_db_li_at(MetaKind::Extension, org_id, db_id, read_ts, budget)
    .await?
  {
    match decode_ext_payload(&obj)? {
      DecodedExtPayload::Extension(ext) => {
        loaded
          .extension_li
          .push((obj.schema_id, obj.object_id, ext));
      }
      DecodedExtPayload::CFunc(cf) => {
        loaded.c_func_li.push((obj.schema_id, obj.object_id, cf));
      }
      DecodedExtPayload::Routine { src, owner_role_id } => {
        loaded
          .routine_li
          .push((obj.schema_id, obj.object_id, src, owner_role_id));
      }
      DecodedExtPayload::TableAcl(entry) => {
        loaded.acl.table_acl_li.push((org_id, db_id, entry));
      }
      DecodedExtPayload::ObjAcl(entry) => {
        loaded.acl.obj_acl_li.push((org_id, db_id, entry));
      }
      DecodedExtPayload::ObjOwner(entry) => {
        loaded.acl.obj_owner_li.push((org_id, db_id, entry));
      }
      DecodedExtPayload::DefaultAcl(entry) => {
        loaded.acl.default_acl_li.push((org_id, db_id, entry));
      }
      DecodedExtPayload::RoleDefaultRole(entry) => {
        loaded.acl.role_default_li.push((org_id, entry));
      }
      DecodedExtPayload::DbAclStrict => {
        loaded.acl.strict_db_li.push((org_id, db_id));
      }
    }
  }
  let (role_default_li, db_acl_li) = load_org_acl_li_at(catalog, org_id, read_ts, budget).await?;
  for entry in role_default_li {
    loaded.acl.role_default_li.push((org_id, entry));
  }
  for entry in db_acl_li {
    loaded
      .acl
      .obj_acl_li
      .push((org_id, DatabaseId::new(entry.obj_id), entry));
  }
  Ok((Some(loaded), read_ts))
}

/// Loads one table descriptor, its extension facts and index snapshots by point lookup.
pub(crate) async fn load_table_point_li<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  req_li: &[(SchemaId, TableId)],
  budget: TimeoutBudget,
) -> Result<Vec<Option<LoadedTable>>> {
  let backend = catalog.backend();
  let txn = backend
    .begin(budget.effective_deadline_ms(Instant::now()))
    .await?;
  let ts = txn.start_ts();
  let key_li: Vec<Vec<u8>> = req_li
    .iter()
    .map(|(schema_id, table_id)| {
      obj_key(org_id.get(), db_id.get(), schema_id.get(), table_id.get())
    })
    .collect();
  let key_refs: Vec<&[u8]> = key_li.iter().map(Vec::as_slice).collect();
  let raw_li = txn
    .batch_get(
      &key_refs,
      budget.effective_deadline_ms(Instant::now()),
    )
    .await;
  let _ = txn.rollback().await;
  let raw_li = raw_li?;
  let mut out = Vec::with_capacity(raw_li.len());
  let _ = ts;
  for raw in raw_li {
    let Some(raw) = raw else {
      out.push(None);
      continue;
    };
    let (meta, ext_li, _epoch) = TableMeta::decode_with_ext_epoch(&raw)?;
    let decoded = decode_table_ext(&meta, &ext_li)?;
    out.push(Some(LoadedTable {
      table: EmbedTable {
        meta,
        identity_col: decoded.identity_col,
        temp_owner: decoded.temp_owner,
        policy_li: Vec::new(),
        fk_li: decoded.fk_li,
      },
      part_entry: decoded.part_entry,
      gin_li: decoded.gin_snapshot_li,
      hnsw_li: decoded.hnsw_snapshot_li,
    }));
  }
  Ok(out)
}

/// Reads one logical catalog row at an existing snapshot.
async fn get_raw_at<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
  key: &[u8],
  ts: u64,
  budget: TimeoutBudget,
) -> Result<Option<Vec<u8>>> {
  let mut raw_li = catalog
    .backend()
    .batch_get(
      &[key],
      Some(tso_to_hlc_u64(ts)),
      budget.effective_deadline_ms(Instant::now()),
    )
    .await?;
  Ok(raw_li.pop().flatten())
}

/// Loads one schema row and every non-table object it owns.
///
/// The reserved `(org, 0, 0)` namespace is loaded as org-wide role defaults
/// and database ACLs. User schemas load their schema row and the seven
/// schema-scoped metadata object kinds, so a function or policy change never
/// rescans tables or unrelated schemas.
pub(crate) async fn load_schema_point<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  schema_id: SchemaId,
  budget: TimeoutBudget,
) -> Result<LoadedSchema> {
  let txn = catalog
    .backend()
    .begin(budget.effective_deadline_ms(Instant::now()))
    .await?;
  let read_ts = Tso::new(hlc_to_tso_u64(txn.start_ts())?);
  let _ = txn.rollback().await;
  let mut loaded = LoadedSchema {
    schema: None,
    view_li: Vec::new(),
    sequence_li: Vec::new(),
    enum_li: Vec::new(),
    pub_li: Vec::new(),
    sub_li: Vec::new(),
    trigger_li: Vec::new(),
    policy_li: Vec::new(),
    routine_li: Vec::new(),
    extension_li: Vec::new(),
    c_func_li: Vec::new(),
    acl: LoadedAclState::default(),
  };
  if db_id.get() == 0 && schema_id.get() == 0 {
    let (role_default_li, db_acl_li) = load_org_acl_li_at(catalog, org_id, read_ts, budget).await?;
    for entry in role_default_li {
      loaded.acl.role_default_li.push((org_id, entry));
    }
    for entry in db_acl_li {
      loaded
        .acl
        .obj_acl_li
        .push((org_id, DatabaseId::new(entry.obj_id), entry));
    }
    return Ok(loaded);
  }
  let key = schema_key(org_id.get(), db_id.get(), schema_id.get());
  if let Some(raw) = get_raw_at(catalog, &key, read_ts.get(), budget).await? {
    let obj = MetaObject::decode(&raw)?;
    loaded.schema = Some(decode_schema_meta(&obj)?);
  }
  if schema_id.get() == 0 {
    for obj in catalog
      .list_meta_object_li_at(
        MetaKind::Extension,
        (org_id, db_id, schema_id),
        read_ts,
        budget,
      )
      .await?
    {
      match decode_ext_payload(&obj)? {
        DecodedExtPayload::TableAcl(entry) => {
          loaded.acl.table_acl_li.push((org_id, db_id, entry));
        }
        DecodedExtPayload::ObjAcl(entry) => {
          loaded.acl.obj_acl_li.push((org_id, db_id, entry));
        }
        DecodedExtPayload::ObjOwner(entry) => {
          loaded.acl.obj_owner_li.push((org_id, db_id, entry));
        }
        DecodedExtPayload::DefaultAcl(entry) => {
          loaded.acl.default_acl_li.push((org_id, db_id, entry));
        }
        DecodedExtPayload::RoleDefaultRole(entry) => {
          loaded.acl.role_default_li.push((org_id, entry));
        }
        DecodedExtPayload::DbAclStrict => {
          loaded.acl.strict_db_li.push((org_id, db_id));
        }
        DecodedExtPayload::Extension(_)
        | DecodedExtPayload::CFunc(_)
        | DecodedExtPayload::Routine { .. } => {}
      }
    }
    return Ok(loaded);
  }
  for obj in catalog
    .list_meta_object_li_at(MetaKind::View, (org_id, db_id, schema_id), read_ts, budget)
    .await?
  {
    loaded.view_li.push(decode_view_entry(&obj)?);
  }
  for obj in catalog
    .list_meta_object_li_at(
      MetaKind::Sequence,
      (org_id, db_id, schema_id),
      read_ts,
      budget,
    )
    .await?
  {
    loaded.sequence_li.push(decode_seq_entry(&obj)?);
  }
  for obj in catalog
    .list_meta_object_li_at(MetaKind::Enum, (org_id, db_id, schema_id), read_ts, budget)
    .await?
  {
    loaded.enum_li.push(decode_enum_meta(&obj)?);
  }
  for obj in catalog
    .list_meta_object_li_at(
      MetaKind::Policy,
      (org_id, db_id, schema_id),
      read_ts,
      budget,
    )
    .await?
  {
    let DecodedPolicy {
      policy_meta,
      rls_policy,
    } = decode_policy(&obj)?;
    let lower_name = policy_meta.name.as_str().to_ascii_lowercase();
    let table_id = policy_meta.table_id;
    loaded.policy_li.push(LoadedPolicy {
      object_id: obj.object_id,
      table_id: table_id.get(),
      lower_name,
      policy_meta,
      rls_policy,
    });
  }
  for obj in catalog
    .list_meta_object_li_at(
      MetaKind::Trigger,
      (org_id, db_id, schema_id),
      read_ts,
      budget,
    )
    .await?
  {
    let DecodedTrigger { table_id, meta } = decode_trigger(&obj)?;
    loaded.trigger_li.push(LoadedTrigger {
      object_id: obj.object_id,
      table_id,
      meta,
    });
  }
  for obj in catalog
    .list_meta_object_li_at(
      MetaKind::Publication,
      (org_id, db_id, schema_id),
      read_ts,
      budget,
    )
    .await?
  {
    loaded.pub_li.push(decode_publication_entry(&obj)?);
  }
  for obj in catalog
    .list_meta_object_li_at(
      MetaKind::Subscription,
      (org_id, db_id, schema_id),
      read_ts,
      budget,
    )
    .await?
  {
    loaded.sub_li.push(decode_subscription_entry(&obj)?);
  }
  for obj in catalog
    .list_meta_object_li_at(
      MetaKind::Extension,
      (org_id, db_id, schema_id),
      read_ts,
      budget,
    )
    .await?
  {
    match decode_ext_payload(&obj)? {
      DecodedExtPayload::Extension(ext) => {
        loaded
          .extension_li
          .push((obj.schema_id, obj.object_id, ext));
      }
      DecodedExtPayload::CFunc(cf) => {
        loaded.c_func_li.push((obj.schema_id, obj.object_id, cf));
      }
      DecodedExtPayload::Routine { src, owner_role_id } => {
        loaded
          .routine_li
          .push((obj.schema_id, obj.object_id, src, owner_role_id));
      }
      DecodedExtPayload::TableAcl(entry) => {
        loaded.acl.table_acl_li.push((org_id, db_id, entry));
      }
      DecodedExtPayload::ObjAcl(entry) => {
        loaded.acl.obj_acl_li.push((org_id, db_id, entry));
      }
      DecodedExtPayload::ObjOwner(entry) => {
        loaded.acl.obj_owner_li.push((org_id, db_id, entry));
      }
      DecodedExtPayload::DefaultAcl(entry) => {
        loaded.acl.default_acl_li.push((org_id, db_id, entry));
      }
      DecodedExtPayload::RoleDefaultRole(entry) => {
        loaded.acl.role_default_li.push((org_id, entry));
      }
      DecodedExtPayload::DbAclStrict => {
        loaded.acl.strict_db_li.push((org_id, db_id));
      }
    }
  }
  Ok(loaded)
}
