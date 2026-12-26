//! One-database lazy load over a single consistent catalog snapshot.

use std::time::Instant;

use anydb_base::{DatabaseId, OrgId, SchemaId, TableId, TimeoutBudget, Tso, tso_to_hlc_u64};
use anydb_catalog::{
  Catalog, Error as CatalogError, MetaKind, MetaObject, TableExtList, TableMeta,
  meta_object_db_prefix, meta_object_schema_prefix, obj_db_prefix, obj_key, parse_meta_object_key,
  parse_obj_key, parse_schema_key, schema_db_prefix, schema_key, table_id_of,
};
use anydb_spi_kv::{KeyRange, KvStore, KvTxn};
use anydb_spi_type::DeadlineMs;
use hio::try_join;
use ihash::HashMap;
use ordkey::prefix_end;

use super::{
  DecodedPolicy, DecodedTrigger, LoadedAclState, LoadedDb, LoadedPolicy, LoadedSchema,
  LoadedSchemaPolicy, LoadedTable, LoadedTrigger,
  acl::load_org_acl_li_at,
  codec::{
    DecodedTableExt, decode_enum_meta, decode_policy, decode_publication_entry, decode_schema_meta,
    decode_seq_entry, decode_subscription_entry, decode_table_ext, decode_trigger,
    decode_view_entry,
  },
  ext_codec::{DecodedExtPayload, decode_ext_payload},
};
use crate::{
  Result,
  engine::{ObjAclKind, SubscriptionEntry},
  plugin_host::{PersistedCFunc, PersistedExtension},
  sql::{EmbedTable, util::join_wave},
};

struct ExtLoadOut<'a> {
  allow_code: bool,
  acl: &'a mut LoadedAclState,
  extension_li: &'a mut Vec<(SchemaId, u64, PersistedExtension)>,
  c_func_li: &'a mut Vec<(SchemaId, u64, PersistedCFunc)>,
  routine_li: &'a mut Vec<super::LoadedRoutine>,
}

fn push_extension_row(
  obj: &MetaObject,
  org_id: OrgId,
  db_id: DatabaseId,
  out: &mut ExtLoadOut<'_>,
) -> Result<()> {
  match decode_ext_payload(obj)? {
    DecodedExtPayload::Extension(ext) if out.allow_code => {
      out.extension_li.push((obj.schema_id, obj.object_id, ext));
    }
    DecodedExtPayload::CFunc(cf) if out.allow_code => {
      out.c_func_li.push((obj.schema_id, obj.object_id, cf));
    }
    DecodedExtPayload::Routine { src, owner_role_id } if out.allow_code => {
      out
        .routine_li
        .push((obj.schema_id, obj.object_id, src, owner_role_id));
    }
    DecodedExtPayload::Extension(_)
    | DecodedExtPayload::CFunc(_)
    | DecodedExtPayload::Routine { .. } => {}
    DecodedExtPayload::TableAcl(entry) => {
      out.acl.table_acl_li.push((org_id, db_id, entry));
    }
    DecodedExtPayload::ObjAcl(entry) => {
      out.acl.obj_acl_li.push((org_id, db_id, entry));
    }
    DecodedExtPayload::ObjOwner(entry) => {
      out.acl.obj_owner_li.push((org_id, db_id, entry));
    }
    DecodedExtPayload::DefaultAcl(entry) => {
      out.acl.default_acl_li.push((org_id, db_id, entry));
    }
    DecodedExtPayload::RoleDefaultRole(entry) => {
      out.acl.role_default_li.push((org_id, entry));
    }
    DecodedExtPayload::DbAclStrict => {
      out.acl.strict_db_li.push((org_id, db_id));
    }
  }
  Ok(())
}

async fn load_db_schemas_at<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  ts: Tso,
  deadline: Option<DeadlineMs>,
) -> Result<Vec<MetaObject>> {
  let begin = schema_db_prefix(org_id.get(), db_id.get());
  let end = prefix_end(&begin).ok_or(CatalogError::CorruptKey)?;
  let pair_li = catalog
    .backend()
    .scan(
      &KeyRange::forward(begin, end, usize::MAX),
      Some(tso_to_hlc_u64(ts.get())),
      deadline,
    )
    .await?;
  let mut out = Vec::with_capacity(pair_li.len());
  for pair in pair_li {
    let (key_org, key_db, _) = parse_schema_key(&pair.key).ok_or(CatalogError::CorruptKey)?;
    if key_org != org_id.get() || key_db != db_id.get() {
      return Err(CatalogError::CorruptKey.into());
    }
    out.push(MetaObject::decode(&pair.val)?);
  }
  Ok(out)
}

async fn load_db_tables_at<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  ts: Tso,
  deadline: Option<DeadlineMs>,
) -> Result<Vec<(TableMeta, TableExtList, u64)>> {
  let begin = obj_db_prefix(org_id.get(), db_id.get());
  let end = prefix_end(&begin).ok_or(CatalogError::CorruptKey)?;
  let pair_li = catalog
    .backend()
    .scan(
      &KeyRange::forward(begin, end, usize::MAX),
      Some(tso_to_hlc_u64(ts.get())),
      deadline,
    )
    .await?;
  let mut out = Vec::with_capacity(pair_li.len());
  for pair in pair_li {
    let (key_org, key_db, ..) = parse_obj_key(&pair.key).ok_or(CatalogError::CorruptKey)?;
    if key_org != org_id.get() || key_db != db_id.get() {
      return Err(CatalogError::CorruptKey.into());
    }
    out.push(TableMeta::decode_with_ext_epoch(&pair.val)?);
  }
  Ok(out)
}

const ALL_META_KINDS: [MetaKind; 8] = [
  MetaKind::View,
  MetaKind::Sequence,
  MetaKind::Enum,
  MetaKind::Policy,
  MetaKind::Trigger,
  MetaKind::Publication,
  MetaKind::Subscription,
  MetaKind::Extension,
];

async fn load_db_meta_kind_at<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
  kind: MetaKind,
  org_id: OrgId,
  db_id: DatabaseId,
  ts: Tso,
  deadline: Option<DeadlineMs>,
) -> Result<Vec<(MetaKind, MetaObject)>> {
  let tid = kind.table_id();
  let begin = meta_object_db_prefix(tid, org_id.get(), db_id.get());
  let end = prefix_end(&begin).ok_or(CatalogError::CorruptKey)?;
  let pair_li = catalog
    .backend()
    .scan(
      &KeyRange::forward(begin, end, usize::MAX),
      Some(tso_to_hlc_u64(ts.get())),
      deadline,
    )
    .await?;
  let mut out = Vec::with_capacity(pair_li.len());
  for pair in pair_li {
    if table_id_of(&pair.key) != Some(tid) {
      return Err(CatalogError::CorruptKey.into());
    }
    let (key_org, key_db, ..) =
      parse_meta_object_key(tid, &pair.key).ok_or(CatalogError::CorruptKey)?;
    if key_org != org_id.get() || key_db != db_id.get() {
      return Err(CatalogError::CorruptKey.into());
    }
    let obj = MetaObject::decode(&pair.val)?;
    if obj.org_id != org_id || obj.db_id != db_id {
      return Err(CatalogError::CorruptValue.into());
    }
    out.push((kind, obj));
  }
  Ok(out)
}

async fn load_db_meta_objects_at<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  ts: Tso,
  deadline: Option<DeadlineMs>,
) -> Result<Vec<(MetaKind, MetaObject)>> {
  let fut_li: Vec<_> = ALL_META_KINDS
    .into_iter()
    .map(|kind| load_db_meta_kind_at(catalog, kind, org_id, db_id, ts, deadline))
    .collect();
  let per_kind_li = join_wave(fut_li).await?;
  let total_len: usize = per_kind_li.iter().map(Vec::len).sum();
  let mut out = Vec::with_capacity(total_len);
  for mut rows in per_kind_li {
    out.append(&mut rows);
  }
  Ok(out)
}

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
  catalog.cache().disable_payload_cache();
  let (db, read_ts) = catalog.get_database_with_ts(org_id, db_id, budget).await?;
  let Some(db) = db else {
    return Ok((None, read_ts));
  };
  let deadline = budget.effective_deadline_ms(Instant::now())?;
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

  // Issue 4 concurrent single-pass scans at the shared snapshot:
  // schemas, tables, the 8 MetaKind tables (View..=Extension), and org ACLs.
  let ((schema_rows, table_rows), (meta_rows, org_acl)) = try_join(
    try_join(
      load_db_schemas_at(catalog, org_id, db_id, read_ts, deadline),
      load_db_tables_at(catalog, org_id, db_id, read_ts, deadline),
    ),
    try_join(
      load_db_meta_objects_at(catalog, org_id, db_id, read_ts, deadline),
      load_org_acl_li_at(catalog, org_id, read_ts, budget),
    ),
  )
  .await?;

  loaded.schema_li.reserve(schema_rows.len());
  for obj in schema_rows {
    loaded.schema_li.push(decode_schema_meta(&obj)?);
  }
  let table_start = loaded.table_li.len();
  loaded.table_li.reserve(table_rows.len());
  for (meta, ext_li, catalog_epoch) in table_rows {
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
  // Index freshly loaded tables once so policy attachment runs in O(T + P).
  let mut table_idx_map: HashMap<TableId, usize> = HashMap::default();
  table_idx_map.reserve(loaded.table_li.len().saturating_sub(table_start));
  for (offset, (_, tbl)) in loaded.table_li[table_start..].iter().enumerate() {
    table_idx_map
      .entry(tbl.meta.table_id)
      .or_insert(table_start + offset);
  }

  let mut ext_out = ExtLoadOut {
    allow_code: true,
    acl: &mut loaded.acl,
    extension_li: &mut loaded.extension_li,
    c_func_li: &mut loaded.c_func_li,
    routine_li: &mut loaded.routine_li,
  };
  for (kind, obj) in meta_rows {
    match kind {
      MetaKind::View => loaded.view_li.push(decode_view_entry(&obj)?),
      MetaKind::Sequence => loaded.sequence_li.push(decode_seq_entry(&obj)?),
      MetaKind::Enum => loaded.enum_li.push(decode_enum_meta(&obj)?),
      MetaKind::Policy => {
        let DecodedPolicy {
          policy_meta,
          rls_policy,
        } = decode_policy(&obj)?;
        let lower_name = policy_meta.name.as_str().to_ascii_lowercase();
        let table_id = policy_meta.table_id;
        if let Some(&slot) = table_idx_map.get(&table_id) {
          loaded.table_li[slot].1.policy_li.push(policy_meta);
        }
        loaded.policy_li.push(LoadedPolicy {
          object_id: obj.object_id,
          table_id: table_id.get(),
          lower_name,
          rls_policy,
        });
      }
      MetaKind::Trigger => {
        let DecodedTrigger { table_id, meta } = decode_trigger(&obj)?;
        loaded.trigger_li.push(LoadedTrigger {
          object_id: obj.object_id,
          table_id,
          meta,
        });
      }
      MetaKind::Publication => loaded.pub_li.push(decode_publication_entry(&obj)?),
      MetaKind::Subscription => loaded.sub_li.push(decode_subscription_entry(&obj)?),
      MetaKind::Extension => push_extension_row(&obj, org_id, db_id, &mut ext_out)?,
    }
  }
  let (role_default_li, db_acl_li) = org_acl;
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
  if req_li.is_empty() {
    return Ok(Vec::new());
  }
  let deadline = budget.effective_deadline_ms(Instant::now())?;
  let key_li: Vec<Vec<u8>> = req_li
    .iter()
    .map(|(schema_id, table_id)| {
      obj_key(org_id.get(), db_id.get(), schema_id.get(), table_id.get())
    })
    .collect();
  let key_refs: Vec<&[u8]> = key_li.iter().map(Vec::as_slice).collect();
  let raw_li = catalog
    .backend()
    .batch_get(&key_refs, None, deadline)
    .await?;
  let mut out = Vec::with_capacity(raw_li.len());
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

async fn txn_get_meta<T: KvTxn>(
  txn: &T,
  key: &[u8],
  deadline: Option<DeadlineMs>,
) -> Result<Option<Vec<u8>>> {
  Ok(txn.get(key, deadline).await?)
}

async fn scan_txn_meta<T: KvTxn>(
  txn: &T,
  kind: MetaKind,
  scope: (OrgId, DatabaseId, SchemaId),
  deadline: Option<DeadlineMs>,
) -> Result<Vec<MetaObject>> {
  let (org_id, db_id, schema_id) = scope;
  let begin =
    meta_object_schema_prefix(kind.table_id(), org_id.get(), db_id.get(), schema_id.get());
  let end = prefix_end(&begin).ok_or(CatalogError::CorruptKey)?;
  let pair_li = txn
    .scan(&KeyRange::forward(begin, end, usize::MAX), deadline)
    .await?;
  let mut out = Vec::with_capacity(pair_li.len());
  for pair in pair_li {
    out.push(MetaObject::decode(&pair.val)?);
  }
  Ok(out)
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
  let deadline = budget.effective_deadline_ms(Instant::now())?;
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
    let begin = meta_object_schema_prefix(MetaKind::Extension.table_id(), org_id.get(), 0, 0);
    let end = prefix_end(&begin).ok_or(CatalogError::CorruptKey)?;
    let pair_li = catalog
      .backend()
      .scan(&KeyRange::forward(begin, end, usize::MAX), None, deadline)
      .await?;
    for pair in pair_li {
      let obj = MetaObject::decode(&pair.val)?;
      match decode_ext_payload(&obj)? {
        DecodedExtPayload::RoleDefaultRole(entry) => {
          loaded.acl.role_default_li.push((org_id, entry))
        }
        DecodedExtPayload::ObjAcl(entry) if entry.kind == ObjAclKind::Database => {
          loaded
            .acl
            .obj_acl_li
            .push((org_id, DatabaseId::new(entry.obj_id), entry));
        }
        _ => {}
      }
    }
    return Ok(loaded);
  }

  // Reuse one active transaction directly across the point read and schema
  // scans instead of opening and immediately rolling back an empty txn.
  let txn = catalog.backend().begin(deadline).await?;
  let scope = (org_id, db_id, schema_id);
  let key = schema_key(org_id.get(), db_id.get(), schema_id.get());
  if schema_id.get() == 0 {
    let (schema_raw, ext_rows) = try_join(
      txn_get_meta(&txn, &key, deadline),
      scan_txn_meta(&txn, MetaKind::Extension, scope, deadline),
    )
    .await?;
    if let Some(raw) = schema_raw {
      let obj = MetaObject::decode(&raw)?;
      loaded.schema = Some(decode_schema_meta(&obj)?);
    }
    let mut ext_out = ExtLoadOut {
      allow_code: false,
      acl: &mut loaded.acl,
      extension_li: &mut loaded.extension_li,
      c_func_li: &mut loaded.c_func_li,
      routine_li: &mut loaded.routine_li,
    };
    for obj in ext_rows {
      push_extension_row(&obj, org_id, db_id, &mut ext_out)?;
    }
    return Ok(loaded);
  }

  let ((schema_raw, (view_rows, seq_rows)), (enum_rows, policy_rows)) = try_join(
    try_join(
      txn_get_meta(&txn, &key, deadline),
      try_join(
        scan_txn_meta(&txn, MetaKind::View, scope, deadline),
        scan_txn_meta(&txn, MetaKind::Sequence, scope, deadline),
      ),
    ),
    try_join(
      scan_txn_meta(&txn, MetaKind::Enum, scope, deadline),
      scan_txn_meta(&txn, MetaKind::Policy, scope, deadline),
    ),
  )
  .await?;
  let ((trigger_rows, pub_rows), (sub_rows, ext_rows)) = try_join(
    try_join(
      scan_txn_meta(&txn, MetaKind::Trigger, scope, deadline),
      scan_txn_meta(&txn, MetaKind::Publication, scope, deadline),
    ),
    try_join(
      scan_txn_meta(&txn, MetaKind::Subscription, scope, deadline),
      scan_txn_meta(&txn, MetaKind::Extension, scope, deadline),
    ),
  )
  .await?;

  if let Some(raw) = schema_raw {
    let obj = MetaObject::decode(&raw)?;
    loaded.schema = Some(decode_schema_meta(&obj)?);
  }
  for obj in view_rows {
    loaded.view_li.push(decode_view_entry(&obj)?);
  }
  for obj in seq_rows {
    loaded.sequence_li.push(decode_seq_entry(&obj)?);
  }
  for obj in enum_rows {
    loaded.enum_li.push(decode_enum_meta(&obj)?);
  }
  for obj in policy_rows {
    let DecodedPolicy {
      policy_meta,
      rls_policy,
    } = decode_policy(&obj)?;
    let lower_name = policy_meta.name.as_str().to_ascii_lowercase();
    let table_id = policy_meta.table_id;
    loaded.policy_li.push(LoadedSchemaPolicy {
      object_id: obj.object_id,
      table_id: table_id.get(),
      lower_name,
      policy_meta,
      rls_policy,
    });
  }
  for obj in trigger_rows {
    let DecodedTrigger { table_id, meta } = decode_trigger(&obj)?;
    loaded.trigger_li.push(LoadedTrigger {
      object_id: obj.object_id,
      table_id,
      meta,
    });
  }
  for obj in pub_rows {
    loaded.pub_li.push(decode_publication_entry(&obj)?);
  }
  for obj in sub_rows {
    loaded.sub_li.push(decode_subscription_entry(&obj)?);
  }
  {
    let mut ext_out = ExtLoadOut {
      allow_code: true,
      acl: &mut loaded.acl,
      extension_li: &mut loaded.extension_li,
      c_func_li: &mut loaded.c_func_li,
      routine_li: &mut loaded.routine_li,
    };
    for obj in ext_rows {
      push_extension_row(&obj, org_id, db_id, &mut ext_out)?;
    }
  }
  Ok(loaded)
}

/// Loads all subscription entries within one schema without opening a
/// multi-kind read transaction.
pub(crate) async fn load_subscription_point_li<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  schema_id: SchemaId,
  budget: TimeoutBudget,
) -> Result<Vec<SubscriptionEntry>> {
  let deadline = budget.effective_deadline_ms(Instant::now())?;
  let begin = meta_object_schema_prefix(
    MetaKind::Subscription.table_id(),
    org_id.get(),
    db_id.get(),
    schema_id.get(),
  );
  let end = prefix_end(&begin).ok_or(CatalogError::CorruptKey)?;
  let pair_li = catalog
    .backend()
    .scan(&KeyRange::forward(begin, end, usize::MAX), None, deadline)
    .await?;
  let mut out = Vec::with_capacity(pair_li.len());
  for pair in pair_li {
    let obj = MetaObject::decode(&pair.val)?;
    out.push(decode_subscription_entry(&obj)?);
  }
  Ok(out)
}
