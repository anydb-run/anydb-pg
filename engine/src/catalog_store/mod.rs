//! Object-level persistence and per-database lazy loading over `anydb_catalog`.

mod acl;
mod acl_codec;
pub(crate) mod codec;
mod ext_codec;
mod load;
mod matview;
mod tier2_codec;
mod txn;

use anydb_base::{DatabaseId, OrgId, RoleId, SchemaId, TimeoutBudget, Tso};
use anydb_catalog::{
  Catalog, CatalogNameKind, DatabaseMeta, EnumTypeMeta, MetaKind, MetaObject, MetaObjectKey,
  table_scoped_name,
};
use anydb_plan::{PolicyMeta, SchemaMeta, rls::RlsPolicy};
use anydb_spi_kv::KvStore;
use anydb_trigger::TriggerMeta;
use hipstr::LocalHipStr;

pub(crate) use self::{
  acl::{
    AclWriteSpec, AclWriteTarget, delete_obj_acl, delete_obj_owner, delete_table_acl_li,
    load_org_acl_li_at, persist_acl_batch, persist_db_acl_strict, persist_default_acl,
    persist_obj_acl, persist_obj_owner, persist_role_default_role, persist_table_acl,
    strict_marker,
  },
  codec::{encode_policy_payload, encode_table_ext, encode_trigger_payload},
  ext_codec::{
    DecodedExtPayload, GinKindDecoded, HnswKindDecoded, decode_ext_payload, decode_gin_kind_raw,
    decode_hnsw_kind_raw, encode_c_func_payload, encode_gin_kind_raw, encode_hnsw_kind_raw,
  },
  load::{load_database, load_schema_point, load_subscription_point_li, load_table_point_li},
  matview::{
    SwapMatViewReq, ViewRefreshFence, abort_view_refresh, claim_view_refresh, finish_view_refresh,
    swap_matview_atomic, verify_view_refresh_fence,
  },
  txn::{PutTableGcReq, put_table_with_gc},
};
use self::{
  codec::{
    DecodedPolicy, DecodedTrigger, decode_policy, decode_seq_entry, decode_trigger,
    encode_enum_payload, encode_publication_payload, encode_schema_payload, encode_seq_payload,
    encode_subscription_payload, encode_view_payload,
  },
  ext_codec::{encode_extension_payload, encode_routine_payload},
};
use crate::{
  Result,
  engine::{
    DEFAULT_SCHEMA_ID, LoadedAclState, PublicationEntry, SequenceEntry, SubscriptionEntry,
    ViewEntry,
  },
  plugin_host::{PersistedCFunc, PersistedExtension},
  sql::EmbedTable,
  tier2::{GinEntrySnapshot, HnswEntrySnapshot, PartEntrySnapshot},
};

/// Address of one object-level catalog row.
#[derive(Clone, Copy)]
pub(crate) struct MetaKey {
  pub org_id: OrgId,
  pub db_id: DatabaseId,
  pub schema_id: SchemaId,
  pub object_id: u64,
}

/// Decoded trigger entry bound to its owning table and object key identity.
pub(crate) struct LoadedTrigger {
  pub object_id: u64,
  pub table_id: u64,
  pub meta: TriggerMeta,
}

/// Decoded policy entry bound to its owning table and object key identity.
pub(crate) struct LoadedPolicy {
  pub object_id: u64,
  pub table_id: u64,
  pub lower_name: String,
  pub rls_policy: RlsPolicy,
}

/// Decoded policy entry of one schema reload retaining `policy_meta` for attachment.
pub(crate) struct LoadedSchemaPolicy {
  pub object_id: u64,
  pub table_id: u64,
  pub lower_name: String,
  pub policy_meta: PolicyMeta,
  pub rls_policy: RlsPolicy,
}

/// Decoded contents of one table descriptor loaded by point lookup.
pub(crate) struct LoadedTable {
  /// Table descriptor with its dialect extension facts.
  pub table: EmbedTable,
  /// Declarative partition snapshot embedded in the descriptor.
  pub part_entry: Option<PartEntrySnapshot>,
  /// Registrable GIN indexes embedded in the descriptor.
  pub gin_li: Vec<GinEntrySnapshot>,
  /// Registrable HNSW indexes embedded in the descriptor.
  pub hnsw_li: Vec<HnswEntrySnapshot>,
}

/// Decoded non-table objects of one schema loaded by scoped lookup.
pub(crate) struct LoadedSchema {
  /// Schema descriptor; `None` when the schema row was deleted or reserved.
  pub schema: Option<SchemaMeta>,
  pub view_li: Vec<ViewEntry>,
  pub sequence_li: Vec<SequenceEntry>,
  pub enum_li: Vec<EnumTypeMeta>,
  pub pub_li: Vec<PublicationEntry>,
  pub sub_li: Vec<SubscriptionEntry>,
  pub trigger_li: Vec<LoadedTrigger>,
  pub policy_li: Vec<LoadedSchemaPolicy>,
  pub routine_li: Vec<LoadedRoutine>,
  pub extension_li: Vec<(SchemaId, u64, PersistedExtension)>,
  pub c_func_li: Vec<(SchemaId, u64, PersistedCFunc)>,
  pub acl: LoadedAclState,
}

/// Persisted stored routine `(schema_id, object_id, source, owner_role_id)`.
pub(crate) type LoadedRoutine = (SchemaId, u64, String, Option<RoleId>);

/// Decoded contents of exactly one `(org_id, db_id)` database.
///
/// Loading is lazy and database-scoped: a core never enumerates the cluster to
/// build this value, so one cold database cannot touch the caches of a peer
/// org or database.
pub(crate) struct LoadedDb {
  /// Database descriptor of the loaded scope.
  pub db: DatabaseMeta,
  /// Storage snapshot timestamp observed when `db` was read.
  pub read_ts: Tso,
  /// Highest catalog epoch persisted by any descriptor of this database.
  ///
  /// A restarted process starts its in-memory epoch from this floor, so the
  /// next rewrite continues the persisted monotonic sequence instead of
  /// regressing to the fresh-process counter.
  pub catalog_epoch: u64,
  pub schema_li: Vec<SchemaMeta>,
  pub table_li: Vec<(String, EmbedTable)>,
  pub view_li: Vec<ViewEntry>,
  pub sequence_li: Vec<SequenceEntry>,
  pub enum_li: Vec<EnumTypeMeta>,
  pub pub_li: Vec<PublicationEntry>,
  pub sub_li: Vec<SubscriptionEntry>,
  pub trigger_li: Vec<LoadedTrigger>,
  pub policy_li: Vec<LoadedPolicy>,
  /// Partition snapshots of this database.
  pub part_li: Vec<PartEntrySnapshot>,
  pub gin_li: Vec<GinEntrySnapshot>,
  /// Persisted HNSW index definitions.
  pub hnsw_li: Vec<HnswEntrySnapshot>,
  /// Stored routine sources scoped to their owning schema.
  pub routine_li: Vec<LoadedRoutine>,
  pub extension_li: Vec<(SchemaId, u64, PersistedExtension)>,
  pub c_func_li: Vec<(SchemaId, u64, PersistedCFunc)>,
  pub acl: LoadedAclState,
}

pub(crate) fn meta_obj(key: MetaKey, name: &str, pg_oid: u32, payload: Vec<u8>) -> MetaObject {
  MetaObject {
    org_id: key.org_id,
    db_id: key.db_id,
    schema_id: key.schema_id,
    object_id: key.object_id,
    name: LocalHipStr::from(name),
    pg_oid,
    version: 1,
    payload,
  }
}

pub(crate) async fn persist_schema_row<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
  org_id: OrgId,
  schema: &SchemaMeta,
  budget: TimeoutBudget,
) -> Result<()> {
  let obj = schema_object(org_id, schema);
  catalog.put_schema(&obj, budget).await?;
  Ok(())
}

pub(crate) async fn persist_view_row<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  entry: &ViewEntry,
  budget: TimeoutBudget,
) -> Result<()> {
  let obj = meta_obj(
    MetaKey {
      org_id,
      db_id,
      schema_id: entry.meta.schema_id,
      object_id: u64::from(entry.meta.view_id),
    },
    entry.meta.name.as_str(),
    entry.meta.view_id,
    encode_view_payload(entry),
  );
  catalog.put_view(&obj, budget).await?;
  Ok(())
}

pub(crate) async fn delete_view_row<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  schema_id: SchemaId,
  view_id: u32,
  budget: TimeoutBudget,
) -> Result<()> {
  catalog
    .delete_view(org_id, db_id, schema_id, u64::from(view_id), budget)
    .await?;
  Ok(())
}

pub(crate) async fn persist_sequence_row<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  entry: &SequenceEntry,
  budget: TimeoutBudget,
) -> Result<()> {
  let obj = meta_obj(
    MetaKey {
      org_id,
      db_id,
      schema_id: entry.meta.schema_id,
      object_id: u64::from(entry.meta.pg_oid.get()),
    },
    entry.meta.name.as_str(),
    entry.meta.pg_oid.get(),
    encode_seq_payload(entry),
  );
  catalog.put_seq(&obj, budget).await?;
  Ok(())
}

/// Decodes the durable cursor state behind one sequence catalog row.
pub(crate) fn decode_sequence_entry(obj: &MetaObject) -> Result<SequenceEntry> {
  decode_seq_entry(obj)
}

pub(crate) async fn delete_sequence_row<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  schema_id: SchemaId,
  pg_oid: u32,
  budget: TimeoutBudget,
) -> Result<()> {
  catalog
    .delete_seq(org_id, db_id, schema_id, u64::from(pg_oid), budget)
    .await?;
  Ok(())
}

pub(crate) async fn persist_enum_row<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  item: &EnumTypeMeta,
  budget: TimeoutBudget,
) -> Result<()> {
  let obj = meta_obj(
    MetaKey {
      org_id,
      db_id,
      schema_id: item.schema_id,
      object_id: u64::from(item.pg_oid),
    },
    item.name.as_str(),
    item.pg_oid,
    encode_enum_payload(item),
  );
  catalog.put_enum(&obj, budget).await?;
  Ok(())
}

pub(crate) async fn delete_enum_row<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  schema_id: SchemaId,
  pg_oid: u32,
  budget: TimeoutBudget,
) -> Result<()> {
  catalog
    .delete_enum(org_id, db_id, schema_id, u64::from(pg_oid), budget)
    .await?;
  Ok(())
}

pub(crate) async fn persist_policy_row<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
  key: MetaKey,
  policy: &PolicyMeta,
  rls: &RlsPolicy,
  budget: TimeoutBudget,
) -> Result<()> {
  let obj = meta_obj(
    key,
    policy.name.as_str(),
    u32::try_from(key.object_id).unwrap_or(0),
    encode_policy_payload(policy, rls),
  );
  let scoped = table_scoped_name(policy.table_id.get(), policy.name.as_str());
  catalog
    .put_named_meta_object(
      CatalogNameKind::Policy,
      &scoped,
      &obj,
      Some(policy.table_id.get()),
      budget,
    )
    .await?;
  Ok(())
}

pub(crate) async fn delete_policy_row<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
  scope: (OrgId, DatabaseId, SchemaId),
  table_id: u64,
  policy_id: u64,
  budget: TimeoutBudget,
) -> Result<()> {
  let (org_id, db_id, schema_id) = scope;
  catalog
    .delete_named_meta_object(
      CatalogNameKind::Policy,
      MetaObjectKey::new(MetaKind::Policy, org_id, db_id, schema_id, policy_id),
      Some(table_id),
      budget,
    )
    .await?;
  Ok(())
}

pub(crate) async fn persist_trigger_row<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
  key: MetaKey,
  table_id: u64,
  trig: &TriggerMeta,
  budget: TimeoutBudget,
) -> Result<()> {
  let obj = meta_obj(
    key,
    trig.name.as_str(),
    u32::try_from(key.object_id).unwrap_or(0),
    encode_trigger_payload(table_id, trig)?,
  );
  let scoped = table_scoped_name(table_id, trig.name.as_str());
  catalog
    .put_named_meta_object(
      CatalogNameKind::Trigger,
      &scoped,
      &obj,
      Some(table_id),
      budget,
    )
    .await?;
  Ok(())
}

pub(crate) async fn delete_trigger_row<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
  scope: (OrgId, DatabaseId, SchemaId),
  table_id: u64,
  trigger_id: u64,
  budget: TimeoutBudget,
) -> Result<()> {
  let (org_id, db_id, schema_id) = scope;
  catalog
    .delete_named_meta_object(
      CatalogNameKind::Trigger,
      MetaObjectKey::new(MetaKind::Trigger, org_id, db_id, schema_id, trigger_id),
      Some(table_id),
      budget,
    )
    .await?;
  Ok(())
}

pub(crate) async fn persist_publication_row<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  entry: &PublicationEntry,
  budget: TimeoutBudget,
) -> Result<()> {
  let obj = meta_obj(
    MetaKey {
      org_id,
      db_id,
      schema_id: DEFAULT_SCHEMA_ID,
      object_id: u64::from(entry.pg_oid),
    },
    &entry.name,
    entry.pg_oid,
    encode_publication_payload(entry),
  );
  catalog.put_publication(&obj, budget).await?;
  Ok(())
}

pub(crate) async fn delete_publication_row<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  pg_oid: u32,
  budget: TimeoutBudget,
) -> Result<()> {
  catalog
    .delete_publication(org_id, db_id, DEFAULT_SCHEMA_ID, u64::from(pg_oid), budget)
    .await?;
  Ok(())
}

pub(crate) async fn persist_subscription_row<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  entry: &SubscriptionEntry,
  budget: TimeoutBudget,
) -> Result<()> {
  let obj = meta_obj(
    MetaKey {
      org_id,
      db_id,
      schema_id: DEFAULT_SCHEMA_ID,
      object_id: u64::from(entry.pg_oid),
    },
    &entry.name,
    entry.pg_oid,
    encode_subscription_payload(entry),
  );
  catalog.put_subscription(&obj, budget).await?;
  Ok(())
}

pub(crate) async fn delete_subscription_row<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  pg_oid: u32,
  budget: TimeoutBudget,
) -> Result<()> {
  catalog
    .delete_subscription(org_id, db_id, DEFAULT_SCHEMA_ID, u64::from(pg_oid), budget)
    .await?;
  Ok(())
}

/// Looks up one table-scoped policy object id via O(1) `SYS_META_NAME` point read.
pub(crate) async fn live_policy_id<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
  scope: (OrgId, DatabaseId, SchemaId),
  table_id: u64,
  name: &str,
  budget: TimeoutBudget,
) -> Result<Option<u64>> {
  let scoped = table_scoped_name(table_id, name);
  let Some(obj) = catalog
    .get_named_meta_object(CatalogNameKind::Policy, scope, &scoped, budget)
    .await?
  else {
    return Ok(None);
  };
  let DecodedPolicy { policy_meta, .. } = decode_policy(&obj)?;
  if policy_meta.table_id.get() != table_id {
    return Ok(None);
  }
  Ok(Some(obj.object_id))
}

/// Looks up one table-scoped trigger object id via O(1) `SYS_META_NAME` point read.
pub(crate) async fn live_trigger_id<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
  scope: (OrgId, DatabaseId, SchemaId),
  table_id: u64,
  name: &str,
  budget: TimeoutBudget,
) -> Result<Option<u64>> {
  let scoped = table_scoped_name(table_id, name);
  let Some(obj) = catalog
    .get_named_meta_object(CatalogNameKind::Trigger, scope, &scoped, budget)
    .await?
  else {
    return Ok(None);
  };
  let DecodedTrigger {
    table_id: decoded_tid,
    ..
  } = decode_trigger(&obj)?;
  if decoded_tid != table_id {
    return Ok(None);
  }
  Ok(Some(obj.object_id))
}

/// Looks up one installed extension anywhere in one database via O(1) `SYS_META_NAME` point read.
pub(crate) async fn live_extension_record<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  name: &str,
  budget: TimeoutBudget,
) -> Result<Option<(SchemaId, u64, PersistedExtension)>> {
  let Some(obj) = catalog
    .get_db_named_meta_object(CatalogNameKind::Extension, org_id, db_id, name, budget)
    .await?
  else {
    return Ok(None);
  };
  let DecodedExtPayload::Extension(ext) = decode_ext_payload(&obj)? else {
    return Ok(None);
  };
  Ok(Some((obj.schema_id, obj.object_id, ext)))
}

/// Looks up one C function object id in one schema via O(1) `SYS_META_NAME` point read.
pub(crate) async fn live_c_func_id<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  schema_id: SchemaId,
  name: &str,
  budget: TimeoutBudget,
) -> Result<Option<u64>> {
  let Some(obj) = catalog
    .get_named_meta_object(
      CatalogNameKind::CFunc,
      (org_id, db_id, schema_id),
      name,
      budget,
    )
    .await?
  else {
    return Ok(None);
  };
  if let DecodedExtPayload::CFunc(_) = decode_ext_payload(&obj)? {
    return Ok(Some(obj.object_id));
  }
  Ok(None)
}

/// Looks up `(object_id, owner_role_id)` of a routine signature via O(1) `SYS_META_NAME` point read.
pub(crate) async fn live_routine_info<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  schema_id: SchemaId,
  sig_text: &str,
  budget: TimeoutBudget,
) -> Result<Option<(u64, Option<RoleId>)>> {
  let Some(obj) = catalog
    .get_named_meta_object(
      CatalogNameKind::Routine,
      (org_id, db_id, schema_id),
      sig_text,
      budget,
    )
    .await?
  else {
    return Ok(None);
  };
  if let DecodedExtPayload::Routine { owner_role_id, .. } = decode_ext_payload(&obj)? {
    return Ok(Some((obj.object_id, owner_role_id)));
  }
  Ok(None)
}

/// Builds the `SYS_META_EXT` row of one installed extension.
pub(crate) fn extension_object(
  org_id: OrgId,
  db_id: DatabaseId,
  schema_id: SchemaId,
  object_id: u64,
  ext: &PersistedExtension,
) -> MetaObject {
  meta_obj(
    MetaKey {
      org_id,
      db_id,
      schema_id,
      object_id,
    },
    &ext.name,
    u32::try_from(object_id).unwrap_or(0),
    encode_extension_payload(ext),
  )
}

pub(crate) async fn persist_extension_row<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
  obj: &MetaObject,
  budget: TimeoutBudget,
) -> Result<()> {
  catalog
    .put_db_named_meta_object(CatalogNameKind::Extension, obj, budget)
    .await?;
  Ok(())
}

pub(crate) async fn persist_c_func_row<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
  key: MetaKey,
  cf: &PersistedCFunc,
  budget: TimeoutBudget,
) -> Result<()> {
  let obj = meta_obj(
    key,
    &cf.name,
    u32::try_from(key.object_id).unwrap_or(0),
    encode_c_func_payload(cf),
  );
  catalog
    .put_named_meta_object(CatalogNameKind::CFunc, &cf.name, &obj, None, budget)
    .await?;
  Ok(())
}

/// Builds the `SYS_META_EXT` row of one stored routine.
pub(crate) fn routine_object(
  key: MetaKey,
  sig_text: &str,
  src: &str,
  owner_role_id: Option<RoleId>,
) -> MetaObject {
  meta_obj(
    key,
    sig_text,
    u32::try_from(key.object_id).unwrap_or(0),
    encode_routine_payload(src, owner_role_id),
  )
}

pub(crate) async fn persist_routine_row<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
  obj: &MetaObject,
  sig_text: &str,
  budget: TimeoutBudget,
) -> Result<()> {
  catalog
    .put_named_meta_object(CatalogNameKind::Routine, sig_text, obj, None, budget)
    .await?;
  Ok(())
}

pub(crate) async fn delete_ext_row<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  schema_id: SchemaId,
  object_id: u64,
  budget: TimeoutBudget,
) -> Result<()> {
  catalog
    .delete_db_named_meta_object(
      CatalogNameKind::Extension,
      MetaObjectKey::new(MetaKind::Extension, org_id, db_id, schema_id, object_id),
      budget,
    )
    .await?;
  Ok(())
}

pub(crate) async fn delete_routine_row<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  schema_id: SchemaId,
  object_id: u64,
  budget: TimeoutBudget,
) -> Result<()> {
  catalog
    .delete_named_meta_object(
      CatalogNameKind::Routine,
      MetaObjectKey::new(MetaKind::Extension, org_id, db_id, schema_id, object_id),
      None,
      budget,
    )
    .await?;
  Ok(())
}

pub(crate) async fn delete_c_func_row<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  schema_id: SchemaId,
  object_id: u64,
  budget: TimeoutBudget,
) -> Result<()> {
  catalog
    .delete_named_meta_object(
      CatalogNameKind::CFunc,
      MetaObjectKey::new(MetaKind::Extension, org_id, db_id, schema_id, object_id),
      None,
      budget,
    )
    .await?;
  Ok(())
}

pub(crate) fn schema_object(org_id: OrgId, schema: &SchemaMeta) -> MetaObject {
  meta_obj(
    MetaKey {
      org_id,
      db_id: schema.db_id,
      schema_id: schema.schema_id,
      object_id: schema.schema_id.get(),
    },
    schema.name.as_str(),
    0,
    encode_schema_payload(schema.owner_role_id),
  )
}
