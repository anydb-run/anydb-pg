use core::cell::RefCell;
use std::rc::Rc;

use super::*;

/// `(org, database, oid) -> table index`.
type OidIndex = HashMap<(u64, u64, u32), usize>;
/// `hash(relation name) -> (org, database, schema, name, table index)` list.
type NameIndex = HashMap<u64, Vec<(u64, u64, u64, String, usize)>>;
/// `(org, database) -> table indices` in declaration order.
type TableIndex = HashMap<(u64, u64), Vec<usize>>;
/// `(org, database) -> schema indices` in declaration order.
type ScopeIndex = HashMap<(u64, u64), Vec<usize>>;
/// `(org, role oid) -> role index`.
type RoleOidIndex = HashMap<(u64, u32), usize>;
/// `(org, role id) -> role index`.
type RoleIdIndex = HashMap<(u64, u64), usize>;
/// `(org, database, schema id) -> schema index`.
type SchemaIdIndex = HashMap<(u64, u64, u64), usize>;
/// `(org, database, view id) -> view index`.
type ViewOidIndex = HashMap<(u64, u64, u32), usize>;
/// `(org, database, enum oid) -> enum index`.
type EnumOidIndex = HashMap<(u64, u64, u32), usize>;
/// `(org, database, schema id, name hash) -> enum indices`.
type EnumNameIndex = HashMap<(u64, u64, u64, u64), Vec<usize>>;
/// `(org, database, trigger oid) -> trigger index`.
type TriggerOidIndex = HashMap<(u64, u64, u32), usize>;
/// One `(org, database)` pair.
type ScopeKey = (u64, u64);
/// `(org, database, table OID)`.
type TriggerTableKey = (u64, u64, u32);
/// `(child oid, parent oid, seqno, detach pending)` inheritance edge.
type InheritEdge = (u32, u32, i32, bool);
/// `(org, database) -> inheritance edges`.
type InheritMap = HashMap<ScopeKey, Vec<InheritEdge>>;
/// `(org, database, table id) -> explicit ACL entries`.
type TableAclMap = HashMap<(u64, u64, u64), Vec<TableAclEntry>>;
/// `(org, database, table id) -> explicit ACL entries with grant_option and grantor`.
type TableAclGrantMap = HashMap<(u64, u64, u64), Vec<TableAclGrantEntry>>;
/// `(org, database, kind, object id) -> explicit non-table ACL entries`.
type ObjAclGrantMap = HashMap<(u64, u64, u8, u64), Vec<TableAclGrantEntry>>;
/// `(org, database, kind, object id)` explicit-ACL marker set.
type ObjAclExplicitSet = HashSet<(u64, u64, u8, u64)>;
/// `(org, database, kind, object id) -> owner role`.
type ObjOwnerMap = HashMap<(u64, u64, u8, u64), RoleId>;

/// Hash of a relation name used by the name index.
pub(super) fn name_hash(name: &str) -> u64 {
  ihash::hash64(name.as_bytes())
}

/// In-memory [`MetaSource`] used by the executor's offline snapshot and tests.
#[derive(Debug, Clone, Default)]
pub struct SnapshotSource {
  pub(super) org_id: OrgId,
  pub(super) db_li: Vec<DatabaseMeta>,
  pub(super) schema_li: Vec<SchemaMeta>,
  pub(super) table_li: Vec<TableSnapshot>,
  pub(super) view_li: Vec<ViewMeta>,
  pub(super) sequence_li: Vec<SequenceMeta>,
  pub(super) enum_li: Vec<EnumTypeMeta>,
  pub(super) oid_index: OidIndex,
  pub(super) name_index: NameIndex,
  pub(super) table_index: TableIndex,
  pub(super) schema_index: ScopeIndex,
  pub(super) view_index: ScopeIndex,
  pub(super) sequence_index: ScopeIndex,
  pub(super) enum_index: ScopeIndex,
  pub(super) schema_id_index: SchemaIdIndex,
  pub(super) view_oid_index: ViewOidIndex,
  pub(super) enum_oid_index: EnumOidIndex,
  pub(super) enum_name_index: EnumNameIndex,
  pub(super) trigger_oid_index: TriggerOidIndex,
  pub(super) db_index: HashMap<u64, usize>,
  pub(super) schema_key_set: HashSet<(u64, u64, u64)>,
  pub(super) schema_db_map: HashMap<u64, DatabaseId>,
  pub(super) role_li: Vec<PgRoleMeta>,
  pub(super) role_member_li: Vec<(String, String)>,
  pub(super) role_oid_index: RoleOidIndex,
  pub(super) role_id_index: RoleIdIndex,
  /// Optional `org id -> display name` map for cross-org billing rows.
  pub(super) org_name_map: HashMap<u64, String>,
  pub(super) view_def: HashMap<(u64, u32), String>,
  pub(super) routine_map: HashMap<ScopeKey, Vec<RoutineMeta>>,
  pub(super) extension_map: HashMap<ScopeKey, Vec<ExtensionMeta>>,
  pub(super) available_extension_map: HashMap<ScopeKey, Vec<AvailableExtensionMeta>>,
  pub(super) trigger_map: HashMap<ScopeKey, Vec<TriggerMeta>>,
  pub(super) inherit_map: InheritMap,
  pub(super) trigger_table_map: HashMap<TriggerTableKey, Vec<TriggerMeta>>,
  pub(super) publication_map: HashMap<ScopeKey, Vec<PublicationMeta>>,
  pub(super) subscription_map: HashMap<ScopeKey, Vec<SubscriptionMeta>>,
  pub(super) replication_slot_map: HashMap<ScopeKey, Vec<ReplicationSlotMeta>>,
  pub(super) table_acl: TableAclMap,
  pub(super) table_acl_grant: TableAclGrantMap,
  pub(super) obj_acl_grant: ObjAclGrantMap,
  pub(super) obj_acl_explicit: ObjAclExplicitSet,
  pub(super) obj_owner_map: ObjOwnerMap,
  pub(super) default_acl_map: HashMap<ScopeKey, Vec<DefaultAclMeta>>,
  pub(super) catalog_epoch: u64,
  pub(super) activity_li: Vec<ActivityMeta>,
  pub(super) replication_li: Vec<ReplicationMeta>,
  pub(super) signal_li: Option<Rc<RefCell<Vec<BackendSignal>>>>,
}

impl SnapshotSource {
  /// Builds a source from one materialized snapshot.
  pub fn from_snapshot(snapshot: &SchemaSnapshot) -> Self {
    let mut source = Self::new(
      snapshot.org_id(),
      snapshot.db_li().to_vec(),
      snapshot.schema_li().to_vec(),
      snapshot.table_li().to_vec(),
      snapshot.view_li().to_vec(),
      snapshot.sequence_li().to_vec(),
    );
    source.enum_li = snapshot.enum_li().to_vec();
    source.rebuild_scope_index();
    source
  }

  /// Builds a source directly from catalog rows.
  pub fn new(
    org_id: OrgId,
    db_li: Vec<DatabaseMeta>,
    schema_li: Vec<SchemaMeta>,
    table_li: Vec<TableSnapshot>,
    view_li: Vec<ViewMeta>,
    sequence_li: Vec<SequenceMeta>,
  ) -> Self {
    let mut source = Self {
      org_id,
      db_li,
      schema_li,
      table_li,
      view_li,
      sequence_li,
      enum_li: Vec::new(),
      oid_index: HashMap::new(),
      name_index: HashMap::new(),
      table_index: HashMap::new(),
      schema_index: HashMap::new(),
      view_index: HashMap::new(),
      sequence_index: HashMap::new(),
      enum_index: HashMap::new(),
      schema_id_index: HashMap::new(),
      view_oid_index: HashMap::new(),
      enum_oid_index: HashMap::new(),
      enum_name_index: HashMap::new(),
      trigger_oid_index: HashMap::new(),
      db_index: HashMap::new(),
      schema_key_set: HashSet::new(),
      schema_db_map: HashMap::new(),
      role_li: Vec::new(),
      role_member_li: Vec::new(),
      role_oid_index: HashMap::new(),
      role_id_index: HashMap::new(),
      org_name_map: HashMap::new(),
      view_def: HashMap::new(),
      routine_map: HashMap::new(),
      extension_map: HashMap::new(),
      available_extension_map: HashMap::new(),
      trigger_map: HashMap::new(),
      trigger_table_map: HashMap::new(),
      inherit_map: HashMap::new(),
      publication_map: HashMap::new(),
      subscription_map: HashMap::new(),
      replication_slot_map: HashMap::new(),
      table_acl: HashMap::new(),
      table_acl_grant: HashMap::new(),
      obj_acl_grant: HashMap::new(),
      obj_acl_explicit: HashSet::new(),
      obj_owner_map: HashMap::new(),
      default_acl_map: HashMap::new(),
      catalog_epoch: 0,
      activity_li: Vec::new(),
      replication_li: Vec::new(),
      signal_li: None,
    };
    source.rebuild_index();
    source
  }

  /// Attaches the org role membership pairs `(granted role, member role)`.
  #[must_use]
  pub fn with_role_member_li(mut self, role_member_li: Vec<(String, String)>) -> Self {
    self.role_member_li = role_member_li;
    self
  }

  /// Attaches the catalog mutation epoch this snapshot reflects.
  #[must_use]
  pub const fn with_catalog_epoch(mut self, catalog_epoch: u64) -> Self {
    self.catalog_epoch = catalog_epoch;
    self
  }

  /// Records one explicit grant on `table_id`.
  pub fn push_table_acl(
    &mut self,
    db_id: DatabaseId,
    table_id: TableId,
    role_id: RoleId,
    bits: u16,
  ) {
    self.push_table_acl_grant(db_id, table_id, (role_id, bits, 0, RoleId::new(0)));
  }

  /// Records one explicit grant `(role_id, bits, grant_option_bits, grantor)` on `table_id`.
  pub fn push_table_acl_grant(
    &mut self,
    db_id: DatabaseId,
    table_id: TableId,
    entry: TableAclGrantEntry,
  ) {
    let (role_id, bits, grant_option_bits, grantor) = entry;
    let key = (self.org_id.get(), db_id.get(), table_id.get());
    let entry_li = self.table_acl.entry(key).or_default();
    match entry_li.iter_mut().find(|(grantee, _)| *grantee == role_id) {
      Some((_, granted)) => *granted |= bits,
      None => entry_li.push((role_id, bits)),
    }
    let grant_li = self.table_acl_grant.entry(key).or_default();
    match grant_li
      .iter_mut()
      .find(|(grantee, _, _, cur_grantor)| *grantee == role_id && *cur_grantor == grantor)
    {
      Some((_, granted, grant_opt, _)) => {
        *granted |= bits;
        *grant_opt |= grant_option_bits & bits;
      }
      None => grant_li.push((role_id, bits, grant_option_bits & bits, grantor)),
    }
  }

  /// Records one explicit non-table object grant `(kind, obj_id)` with `grantor`.
  pub fn push_obj_acl_grant(
    &mut self,
    db_id: DatabaseId,
    kind: u8,
    obj_id: u64,
    entry: TableAclGrantEntry,
  ) {
    let (role_id, bits, grant_option_bits, grantor) = entry;
    let key = (self.org_id.get(), db_id.get(), kind, obj_id);
    self.obj_acl_explicit.insert(key);
    let grant_li = self.obj_acl_grant.entry(key).or_default();
    match grant_li
      .iter_mut()
      .find(|(grantee, _, _, cur_grantor)| *grantee == role_id && *cur_grantor == grantor)
    {
      Some((_, granted, grant_opt, _)) => {
        *granted |= bits;
        *grant_opt |= grant_option_bits & bits;
      }
      None => grant_li.push((role_id, bits, grant_option_bits & bits, grantor)),
    }
  }

  /// Marks `(kind, obj_id)` as having an explicit (possibly empty) ACL record.
  pub fn mark_obj_acl_explicit(&mut self, db_id: DatabaseId, kind: u8, obj_id: u64) {
    self
      .obj_acl_explicit
      .insert((self.org_id.get(), db_id.get(), kind, obj_id));
  }

  /// Records the explicit owner role of one non-table object `(kind, obj_id)`.
  pub fn set_obj_owner(&mut self, db_id: DatabaseId, kind: u8, obj_id: u64, owner: RoleId) {
    self
      .obj_owner_map
      .insert((self.org_id.get(), db_id.get(), kind, obj_id), owner);
  }

  /// Appends one `ALTER DEFAULT PRIVILEGES` entry for `db_id`.
  pub fn push_default_acl(&mut self, db_id: DatabaseId, entry: DefaultAclMeta) {
    self
      .default_acl_map
      .entry((self.org_id.get(), db_id.get()))
      .or_default()
      .push(entry);
  }

  /// Attaches display names for orgs outside the modeled one.
  #[must_use]
  pub fn with_org_name_map(mut self, org_name_map: HashMap<u64, String>) -> Self {
    self.org_name_map = org_name_map;
    self
  }

  /// Attaches user-defined enum type rows.
  #[must_use]
  pub fn with_enum_li(mut self, enum_li: Vec<EnumTypeMeta>) -> Self {
    self.enum_li = enum_li;
    self.rebuild_scope_index();
    self
  }

  /// Registers one more enum type descriptor.
  pub fn push_enum(&mut self, item: EnumTypeMeta) {
    let slot = self.enum_li.len();
    self.enum_li.push(item);
    self.index_scope_item(slot, ScopeCollection::Enum);
  }

  /// Attaches user-defined routine rows for `pg_proc` to the first database.
  #[must_use]
  pub fn with_routine_li(self, routine_li: Vec<RoutineMeta>) -> Self {
    let db_id = self.default_db();
    self.with_routine_li_for(db_id, routine_li)
  }

  /// Attaches user-defined routine rows to one database.
  #[must_use]
  pub fn with_routine_li_for(mut self, db_id: DatabaseId, routine_li: Vec<RoutineMeta>) -> Self {
    self
      .routine_map
      .insert((self.org_id.get(), db_id.get()), routine_li);
    self
  }

  /// Attaches installed extension rows for `pg_extension` to the first database.
  #[must_use]
  pub fn with_extension_li(self, extension_li: Vec<ExtensionMeta>) -> Self {
    let db_id = self.default_db();
    self.with_extension_li_for(db_id, extension_li)
  }

  /// Attaches installed extension rows to one database.
  #[must_use]
  pub fn with_extension_li_for(
    mut self,
    db_id: DatabaseId,
    extension_li: Vec<ExtensionMeta>,
  ) -> Self {
    self
      .extension_map
      .insert((self.org_id.get(), db_id.get()), extension_li);
    self
  }

  /// Attaches available extension rows to the first database.
  #[must_use]
  pub fn with_available_extension_li(self, available_li: Vec<AvailableExtensionMeta>) -> Self {
    let db_id = self.default_db();
    self.with_available_extension_li_for(db_id, available_li)
  }

  /// Attaches available extension rows to one database.
  #[must_use]
  pub fn with_available_extension_li_for(
    mut self,
    db_id: DatabaseId,
    available_li: Vec<AvailableExtensionMeta>,
  ) -> Self {
    self
      .available_extension_map
      .insert((self.org_id.get(), db_id.get()), available_li);
    self
  }

  /// Attaches user-defined trigger rows for `pg_trigger` to the first database.
  #[must_use]
  pub fn with_trigger_li(self, trigger_li: Vec<TriggerMeta>) -> Self {
    let db_id = self.default_db();
    self.with_trigger_li_for(db_id, trigger_li)
  }

  /// Attaches user-defined trigger rows to one database.
  #[must_use]
  pub fn with_trigger_li_for(mut self, db_id: DatabaseId, trigger_li: Vec<TriggerMeta>) -> Self {
    let scope = (self.org_id.get(), db_id.get());
    self
      .trigger_oid_index
      .retain(|(org, db, _), _| (*org, *db) != scope);
    for (index, trigger) in trigger_li.iter().enumerate() {
      self
        .trigger_table_map
        .entry((scope.0, scope.1, trigger.table_oid))
        .or_default()
        .push(trigger.clone());
      self
        .trigger_oid_index
        .insert((scope.0, scope.1, trigger.oid), index);
    }
    self.trigger_map.insert(scope, trigger_li);
    self
  }

  /// Attaches inheritance edges `(child oid, parent oid, seqno, pending)` to the first database.
  #[must_use]
  pub fn with_inherit_li(self, inherit_li: Vec<(u32, u32, i32, bool)>) -> Self {
    let db_id = self.default_db();
    self.with_inherit_li_for(db_id, inherit_li)
  }

  /// Attaches inheritance edges to one database.
  #[must_use]
  pub fn with_inherit_li_for(
    mut self,
    db_id: DatabaseId,
    inherit_li: Vec<(u32, u32, i32, bool)>,
  ) -> Self {
    self
      .inherit_map
      .insert((self.org_id.get(), db_id.get()), inherit_li);
    self
  }

  /// Attaches publication rows to the first database.
  #[must_use]
  pub fn with_publication_li(self, publication_li: Vec<PublicationMeta>) -> Self {
    let db_id = self.default_db();
    self.with_publication_li_for(db_id, publication_li)
  }

  /// Attaches publication rows to one database.
  #[must_use]
  pub fn with_publication_li_for(
    mut self,
    db_id: DatabaseId,
    publication_li: Vec<PublicationMeta>,
  ) -> Self {
    self
      .publication_map
      .insert((self.org_id.get(), db_id.get()), publication_li);
    self
  }

  /// Attaches subscription rows to the first database.
  #[must_use]
  pub fn with_subscription_li(self, subscription_li: Vec<SubscriptionMeta>) -> Self {
    let db_id = self.default_db();
    self.with_subscription_li_for(db_id, subscription_li)
  }

  /// Attaches subscription rows to one database.
  #[must_use]
  pub fn with_subscription_li_for(
    mut self,
    db_id: DatabaseId,
    subscription_li: Vec<SubscriptionMeta>,
  ) -> Self {
    self
      .subscription_map
      .insert((self.org_id.get(), db_id.get()), subscription_li);
    self
  }

  /// Attaches logical replication slot rows to the first database.
  #[must_use]
  pub fn with_replication_slot_li(self, slot_li: Vec<ReplicationSlotMeta>) -> Self {
    let db_id = self.default_db();
    self.with_replication_slot_li_for(db_id, slot_li)
  }

  /// Attaches logical replication slot rows to one database.
  #[must_use]
  pub fn with_replication_slot_li_for(
    mut self,
    db_id: DatabaseId,
    slot_li: Vec<ReplicationSlotMeta>,
  ) -> Self {
    self
      .replication_slot_map
      .insert((self.org_id.get(), db_id.get()), slot_li);
    self
  }

  /// Attaches cluster-wide backend activity rows.
  #[must_use]
  pub fn with_activity_li(mut self, activity_li: Vec<ActivityMeta>) -> Self {
    self.activity_li = activity_li;
    self
  }

  /// Attaches cluster-wide WAL sender rows.
  #[must_use]
  pub fn with_replication_li(mut self, replication_li: Vec<ReplicationMeta>) -> Self {
    self.replication_li = replication_li;
    self
  }

  /// Records every delegated backend signal into `signal_li`.
  #[must_use]
  pub fn with_signal_li(mut self, signal_li: Rc<RefCell<Vec<BackendSignal>>>) -> Self {
    self.signal_li = Some(signal_li);
    self
  }

  /// Registers the org role namespace and refreshes the role indexes.
  ///
  /// A source models exactly one org, so roles of other orgs are dropped
  /// rather than widening the isolation boundary the point indexes enforce.
  pub fn with_role_li(mut self, mut role_li: Vec<PgRoleMeta>) -> Self {
    role_li.retain(|role| role.org_id == self.org_id);
    self.role_li = role_li;
    self.rebuild_role_index();
    self
  }

  /// Registers one more role and refreshes the role indexes incrementally.
  pub fn push_role(&mut self, role: PgRoleMeta) {
    if role.org_id != self.org_id {
      return;
    }
    let slot = self.role_li.len();
    self.role_li.push(role);
    self.index_role(slot);
  }

  /// Registers one more table and refreshes the point indexes incrementally.
  pub fn push_table(&mut self, table: TableSnapshot) {
    let slot = self.table_li.len();
    self.table_li.push(table);
    self.index_table(slot);
  }

  /// Records the defining SQL of one view in the first database.
  pub fn with_view_definition(self, view_id: u32, definition: impl Into<String>) -> Self {
    let db_id = self.default_db();
    self.with_view_definition_for(db_id, view_id, definition)
  }

  /// Records the defining SQL of one view in one database.
  pub fn with_view_definition_for(
    mut self,
    db_id: DatabaseId,
    view_id: u32,
    definition: impl Into<String>,
  ) -> Self {
    self
      .view_def
      .insert((db_id.get(), view_id), definition.into());
    self
  }

  /// Connected database used by the unscoped builders.
  ///
  /// A session snapshot carries every sibling database in `db_li` so that
  /// `pg_database` lists them, but its schema, table, view and sequence rows
  /// only cover the connected database. Anchoring on those rows therefore
  /// identifies the session scope, whereas `db_li` order is arbitrary.
  fn default_db(&self) -> DatabaseId {
    self
      .schema_li
      .first()
      .map(|schema| schema.db_id)
      .or_else(|| self.table_li.first().map(|table| table.meta.db_id))
      .or_else(|| {
        self
          .sequence_li
          .first()
          .and_then(|sequence| self.db_for_schema(sequence.schema_id))
      })
      .or_else(|| {
        self
          .view_li
          .first()
          .and_then(|view| self.db_for_schema(view.schema_id))
      })
      .unwrap_or_else(|| {
        self
          .db_li
          .first()
          .map_or(DatabaseId::new(0), |meta| meta.db_id)
      })
  }

  /// Rebuilds every index.
  pub fn rebuild_index(&mut self) {
    self.oid_index.clear();
    self.name_index.clear();
    self.table_index.clear();
    self.db_index.clear();
    for (index, database) in self.db_li.iter().enumerate() {
      self.db_index.insert(database.db_id.get(), index);
    }
    for index in 0..self.table_li.len() {
      self.index_table(index);
    }
    self.rebuild_scope_index();
  }

  fn index_table(&mut self, index: usize) {
    let meta = &self.table_li[index].meta;
    let scope = (self.org_id.get(), meta.db_id.get());
    self
      .oid_index
      .insert((meta.org_id.get(), meta.db_id.get(), meta.pg_oid), index);
    self
      .name_index
      .entry(name_hash(meta.name.as_str()))
      .or_default()
      .push((
        meta.org_id.get(),
        meta.db_id.get(),
        meta.schema_id.get(),
        meta.name.to_string(),
        index,
      ));
    self.table_index.entry(scope).or_default().push(index);
  }

  fn rebuild_scope_index(&mut self) {
    self.schema_index.clear();
    self.view_index.clear();
    self.sequence_index.clear();
    self.enum_index.clear();
    self.schema_id_index.clear();
    self.view_oid_index.clear();
    self.enum_oid_index.clear();
    self.enum_name_index.clear();
    self.schema_key_set.clear();
    self.schema_db_map.clear();
    for index in 0..self.schema_li.len() {
      self.index_scope_item(index, ScopeCollection::Schema);
    }
    for index in 0..self.view_li.len() {
      self.index_scope_item(index, ScopeCollection::View);
    }
    for index in 0..self.sequence_li.len() {
      self.index_scope_item(index, ScopeCollection::Sequence);
    }
    for index in 0..self.enum_li.len() {
      self.index_scope_item(index, ScopeCollection::Enum);
    }
  }

  fn index_scope_item(&mut self, index: usize, collection: ScopeCollection) {
    match collection {
      ScopeCollection::Schema => {
        let Some(schema) = self.schema_li.get(index) else {
          return;
        };
        let key = (self.org_id.get(), schema.db_id.get());
        self.schema_index.entry(key).or_default().push(index);
        self.schema_id_index.insert(
          (
            self.org_id.get(),
            schema.db_id.get(),
            schema.schema_id.get(),
          ),
          index,
        );
        self.schema_key_set.insert((
          self.org_id.get(),
          schema.db_id.get(),
          schema.schema_id.get(),
        ));
        self
          .schema_db_map
          .insert(schema.schema_id.get(), schema.db_id);
      }
      ScopeCollection::View => {
        if let Some(view) = self.view_li.get(index)
          && let Some(db_id) = self.db_for_schema(view.schema_id)
        {
          self
            .view_index
            .entry((self.org_id.get(), db_id.get()))
            .or_default()
            .push(index);
          self
            .view_oid_index
            .insert((self.org_id.get(), db_id.get(), view.view_id), index);
        }
      }
      ScopeCollection::Sequence => {
        if let Some(sequence) = self.sequence_li.get(index)
          && let Some(db_id) = self.db_for_schema(sequence.schema_id)
        {
          self
            .sequence_index
            .entry((self.org_id.get(), db_id.get()))
            .or_default()
            .push(index);
        }
      }
      ScopeCollection::Enum => {
        if let Some(item) = self.enum_li.get(index)
          && let Some(db_id) = self.db_for_schema(item.schema_id)
        {
          let scope = (self.org_id.get(), db_id.get());
          self.enum_index.entry(scope).or_default().push(index);
          self
            .enum_oid_index
            .insert((scope.0, scope.1, item.pg_oid), index);
          self
            .enum_oid_index
            .insert((scope.0, scope.1, item.array_oid), index);
          self
            .enum_name_index
            .entry((
              scope.0,
              scope.1,
              item.schema_id.get(),
              name_hash(item.name.as_str()),
            ))
            .or_default()
            .push(index);
        }
      }
    }
  }

  fn db_for_schema(&self, schema_id: SchemaId) -> Option<DatabaseId> {
    self.schema_db_map.get(&schema_id.get()).copied()
  }

  /// Rebuilds the role OID and role id point indexes.
  pub fn rebuild_role_index(&mut self) {
    self.role_oid_index.clear();
    self.role_id_index.clear();
    for index in 0..self.role_li.len() {
      self.index_role(index);
    }
  }

  fn index_role(&mut self, index: usize) {
    let role = &self.role_li[index];
    let org = role.org_id.get();
    self.role_oid_index.insert((org, role.pg_oid), index);
    self.role_id_index.insert((org, role.role_id.get()), index);
  }

  /// Org this source models.
  pub const fn org_id(&self) -> OrgId {
    self.org_id
  }
}

#[derive(Clone, Copy)]
enum ScopeCollection {
  Schema,
  View,
  Sequence,
  Enum,
}
