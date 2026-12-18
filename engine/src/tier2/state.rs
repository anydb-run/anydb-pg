//! Process-local Tier-2 state and its index bookkeeping types.

use core::{
  cell::{Ref, RefMut},
  marker::PhantomData,
  ops::{Deref, DerefMut},
};

use anydb_kv::{KvClient, TiKvClient};

use super::*;

/// Shared HNSW index map of one core.
type HnswMap<B> = Rc<RefCell<HashMap<GinKey, HnswEntry<B>>>>;

/// Persisted metadata and ownership of one routine signature.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct RoutineAux {
  pub(crate) meta: Option<(SchemaId, u64)>,
  pub(crate) owner: Option<RoleId>,
}

/// Body of one registered routine.
pub(crate) enum RoutineKind {
  /// Compiled PL/pgSQL routine.
  Pl(CompiledFunction),
  /// Parsed `LANGUAGE sql` routine.
  Sql(SqlRoutine),
}

/// One registered routine together with its persisted metadata and source.
pub(crate) struct RoutineEntry {
  pub(crate) kind: RoutineKind,
  pub(crate) src: String,
  pub(crate) meta: Option<(SchemaId, u64)>,
  pub(crate) owner: Option<RoleId>,
}

impl RoutineEntry {
  /// Returns the PL/pgSQL body when this entry is a compiled routine.
  #[inline]
  pub(crate) fn pl(&self) -> Option<&CompiledFunction> {
    match &self.kind {
      RoutineKind::Pl(func) => Some(func),
      RoutineKind::Sql(_) => None,
    }
  }

  /// Returns the SQL body when this entry is a `LANGUAGE sql` routine.
  #[inline]
  pub(crate) fn sql(&self) -> Option<&SqlRoutine> {
    match &self.kind {
      RoutineKind::Sql(routine) => Some(routine),
      RoutineKind::Pl(_) => None,
    }
  }
}

/// Cohesive per-core routine registry indexed by database and signature.
#[derive(Default)]
pub(crate) struct RoutineCatalog {
  entries: HashMap<(OrgId, DatabaseId, FuncSigKey), RoutineEntry>,
  sig_index: HashMap<(OrgId, DatabaseId), Vec<FuncSigKey>>,
  text_key_map: HashMap<ScopeKey, FuncSigKey>,
  pending_aux: HashMap<ScopeKey, RoutineAux>,
}

impl RoutineCatalog {
  /// Returns the PL/pgSQL body registered under `key`, if any.
  pub(crate) fn get(&self, key: &(OrgId, DatabaseId, FuncSigKey)) -> Option<&CompiledFunction> {
    self.entries.get(key).and_then(RoutineEntry::pl)
  }

  /// Whether any routine body exists under `key`.
  pub(crate) fn contains_key(&self, key: &(OrgId, DatabaseId, FuncSigKey)) -> bool {
    self.entries.contains_key(key)
  }

  /// Signature keys registered for one `(org, database)` pair in insertion order.
  pub(crate) fn sig_li(&self, org_id: OrgId, db_id: DatabaseId) -> Vec<FuncSigKey> {
    self
      .sig_index
      .get(&(org_id, db_id))
      .cloned()
      .unwrap_or_default()
  }

  /// Candidate signature keys matching one lower-cased routine name.
  pub(crate) fn candidate_li(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    name: &str,
  ) -> Vec<FuncSigKey> {
    self
      .sig_index
      .get(&(org_id, db_id))
      .map(|sig_li| {
        sig_li
          .iter()
          .filter(|sig| sig.name == name)
          .cloned()
          .collect()
      })
      .unwrap_or_default()
  }

  /// Looks up one entry by its database and signature key.
  pub(crate) fn entry(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    key: &FuncSigKey,
  ) -> Option<&RoutineEntry> {
    self.entries.get(&(org_id, db_id, key.clone()))
  }

  /// Records one signature in the per-database candidate index.
  fn note_sig(&mut self, org_id: OrgId, db_id: DatabaseId, key: &FuncSigKey) {
    let sig_li = self.sig_index.entry((org_id, db_id)).or_default();
    if !sig_li.contains(key) {
      sig_li.push(key.clone());
    }
  }

  /// Drops one signature from the per-database candidate index.
  fn drop_sig(&mut self, org_id: OrgId, db_id: DatabaseId, key: &FuncSigKey) {
    let empty = if let Some(sig_li) = self.sig_index.get_mut(&(org_id, db_id)) {
      sig_li.retain(|sig| sig != key);
      sig_li.is_empty()
    } else {
      false
    };
    if empty {
      self.sig_index.remove(&(org_id, db_id));
    }
  }

  /// Inserts or replaces one routine body while preserving its metadata.
  pub(crate) fn put(
    &mut self,
    org_id: OrgId,
    db_id: DatabaseId,
    key: FuncSigKey,
    kind: RoutineKind,
    src: String,
  ) {
    let sig_text = key.sig_text();
    let aux = match self.entries.get(&(org_id, db_id, key.clone())) {
      Some(entry) => RoutineAux {
        meta: entry.meta,
        owner: entry.owner,
      },
      None => self
        .pending_aux
        .remove(&(org_id, db_id, sig_text.clone()))
        .unwrap_or_default(),
    };
    self.note_sig(org_id, db_id, &key);
    self
      .text_key_map
      .insert((org_id, db_id, sig_text), key.clone());
    self.entries.insert(
      (org_id, db_id, key),
      RoutineEntry {
        kind,
        src,
        meta: aux.meta,
        owner: aux.owner,
      },
    );
  }

  /// Removes one routine and every indexed metadata record of its signature.
  pub(crate) fn remove(
    &mut self,
    org_id: OrgId,
    db_id: DatabaseId,
    key: &FuncSigKey,
  ) -> Option<RoutineEntry> {
    let sig_text = key.sig_text();
    self.text_key_map.remove(&(org_id, db_id, sig_text.clone()));
    self.pending_aux.remove(&(org_id, db_id, sig_text));
    self.drop_sig(org_id, db_id, key);
    self.entries.remove(&(org_id, db_id, key.clone()))
  }

  /// Removes one routine matched by its canonical signature text.
  pub(crate) fn remove_by_text(
    &mut self,
    org_id: OrgId,
    db_id: DatabaseId,
    sig_text: &str,
  ) -> Option<RoutineEntry> {
    let key = self
      .text_key_map
      .get(&(org_id, db_id, sig_text.to_owned()))
      .cloned()?;
    self.remove(org_id, db_id, &key)
  }

  /// Records persisted `(schema_id, object_id)` metadata for a signature.
  pub(crate) fn record_meta(
    &mut self,
    org_id: OrgId,
    db_id: DatabaseId,
    sig_text: &str,
    schema_id: SchemaId,
    object_id: u64,
  ) {
    let scope = (org_id, db_id, sig_text.to_owned());
    let Some(key) = self.text_key_map.get(&scope).cloned() else {
      self.pending_aux.entry(scope).or_default().meta = Some((schema_id, object_id));
      return;
    };
    if let Some(entry) = self.entries.get_mut(&(org_id, db_id, key)) {
      entry.meta = Some((schema_id, object_id));
    }
  }

  /// Returns the persisted `(schema_id, object_id)` metadata of a signature.
  pub(crate) fn meta_of(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    sig_text: &str,
  ) -> Option<(SchemaId, u64)> {
    let scope = (org_id, db_id, sig_text.to_owned());
    if let Some(key) = self.text_key_map.get(&scope) {
      return self
        .entries
        .get(&(org_id, db_id, key.clone()))
        .and_then(|entry| entry.meta);
    }
    self.pending_aux.get(&scope).and_then(|aux| aux.meta)
  }

  /// Removes and returns the persisted metadata of a signature.
  pub(crate) fn take_meta(
    &mut self,
    org_id: OrgId,
    db_id: DatabaseId,
    sig_text: &str,
  ) -> Option<(SchemaId, u64)> {
    let scope = (org_id, db_id, sig_text.to_owned());
    if let Some(key) = self.text_key_map.get(&scope).cloned() {
      return self
        .entries
        .get_mut(&(org_id, db_id, key))
        .and_then(|entry| entry.meta.take());
    }
    self
      .pending_aux
      .get_mut(&scope)
      .and_then(|aux| aux.meta.take())
  }

  /// Lists `(sig_text, schema_id, object_id)` metadata entries of one schema.
  pub(crate) fn meta_li_for_schema(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    schema_id: SchemaId,
  ) -> Vec<(String, SchemaId, u64)> {
    let mut out = Vec::new();
    for ((org, db, key), entry) in &self.entries {
      if *org == org_id
        && *db == db_id
        && let Some((sid, oid)) = entry.meta
        && sid == schema_id
      {
        out.push((key.sig_text(), sid, oid));
      }
    }
    for ((org, db, sig), aux) in &self.pending_aux {
      if *org == org_id
        && *db == db_id
        && let Some((sid, oid)) = aux.meta
        && sid == schema_id
      {
        out.push((sig.clone(), sid, oid));
      }
    }
    out
  }

  /// Records creator ownership metadata for a signature.
  pub(crate) fn record_owner(
    &mut self,
    org_id: OrgId,
    db_id: DatabaseId,
    sig_text: &str,
    owner_role_id: RoleId,
  ) {
    let scope = (org_id, db_id, sig_text.to_owned());
    let Some(key) = self.text_key_map.get(&scope).cloned() else {
      self.pending_aux.entry(scope).or_default().owner = Some(owner_role_id);
      return;
    };
    if let Some(entry) = self.entries.get_mut(&(org_id, db_id, key)) {
      entry.owner = Some(owner_role_id);
    }
  }

  /// Returns the creator owner of a registered signature.
  pub(crate) fn owner_of(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    sig_text: &str,
  ) -> Option<RoleId> {
    let scope = (org_id, db_id, sig_text.to_owned());
    if let Some(key) = self.text_key_map.get(&scope) {
      return self
        .entries
        .get(&(org_id, db_id, key.clone()))
        .and_then(|entry| entry.owner);
    }
    self.pending_aux.get(&scope).and_then(|aux| aux.owner)
  }

  /// Returns the source text of a registered signature.
  pub(crate) fn src_of(&self, org_id: OrgId, db_id: DatabaseId, sig_text: &str) -> Option<String> {
    let key = self
      .text_key_map
      .get(&(org_id, db_id, sig_text.to_owned()))?;
    self
      .entries
      .get(&(org_id, db_id, key.clone()))
      .map(|entry| entry.src.clone())
  }

  /// Drops every routine, signature and metadata record of one database.
  pub(crate) fn evict_db(&mut self, org_id: OrgId, db_id: DatabaseId) {
    self
      .entries
      .retain(|(org, db, _), _| !(*org == org_id && *db == db_id));
    self.sig_index.remove(&(org_id, db_id));
    self
      .text_key_map
      .retain(|(org, db, _), _| !(*org == org_id && *db == db_id));
    self
      .pending_aux
      .retain(|(org, db, _), _| !(*org == org_id && *db == db_id));
  }

  /// Drops every routine whose persisted object metadata belongs to `schema_id`.
  pub(crate) fn evict_schema(&mut self, org_id: OrgId, db_id: DatabaseId, schema_id: SchemaId) {
    let sig_li = self.meta_li_for_schema(org_id, db_id, schema_id);
    for (sig_text, ..) in &sig_li {
      self.remove_by_text(org_id, db_id, sig_text);
    }
    self.pending_aux.retain(|(org, db, sig), aux| {
      !(*org == org_id
        && *db == db_id
        && aux.meta.is_some_and(|(sid, _)| sid == schema_id)
        && sig_li.iter().any(|(item, ..)| item == sig))
    });
  }
}

/// Shared view of the unified routine catalog.
///
/// `Tier2Catalog` exposes two historical field names over one shared cell so
/// existing trigger-resolution call sites keep their borrow discipline while
/// every routine map stores a single copy of the state.
pub(crate) struct RoutineView {
  inner: Rc<RefCell<RoutineCatalog>>,
}

impl Default for RoutineView {
  fn default() -> Self {
    Self {
      inner: Rc::new(RefCell::new(RoutineCatalog::default())),
    }
  }
}

impl RoutineView {
  /// Borrows the shared routine catalog immutably.
  #[inline]
  pub(crate) fn borrow(&self) -> Ref<'_, RoutineCatalog> {
    self.inner.borrow()
  }

  /// Borrows the shared routine catalog mutably.
  #[inline]
  pub(crate) fn borrow_mut(&self) -> RefMut<'_, RoutineCatalog> {
    self.inner.borrow_mut()
  }
}

/// Cohesive process-local Tier-2 catalog of one engine core.
///
/// Every process-local map lives in this one value so a core owns a single
/// catalog cell rather than a dozen independently borrowed fields. The maps
/// keep their own interior cells, so two disjoint maps remain borrowable at
/// the same time and a long-running write never blocks notification state.
pub struct Tier2Catalog<B: KvClient = TiKvClient> {
  /// Listener sets and pending deliveries, keyed by session identifier.
  pub(crate) session_map: RefCell<HashMap<u64, SessionTier2>>,
  /// Unified routine catalog view shared with [`Self::sql_func_map`].
  pub(crate) func_map: RoutineView,
  /// Alias view over the same unified routine catalog for trigger resolution.
  pub(crate) sql_func_map: RoutineView,
  /// Memoized `pg_proc.prorettype` of PL function bodies, keyed by
  /// `(body digest, return shape)`.
  pub(crate) ret_oid_map: RefCell<RetOidMap>,
  /// Compiled trigger dispatch sets of one table, keyed by logical table id.
  pub(crate) trigger_map: RefCell<HashMap<u64, Rc<TriggerSet>>>,
  /// Row-security policies of one table.
  pub(crate) policy_map: RefCell<HashMap<u64, Vec<RlsPolicy>>>,
  /// Object identifiers of persisted policies, keyed by `(table_id, lower_name)`.
  pub(crate) policy_id_map: RefCell<ObjectIdMap>,
  /// Declarative partition schemes keyed by
  /// `(org_id, db_id, parent_table_id)`.
  pub(crate) part_map: Rc<RefCell<PartMap>>,
  /// Sharded GIN indexes keyed by `(table_id, index_id)`.
  pub(crate) gin_map: Rc<RefCell<HashMap<GinKey, GinEntry>>>,
  /// KV-backed HNSW vector indexes keyed by `(table_id, index_id)`.
  pub(crate) hnsw_map: HnswMap<B>,
  /// Commit timestamp of the newest GIN mutation applied at commit.
  pub(crate) gin_applied_ts: Rc<Cell<u64>>,
}

impl<B: KvClient> Default for Tier2Catalog<B> {
  fn default() -> Self {
    let routine_view = RoutineView::default();
    let sql_routine_view = RoutineView {
      inner: Rc::clone(&routine_view.inner),
    };
    Self {
      session_map: RefCell::new(HashMap::default()),
      func_map: routine_view,
      sql_func_map: sql_routine_view,
      ret_oid_map: RefCell::new(HashMap::default()),
      trigger_map: RefCell::new(HashMap::default()),
      policy_map: RefCell::new(HashMap::default()),
      policy_id_map: RefCell::new(ObjectIdMap::default()),
      part_map: Rc::new(RefCell::new(PartMap::default())),
      gin_map: Rc::new(RefCell::new(HashMap::default())),
      hnsw_map: Rc::new(RefCell::new(HashMap::default())),
      gin_applied_ts: Rc::new(Cell::new(0)),
    }
  }
}

/// Process-local Tier-2 state owned by one engine core.
///
/// Field access transparently reaches [`Tier2Catalog`], so existing call sites
/// keep their borrow discipline while the core sees one cohesive catalog.
pub struct Tier2State<B: KvClient = TiKvClient> {
  /// Next session identifier handed to a new login.
  pub(crate) next_session: Cell<u64>,
  /// Whole process-local catalog of this core.
  catalog: Tier2Catalog<B>,
  /// Keeps the storage client parameter of the owning core.
  _client: PhantomData<B>,
}

impl<B: KvClient> Default for Tier2State<B> {
  fn default() -> Self {
    Self {
      next_session: Cell::new(0),
      catalog: Tier2Catalog::default(),
      _client: PhantomData,
    }
  }
}

impl<B: KvClient> Deref for Tier2State<B> {
  type Target = Tier2Catalog<B>;

  fn deref(&self) -> &Self::Target {
    &self.catalog
  }
}

impl<B: KvClient> DerefMut for Tier2State<B> {
  fn deref_mut(&mut self) -> &mut Self::Target {
    &mut self.catalog
  }
}

/// One `(org, database, channel)` listener key.
pub(crate) type ListenKey = (OrgId, DatabaseId, Box<str>);
/// Registration-ordered listener list of one session.
pub(crate) type ListenSet = Vec<ListenKey>;

/// One staged GIN mutation applied after its SQL transaction commits.
pub(crate) enum GinOp {
  /// Index or replace the raw text of one indexed document.
  Upsert {
    /// Parent logical table identifier.
    table_id: u64,
    /// Row handle.
    handle: Handle,
    /// Indexed column values captured at statement time.
    text_li: Vec<(ColId, String)>,
  },
  /// Remove one document from every GIN index of a table.
  Delete {
    /// Parent logical table identifier.
    table_id: u64,
    /// Row handle.
    handle: Handle,
  },
}

/// Transaction-local GIN mutations discarded on rollback and applied on commit.
#[derive(Default)]
pub(crate) struct GinPending {
  /// Mutations in statement order.
  op_li: Vec<GinOp>,
  /// Savepoint name and operation length at creation.
  savepoint_li: Vec<(String, usize)>,
}

impl GinPending {
  /// Captures the indexed text of one row without touching the shared index.
  pub(crate) fn stage_upsert<B: KvClient>(
    &mut self,
    tier2: &Tier2State<B>,
    table_id: u64,
    handle: &Handle,
    row: &[OwnedDatum],
    col_pos_li: &[(ColId, usize)],
  ) {
    let col_li = tier2.gin_col_id_li(table_id);
    if col_li.is_empty() {
      return;
    }
    let mut text_li = Vec::with_capacity(col_li.len());
    for (col_id, ord) in col_pos_li {
      if !col_li.contains(col_id) {
        continue;
      }
      if let Some(OwnedDatum::Text(text)) = row.get(*ord) {
        text_li.push((*col_id, text.to_string()));
      }
    }
    if !text_li.is_empty() {
      self.op_li.push(GinOp::Upsert {
        table_id,
        handle: handle.clone(),
        text_li,
      });
    }
  }

  /// Stages removal of one document handle from every GIN index of a table.
  pub(crate) fn stage_delete<B: KvClient>(
    &mut self,
    tier2: &Tier2State<B>,
    table_id: u64,
    handle: &Handle,
  ) {
    if tier2.has_gin(table_id) {
      self.op_li.push(GinOp::Delete {
        table_id,
        handle: handle.clone(),
      });
    }
  }

  /// Records a savepoint at the current mutation length.
  pub(crate) fn savepoint(&mut self, name: &str) {
    self
      .savepoint_li
      .push((String::from(name), self.op_li.len()));
  }

  /// Releases a savepoint and every nested savepoint, keeping their mutations.
  pub(crate) fn release(&mut self, name: &str) {
    if let Some(idx) = self
      .savepoint_li
      .iter()
      .rposition(|(existing, _)| existing == name)
    {
      self.savepoint_li.truncate(idx);
    }
  }

  /// Discards mutations staged after the named savepoint.
  pub(crate) fn rollback_to(&mut self, name: &str) {
    if let Some(idx) = self
      .savepoint_li
      .iter()
      .rposition(|(existing, _)| existing == name)
    {
      let (_, len) = self.savepoint_li[idx].clone();
      self.op_li.truncate(len);
      self.savepoint_li.truncate(idx + 1);
    }
  }

  /// Whether no mutation is staged.
  #[inline]
  pub(crate) fn is_empty(&self) -> bool {
    self.op_li.is_empty()
  }

  /// Drops every pending mutation without applying it.
  pub(crate) fn clear(&mut self) {
    self.op_li.clear();
    self.savepoint_li.clear();
  }

  /// Takes every pending mutation, leaving the buffer empty.
  pub(crate) fn take(&mut self) -> Vec<GinOp> {
    self.savepoint_li.clear();
    take(&mut self.op_li)
  }
}

/// Document-number context of one GIN write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct GinWriteCtx {
  /// Org owning the document sequence.
  pub org_id: OrgId,
  /// Database owning the document sequence.
  pub db_id: DatabaseId,
  /// Physical millisecond part (`tso_physical_ms`) of the statement PD TSO.
  ///
  /// Both GIN delta generations and adaptive allocator refill cooldowns read
  /// from this PD TSO rather than a local wall clock.
  pub tso_ms: u64,
  /// Statement budget bounding the sequence refill and index writes.
  pub budget: TimeoutBudget,
}

/// Adapts the core auto-increment cache to the GIN document sequence.
pub(crate) struct GinDocAllocator<'a, B: KvClient = TiKvClient>(&'a AutoIdCache<B>);

impl<'a, B: KvClient> GinDocAllocator<'a, B> {
  /// Binds the adapter to one per-core cache.
  #[inline]
  pub(crate) fn new(cache: &'a AutoIdCache<B>) -> Self {
    Self(cache)
  }
}

impl<B: KvClient> GinDocAlloc for GinDocAllocator<'_, B> {
  async fn next_doc_id(
    &self,
    key: GinDocKey,
    now_ms: u64,
    budget: TimeoutBudget,
  ) -> GinResult<u64> {
    let cache = &self.0.0;
    GinDocAlloc::next_doc_id(cache, key, now_ms, budget).await
  }
}

/// Registered KV HNSW vector index runtime entry.
pub(crate) struct HnswEntry<B: KvClient = TiKvClient> {
  pub(crate) index: KvHnswIndex<HnswUsageKv<B>>,
  pub(crate) col_id: ColId,
  pub(crate) metric: VectorMetric,
  pub(crate) index_name: String,
  /// Whether this entry has confirmed the durable sidecar calibration marker.
  pub(crate) calibrated: bool,
}

/// Descriptor for registering a named Sharded GIN index.
pub(crate) struct GinSpec {
  /// Parent logical table identifier.
  pub table_id: u64,
  /// Index identifier.
  pub index_id: u64,
  /// Physical table identifier.
  pub phys_table_id: i64,
  /// Mode A isolation scope of the owning table.
  pub scope_id: Option<ScopeId>,
  /// Indexed column identifier.
  pub col_id: ColId,
  /// Tokenizer configuration.
  pub tokenizer: TsConfig,
  /// Whether the column value is raw text tokenized by `tokenizer`.
  pub expression: bool,
  /// Index name for `DROP INDEX`.
  pub index_name: String,
}

impl<B: KvClient> Tier2State<B> {
  /// Clones lightweight handle sharing partition schemes and GIN indexes for replication workers.
  pub fn clone_repl_handle(&self) -> Self {
    let catalog = &self.catalog;
    let cloned = Tier2Catalog::<B> {
      part_map: Rc::clone(&catalog.part_map),
      gin_map: Rc::clone(&catalog.gin_map),
      ..Tier2Catalog::default()
    };
    Self {
      next_session: Cell::new(0),
      catalog: cloned,
      _client: PhantomData,
    }
  }
}

/// Notification state of one session.
pub(crate) struct SessionTier2 {
  /// Channels this session listens on, scoped by `(org, database)`.
  pub(crate) listen: ListenSet,
  /// Notifications delivered but not yet consumed: `(pid, channel, payload)`.
  pub(crate) pending: Vec<(u32, LocalHipStr<'static>, LocalHipStr<'static>)>,
  /// Event-driven wake handle observed by the session's notification waiter.
  pub(crate) wake: Rc<Notify>,
}

impl Default for SessionTier2 {
  fn default() -> Self {
    Self {
      listen: Vec::new(),
      pending: Vec::new(),
      wake: Rc::new(Notify::new()),
    }
  }
}

#[cfg(test)]
mod tests {
  use std::rc::Rc;

  use anydb_kv::TiKvClient;

  use super::Tier2State;

  #[test]
  fn disjoint_catalog_maps_borrow_concurrently() {
    let state = Tier2State::<TiKvClient>::default();
    let func_map = state.catalog.func_map.borrow_mut();
    let trigger_map = state.catalog.trigger_map.borrow_mut();
    assert_eq!(func_map.entries.len().saturating_add(trigger_map.len()), 0);
  }

  #[test]
  fn replication_handle_shares_partition_and_gin_maps() {
    let state = Tier2State::<TiKvClient>::default();
    let handle = state.clone_repl_handle();
    assert!(Rc::ptr_eq(
      &state.catalog.part_map,
      &handle.catalog.part_map
    ));
    assert!(Rc::ptr_eq(&state.catalog.gin_map, &handle.catalog.gin_map));
  }
}
