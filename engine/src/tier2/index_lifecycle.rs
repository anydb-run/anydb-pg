//! Online lifecycle transitions and identifier-scoped teardown for GIN and
//! HNSW indexes in [`Tier2State`].

use anydb_catalog::IndexState;
use anydb_spi_kv::KvStore;
use hio_sync::Mutex;

use super::*;

/// Returns whether `(meta, index_id)` is still undergoing write-only online backfill.
pub(super) fn is_active_backfill_index(meta: &TableMeta, index_id: u64) -> bool {
  meta
    .index(IndexId::new(index_id))
    .is_some_and(|idx| !idx.state.is_public() && idx.state != IndexState::Absent)
}

/// Builds one HNSW registry entry with explicit initial visibility.
pub(crate) fn build_hnsw_entry<B: KvStore + Clone + 'static>(
  req: HnswBuiltReq<B>,
  public: bool,
) -> (GinKey, HnswEntry<B>) {
  let key = (req.table_id, req.index_id);
  let phys_table_id = req.index.spec().phys_table_id;
  let entry = HnswEntry {
    index: Rc::new(Mutex::new(req.index)),
    org_id: req.org_id,
    db_id: req.db_id,
    phys_table_id,
    col_id: req.col_id,
    metric: req.metric,
    index_name: req.index_name,
    public,
  };
  (key, entry)
}

impl<B: KvStore + Clone + 'static> Tier2State<B> {
  /// Stages a write-only GIN entry maintained by DML during online backfill
  /// without exposing it to query scans or snapshot exports.
  pub(crate) fn register_gin_backfill(&self, spec: GinSpec) -> Result<(), String> {
    let (key, entry) = build_gin_entry(spec)?;
    self.gin_backfill_map.borrow_mut().insert(key, entry);
    Ok(())
  }

  /// Atomically promotes every backfill GIN entry of `index_id` to `Public`.
  pub(crate) fn publish_gin_by_id(&self, index_id: u64) {
    let mut ready = Vec::new();
    {
      let mut backfill = self.gin_backfill_map.borrow_mut();
      let matching: Vec<GinKey> = backfill
        .keys()
        .copied()
        .filter(|(_, iid)| *iid == index_id)
        .collect();
      for key in matching {
        if let Some(entry) = backfill.remove(&key) {
          ready.push((key, entry));
        }
      }
    }
    if !ready.is_empty() {
      let mut map = self.gin_map.borrow_mut();
      for (key, entry) in ready {
        map.insert(key, entry);
      }
    }
  }

  /// Removes every GIN entry (write-only or public) matching unique `index_id`.
  pub(crate) fn drop_gin_by_id(&self, index_id: u64) -> bool {
    let mut removed = false;
    {
      let mut backfill = self.gin_backfill_map.borrow_mut();
      let before = backfill.len();
      backfill.retain(|(_, iid), _| *iid != index_id);
      removed |= backfill.len() != before;
    }
    {
      let mut map = self.gin_map.borrow_mut();
      let before = map.len();
      map.retain(|(_, iid), _| *iid != index_id);
      removed |= map.len() != before;
    }
    removed
  }

  /// Whether `table_id` owns at least one `Public` GIN index.
  pub fn has_public_gin(&self, table_id: u64) -> bool {
    self.gin_map.borrow().keys().any(|(t, _)| *t == table_id)
  }

  /// Registers a pre-built `Public` KV HNSW index instance on `(table_id, index_id)`.
  pub(crate) fn register_hnsw_built(&self, req: HnswBuiltReq<B>) {
    let (key, entry) = build_hnsw_entry(req, true);
    self.hnsw_map.borrow_mut().insert(key, entry);
  }

  /// Registers a write-only KV HNSW index maintained during online backfill.
  pub(crate) fn register_hnsw_backfill(&self, req: HnswBuiltReq<B>) {
    let (key, entry) = build_hnsw_entry(req, false);
    self.hnsw_map.borrow_mut().insert(key, entry);
  }

  /// Marks every HNSW entry of `index_id` as `Public`.
  pub(crate) fn publish_hnsw_by_id(&self, index_id: u64) {
    let mut map = self.hnsw_map.borrow_mut();
    for ((_, iid), entry) in map.iter_mut() {
      if *iid == index_id {
        entry.public = true;
      }
    }
  }

  /// Removes every HNSW entry matching unique `index_id`.
  pub(crate) fn drop_hnsw_by_id(&self, index_id: u64) -> bool {
    let mut map = self.hnsw_map.borrow_mut();
    let before = map.len();
    map.retain(|(_, iid), _| *iid != index_id);
    map.len() != before
  }

  /// Exports every `Public` HNSW index snapshot owned by `table_id`.
  pub(crate) fn hnsw_snapshot_li_for_table(&self, table_id: u64) -> Vec<HnswEntrySnapshot> {
    self
      .hnsw_map
      .borrow()
      .iter()
      .filter(|&((tid, _index_id), entry)| *tid == table_id && entry.public)
      .map(|((tid, index_id), entry)| HnswEntrySnapshot {
        table_id: *tid,
        index_id: *index_id,
        phys_table_id: entry.phys_table_id,
        col_id: entry.col_id,
        metric: entry.metric,
        index_name: entry.index_name.clone(),
      })
      .collect()
  }

  /// Whether `table_id` owns any HNSW index (including write-only backfill).
  pub fn has_hnsw(&self, table_id: u64) -> bool {
    self.hnsw_map.borrow().keys().any(|(t, _)| *t == table_id)
  }

  /// Whether `table_id` owns at least one `Public` HNSW index.
  pub fn has_public_hnsw(&self, table_id: u64) -> bool {
    self
      .hnsw_map
      .borrow()
      .iter()
      .any(|((t, _), entry)| *t == table_id && entry.public)
  }

  /// Removes any HNSW index matching `name` whose table belongs to the caller.
  pub(crate) fn drop_hnsw_by_name(&self, name: &str, belongs_to_db: impl Fn(u64) -> bool) -> bool {
    if name.is_empty() {
      return false;
    }
    let mut map = self.hnsw_map.borrow_mut();
    let before = map.len();
    map.retain(|(table_id, _), entry| {
      !(belongs_to_db(*table_id) && entry.index_name.eq_ignore_ascii_case(name))
    });
    map.len() != before
  }

  /// Drops every HNSW index owned by `table_id`.
  pub fn drop_table_hnsw(&self, table_id: u64) {
    self
      .hnsw_map
      .borrow_mut()
      .retain(|(t, _), _| *t != table_id);
  }

  /// Replaces resident `Public` GIN/HNSW entries for `meta` while retaining any
  /// active write-only backfill handle whose descriptor has not published yet.
  pub(crate) fn refresh_table_indexes(&self, meta: &TableMeta) {
    let table_id = meta.table_id.get();
    self.gin_map.borrow_mut().retain(|(t, _), _| *t != table_id);
    self
      .gin_backfill_map
      .borrow_mut()
      .retain(|(t, iid), _| *t != table_id || is_active_backfill_index(meta, *iid));
    self.hnsw_map.borrow_mut().retain(|(t, iid), entry| {
      *t != table_id || (!entry.public && is_active_backfill_index(meta, *iid))
    });
  }
}
