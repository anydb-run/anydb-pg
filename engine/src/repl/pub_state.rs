//! Event-ordered publication definitions and shared replication feed ownership.

use anydb_cdc::CdcChangeBatch;

use super::*;

/// Published table names captured at one point of the CDC stream.
#[derive(Clone)]
pub(super) struct PublishedTable {
  pub(super) name: String,
  pub(super) qualified: String,
}

/// Event-ordered publication definitions and historical physical identities.
#[derive(Default)]
pub(super) struct PublicationState {
  pub(super) initialized: bool,
  pub(super) pubs: HashMap<u32, PublicationEntry>,
  pub(super) tables: HashMap<u32, PublishedTable>,
  pub(super) phys_to_pg: HashMap<i64, u32>,
  pub(super) meta_by_table: HashMap<u64, TableMeta>,
}

impl PublicationState {
  pub(super) fn load_from_dir(&mut self, dir: &OrgCatalog, org: OrgId, db: DatabaseId) {
    self.pubs.clear();
    self.tables.clear();
    self.phys_to_pg.clear();
    self.meta_by_table.clear();
    for entry in dir.publication_li(org, db) {
      self.pubs.insert(entry.pg_oid, entry.clone());
    }
    for (_, table) in dir.table_li(org, db) {
      let schema = dir
        .schema_by_id(org, db, table.meta.schema_id)
        .map_or_else(|| String::from("public"), |meta| meta.name.to_string());
      self.record_table(&table.meta, &schema);
    }
    self.initialized = true;
  }

  pub(super) fn record_table(&mut self, meta: &TableMeta, schema: &str) {
    self.meta_by_table.insert(meta.table_id.get(), meta.clone());
    let name = meta.name.as_str().to_ascii_lowercase();
    let qualified = format!("{}.{}", schema.to_ascii_lowercase(), name);
    self
      .tables
      .insert(meta.pg_oid, PublishedTable { name, qualified });
    self.phys_to_pg.insert(meta.phys_table_id, meta.pg_oid);
  }

  pub(super) fn oid_set(&self, name_li: &[String]) -> Option<HashSet<u32>> {
    if name_li.is_empty() {
      return None;
    }
    let requested: HashSet<String> = name_li
      .iter()
      .map(|name| name.to_ascii_lowercase())
      .collect();
    let matched_li: Vec<_> = self
      .pubs
      .values()
      .filter(|entry| requested.contains(&entry.name.to_ascii_lowercase()))
      .collect();
    let mut wanted = HashSet::default();
    if !matched_li.is_empty() {
      let mut all_tables = false;
      for entry in matched_li {
        all_tables |= entry.all_table;
        for table_name in &entry.table_name_li {
          wanted.insert(table_name.to_ascii_lowercase());
        }
      }
      if all_tables {
        return None;
      }
    } else {
      wanted = requested;
    }
    let mut out = HashSet::default();
    for (oid, table) in &self.tables {
      if wanted.contains(&table.qualified) || wanted.contains(&table.name) {
        out.insert(*oid);
      }
    }
    Some(out)
  }

  pub(super) fn pg_oid_for_event(&self, key: &[u8]) -> Option<u32> {
    let event_key = parse_event_key(key)?;
    self.phys_to_pg.get(&event_key.phys_table_id).copied()
  }
}

/// Temporarily owns the shared replication feed and restores it on drop.
///
/// A canceled `poll` drops the guard before its explicit put-back line runs, so
/// an inbound `StandbyStatusUpdate` that wins the outer readiness race no
/// longer destroys and re-subscribes the ordered pipeline.
pub(super) struct FeedGuard<'a, S: CdcFeedSpi> {
  slot: &'a RefCell<Option<RuntimeCdcFeed<S>>>,
  feed: Option<RuntimeCdcFeed<S>>,
}

impl<'a, S: CdcFeedSpi> FeedGuard<'a, S> {
  pub(super) fn take(slot: &'a RefCell<Option<RuntimeCdcFeed<S>>>) -> Option<Self> {
    slot.borrow_mut().take().map(|feed| Self {
      slot,
      feed: Some(feed),
    })
  }

  pub(super) async fn next(&mut self) -> anydb_cdc::Result<Option<CdcChangeBatch>> {
    let Some(feed) = self.feed.as_mut() else {
      return Ok(None);
    };
    let result = feed.next().await;
    if result.is_err() {
      // The feed is unusable after a failure. Dropping it here leaves the slot
      // empty, so the next `poll` rebuilds the stream from its checkpoint
      // instead of reusing the broken one forever.
      self.feed = None;
    }
    result
  }
}

impl<S: CdcFeedSpi> Drop for FeedGuard<'_, S> {
  fn drop(&mut self) {
    if let Some(feed) = self.feed.take() {
      let mut slot = self.slot.borrow_mut();
      // A concurrent poll of a sibling stream may already have restored a
      // newer pipeline; never replace it with this older handle.
      if slot.is_none() {
        *slot = Some(feed);
      }
    }
  }
}
