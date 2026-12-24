//! Cross-core invalidation of the per-core declarative partition directory.
//!
//! A committed partition descriptor change arrives as one compact
//! [`anydb_cdc::InvalidationKey`] on every worker core. The worker drops the
//! affected in-memory schemes instead of rebuilding them synchronously, so the
//! next statement reloads the authoritative descriptor from the catalog.

use anydb_base::{DatabaseId, OrgId};
use anydb_spi_kv::KvStore;

use super::Tier2State;

impl<B: KvStore + Clone + 'static> Tier2State<B> {
  /// Drops every scheme rooted at `table_id` and every parent referencing it.
  pub fn invalidate_partition_table(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    table_id: u64,
  ) -> usize {
    let mut map = self.part_map.borrow_mut();
    let before = map.len();
    map.retain(|(org, db, _), entry| {
      if *org != org_id || *db != db_id {
        return true;
      }
      entry.root_table_id != table_id
        && !entry
          .child_li
          .iter()
          .any(|(_, meta, _)| meta.table_id == table_id)
    });
    let removed = before - map.len();
    drop(map);
    if removed > 0 {
      self.bump_part_epoch();
    }
    removed
  }

  /// Drops every partition scheme of one `(org, database)` pair.
  pub fn invalidate_partition_db(&self, org_id: OrgId, db_id: DatabaseId) -> usize {
    let mut map = self.part_map.borrow_mut();
    let before = map.len();
    map.retain(|(org, db, _), _| *org != org_id || *db != db_id);
    let removed = before - map.len();
    drop(map);
    if removed > 0 {
      self.bump_part_epoch();
    }
    removed
  }

  /// Drops every partition scheme of one org.
  pub fn invalidate_partition_org(&self, org_id: OrgId) -> usize {
    let mut map = self.part_map.borrow_mut();
    let before = map.len();
    map.retain(|(org, ..), _| *org != org_id);
    let removed = before - map.len();
    drop(map);
    if removed > 0 {
      self.bump_part_epoch();
    }
    removed
  }

  /// Drops every partition scheme after a full-cache invalidation.
  pub fn clear_partition(&self) -> usize {
    let mut map = self.part_map.borrow_mut();
    let dropped = map.len();
    map.clear();
    drop(map);
    if dropped > 0 {
      self.bump_part_epoch();
    }
    dropped
  }
}
