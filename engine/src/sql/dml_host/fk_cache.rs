//! Transaction-scoped cache of verified and `KEY SHARE`-locked FK parent keys.

use core::cmp::Ordering;

use anydb_base::{ColId, OwnedDatum, TableId};
use anydb_catalog::TableMeta;
use anydb_exec::cmp_datum;
use anydb_index::{IndexKeyBuf, encode_key_col_into};
use ihash::{HashMap, HashSet};

use super::{coerce_for_column, col_value};

/// Key identifying one verified parent key in [`FkRefCache`].
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct FkCacheKey {
  pub(crate) parent_table_id: TableId,
  pub(crate) ref_col_li: Vec<ColId>,
  pub(crate) encoded_val: Vec<u8>,
}

/// Undo entry recorded when inserting into [`FkRefCache`].
enum FkCacheUndo {
  Inserted(FkCacheKey),
}

/// Encodes `val_li` against `parent_meta`'s `ref_col_li` into canonical
/// memcomparable key bytes for cache lookup and invalidation.
pub(crate) fn encode_fk_cache_val(
  parent_meta: &TableMeta,
  ref_col_li: &[ColId],
  val_li: &[OwnedDatum],
) -> Option<Vec<u8>> {
  if ref_col_li.len() != val_li.len() {
    return None;
  }
  let mut key_buf = IndexKeyBuf::new();
  for (col_id, val) in ref_col_li.iter().zip(val_li) {
    let col = parent_meta.column(*col_id)?;
    let coerced = coerce_for_column(col, val.clone()).ok()?;
    encode_key_col_into(coerced.as_datum(), &mut key_buf).ok()?;
  }
  Some(key_buf.into_vec())
}

/// Transaction-scoped cache of verified & `KEY SHARE`-locked FK parent keys.
///
/// Entries are invalidated on parent row mutation/delete within the same
/// transaction, rolled back via savepoint undo watermarks, and cleared on
/// transaction commit, abort, rollback, or DDL.
#[derive(Default)]
pub(crate) struct FkRefCache {
  entries: HashMap<FkCacheKey, i64>,
  parent_col_sets: HashMap<TableId, Vec<Vec<ColId>>>,
  phys_set: HashSet<i64>,
  undo_li: Vec<FkCacheUndo>,
  savepoint_li: Vec<(String, usize)>,
}

impl FkRefCache {
  /// Returns `true` when `key` is already verified and `KEY SHARE`-locked in
  /// the active transaction.
  #[inline]
  pub(crate) fn contains(&self, key: &FkCacheKey) -> bool {
    self.entries.contains_key(key)
  }

  /// Records a verified and `KEY SHARE`-locked parent key living in `phys_table_id`.
  pub(crate) fn insert(&mut self, key: FkCacheKey, phys_table_id: i64) {
    if self.entries.contains_key(&key) {
      return;
    }
    let col_sets = self.parent_col_sets.entry(key.parent_table_id).or_default();
    if !col_sets.iter().any(|existing| existing == &key.ref_col_li) {
      col_sets.push(key.ref_col_li.clone());
    }
    self.phys_set.insert(phys_table_id);
    self.undo_li.push(FkCacheUndo::Inserted(key.clone()));
    self.entries.insert(key, phys_table_id);
  }

  /// Invalidates cached parent keys affected by a `DELETE` or `UPDATE` on `table`.
  pub(crate) fn invalidate_parent_row(
    &mut self,
    table: &TableMeta,
    store_meta: &TableMeta,
    old_row: &[(ColId, OwnedDatum)],
    new_row: Option<&[(ColId, OwnedDatum)]>,
  ) {
    if self.entries.is_empty() {
      return;
    }
    if let Some(col_set_li) = self.parent_col_sets.get(&table.table_id).cloned() {
      for ref_col_li in col_set_li {
        let old_val_li: Vec<OwnedDatum> = ref_col_li
          .iter()
          .map(|cid| col_value(old_row, *cid))
          .collect();
        if old_val_li.iter().any(OwnedDatum::is_null) {
          continue;
        }
        if let Some(new_r) = new_row {
          let unchanged = ref_col_li
            .iter()
            .zip(&old_val_li)
            .all(|(cid, old)| cmp_datum(&col_value(new_r, *cid), old) == Ordering::Equal);
          if unchanged {
            continue;
          }
        }
        if let Some(encoded_val) = encode_fk_cache_val(table, &ref_col_li, &old_val_li) {
          self.entries.remove(&FkCacheKey {
            parent_table_id: table.table_id,
            ref_col_li,
            encoded_val,
          });
        }
      }
      return;
    }
    // Direct DML on a partition leaf uses the leaf's `table_id`, while the
    // cached FK key uses the partitioned parent's `table_id`.
    let phys_id = store_meta.phys_table_id;
    if self.phys_set.contains(&phys_id) {
      self
        .entries
        .retain(|_, &mut entry_phys| entry_phys != phys_id);
      self.phys_set.remove(&phys_id);
    }
  }

  /// Records a savepoint mark at the current undo log position.
  pub(crate) fn savepoint(&mut self, name: &str) {
    self
      .savepoint_li
      .push((String::from(name), self.undo_li.len()));
  }

  /// Releases `name` and any savepoints nested inside it.
  pub(crate) fn release(&mut self, name: &str) {
    if let Some(pos) = self
      .savepoint_li
      .iter()
      .rposition(|(saved, _)| saved == name)
    {
      self.savepoint_li.truncate(pos);
    }
  }

  /// Rolls back cache insertions recorded after `name` was established.
  pub(crate) fn rollback_to(&mut self, name: &str) {
    let Some(pos) = self
      .savepoint_li
      .iter()
      .rposition(|(saved, _)| saved == name)
    else {
      return;
    };
    let mark = self.savepoint_li[pos].1;
    while self.undo_li.len() > mark {
      if let Some(FkCacheUndo::Inserted(key)) = self.undo_li.pop() {
        self.entries.remove(&key);
      }
    }
    self.savepoint_li.truncate(pos + 1);
    if self.entries.is_empty() {
      self.parent_col_sets.clear();
      self.phys_set.clear();
    }
  }

  /// Clears all cached entries and savepoint state at transaction end or DDL.
  pub(crate) fn clear(&mut self) {
    self.entries.clear();
    self.parent_col_sets.clear();
    self.phys_set.clear();
    self.undo_li.clear();
    self.savepoint_li.clear();
  }
}
