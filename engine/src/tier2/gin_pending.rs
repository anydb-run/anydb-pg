//! Transaction-local GIN mutation and registration staging buffer.

use super::*;

/// One uncommitted GIN index registration staged in the owning transaction.
pub(crate) type StagedGinEntry = (GinKey, GinEntry);

/// Transaction commit payload drained from [`GinPending`].
pub(crate) type GinCommitBatch = (Vec<GinOp>, Vec<StagedGinEntry>);

/// Transaction-local GIN mutations discarded on rollback and applied on commit.
#[derive(Default)]
pub(crate) struct GinPending {
  /// Mutations in statement order.
  op_li: Vec<GinOp>,
  /// Uncommitted GIN index registrations kept private until `COMMIT`.
  staged_gin: Vec<StagedGinEntry>,
  /// Savepoint name, `op_li` length, and `staged_gin` length at creation.
  savepoint_li: Vec<(String, usize, usize)>,
}

impl GinPending {
  /// Stages one uncommitted GIN index registration inside this transaction.
  pub(crate) fn stage_gin(&mut self, entry: StagedGinEntry) {
    self.staged_gin.push(entry);
  }

  /// Whether `table_id` has any uncommitted GIN index staged in this transaction.
  pub(crate) fn has_staged_gin(&self, table_id: u64) -> bool {
    self.staged_gin.iter().any(|((tid, _), _)| *tid == table_id)
  }

  /// Uncommitted GIN entries staged in this transaction.
  pub(crate) fn staged_entries(&self) -> &[StagedGinEntry] {
    &self.staged_gin
  }

  /// Stages child-keyed aliases for any uncommitted parent GIN index on `root`.
  pub(crate) fn stage_partition_aliases(&mut self, child: &TableMeta, root: &TableMeta) {
    let parent_id = root.table_id.get();
    let child_id = child.table_id.get();
    let specs: Vec<GinSpec> = self
      .staged_gin
      .iter()
      .filter(|((tid, _), _)| *tid == parent_id)
      .filter_map(|((_, index_id), entry)| {
        if self
          .staged_gin
          .iter()
          .any(|((tid, iid), _)| *tid == child_id && *iid == *index_id)
        {
          return None;
        }
        let parent_col = root.column(entry.col_id)?;
        let child_col = child.column_li.iter().find(|column| {
          !column.dropped
            && column
              .name
              .as_str()
              .eq_ignore_ascii_case(parent_col.name.as_str())
        })?;
        Some(GinSpec {
          table_id: child_id,
          index_id: *index_id,
          phys_table_id: entry.phys_table_id,
          col_id: child_col.col_id,
          tokenizer: entry.tokenizer,
          expression: entry.expression,
          index_name: entry.index_name.clone(),
        })
      })
      .collect();
    for spec in specs {
      if let Ok(pair) = super::search::build_gin_entry(spec) {
        self.staged_gin.push(pair);
      }
    }
  }

  /// Captures the indexed text of one row without touching the shared index.
  pub(crate) fn stage_upsert<B: KvStore + Clone + 'static>(
    &mut self,
    tier2: &Tier2State<B>,
    table_id: u64,
    handle: &Handle,
    row: &[OwnedDatum],
    col_pos_li: &[(ColId, usize)],
  ) {
    let mut col_li = tier2.gin_col_id_li(table_id);
    for ((tid, _), entry) in &self.staged_gin {
      if *tid == table_id && !col_li.contains(&entry.col_id) {
        col_li.push(entry.col_id);
      }
    }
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
  pub(crate) fn stage_delete<B: KvStore + Clone + 'static>(
    &mut self,
    tier2: &Tier2State<B>,
    table_id: u64,
    handle: &Handle,
  ) {
    if tier2.has_gin(table_id) || self.has_staged_gin(table_id) {
      self.op_li.push(GinOp::Delete {
        table_id,
        handle: handle.clone(),
      });
    }
  }

  /// Records a savepoint at the current mutation and staged-index lengths.
  pub(crate) fn savepoint(&mut self, name: &str) {
    self
      .savepoint_li
      .push((String::from(name), self.op_li.len(), self.staged_gin.len()));
  }

  /// Releases a savepoint and every nested savepoint, keeping their mutations.
  pub(crate) fn release(&mut self, name: &str) {
    if let Some(idx) = self
      .savepoint_li
      .iter()
      .rposition(|(existing, ..)| existing == name)
    {
      self.savepoint_li.truncate(idx);
    }
  }

  /// Discards mutations and staged GIN registrations after the named savepoint.
  pub(crate) fn rollback_to(&mut self, name: &str) {
    if let Some(idx) = self
      .savepoint_li
      .iter()
      .rposition(|(existing, ..)| existing == name)
    {
      let (_, op_len, spec_len) = self.savepoint_li[idx];
      self.op_li.truncate(op_len);
      self.staged_gin.truncate(spec_len);
      self.savepoint_li.truncate(idx + 1);
    }
  }

  /// Whether no mutation or staged GIN registration is buffered.
  #[inline]
  pub(crate) fn is_empty(&self) -> bool {
    self.op_li.is_empty() && self.staged_gin.is_empty()
  }

  /// Drops every pending mutation and staged GIN registration without publishing.
  pub(crate) fn clear(&mut self) {
    self.op_li.clear();
    self.staged_gin.clear();
    self.savepoint_li.clear();
  }

  /// Takes every pending mutation while keeping staged GIN registrations until commit.
  pub(crate) fn take(&mut self) -> Vec<GinOp> {
    for (_, op_len, _) in &mut self.savepoint_li {
      *op_len = 0;
    }
    take(&mut self.op_li)
  }

  /// Takes every pending mutation and staged GIN registration, leaving the buffer empty.
  pub(crate) fn take_all(&mut self) -> GinCommitBatch {
    self.savepoint_li.clear();
    (take(&mut self.op_li), take(&mut self.staged_gin))
  }
}
