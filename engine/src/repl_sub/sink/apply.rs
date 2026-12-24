//! Inbound insert, update, delete and truncate apply paths.

use anydb_trigger::{Action, Event, Timing};

use super::{
  lock::OldRowLoc,
  row::{apply_image_to_pair_li, changed_col_li, image_of_pair_li, pk_handle_optional},
  *,
};
use crate::sql::dml_host::{HnswRowStage, scan::TablePageCursor};

impl<B: KvStore + Clone + 'static> EmbedInboundSink<B> {
  /// Whether one table declares any generated column.
  fn has_generated(meta: &TableMeta) -> bool {
    meta
      .column_li
      .iter()
      .any(|column| !column.dropped && column.attgenerated != GeneratedKind::None)
  }

  /// Recomputes generated columns of one inbound row through the routine host.
  fn recompute_generated(
    &self,
    meta: &TableMeta,
    val_li: &mut Vec<(ColId, OwnedDatum)>,
    runner: &mut Option<ReplTriggerRunner<B>>,
  ) -> ReplResult<()> {
    if !Self::has_generated(meta) {
      return Ok(());
    }
    let Some(runner) = runner.as_mut() else {
      return Err(ReplError::Hook(format!(
        "target table \"{}\" has generated columns but no inbound trigger host",
        meta.name
      )));
    };
    let mut image = image_of_pair_li(meta, val_li);
    runner
      .recompute_generated(meta, &mut image)
      .map_err(ReplError::Hook)?;
    let mut pos_by_cid: HashMap<ColId, usize> = HashMap::default();
    pos_by_cid.reserve(val_li.len());
    for (idx, (cid, _)) in val_li.iter().enumerate() {
      pos_by_cid.entry(*cid).or_insert(idx);
    }
    for (ord, column) in meta.column_li.iter().enumerate() {
      if column.dropped || column.attgenerated == GeneratedKind::None {
        continue;
      }
      let value = image.val_li.get(ord).cloned().unwrap_or(OwnedDatum::Null);
      if let Some(&idx) = pos_by_cid.get(&column.col_id) {
        val_li[idx].1 = value;
      } else {
        pos_by_cid.insert(column.col_id, val_li.len());
        val_li.push((column.col_id, value));
      }
    }
    Ok(())
  }

  /// Recomputes generated columns and routes a row to its final storage target.
  fn prepare_routed_write(
    &self,
    meta: &TableMeta,
    val_li: &mut Vec<(ColId, OwnedDatum)>,
    runner: &mut Option<ReplTriggerRunner<B>>,
  ) -> ReplResult<(RowImage, WriteTarget)> {
    self.recompute_generated(meta, val_li, runner)?;
    let new_img = image_of_pair_li(meta, val_li);
    let (target_meta, target_store, mut target_val_li) =
      self.resolve_routed_target(meta, val_li)?;
    if target_meta.table_id != meta.table_id {
      self.recompute_generated(&target_meta, &mut target_val_li, runner)?;
    }
    Ok((new_img, (target_meta, target_store, target_val_li)))
  }

  pub(super) async fn insert_inner(
    &mut self,
    relation: &InboundRelation,
    row: &InboundRow,
    runner: &mut Option<ReplTriggerRunner<B>>,
  ) -> ReplResult<()> {
    let saved = self.push_row_savepoint(runner).await?;
    let outcome: ReplResult<()> = async {
      let (meta, _) = self.target_table(relation)?;
      let mut val_li = self.map_full_val_li(relation, row, &meta)?;
      let new_img = image_of_pair_li(&meta, &val_li);
      if let Some(runner) = runner.as_mut() {
        let action = runner
          .before_row(&meta, Event::Insert, None, new_img, &[])
          .await
          .map_err(ReplError::Hook)?;
        match action {
          Action::Skip => return Ok(()),
          Action::Continue => {}
          Action::Proceed(rewritten) => {
            apply_image_to_pair_li(&meta, &rewritten, &mut val_li);
          }
        }
      }
      let (new_img, (target_meta, target_store, target_val_li)) =
        self.prepare_routed_write(&meta, &mut val_li, runner)?;
      let write_handle = match pk_handle_optional(&target_meta, &target_val_li)? {
        Some(handle) => handle,
        None => self.alloc_row_id().await?,
      };
      let ord_row = Self::ordered_parent_row(&meta, &val_li);
      let col_pos = col_pos_map(&meta);
      {
        let txn_rc = self.ensure_txn_rc().await?;
        let mut txn = txn_rc.lock().await;
        txn
          .ensure_write_xid()
          .await
          .map_err(|err| ReplError::Hook(err.to_string()))?;
        target_store
          .insert(&mut *txn, &write_handle, &target_val_li)
          .map_err(|err| ReplError::Hook(err.to_string()))?;
      }
      self.stage_hnsw(HnswRowStage {
        table_id: meta.table_id.get(),
        handle: &write_handle,
        old_handle: None,
      });
      let op = self
        .tier2
        .gin_op_upsert(meta.table_id.get(), &write_handle, &ord_row, &col_pos);
      self.apply_gin_op(op).await?;
      if let Some(runner) = runner.as_mut() {
        runner
          .after_row(&meta, Event::Insert, None, Some(new_img), &[])
          .await
          .map_err(ReplError::Hook)?;
      }
      Ok(())
    }
    .await;
    self.finish_row_savepoint(runner, saved, outcome).await
  }

  pub(super) async fn update_inner(
    &mut self,
    relation: &InboundRelation,
    old: Option<&InboundRow>,
    row: &InboundRow,
    runner: &mut Option<ReplTriggerRunner<B>>,
  ) -> ReplResult<()> {
    let saved = self.push_row_savepoint(runner).await?;
    let outcome: ReplResult<()> = async {
      let (meta, store) = self.target_table(relation)?;
      let Some((leaf_li, locked)) = self
        .lock_target_for_change(relation, &meta, &store, old.unwrap_or(row), "UPDATE")
        .await?
      else {
        return Ok(());
      };
      let old_pair_li = remap_row_if_needed(&locked.meta, &meta, &locked.pair_li);
      let mut val_li = self.map_update_val_li(relation, row, &meta, &old_pair_li)?;
      let new_img = image_of_pair_li(&meta, &val_li);
      let old_img = image_of_pair_li(&meta, &old_pair_li);
      let changed_li = changed_col_li(&meta, Some(&old_img), &new_img);
      if let Some(runner) = runner.as_mut() {
        let action = runner
          .before_row(&meta, Event::Update, Some(&old_img), new_img, &changed_li)
          .await
          .map_err(ReplError::Hook)?;
        match action {
          Action::Skip => return Ok(()),
          Action::Continue => {}
          Action::Proceed(rewritten) => {
            apply_image_to_pair_li(&meta, &rewritten, &mut val_li);
          }
        }
      }
      let (new_img, (target_meta, target_store, target_val_li)) =
        self.prepare_routed_write(&meta, &mut val_li, runner)?;
      let new_handle = match pk_handle_optional(&target_meta, &target_val_li)? {
        Some(handle) => handle,
        None => match &locked.loc {
          OldRowLoc::Parent(handle) | OldRowLoc::Leaf { handle, .. } => handle.clone(),
        },
      };
      let ord_row = Self::ordered_parent_row(&meta, &val_li);
      let col_pos = col_pos_map(&meta);
      let same_target = match &locked.loc {
        OldRowLoc::Parent(handle) => *handle == new_handle,
        OldRowLoc::Leaf {
          table_id, handle, ..
        } => *table_id == target_meta.table_id.get() && *handle == new_handle,
      };
      let old_deleted_handle = {
        let mut deleted_handle = None;
        let txn_rc = self.ensure_txn_rc().await?;
        let mut txn = txn_rc.lock().await;
        if same_target {
          let updated = target_store
            .update_with_old(&mut *txn, &new_handle, &target_val_li, Some(&locked.raw))
            .await
            .map_err(|err| ReplError::Hook(err.to_string()))?;
          if !updated {
            return Err(ReplError::Hook(format!(
              "replication UPDATE target row of \"{}\" vanished after locking",
              meta.name
            )));
          }
        } else {
          txn
            .ensure_write_xid()
            .await
            .map_err(|err| ReplError::Hook(err.to_string()))?;
          let handle =
            Self::delete_locked_row(&mut *txn, &locked, &store, &leaf_li, &meta.name, "UPDATE")
              .await?;
          deleted_handle = Some(handle);
          target_store
            .insert(&mut *txn, &new_handle, &target_val_li)
            .map_err(|err| ReplError::Hook(err.to_string()))?;
        }
        deleted_handle
      };
      if let Some(old_handle) = old_deleted_handle {
        let op = self.tier2.gin_op_delete(meta.table_id.get(), &old_handle);
        self.apply_gin_op(op).await?;
      }
      self.stage_hnsw(HnswRowStage {
        table_id: meta.table_id.get(),
        handle: &new_handle,
        old_handle: Some(&locked.parent_handle),
      });
      let op = self
        .tier2
        .gin_op_upsert(meta.table_id.get(), &new_handle, &ord_row, &col_pos);
      self.apply_gin_op(op).await?;
      if let Some(runner) = runner.as_mut() {
        runner
          .after_row(
            &meta,
            Event::Update,
            Some(old_img),
            Some(new_img),
            &changed_li,
          )
          .await
          .map_err(ReplError::Hook)?;
      }
      Ok(())
    }
    .await;
    self.finish_row_savepoint(runner, saved, outcome).await
  }

  pub(super) async fn delete_inner(
    &mut self,
    relation: &InboundRelation,
    key: &InboundRow,
    runner: &mut Option<ReplTriggerRunner<B>>,
  ) -> ReplResult<()> {
    let saved = self.push_row_savepoint(runner).await?;
    let outcome: ReplResult<()> = async {
      let (meta, store) = self.target_table(relation)?;
      let Some((leaf_li, locked)) = self
        .lock_target_for_change(relation, &meta, &store, key, "DELETE")
        .await?
      else {
        return Ok(());
      };
      let old_pair_li = remap_row_if_needed(&locked.meta, &meta, &locked.pair_li);
      let old_img = image_of_pair_li(&meta, &old_pair_li);
      if let Some(runner) = runner.as_mut() {
        let action = runner
          .before_row(
            &meta,
            Event::Delete,
            Some(&old_img),
            RowImage::new(Vec::new()),
            &[],
          )
          .await
          .map_err(ReplError::Hook)?;
        if action == Action::Skip {
          return Ok(());
        }
      }
      let old_handle = {
        let txn_rc = self.ensure_txn_rc().await?;
        let mut txn = txn_rc.lock().await;
        Self::delete_locked_row(&mut *txn, &locked, &store, &leaf_li, &meta.name, "DELETE").await?
      };
      let op = self.tier2.gin_op_delete(meta.table_id.get(), &old_handle);
      self.apply_gin_op(op).await?;
      self.stage_hnsw(HnswRowStage {
        table_id: meta.table_id.get(),
        handle: &locked.parent_handle,
        old_handle: None,
      });
      if let Some(runner) = runner.as_mut() {
        runner
          .after_row(&meta, Event::Delete, Some(old_img), None, &[])
          .await
          .map_err(ReplError::Hook)?;
      }
      Ok(())
    }
    .await;
    self.finish_row_savepoint(runner, saved, outcome).await
  }

  pub(super) async fn truncate_inner(
    &mut self,
    rel_id_li: &[u32],
    runner: &mut Option<ReplTriggerRunner<B>>,
  ) -> ReplResult<()> {
    let saved = self.push_row_savepoint(runner).await?;
    let outcome: ReplResult<()> = async {
      let rel_li: Vec<InboundRelation> = rel_id_li
        .iter()
        .map(|id| {
          self.rel_table.get(id).cloned().ok_or_else(|| {
            ReplError::Protocol(format!("unknown relation {id} in replicated TRUNCATE"))
          })
        })
        .collect::<ReplResult<_>>()?;
      // Resolve every target before deleting anything so a missing table
      // leaves the transaction untouched instead of half-truncated.
      let mut target_li = Vec::with_capacity(rel_li.len());
      for rel in rel_li {
        let (meta, store) = self.target_table(&rel)?;
        let store_li = if self
          .tier2
          .is_partitioned(self.org_id, self.db_id, meta.table_id)
        {
          self.leaf_table_li(meta.table_id)?
        } else {
          vec![(meta.clone(), store)]
        };
        target_li.push((meta, store_li));
      }
      for (meta, store_li) in target_li {
        if let Some(runner) = runner.as_mut() {
          runner
            .statement(&meta, Event::Truncate, Timing::Before)
            .await
            .map_err(ReplError::Hook)?;
        }
        let parent_table_id = meta.table_id.get();
        let txn_rc = self.ensure_txn_rc().await?;
        for (_, tstore) in store_li {
          let mut cursor = TablePageCursor::new();
          loop {
            let handle_li = {
              let mut txn = txn_rc.lock().await;
              let Some(page) = cursor
                .next_page(&mut *txn, &tstore, &[])
                .await
                .map_err(|err| ReplError::Hook(err.message.to_string()))?
              else {
                break;
              };
              let mut handle_li = Vec::with_capacity(page.len());
              for (handle, _) in page {
                let _ = tstore
                  .delete(&mut *txn, &handle)
                  .await
                  .map_err(|err| ReplError::Hook(err.to_string()))?;
                handle_li.push(handle);
              }
              handle_li
            };
            for handle in &handle_li {
              self.stage_hnsw(HnswRowStage {
                table_id: parent_table_id,
                handle,
                old_handle: None,
              });
            }
            let op_li: Vec<GinOp> = handle_li
              .iter()
              .filter_map(|handle| self.tier2.gin_op_delete(parent_table_id, handle))
              .collect();
            self.apply_gin_op_li(op_li).await?;
          }
        }
        if let Some(runner) = runner.as_mut() {
          runner
            .statement(&meta, Event::Truncate, Timing::After)
            .await
            .map_err(ReplError::Hook)?;
        }
      }
      Ok(())
    }
    .await;
    self.finish_row_savepoint(runner, saved, outcome).await
  }
}
