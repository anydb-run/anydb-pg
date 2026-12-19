//! Inbound insert, update, delete and truncate apply paths.

use anydb_exec::DmlEvent;

use super::{
  row::{apply_image_to_pairs, changed_col_li, image_of_pairs},
  *,
};
use crate::sql::dml_host::scan::TablePageCursor;

impl<B: KvClient> EmbedInboundSink<B> {
  async fn delete_from_leaf_li(
    &mut self,
    relation: &InboundRelation,
    key: &InboundRow,
    parent_table_id: u64,
    leaf_li: &[(TableMeta, TableStore)],
  ) -> ReplResult<()> {
    let handle_li: Vec<Handle> = leaf_li
      .iter()
      .map(|(leaf_meta, _)| self.extract_handle_from_row(relation, key, leaf_meta))
      .collect::<ReplResult<_>>()?;
    let mut gin_deleted = None;
    {
      let txn_rc = self.ensure_txn_rc().await?;
      let mut txn = txn_rc.lock().await;
      for ((_, leaf_store), leaf_handle) in leaf_li.iter().zip(handle_li) {
        if leaf_store
          .delete(&mut *txn, &leaf_handle)
          .await
          .map_err(|err| ReplError::Hook(err.to_string()))?
        {
          gin_deleted = Some((parent_table_id, leaf_handle));
          break;
        }
      }
    }
    if let Some((table_id, handle)) = gin_deleted {
      let op = self.tier2.gin_op_delete(table_id, &handle);
      self.apply_gin_op(op).await?;
    }
    Ok(())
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
      let mut val_li = self.map_full_values(relation, row, &meta)?;
      let mut new_img = image_of_pairs(&meta, &val_li);
      if let Some(runner) = runner.as_mut() {
        let action = runner
          .before_row(&meta, Event::Insert, None, new_img.clone(), &[])
          .await
          .map_err(ReplError::Hook)?;
        match action {
          Action::Skip => return Ok(()),
          Action::Continue => {}
          Action::Proceed(rewritten) => {
            apply_image_to_pairs(&meta, &rewritten, &mut val_li);
            new_img = image_of_pairs(&meta, &val_li);
          }
        }
      }
      let (_, target_store, write_handle, target_val_li) =
        self.resolve_write_target(&meta, &val_li)?;
      let ord_row = Self::ordered_parent_row(&meta, &val_li);
      let col_pos = col_pos_map(&meta);
      {
        let txn_rc = self.ensure_txn_rc().await?;
        let mut txn = txn_rc.lock().await;
        let updated = target_store
          .update(&mut *txn, &write_handle, &target_val_li)
          .await
          .map_err(|err| ReplError::Hook(err.to_string()))?;
        if !updated {
          target_store
            .insert(&mut *txn, &write_handle, &target_val_li)
            .map_err(|err| ReplError::Hook(err.to_string()))?;
        }
      }
      self.stage_hnsw(HnswRowStage {
        table_id: meta.table_id.get(),
        event: DmlEvent::Insert,
        handle: &write_handle,
        old_handle: None,
        img: &new_img,
        col_pos_li: &col_pos,
        owner: self.hnsw_owner(),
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
      let mut val_li = self.map_full_values(relation, row, &meta)?;
      let mut new_img = image_of_pairs(&meta, &val_li);
      let old_handle = match old {
        Some(old_row) => Some(self.extract_handle_from_row(relation, old_row, &meta)?),
        None => None,
      };
      let partitioned = self
        .tier2
        .is_partitioned(self.org_id, self.db_id, meta.table_id);
      let old_wire_img = match old {
        Some(old_row) if old_row.value_li.len() == relation.col_li.len() => {
          let pairs = self.map_full_values(relation, old_row, &meta)?;
          Some(image_of_pairs(&meta, &pairs))
        }
        _ => None,
      };
      let old_img = if partitioned {
        old_wire_img
      } else if let Some(ref prev_handle) = old_handle {
        match self.stored_image(&meta, &store, prev_handle).await? {
          Some(image) => Some(image),
          None => old_wire_img,
        }
      } else {
        old_wire_img
      };
      let changed_li = changed_col_li(&meta, old_img.as_ref(), &new_img);
      if let Some(runner) = runner.as_mut() {
        let action = runner
          .before_row(
            &meta,
            Event::Update,
            old_img.as_ref(),
            new_img.clone(),
            &changed_li,
          )
          .await
          .map_err(ReplError::Hook)?;
        match action {
          Action::Skip => return Ok(()),
          Action::Continue => {}
          Action::Proceed(rewritten) => {
            apply_image_to_pairs(&meta, &rewritten, &mut val_li);
            new_img = image_of_pairs(&meta, &val_li);
          }
        }
      }
      let (_, target_store, new_handle, target_val_li) =
        self.resolve_write_target(&meta, &val_li)?;
      let leaf_li = if partitioned {
        self.leaf_table_li(meta.table_id)?
      } else {
        Vec::new()
      };
      let ord_row = Self::ordered_parent_row(&meta, &val_li);
      let col_pos = col_pos_map(&meta);
      let updated = {
        let mut prev_deleted = false;
        let txn_rc = self.ensure_txn_rc().await?;
        let mut txn = txn_rc.lock().await;
        if !partitioned
          && let Some(ref prev_handle) = old_handle
          && *prev_handle != new_handle
        {
          let _ = target_store
            .delete(&mut *txn, prev_handle)
            .await
            .map_err(|err| ReplError::Hook(err.to_string()))?;
          prev_deleted = true;
        }
        let updated = target_store
          .update(&mut *txn, &new_handle, &target_val_li)
          .await
          .map_err(|err| ReplError::Hook(err.to_string()))?;
        (updated, prev_deleted)
      };
      let (updated, prev_deleted) = updated;
      if prev_deleted && let Some(ref prev_handle) = old_handle {
        let op = self.tier2.gin_op_delete(meta.table_id.get(), prev_handle);
        self.apply_gin_op(op).await?;
      }
      if !updated {
        if partitioned && let Some(old_row) = old {
          self
            .delete_from_leaf_li(relation, old_row, meta.table_id.get(), &leaf_li)
            .await?;
        }
        let txn_rc = self.ensure_txn_rc().await?;
        let mut txn = txn_rc.lock().await;
        target_store
          .insert(&mut *txn, &new_handle, &target_val_li)
          .map_err(|err| ReplError::Hook(err.to_string()))?;
      } else if partitioned
        && let Some(old_row) = old
        && let Some(ref prev_handle) = old_handle
        && *prev_handle != new_handle
      {
        self
          .delete_from_leaf_li(relation, old_row, meta.table_id.get(), &leaf_li)
          .await?;
      }
      self.stage_hnsw(HnswRowStage {
        table_id: meta.table_id.get(),
        event: DmlEvent::Update,
        handle: &new_handle,
        old_handle: old_handle.as_ref(),
        img: &new_img,
        col_pos_li: &col_pos,
        owner: self.hnsw_owner(),
      });
      let op = self
        .tier2
        .gin_op_upsert(meta.table_id.get(), &new_handle, &ord_row, &col_pos);
      self.apply_gin_op(op).await?;
      if let Some(runner) = runner.as_mut() {
        runner
          .after_row(&meta, Event::Update, old_img, Some(new_img), &changed_li)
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
      let partitioned = self
        .tier2
        .is_partitioned(self.org_id, self.db_id, meta.table_id);
      let leaf_li = if partitioned {
        self.leaf_table_li(meta.table_id)?
      } else {
        Vec::new()
      };
      let wire_img = if key.value_li.len() == relation.col_li.len() {
        let pairs = self.map_full_values(relation, key, &meta)?;
        Some(image_of_pairs(&meta, &pairs))
      } else {
        None
      };
      let handle = if partitioned {
        None
      } else {
        Some(self.extract_handle_from_row(relation, key, &meta)?)
      };
      let old_img = if let Some(ref handle) = handle {
        match self.stored_image(&meta, &store, handle).await? {
          Some(image) => Some(image),
          None => wire_img,
        }
      } else {
        wire_img
      };
      if let Some(runner) = runner.as_mut() {
        let action = runner
          .before_row(
            &meta,
            Event::Delete,
            old_img.as_ref(),
            RowImage::new(Vec::new()),
            &[],
          )
          .await
          .map_err(ReplError::Hook)?;
        if action == Action::Skip {
          return Ok(());
        }
      }
      let hnsw_handle = if partitioned {
        Some(self.extract_handle_from_row(relation, key, &meta)?)
      } else {
        handle.clone()
      };
      if partitioned {
        self
          .delete_from_leaf_li(relation, key, meta.table_id.get(), &leaf_li)
          .await?;
      } else if let Some(handle) = handle {
        let txn_rc = self.ensure_txn_rc().await?;
        let mut txn = txn_rc.lock().await;
        let _ = store
          .delete(&mut *txn, &handle)
          .await
          .map_err(|err| ReplError::Hook(err.to_string()))?;
        drop(txn);
        let op = self.tier2.gin_op_delete(meta.table_id.get(), &handle);
        self.apply_gin_op(op).await?;
      }
      if let Some(hnsw_handle) = hnsw_handle {
        let empty = RowImage::new(Vec::new());
        self.stage_hnsw(HnswRowStage {
          table_id: meta.table_id.get(),
          event: DmlEvent::Delete,
          handle: &hnsw_handle,
          old_handle: None,
          img: &empty,
          col_pos_li: &[],
          owner: self.hnsw_owner(),
        });
      }
      if let Some(runner) = runner.as_mut() {
        runner
          .after_row(&meta, Event::Delete, old_img, None, &[])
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
        .filter_map(|id| self.rel_table.get(id).cloned())
        .collect();
      for rel in rel_li {
        let Ok((meta, store)) = self.target_table(&rel) else {
          continue;
        };
        if let Some(runner) = runner.as_mut() {
          runner
            .statement(&meta, Event::Truncate, Timing::Before)
            .await
            .map_err(ReplError::Hook)?;
        }
        let parent_table_id = meta.table_id.get();
        let target_li = if self
          .tier2
          .is_partitioned(self.org_id, self.db_id, meta.table_id)
        {
          self.leaf_table_li(meta.table_id)?
        } else {
          vec![(meta.clone(), store)]
        };
        let txn_rc = self.ensure_txn_rc().await?;
        let empty = RowImage::new(Vec::new());
        for (_, tstore) in target_li {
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
                event: DmlEvent::Delete,
                handle,
                old_handle: None,
                img: &empty,
                col_pos_li: &[],
                owner: self.hnsw_owner(),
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
