//! Replica-identity row scan and pessimistic lock helpers for inbound apply.

use anydb_base::{LockStrength, LockWait};
use anydb_tuple::RowKeyAad;

use super::{row::IdentityProof, *};
use crate::sql::dml_host::scan::TablePageCursor;

/// Location of one locked inbound update or delete target.
pub(super) enum OldRowLoc {
  /// Row in the non-partitioned parent table.
  Parent(Handle),
  /// Row in one partitioned leaf; index refers to the leaf table list.
  Leaf {
    idx: usize,
    table_id: u64,
    handle: Handle,
  },
}

/// Old target row fetched under a pessimistic row lock.
pub(super) struct LockedOldRow {
  pub(super) loc: OldRowLoc,
  pub(super) meta: TableMeta,
  pub(super) parent_handle: Handle,
  pub(super) raw: Vec<u8>,
  pub(super) pair_li: Vec<(ColId, OwnedDatum)>,
}

/// Inputs of one locked old-row lookup under an established identity proof.
struct TargetLookup<'a> {
  relation: &'a InboundRelation,
  parent: &'a TableMeta,
  parent_proof: &'a IdentityProof,
  store: &'a TableStore,
  probe_row: &'a InboundRow,
  leaf_li: Option<&'a [(TableMeta, TableStore)]>,
}

impl<B: KvStore + Clone + 'static> EmbedInboundSink<B> {
  /// Scans one store for the row whose replica-identity columns match `row`.
  pub(super) async fn find_identity_row(
    &mut self,
    relation: &InboundRelation,
    row: &InboundRow,
    meta: &TableMeta,
    store: &TableStore,
    txn: &mut SqlTxn<B>,
  ) -> ReplResult<Option<(Handle, Vec<(ColId, OwnedDatum)>)>> {
    let identity = self.identity_pair_li(relation, row, meta)?;
    let projection = store.full_projection();
    let mut cursor = TablePageCursor::new();
    while let Some(page) = cursor
      .next_page(txn, store, &projection)
      .await
      .map_err(|err| ReplError::Hook(err.message.to_string()))?
    {
      for (handle, value_li) in page {
        let pair_li: Vec<(ColId, OwnedDatum)> = projection.iter().copied().zip(value_li).collect();
        if identity.iter().all(|(cid, expected)| {
          pair_li
            .iter()
            .find(|(id, _)| id == cid)
            .map_or(&OwnedDatum::Null, |(_, value)| value)
            == expected
        }) {
          return Ok(Some((handle, pair_li)));
        }
      }
    }
    Ok(None)
  }

  /// Locks and decodes one row handle if it currently exists in `store`.
  async fn lock_one_row(
    txn: &mut SqlTxn<B>,
    store: &TableStore,
    meta: &TableMeta,
    handle: Handle,
    loc: OldRowLoc,
    parent_handle: Handle,
  ) -> ReplResult<Option<LockedOldRow>> {
    let key = store.row_key(&handle);
    let keyspace_id = txn.keyspace_id();
    let Some(raw) = txn
      .get_for_update_row(&key, LockStrength::Update, LockWait::Block)
      .await
      .map_err(|err| ReplError::Hook(err.to_string()))?
    else {
      return Ok(None);
    };
    let pair_li = store
      .decode(
        &raw,
        &store.full_projection(),
        RowKeyAad::new(keyspace_id, &key),
      )
      .map_err(|err| ReplError::Hook(err.to_string()))?;
    Ok(Some(LockedOldRow {
      loc,
      meta: meta.clone(),
      parent_handle,
      raw,
      pair_li,
    }))
  }

  /// Locates and locks the target row of one replicated update or delete by
  /// its replica identity before any trigger or index work runs.
  async fn lock_target_row(
    &mut self,
    lookup: TargetLookup<'_>,
  ) -> ReplResult<Option<LockedOldRow>> {
    let TargetLookup {
      relation,
      parent,
      parent_proof,
      store,
      probe_row,
      leaf_li,
    } = lookup;
    let parent_handle_opt = if parent_proof.has_pk() {
      Some(self.identity_handle(relation, probe_row, parent, parent_proof)?)
    } else {
      None
    };
    let txn_rc = self.ensure_txn_rc().await?;
    let mut txn = txn_rc.lock().await;
    if let Some(leaf_li) = leaf_li {
      for (idx, (leaf_meta, leaf_store)) in leaf_li.iter().enumerate() {
        let leaf_proof = self.identity_proof(relation, leaf_meta)?;
        let handle = if leaf_proof.has_pk() {
          self.identity_handle(relation, probe_row, leaf_meta, &leaf_proof)?
        } else if let Some((h, _)) = self
          .find_identity_row(relation, probe_row, leaf_meta, leaf_store, &mut txn)
          .await?
        {
          h
        } else {
          continue;
        };
        let parent_handle = parent_handle_opt.clone().unwrap_or_else(|| handle.clone());
        let loc = OldRowLoc::Leaf {
          idx,
          table_id: leaf_meta.table_id.get(),
          handle: handle.clone(),
        };
        if let Some(locked) =
          Self::lock_one_row(&mut txn, leaf_store, leaf_meta, handle, loc, parent_handle).await?
        {
          return Ok(Some(locked));
        }
      }
      return Ok(None);
    }
    let handle = if let Some(handle) = parent_handle_opt {
      handle
    } else if let Some((h, _)) = self
      .find_identity_row(relation, probe_row, parent, store, &mut txn)
      .await?
    {
      h
    } else {
      return Ok(None);
    };
    let loc = OldRowLoc::Parent(handle.clone());
    Self::lock_one_row(&mut txn, store, parent, handle.clone(), loc, handle).await
  }

  /// Resolves partition leaves and locks the target row for UPDATE or DELETE.
  pub(super) async fn lock_target_for_change(
    &mut self,
    relation: &InboundRelation,
    meta: &TableMeta,
    store: &TableStore,
    probe_row: &InboundRow,
    op_name: &str,
  ) -> ReplResult<Option<(Vec<(TableMeta, TableStore)>, LockedOldRow)>> {
    let proof = self.identity_proof(relation, meta)?;
    let partitioned = self
      .tier2
      .is_partitioned(self.org_id, self.db_id, meta.table_id);
    let leaf_li = if partitioned {
      self.leaf_table_li(meta.table_id)?
    } else {
      Vec::new()
    };
    let Some(locked) = self
      .lock_target_row(TargetLookup {
        relation,
        parent: meta,
        parent_proof: &proof,
        store,
        probe_row,
        leaf_li: partitioned.then_some(leaf_li.as_slice()),
      })
      .await?
    else {
      warn!(
        "skipped replication {op_name} on \"{}.{}\": target row not found",
        relation.nspname, relation.relname
      );
      return Ok(None);
    };
    Ok(Some((leaf_li, locked)))
  }

  /// Deletes a previously locked row and returns its deleted handle.
  pub(super) async fn delete_locked_row(
    txn: &mut SqlTxn<B>,
    locked: &LockedOldRow,
    store: &TableStore,
    leaf_li: &[(TableMeta, TableStore)],
    meta_name: &str,
    op_name: &str,
  ) -> ReplResult<Handle> {
    let deleted = match &locked.loc {
      OldRowLoc::Parent(handle) => store
        .delete_with_old(txn, handle, Some(&locked.raw))
        .await
        .map_err(|err| ReplError::Hook(err.to_string()))?,
      OldRowLoc::Leaf { idx, handle, .. } => leaf_li[*idx]
        .1
        .delete_with_old(txn, handle, Some(&locked.raw))
        .await
        .map_err(|err| ReplError::Hook(err.to_string()))?,
    };
    if !deleted {
      return Err(ReplError::Hook(format!(
        "replication {op_name} target row of \"{meta_name}\" vanished after locking"
      )));
    }
    Ok(match &locked.loc {
      OldRowLoc::Parent(handle) | OldRowLoc::Leaf { handle, .. } => handle.clone(),
    })
  }
}
