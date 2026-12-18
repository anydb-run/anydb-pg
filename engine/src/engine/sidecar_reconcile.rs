//! Incremental sidecar reconcile over the keys changed by one flush.

use std::time::Instant;

use anydb_base::{DatabaseId, OrgId, TimeoutBudget};
use anydb_catalog::IndexKind;
use anydb_index::index_prefix;
use anydb_kv::{GetReq, KvClient, ReadMode};
use anydb_store::{
  USAGE_SIDECAR_MARKER_VALUE, UsageDelta, UsageHolder, UsageObject, decode_usage_owner,
  encode_usage_owner, sidecar_object_byte, usage_owner_key, usage_sidecar_marker_key,
};
use hipstr::LocalHipStr;

use super::{EngineCtx, Error, Result, SidecarKind, storage_usage::is_sidecar_key};

/// Inputs of one incremental reconcile over the keys changed by a flush.
pub(crate) struct SidecarKeyReconcileReq<'a> {
  /// Sidecar family encoded under `prefix`.
  pub kind: SidecarKind,
  /// Physical index prefix owning the sidecar rows.
  pub prefix: &'a [u8],
  /// Physical sidecar keys written or removed by one flush.
  pub key_li: &'a [Vec<u8>],
  /// Holder charged for newly created sidecar keys.
  pub owner: Option<u64>,
  /// Organization scope of the index.
  pub org_id: OrgId,
  /// Database scope of the index.
  pub db_id: DatabaseId,
  /// Transaction timestamp attributed to emitted transitions.
  pub commit_ts: u64,
  /// Statement deadline inherited by the auxiliary transaction.
  pub budget: TimeoutBudget,
}

/// Inputs of one bounded background calibration pass over a sidecar prefix.
pub(crate) struct SidecarCalibrateReq<'a> {
  /// Sidecar family encoded under `prefix`.
  pub kind: SidecarKind,
  /// Physical index prefix owning the sidecar rows.
  pub prefix: &'a [u8],
  /// Holder charged for newly calibrated keys.
  pub owner: Option<u64>,
  /// Organization scope of the index.
  pub org_id: OrgId,
  /// Database scope of the index.
  pub db_id: DatabaseId,
  /// Deadline of the shard transactions.
  pub budget: TimeoutBudget,
}

impl<B: KvClient> EngineCtx<B> {
  /// Reconciles only the sidecar keys changed by one flush.
  ///
  /// The changed physical keys are read together with their owner records at
  /// one snapshot, so first-creator ownership, update merges, deletes and the
  /// crash-replayed transitions match a full-prefix reconcile without scanning
  /// the whole index prefix.
  pub(crate) async fn reconcile_sidecar_key_li(
    &self,
    req: SidecarKeyReconcileReq<'_>,
  ) -> Result<()> {
    let SidecarKeyReconcileReq {
      kind,
      prefix,
      key_li,
      owner,
      org_id,
      db_id,
      commit_ts,
      budget,
    } = req;
    if prefix.is_empty() || key_li.is_empty() {
      return Ok(());
    }
    let mut key_li: Vec<Vec<u8>> = key_li
      .iter()
      .filter(|key| is_sidecar_key(kind, prefix, key))
      .cloned()
      .collect();
    key_li.sort();
    key_li.dedup();
    if key_li.is_empty() {
      return Ok(());
    }
    let _guard = self.runtime.sidecar_lock.lock().await;
    let mut txn = self.begin_aux_txn_with_owner(budget, owner).await?;
    let ts = txn.start_ts();
    let mut probe_li = Vec::with_capacity(key_li.len().saturating_mul(2));
    for key in &key_li {
      probe_li.push(key.clone());
      probe_li.push(usage_owner_key(key));
    }
    let raw_li = self
      .kv_backend()
      .get(GetReq {
        key_li: probe_li,
        ts,
        mode: ReadMode::Leader,
        budget,
        now: Instant::now(),
        request_source: Some(LocalHipStr::from("internal_usage")),
      })
      .await?;
    let mut object_li = Vec::new();
    for (position, key) in key_li.iter().enumerate() {
      let actual_raw = raw_li
        .get(position.saturating_mul(2))
        .and_then(Option::as_deref);
      let owner_raw = raw_li
        .get(position.saturating_mul(2).saturating_add(1))
        .and_then(Option::as_deref);
      let before = match owner_raw {
        Some(raw) => Some(decode_usage_owner(raw).ok_or_else(|| {
          Error::Config(Box::new(String::from("malformed storage owner record")))
        })?),
        None => None,
      };
      let after = actual_raw.map(|value| UsageHolder {
        owner: before.map_or(owner, |holder| holder.owner),
        byte: sidecar_object_byte(key, value),
      });
      if before == after {
        continue;
      }
      let owner_key = usage_owner_key(key);
      if let Some(holder) = after {
        txn.put(&owner_key, &encode_usage_owner(holder.owner, holder.byte))?;
      } else {
        txn.delete(&owner_key)?;
      }
      object_li.push(UsageObject {
        key: key.clone(),
        before,
        after,
      });
    }
    txn.commit().await?;
    if !object_li.is_empty() {
      self.record_sidecar_usage(org_id, db_id, &UsageDelta { object_li }, commit_ts);
    }
    Ok(())
  }

  /// Whether one sidecar prefix already carries a calibration marker.
  pub(crate) async fn sidecar_marker_present(
    &self,
    prefix: &[u8],
    budget: TimeoutBudget,
  ) -> Result<bool> {
    let ts = self.kv_backend().tso().await?;
    let raw_li = self
      .kv_backend()
      .get(GetReq {
        key_li: vec![usage_sidecar_marker_key(prefix)],
        ts,
        mode: ReadMode::Leader,
        budget,
        now: Instant::now(),
        request_source: Some(LocalHipStr::from("internal_usage")),
      })
      .await?;
    Ok(
      raw_li
        .first()
        .and_then(Option::as_deref)
        .is_some_and(|raw| raw == USAGE_SIDECAR_MARKER_VALUE),
    )
  }

  /// Calibrates one legacy sidecar prefix with bounded background shards.
  ///
  /// Every shard transaction binds its prefix scan, owner-record read and
  /// owner-record write to that transaction's `start_ts`. A prefix that
  /// already carries the calibration marker is skipped, so repeating the call
  /// is a no-op.
  pub(crate) async fn calibrate_sidecar_prefix(
    &self,
    req: SidecarCalibrateReq<'_>,
  ) -> Result<usize> {
    let SidecarCalibrateReq {
      kind,
      prefix,
      owner,
      org_id,
      db_id,
      budget,
    } = req;
    if prefix.is_empty() || self.sidecar_marker_present(prefix, budget).await? {
      return Ok(0);
    }
    let mut cursor: Option<Vec<u8>> = None;
    let mut shard_n = 0_usize;
    loop {
      let mut txn = self.begin_aux_txn_with_owner(budget, owner).await?;
      let next = match kind {
        SidecarKind::Gin => {
          txn
            .calibrate_gin_sidecar_prefix_shard(prefix, cursor.as_deref())
            .await?
        }
        SidecarKind::Hnsw => {
          txn
            .calibrate_hnsw_sidecar_prefix_shard(prefix, cursor.as_deref())
            .await?
        }
      };
      let outcome = txn.commit().await?;
      shard_n += 1;
      if !outcome.usage.object_li.is_empty() {
        self.record_sidecar_usage(org_id, db_id, &outcome.usage, outcome.commit_ts);
      }
      match next {
        Some(next) => cursor = Some(next),
        None => break,
      }
    }
    Ok(shard_n)
  }

  /// Calibrates every resident legacy sidecar prefix of one database.
  ///
  /// Prefixes that already carry a calibration marker are skipped; each
  /// missing prefix is driven through bounded shards. Returns the number of
  /// legacy prefixes that ran at least one shard.
  pub async fn calibrate_legacy_sidecar_li(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    budget: TimeoutBudget,
  ) -> Result<usize> {
    let target_li: Vec<(SidecarKind, Vec<u8>)> = {
      let dir = self.catalog.dir.borrow();
      dir
        .table_li(org_id, db_id)
        .flat_map(|(_, embed)| {
          let meta = &embed.meta;
          meta.index_li.iter().filter_map(|index| {
            let kind = match &index.kind {
              IndexKind::Gin { .. } => SidecarKind::Gin,
              IndexKind::Hnsw { .. } => SidecarKind::Hnsw,
              IndexKind::BTree => return None,
            };
            let prefix = index_prefix(meta.phys_table_id, index.index_id, meta.scope_id).ok()?;
            Some((kind, prefix))
          })
        })
        .collect()
    };
    let mut calibrated_n = 0_usize;
    for (kind, prefix) in target_li {
      if self
        .calibrate_sidecar_prefix(SidecarCalibrateReq {
          kind,
          prefix: &prefix,
          owner: None,
          org_id,
          db_id,
          budget,
        })
        .await?
        > 0
      {
        calibrated_n += 1;
      }
    }
    Ok(calibrated_n)
  }

  /// Calibrates every resident legacy sidecar prefix across all loaded
  /// databases of this core.
  ///
  /// Each pass only touches prefixes missing their calibration marker, so a
  /// periodic caller becomes cheap once legacy prefixes are calibrated.
  pub(crate) async fn calibrate_resident_legacy_sidecar_li(
    &self,
    budget: TimeoutBudget,
  ) -> Result<usize> {
    let scope_li: Vec<(OrgId, DatabaseId)> = {
      let dir = self.catalog.dir.borrow();
      dir.db_map.keys().copied().collect()
    };
    let mut calibrated_n = 0_usize;
    for (org_id, db_id) in scope_li {
      if budget.expired_kind(Instant::now()).is_some() {
        break;
      }
      calibrated_n = calibrated_n.saturating_add(
        self
          .calibrate_legacy_sidecar_li(org_id, db_id, budget)
          .await?,
      );
    }
    Ok(calibrated_n)
  }
}
