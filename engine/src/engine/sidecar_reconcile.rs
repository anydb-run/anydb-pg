//! Incremental sidecar byte reconciliation over keys changed by one flush.

use std::time::Instant;

use anydb_base::{DatabaseId, OrgId, TimeoutBudget};
use anydb_kv::{GetReq, KvClient, ReadMode};
use anydb_store::{UsageDelta, UsageHolder, UsageObject, sidecar_object_byte};
use hipstr::LocalHipStr;

use super::{EngineCtx, Result, SidecarKind, storage_usage::is_sidecar_key};

/// Inputs of one incremental reconcile over the keys changed by a flush.
pub(crate) struct SidecarKeyReconcileReq<'a> {
  /// Sidecar family encoded under `prefix`.
  pub kind: SidecarKind,
  /// Physical index prefix owning the sidecar rows.
  pub prefix: &'a [u8],
  /// Physical sidecar keys written or removed by one flush.
  pub key_li: &'a [Vec<u8>],
  /// Organization scope of the index.
  pub org_id: OrgId,
  /// Database scope of the index.
  pub db_id: DatabaseId,
  /// Snapshot timestamp captured before the flush mutations committed.
  pub before_ts: u64,
  /// Transaction timestamp attributed to emitted transitions.
  pub commit_ts: u64,
  /// Statement deadline inherited by the snapshot reads.
  pub budget: TimeoutBudget,
}

impl<B: KvClient> EngineCtx<B> {
  /// Diffs only the sidecar keys changed by one flush between `before_ts` and
  /// the current snapshot, emitting database-level in-memory deltas with zero
  /// `b'u'` owner reads or writes.
  pub(crate) async fn reconcile_sidecar_key_li(
    &self,
    req: SidecarKeyReconcileReq<'_>,
  ) -> Result<()> {
    let SidecarKeyReconcileReq {
      kind,
      prefix,
      key_li,
      org_id,
      db_id,
      before_ts,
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
    let after_ts = self.kv_backend().tso().await?;
    let before_raw_li = self
      .kv_backend()
      .get(GetReq {
        key_li: key_li.clone(),
        ts: before_ts,
        mode: ReadMode::Leader,
        budget,
        now: Instant::now(),
        request_source: Some(LocalHipStr::from("internal_usage")),
      })
      .await?;
    let after_raw_li = self
      .kv_backend()
      .get(GetReq {
        key_li: key_li.clone(),
        ts: after_ts,
        mode: ReadMode::Leader,
        budget,
        now: Instant::now(),
        request_source: Some(LocalHipStr::from("internal_usage")),
      })
      .await?;
    let mut object_li = Vec::new();
    for (position, key) in key_li.iter().enumerate() {
      let before = before_raw_li
        .get(position)
        .and_then(Option::as_deref)
        .map(|value| UsageHolder {
          owner: None,
          byte: sidecar_object_byte(key, value),
        });
      let after = after_raw_li
        .get(position)
        .and_then(Option::as_deref)
        .map(|value| UsageHolder {
          owner: None,
          byte: sidecar_object_byte(key, value),
        });
      if before == after {
        continue;
      }
      object_li.push(UsageObject {
        key: key.clone(),
        before,
        after,
      });
    }
    if !object_li.is_empty() {
      self.record_sidecar_usage(org_id, db_id, &UsageDelta { object_li }, commit_ts);
    }
    Ok(())
  }

  /// No-op compatibility stub after eliminating persistent `b'u'` calibration
  /// markers and owner records.
  pub async fn calibrate_legacy_sidecar_li(
    &self,
    _org_id: OrgId,
    _db_id: DatabaseId,
    _budget: TimeoutBudget,
  ) -> Result<usize> {
    Ok(0)
  }

  /// No-op compatibility stub after eliminating persistent `b'u'` calibration
  /// markers and owner records.
  pub(crate) async fn calibrate_resident_legacy_sidecar_li(
    &self,
    _budget: TimeoutBudget,
  ) -> Result<usize> {
    Ok(0)
  }
}
