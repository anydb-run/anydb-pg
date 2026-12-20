//! Paginated cross-database expired bucket cleanup tests for `SYS_NOTIFY_LOG`
//! (r18c4).

use std::collections::BTreeMap;

use anydb_base::{DatabaseId, OrgId, TSO_LOGICAL_BIT};
use anydb_pg_server::{
  Result,
  notify::{
    KvPair, NOTIFY_BUCKET_MS, Notification, NotifyLogStore, NotifySender,
    encode_notification_tagged, gc_expired_page, notify_bucket, notify_log_key,
  },
};
use hio::MockRuntime;

struct MemLog {
  row_map: BTreeMap<Vec<u8>, Vec<u8>>,
  scan_cnt: usize,
  delete_cnt: usize,
}

impl MemLog {
  fn new() -> Self {
    Self {
      row_map: BTreeMap::new(),
      scan_cnt: 0,
      delete_cnt: 0,
    }
  }

  fn insert_at(&mut self, org: u64, db: u64, bucket_idx: u64, seq: u64) -> Vec<u8> {
    let start_ts = (bucket_idx * NOTIFY_BUCKET_MS) << TSO_LOGICAL_BIT;
    let key = notify_log_key(OrgId::new(org), DatabaseId::new(db), start_ts, seq);
    let note = Notification::new("ch", "payload").expect("valid notification");
    let sender = NotifySender {
      node_id: 1,
      core_id: 0,
      pid: 7,
    };
    let val = encode_notification_tagged(sender, &note);
    self.row_map.insert(key.clone(), val);
    key
  }
}

impl NotifyLogStore for MemLog {
  async fn scan(&mut self, begin: &[u8], end: &[u8], limit: u32) -> Result<Vec<KvPair>> {
    self.scan_cnt = self.scan_cnt.saturating_add(1);
    let mut out_li = Vec::new();
    for (k, v) in &self.row_map {
      if k.as_slice() < begin {
        continue;
      }
      if !end.is_empty() && k.as_slice() >= end {
        break;
      }
      out_li.push((k.clone(), v.clone()));
      if out_li.len() >= limit as usize {
        break;
      }
    }
    Ok(out_li)
  }

  async fn delete(&mut self, key: &[u8]) -> Result<()> {
    self.delete_cnt = self.delete_cnt.saturating_add(1);
    self.row_map.remove(key);
    Ok(())
  }
}

#[test]
fn gc_expired_page_sweeps_multiple_dbs_and_skips_live_buckets() -> Result<()> {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let mut log = MemLog::new();
    // db (1, 1): 2 expired rows (bucket 1, 2) + 4 live rows (bucket 10..13)
    log.insert_at(1, 1, 1, 0);
    log.insert_at(1, 1, 2, 0);
    let live_db1 = log.insert_at(1, 1, 10, 0);
    log.insert_at(1, 1, 11, 0);
    log.insert_at(1, 1, 12, 0);
    log.insert_at(1, 1, 13, 0);
    // db (1, 2): 3 expired rows (bucket 3, 4, 5) + 1 live row (bucket 12)
    log.insert_at(1, 2, 3, 0);
    log.insert_at(1, 2, 4, 0);
    log.insert_at(1, 2, 5, 0);
    let live_db2 = log.insert_at(1, 2, 12, 0);

    let cutoff_ts = (10 * NOTIFY_BUCKET_MS) << TSO_LOGICAL_BIT;
    let cutoff_bucket = notify_bucket(cutoff_ts);

    let mut cursor: Option<Vec<u8>> = None;
    let mut deleted_total = 0_usize;
    let mut page_cnt = 0_usize;
    loop {
      let (deleted, next) = gc_expired_page(&mut log, cutoff_bucket, cursor.as_deref(), 4).await?;
      deleted_total = deleted_total.saturating_add(deleted);
      page_cnt = page_cnt.saturating_add(1);
      cursor = next;
      if cursor.is_none() {
        break;
      }
    }

    assert_eq!(deleted_total, 5);
    assert_eq!(log.row_map.len(), 5);
    assert!(log.row_map.contains_key(&live_db1));
    assert!(log.row_map.contains_key(&live_db2));
    assert!(
      page_cnt <= 3,
      "expected jump past live buckets in db1, got {page_cnt} pages"
    );
    Ok(())
  })
}
