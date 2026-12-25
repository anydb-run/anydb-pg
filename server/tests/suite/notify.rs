//! `NOTIFY` transaction overlay, durable log, GC and tagged wire values.

use std::{collections::BTreeMap, error::Error as StdError, ops::Bound};

use anydb_base::{DatabaseId, OrgId};
use anydb_pg_server::{
  Error,
  notify::{
    KvPair, NOTIFY_CHANNEL_MAX, NOTIFY_PAYLOAD_MAX, Notification, NotifyBuffer, NotifyLogStore,
    NotifyLogWrite, NotifySender, commit_buffer, decode_notification_tag,
    encode_notification_tagged, gc_before_bucket, gc_expired_page, notify_log_key,
    notify_scan_bound, parse_notify_log_key,
  },
};
use hio::MockRuntime;

const ORG: OrgId = OrgId(1);
const DB: DatabaseId = DatabaseId(2);

/// TSO value of one physical millisecond count.
fn tso(physical_ms: u64) -> u64 {
  physical_ms << 18
}

/// Sender identity stamped into one durable notification.
const fn sender(pid: u32) -> NotifySender {
  NotifySender {
    node_id: 7,
    core_id: 3,
    pid,
  }
}

/// Ordered in-memory durable notification log used by these tests.
#[derive(Default)]
struct MemLog {
  map: BTreeMap<Vec<u8>, Vec<u8>>,
  page_cap: Option<usize>,
}

impl MemLog {
  fn new() -> Self {
    Self::default()
  }

  fn with_page_cap(mut self, page_cap: usize) -> Self {
    self.page_cap = Some(page_cap);
    self
  }

  fn len(&self) -> usize {
    self.map.len()
  }

  fn is_empty(&self) -> bool {
    self.map.is_empty()
  }
}

impl NotifyLogWrite for MemLog {
  fn put(&mut self, key: &[u8], value: &[u8]) -> anydb_pg_server::Result<()> {
    self.map.insert(key.to_vec(), value.to_vec());
    Ok(())
  }
}

impl NotifyLogStore for MemLog {
  async fn scan(
    &mut self,
    begin: &[u8],
    end: &[u8],
    limit: u32,
  ) -> anydb_pg_server::Result<Vec<KvPair>> {
    if !end.is_empty() && begin >= end {
      return Ok(Vec::new());
    }
    let take = limit as usize;
    let take = self.page_cap.map_or(take, |cap| take.min(cap));
    let row_li = if end.is_empty() {
      self
        .map
        .range::<[u8], _>((Bound::Included(begin), Bound::Unbounded))
        .take(take)
    } else {
      self
        .map
        .range::<[u8], _>((Bound::Included(begin), Bound::Excluded(end)))
        .take(take)
    };
    Ok(
      row_li
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect(),
    )
  }

  async fn delete(&mut self, key: &[u8]) -> anydb_pg_server::Result<()> {
    self.map.remove(key);
    Ok(())
  }
}

#[test]
fn buffer_dedups_and_enforces_limits() {
  let mut buffer = NotifyBuffer::new();
  assert!(buffer.notify("chan", "payload").expect("stage"));
  assert!(!buffer.notify("chan", "payload").expect("dedup"));
  assert!(buffer.notify("chan", "other").expect("stage"));
  assert_eq!(buffer.pending_cnt(), 2);

  let max = "x".repeat(NOTIFY_PAYLOAD_MAX);
  assert!(buffer.notify("chan", &max).expect("max payload fits"));
  assert_eq!(buffer.pending_cnt(), 3);
  let over = "x".repeat(NOTIFY_PAYLOAD_MAX + 1);
  assert!(matches!(
    buffer.notify("chan", &over),
    Err(Error::PayloadTooLong { .. })
  ));

  let long_channel = "c".repeat(NOTIFY_CHANNEL_MAX + 1);
  assert!(matches!(
    buffer.notify(&long_channel, "p"),
    Err(Error::InvalidChannel { .. })
  ));
  assert!(matches!(
    buffer.notify("", "p"),
    Err(Error::InvalidChannel { .. })
  ));
  assert!(matches!(
    buffer.notify("chan", "a\0b"),
    Err(Error::EmbeddedNul { .. })
  ));

  let committed = buffer.commit();
  assert_eq!(committed.len(), 3);
  assert!(buffer.is_empty());
}

#[test]
fn savepoint_rollback_and_release_retag_entries() {
  let mut buffer = NotifyBuffer::new();
  buffer.notify("chan", "outer").expect("outer");
  buffer.savepoint("sp").expect("savepoint");
  buffer.notify("chan", "inner").expect("inner");
  assert_eq!(buffer.rollback_to_savepoint("sp").expect("rollback"), 1);
  let committed = buffer.commit();
  assert_eq!(committed.len(), 1);
  assert_eq!(committed[0].payload(), "outer");

  let mut buffer = NotifyBuffer::new();
  buffer.notify("chan", "a").expect("a");
  buffer.savepoint("sp").expect("savepoint");
  buffer.notify("chan", "b").expect("b");
  buffer.release_savepoint("sp").expect("release");
  assert_eq!(buffer.commit().len(), 2);

  let mut buffer = NotifyBuffer::new();
  buffer.notify("chan", "a").expect("a");
  buffer.savepoint("s1").expect("s1");
  buffer.notify("chan", "b").expect("b");
  buffer.savepoint("s2").expect("s2");
  buffer.notify("chan", "c").expect("c");
  assert_eq!(buffer.rollback_to_savepoint("s1").expect("rollback"), 2);
  // The deduplication set follows the discarded entries, so the same payload
  // can be staged again after the rollback.
  assert!(buffer.notify("chan", "b").expect("restage"));
  let committed = buffer.commit();
  assert_eq!(committed.len(), 2);
  assert_eq!(committed[0].payload(), "a");
  assert_eq!(committed[1].payload(), "b");
}

#[test]
fn rollback_writes_nothing_and_commit_writes_atomically() {
  let mut log = MemLog::new();
  let start_ts = tso(1_000);
  let mut buffer = NotifyBuffer::new();
  buffer.notify("chan", "lost").expect("stage");
  buffer.savepoint("sp").expect("savepoint");
  buffer.notify("chan", "also lost").expect("stage");
  assert_eq!(buffer.rollback_to_savepoint("sp").expect("rollback"), 1);
  buffer.rollback();
  let committed =
    commit_buffer(&mut buffer, &mut log, ORG, DB, start_ts, sender(42)).expect("commit");
  assert_eq!(committed.cnt, 0);
  assert!(log.is_empty());

  buffer.notify("chan", "kept").expect("stage");
  let committed =
    commit_buffer(&mut buffer, &mut log, ORG, DB, start_ts, sender(42)).expect("commit");
  assert_eq!(committed.cnt, 1);
  assert_eq!(log.len(), 1);

  let key = &committed.key_li[0];
  let parsed = parse_notify_log_key(key).expect("parse key");
  assert_eq!(
    (
      parsed.org,
      parsed.db,
      parsed.bucket,
      parsed.start_ts,
      parsed.seq
    ),
    (ORG, DB, 0, start_ts, 0)
  );
  assert_eq!(key, &notify_log_key(ORG, DB, start_ts, 0));
  let (sender_pid, decoded_sender, notification) =
    decode_notification_tag(&log.map[key]).expect("decode");
  assert_eq!(
    sender_pid, 42,
    "the sender's PID is persisted, not the listener's"
  );
  assert_eq!(decoded_sender, sender(42));
  assert_eq!(notification.payload(), "kept");
}

#[test]
fn commit_buffer_keeps_notifications_when_the_writer_fails() {
  struct FailingLog;
  impl NotifyLogWrite for FailingLog {
    fn put(&mut self, _key: &[u8], _value: &[u8]) -> anydb_pg_server::Result<()> {
      Err(Error::Wake)
    }
  }
  let mut buffer = NotifyBuffer::new();
  buffer.notify("chan", "must survive").expect("stage");
  let mut log = FailingLog;
  assert!(matches!(
    commit_buffer(&mut buffer, &mut log, ORG, DB, tso(1_000), sender(1)),
    Err(Error::Wake)
  ));
  assert_eq!(
    buffer.pending_cnt(),
    1,
    "a failed write must not drop staged notifications"
  );
}

#[test]
fn durable_log_is_isolated_by_org_and_database() -> Result<(), Box<dyn StdError>> {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut log = MemLog::new();
    let other_db = DatabaseId(3);
    let start_ts = tso(4_000);
    let mut buffer = NotifyBuffer::new();
    buffer.notify("chan", "db2").expect("db2");
    commit_buffer(&mut buffer, &mut log, ORG, DB, start_ts, sender(1)).expect("commit db2");
    buffer.notify("chan", "db3").expect("db3");
    commit_buffer(&mut buffer, &mut log, ORG, other_db, start_ts, sender(2)).expect("commit db3");

    let (begin, end) = notify_scan_bound(ORG, DB, 0)?;
    let row_li = log.scan(&begin, &end, 32).await.expect("scan");
    assert_eq!(row_li.len(), 1);
    let parsed = parse_notify_log_key(&row_li[0].0).expect("parse");
    assert_eq!((parsed.org, parsed.db), (ORG, DB));
    let (_, _, notification) = decode_notification_tag(&row_li[0].1).expect("decode");
    assert_eq!(notification.payload(), "db2");

    let first_bucket = tso(60_000);
    let second_bucket = tso(120_000);
    buffer.notify("chan", "old").expect("old");
    commit_buffer(&mut buffer, &mut log, ORG, DB, first_bucket, sender(1)).expect("old");
    buffer.notify("chan", "new").expect("new");
    commit_buffer(&mut buffer, &mut log, ORG, DB, second_bucket, sender(1)).expect("new");
    assert_eq!(gc_before_bucket(&mut log, ORG, DB, 2).await.expect("gc"), 2);

    let row_li = log.scan(&begin, &end, 32).await.expect("scan after gc");
    assert_eq!(row_li.len(), 1);
    let parsed = parse_notify_log_key(&row_li[0].0).expect("parse");
    assert_eq!(parsed.bucket, 2);
    Ok::<(), Box<dyn StdError>>(())
  })
}

#[test]
fn gc_short_pages_do_not_truncate_notify_log() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let mut buffer = NotifyBuffer::new();
    let mut log = MemLog::new().with_page_cap(1);
    for bucket in 1..=3_u64 {
      buffer.notify("chan", "old").expect("old");
      commit_buffer(
        &mut buffer,
        &mut log,
        ORG,
        DB,
        tso(bucket * 60_000),
        sender(1),
      )
      .expect("commit");
    }
    assert_eq!(gc_before_bucket(&mut log, ORG, DB, 4).await.expect("gc"), 3);
    assert!(log.is_empty());

    let mut log = MemLog::new().with_page_cap(1);
    for bucket in 1..=3_u64 {
      buffer.notify("chan", "old").expect("old");
      commit_buffer(
        &mut buffer,
        &mut log,
        ORG,
        DB,
        tso(bucket * 60_000),
        sender(1),
      )
      .expect("commit");
    }
    let mut cursor = None;
    let mut deleted = 0_usize;
    loop {
      let (page_deleted, next) = gc_expired_page(&mut log, 4, cursor.as_deref(), 4)
        .await
        .expect("expired page");
      deleted += page_deleted;
      if next.is_none() {
        break;
      }
      cursor = next;
    }
    assert_eq!(deleted, 3);
    assert!(log.is_empty());
  });
}

#[test]
fn tagged_value_round_trips_the_sender_identity() {
  let notification = Notification::new("chan", "payload").expect("notification");
  let raw = encode_notification_tagged(sender(77), &notification);
  let (sender_pid, decoded_sender, decoded) = decode_notification_tag(&raw).expect("decode");
  assert_eq!(sender_pid, 77);
  assert_eq!(decoded_sender, sender(77));
  assert_eq!(decoded, notification);
}

#[test]
fn untagged_legacy_value_is_rejected() {
  let raw = [0_u8, 0, 0, 42];
  assert!(matches!(
    decode_notification_tag(&raw),
    Err(Error::CorruptRow(_))
  ));
}
