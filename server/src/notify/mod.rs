//! Transactional `NOTIFY`, the durable `SYS_NOTIFY_LOG` and cluster fan-out.
//!
//! A notification waits in [`NotifyBuffer`] until `COMMIT`; savepoints retag
//! or discard entries with the same depth rules the row store uses, and a
//! repeated `(channel, payload)` pair inside one transaction is deduplicated.
//! The commit writer appends every surviving notification to
//! `t{10}_r{org || db || bucket || start_ts || seq}` inside the caller's
//! transaction, so a rollback leaves no row behind.
//!
//! The cluster listener does not poll the log by `start_ts`. It consumes the
//! ordered `engine/cdc` change stream, which releases committed rows in
//! `commit_ts` order with a resolved watermark. A transaction that starts early
//! but commits late is therefore delivered exactly once, and no node rescans
//! the log. Every value carries the full sender identity, so a receiving node
//! suppresses only its own echo.

use core::{future::Future, str::from_utf8};

use anydb_base::{DatabaseId, KeyBound, KeyRange, OrgId, strinc, tso_physical_ms};
use anydb_catalog::SYS_NOTIFY_LOG;
use anydb_store::SqlTxn;
use anydb_tuple::{PREFIX_LEN, SIGN_MARK, TABLE_PREFIX};
use hipstr::LocalHipStr;
use ihash::{HashSet, HashSetExt};

use crate::{Error, Result};

/// One owned key/value pair of a notification-log scan.
pub type KvPair = (Vec<u8>, Vec<u8>);

/// Maximum accepted `NOTIFY` payload length.
pub const NOTIFY_PAYLOAD_MAX: usize = 8_000;
/// Maximum accepted channel-name length (`NAMEDATALEN`).
pub const NOTIFY_CHANNEL_MAX: usize = 63;
/// Physical-millisecond span of one durable notification time bucket.
pub const NOTIFY_BUCKET_MS: u64 = 60_000;
/// Maximum rows fetched by one notification-log scan page.
pub const NOTIFY_SCAN_PAGE: u32 = 512;

/// One channel and payload pair.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Notification {
  /// Channel name.
  channel: LocalHipStr<'static>,
  /// Payload text.
  payload: LocalHipStr<'static>,
}

impl Notification {
  /// Validates and builds one notification.
  ///
  /// # Errors
  ///
  /// Rejects an empty or overlong channel, an overlong payload and embedded
  /// NUL bytes, matching the PostgreSQL wire contract.
  pub fn new(channel: &str, payload: &str) -> Result<Self> {
    Self::validate_channel(channel)?;
    if payload.len() > NOTIFY_PAYLOAD_MAX {
      return Err(Error::PayloadTooLong {
        len: payload.len(),
        max: NOTIFY_PAYLOAD_MAX,
      });
    }
    if payload.contains('\0') {
      return Err(Error::EmbeddedNul { field: "payload" });
    }
    Ok(Self {
      channel: LocalHipStr::from(channel),
      payload: LocalHipStr::from(payload),
    })
  }

  /// Channel name.
  #[inline]
  pub fn channel(&self) -> &str {
    self.channel.as_str()
  }

  /// Payload text.
  #[inline]
  pub fn payload(&self) -> &str {
    self.payload.as_str()
  }

  /// Validates one channel name.
  pub fn validate_channel(channel: &str) -> Result<()> {
    if channel.is_empty() || channel.len() > NOTIFY_CHANNEL_MAX {
      return Err(Error::InvalidChannel {
        name: channel.into(),
      });
    }
    if channel.contains('\0') {
      return Err(Error::EmbeddedNul { field: "channel" });
    }
    Ok(())
  }
}

/// One staged notification tagged with its savepoint depth.
#[derive(Debug, Clone, PartialEq, Eq)]
struct NotifyEntry {
  /// Savepoint depth that produced the notification.
  depth: u16,
  /// Staged notification.
  notification: Notification,
}

/// One named notification savepoint.
#[derive(Debug, Clone, PartialEq, Eq)]
struct NotifySavepoint {
  /// Savepoint name, shadowing older names of the same value.
  name: Box<str>,
  /// Depth opened by the savepoint.
  depth: u16,
}

/// Transaction-local notification overlay.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct NotifyBuffer {
  /// Current savepoint depth.
  depth: u16,
  /// Open savepoints.
  savepoint_li: Vec<NotifySavepoint>,
  /// Staged notifications in issue order.
  entry_li: Vec<NotifyEntry>,
  /// Deduplication set mirroring `entry_li`.
  seen: HashSet<Notification>,
}

impl NotifyBuffer {
  /// Creates an empty buffer at depth zero.
  #[inline]
  pub fn new() -> Self {
    Self {
      depth: 0,
      savepoint_li: Vec::new(),
      entry_li: Vec::new(),
      seen: HashSet::new(),
    }
  }

  /// Current savepoint depth.
  #[inline]
  pub const fn depth(&self) -> u16 {
    self.depth
  }

  /// Number of staged notifications.
  #[inline]
  pub fn pending_cnt(&self) -> usize {
    self.entry_li.len()
  }

  /// Staged notifications in issue order, without consuming them.
  pub fn pending_li(&self) -> impl Iterator<Item = &Notification> {
    self.entry_li.iter().map(|entry| &entry.notification)
  }

  /// Whether no notification is staged.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.entry_li.is_empty()
  }

  /// Stages `NOTIFY channel, payload`.
  ///
  /// Returns `false` when the same `(channel, payload)` pair is already staged
  /// anywhere in the transaction.
  pub fn notify(&mut self, channel: &str, payload: &str) -> Result<bool> {
    self.notify_one(Notification::new(channel, payload)?)
  }

  /// Stages an already validated notification, deduplicating per transaction.
  pub fn notify_one(&mut self, notification: Notification) -> Result<bool> {
    if self.seen.contains(&notification) {
      return Ok(false);
    }
    self.seen.insert(notification.clone());
    self.entry_li.push(NotifyEntry {
      depth: self.depth,
      notification,
    });
    Ok(true)
  }

  /// Opens one savepoint.
  pub fn savepoint(&mut self, name: &str) -> Result<u16> {
    if self.depth == u16::MAX {
      return Err(Error::SavepointDepth);
    }
    self.depth += 1;
    self.savepoint_li.push(NotifySavepoint {
      name: name.into(),
      depth: self.depth,
    });
    Ok(self.depth)
  }

  /// Releases a savepoint, merging its notifications into the parent depth.
  pub fn release_savepoint(&mut self, name: &str) -> Result<u16> {
    let depth = self.find_savepoint(name)?;
    let parent = depth.saturating_sub(1);
    for entry in &mut self.entry_li {
      if entry.depth >= depth {
        entry.depth = parent;
      }
    }
    self.savepoint_li.retain(|item| item.depth < depth);
    self.depth = parent;
    Ok(parent)
  }

  /// Rolls back to a savepoint, discarding notifications staged inside it.
  ///
  /// Returns the number of discarded notifications. The named savepoint stays
  /// open. Only the discarded entries leave the deduplication set, so the cost
  /// is proportional to the rolled-back work.
  pub fn rollback_to_savepoint(&mut self, name: &str) -> Result<usize> {
    let depth = self.find_savepoint(name)?;
    let discarded_from = self
      .entry_li
      .iter()
      .position(|entry| entry.depth >= depth)
      .unwrap_or(self.entry_li.len());
    let discarded_li = self.entry_li.split_off(discarded_from);
    for entry in &discarded_li {
      self.seen.remove(&entry.notification);
    }
    self.savepoint_li.retain(|item| item.depth <= depth);
    self.depth = depth;
    Ok(discarded_li.len())
  }

  /// Discards every staged notification.
  pub fn rollback(&mut self) {
    self.entry_li.clear();
    self.seen.clear();
    self.savepoint_li.clear();
    self.depth = 0;
  }

  /// Drains the committed notification list in issue order.
  pub fn commit(&mut self) -> Vec<Notification> {
    let mut out = Vec::with_capacity(self.entry_li.len());
    out.extend(self.entry_li.drain(..).map(|entry| entry.notification));
    self.seen.clear();
    self.savepoint_li.clear();
    self.depth = 0;
    out
  }

  /// Finds the most recent savepoint of `name`.
  fn find_savepoint(&self, name: &str) -> Result<u16> {
    self
      .savepoint_li
      .iter()
      .rev()
      .find(|item| item.name.as_ref() == name)
      .map(|item| item.depth)
      .ok_or(Error::MissingSavepoint)
  }
}

/// Time bucket owning `tso`.
#[inline]
pub const fn notify_bucket(tso: u64) -> u64 {
  tso_physical_ms(tso) / NOTIFY_BUCKET_MS
}

/// Compile-time `t{10}_r` prefix of the notification log.
const fn notify_code_prefix() -> [u8; PREFIX_LEN] {
  let raw = ((SYS_NOTIFY_LOG as u64) ^ SIGN_MARK).to_be_bytes();
  let mut out = [0_u8; PREFIX_LEN];
  out[0] = TABLE_PREFIX;
  let mut idx = 0;
  while idx < raw.len() {
    out[1 + idx] = raw[idx];
    idx += 1;
  }
  out[1 + raw.len()] = b'_';
  out[2 + raw.len()] = b'r';
  out
}

/// Shared `t{10}_r` prefix of the notification log.
const NOTIFY_CODE_PREFIX: [u8; PREFIX_LEN] = notify_code_prefix();

/// Prefix covering one `(org, database)` notification log.
pub fn notify_db_prefix(org: OrgId, db: DatabaseId) -> Vec<u8> {
  let mut out = Vec::with_capacity(PREFIX_LEN + 16);
  out.extend_from_slice(&NOTIFY_CODE_PREFIX);
  out.extend_from_slice(&org.get().to_be_bytes());
  out.extend_from_slice(&db.get().to_be_bytes());
  out
}

/// Prefix covering one time bucket of one `(org, database)` log.
pub fn notify_bucket_prefix(org: OrgId, db: DatabaseId, bucket: u64) -> Vec<u8> {
  let mut out = Vec::with_capacity(PREFIX_LEN + 24);
  out.extend_from_slice(&NOTIFY_CODE_PREFIX);
  out.extend_from_slice(&org.get().to_be_bytes());
  out.extend_from_slice(&db.get().to_be_bytes());
  out.extend_from_slice(&bucket.to_be_bytes());
  out
}

/// Key of one durable notification.
pub fn notify_log_key(org: OrgId, db: DatabaseId, start_ts: u64, seq: u64) -> Vec<u8> {
  let mut out = notify_bucket_prefix(org, db, notify_bucket(start_ts));
  out.extend_from_slice(&start_ts.to_be_bytes());
  out.extend_from_slice(&seq.to_be_bytes());
  out
}

/// Half-open range covering every time bucket below `bucket`.
pub fn notify_gc_range(org: OrgId, db: DatabaseId, bucket: u64) -> KeyRange {
  let begin = notify_db_prefix(org, db);
  let end = notify_bucket_prefix(org, db, bucket);
  KeyRange::with_bound(KeyBound::Included(begin), KeyBound::Excluded(end))
}

/// Scan bounds for events committed at or after `since_ts`.
pub fn notify_scan_bound(org: OrgId, db: DatabaseId, since_ts: u64) -> (Vec<u8>, Vec<u8>) {
  let mut begin = notify_bucket_prefix(org, db, notify_bucket(since_ts));
  begin.extend_from_slice(&since_ts.to_be_bytes());
  let db_prefix = notify_db_prefix(org, db);
  let end = strinc(&db_prefix).unwrap_or_default();
  (begin, end)
}

/// Parsed fields of one durable notification key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NotifyLogKey {
  /// Org owning the row.
  pub org: OrgId,
  /// Database owning the row.
  pub db: DatabaseId,
  /// Time bucket of the row.
  pub bucket: u64,
  /// Transaction start timestamp.
  pub start_ts: u64,
  /// Per-transaction sequence number.
  pub seq: u64,
}

/// Parses one durable notification key.
pub fn parse_notify_log_key(key: &[u8]) -> Option<NotifyLogKey> {
  let raw = key.strip_prefix(NOTIFY_CODE_PREFIX.as_slice())?;
  if raw.len() != 5 * 8 {
    return None;
  }
  Some(NotifyLogKey {
    org: OrgId::new(read_u64(raw.get(..8)?)?),
    db: DatabaseId::new(read_u64(raw.get(8..16)?)?),
    bucket: read_u64(raw.get(16..24)?)?,
    start_ts: read_u64(raw.get(24..32)?)?,
    seq: read_u64(raw.get(32..40)?)?,
  })
}

/// Full sender identity stamped into a tagged notification value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NotifySender {
  /// Complete 32-bit compute node id, never truncated to the wire-pid bits.
  pub node_id: u32,
  /// Worker core index inside that node.
  pub core_id: u32,
  /// Wire backend pid of the notifying session.
  pub pid: u32,
}

/// Magic prefix marking a value that carries the full sender identity.
const NOTIFY_SENDER_TAG: u32 = u32::MAX;

/// Decoded notification head: sender pid, full sender and body.
type DecodedNotification = (u32, NotifySender, Notification);

/// Encodes one notification value with its full sender identity.
///
/// The full node id and core index survive even when two nodes share the low
/// bits [`anydb_net::PID_NODE_BITS`] of their wire-pid identifiers.
pub fn encode_notification_tagged(sender: NotifySender, notification: &Notification) -> Vec<u8> {
  let channel_len = u32::try_from(notification.channel().len()).unwrap_or(u32::MAX);
  let mut out =
    Vec::with_capacity(20 + notification.channel().len() + notification.payload().len());
  out.extend_from_slice(&NOTIFY_SENDER_TAG.to_be_bytes());
  out.extend_from_slice(&sender.node_id.to_be_bytes());
  out.extend_from_slice(&sender.core_id.to_be_bytes());
  out.extend_from_slice(&sender.pid.to_be_bytes());
  out.extend_from_slice(&channel_len.to_be_bytes());
  out.extend_from_slice(notification.channel().as_bytes());
  out.extend_from_slice(notification.payload().as_bytes());
  out
}

/// Decodes one tagged notification value into its pid, sender and body.
///
/// A value without the sender tag is rejected: nothing writes the legacy
/// untagged layout any more.
pub fn decode_notification_tag(raw: &[u8]) -> Result<DecodedNotification> {
  split_notification(raw)
}

/// Splits the tagged notification layout into its pid, sender and body.
fn split_notification(raw: &[u8]) -> Result<DecodedNotification> {
  let (head, tail) = raw
    .split_at_checked(4)
    .ok_or(Error::CorruptRow("notification value header"))?;
  if read_u32(head)? != NOTIFY_SENDER_TAG {
    return Err(Error::CorruptRow("notification sender tag"));
  }
  let (node_raw, tail) = tail
    .split_at_checked(4)
    .ok_or(Error::CorruptRow("notification sender node"))?;
  let (core_raw, tail) = tail
    .split_at_checked(4)
    .ok_or(Error::CorruptRow("notification sender core"))?;
  let (pid_raw, tail) = tail
    .split_at_checked(4)
    .ok_or(Error::CorruptRow("notification sender pid"))?;
  let sender = NotifySender {
    node_id: read_u32(node_raw)?,
    core_id: read_u32(core_raw)?,
    pid: read_u32(pid_raw)?,
  };
  let (len_raw, tail) = tail
    .split_at_checked(4)
    .ok_or(Error::CorruptRow("notification value header"))?;
  let channel_len = u32::from_be_bytes(
    len_raw
      .try_into()
      .map_err(|_| Error::CorruptRow("notification channel length"))?,
  ) as usize;
  let (channel, payload) = tail
    .split_at_checked(channel_len)
    .ok_or(Error::CorruptRow("notification channel body"))?;
  let channel = from_utf8(channel).map_err(|_| Error::CorruptRow("channel text"))?;
  let payload = from_utf8(payload).map_err(|_| Error::CorruptRow("payload text"))?;
  Ok((sender.pid, sender, Notification::new(channel, payload)?))
}

/// Reads one big-endian `u32`.
#[inline]
fn read_u32(raw: &[u8]) -> Result<u32> {
  raw
    .try_into()
    .map(u32::from_be_bytes)
    .map_err(|_| Error::CorruptRow("notification value field"))
}

/// Reads one big-endian `u64`.
#[inline]
fn read_u64(raw: &[u8]) -> Option<u64> {
  raw.get(..8)?.try_into().ok().map(u64::from_be_bytes)
}

/// Buffered notification writer.
pub trait NotifyLogWrite {
  /// Appends one notification row.
  fn put(&mut self, key: &[u8], value: &[u8]) -> Result<()>;
}

impl NotifyLogWrite for SqlTxn {
  fn put(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
    SqlTxn::put(self, key, value).map_err(Error::from)
  }
}

/// Asynchronous scannable durable notification log.
pub trait NotifyLogStore {
  /// Scans at most `limit` rows of the half-open range `[begin, end)`.
  fn scan(
    &mut self,
    begin: &[u8],
    end: &[u8],
    limit: u32,
  ) -> impl Future<Output = Result<Vec<KvPair>>>;

  /// Removes one row.
  fn delete(&mut self, key: &[u8]) -> impl Future<Output = Result<()>>;
}

impl NotifyLogStore for SqlTxn {
  async fn scan(&mut self, begin: &[u8], end: &[u8], limit: u32) -> Result<Vec<KvPair>> {
    SqlTxn::scan(self, begin, end, limit)
      .await
      .map_err(Error::from)
  }

  async fn delete(&mut self, key: &[u8]) -> Result<()> {
    SqlTxn::delete(self, key).map_err(Error::from)
  }
}

/// Rows appended by one transaction commit.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CommittedNotify {
  /// Written keys, in issue order.
  pub key_li: Vec<Vec<u8>>,
  /// Number of written notifications.
  pub cnt: usize,
}

/// Appends every notification to the caller's transaction.
///
/// The writes share the business mutation overlay of `txn`, so the caller's
/// `COMMIT` makes them durable atomically and its `ROLLBACK` discards them.
/// The full sender identity is persisted so every receiving node reports the
/// sender, not the listener itself.
pub fn stage_commit<W: NotifyLogWrite>(
  txn: &mut W,
  org: OrgId,
  db: DatabaseId,
  start_ts: u64,
  sender: NotifySender,
  notification_li: &[&Notification],
) -> Result<CommittedNotify> {
  let mut out = CommittedNotify {
    key_li: Vec::with_capacity(notification_li.len()),
    cnt: notification_li.len(),
  };
  for (seq, notification) in notification_li.iter().enumerate() {
    let seq = u64::try_from(seq).unwrap_or(u64::MAX);
    let key = notify_log_key(org, db, start_ts, seq);
    let value = encode_notification_tagged(sender, notification);
    txn.put(&key, &value)?;
    out.key_li.push(key);
  }
  Ok(out)
}

/// Commits the buffer into a transaction and clears it only after success.
pub fn commit_buffer<W: NotifyLogWrite>(
  buffer: &mut NotifyBuffer,
  txn: &mut W,
  org: OrgId,
  db: DatabaseId,
  start_ts: u64,
  sender: NotifySender,
) -> Result<CommittedNotify> {
  let notification_li: Vec<&Notification> = buffer
    .entry_li
    .iter()
    .map(|entry| &entry.notification)
    .collect();
  let out = stage_commit(txn, org, db, start_ts, sender, &notification_li)?;
  buffer.commit();
  Ok(out)
}

/// Garbage-collects whole time buckets strictly below `cutoff_bucket`.
///
/// The caller derives `cutoff_bucket` from PD `SafePointV2` or the minimum
/// active `start_ts`, so a bucket is deleted only after every transaction that
/// could still commit into it became visible. The range begins at the
/// `(org, database)` prefix, so the pass can never delete another database's
/// notifications.
pub async fn gc_before_bucket(
  store: &mut impl NotifyLogStore,
  org: OrgId,
  db: DatabaseId,
  cutoff_bucket: u64,
) -> Result<usize> {
  let range = notify_gc_range(org, db, cutoff_bucket);
  let begin = range.begin.as_key().unwrap_or(&[]).to_vec();
  let end = range.end.as_key().unwrap_or(&[]).to_vec();
  let mut cnt = 0;
  let mut cursor = begin;
  loop {
    if !end.is_empty() && cursor >= end {
      break;
    }
    let page = store.scan(&cursor, &end, NOTIFY_SCAN_PAGE).await?;
    let Some((last_key, _)) = page.last() else {
      break;
    };
    let mut next = last_key.clone();
    next.push(0);
    cursor = next;
    cnt += page.len();
    for (key, _) in page {
      store.delete(&key).await?;
    }
  }
  Ok(cnt)
}

/// Garbage-collects notifications whose transaction started before `cutoff_ts`.
pub async fn gc_before_ts(
  store: &mut impl NotifyLogStore,
  org: OrgId,
  db: DatabaseId,
  cutoff_ts: u64,
) -> Result<usize> {
  gc_before_bucket(store, org, db, notify_bucket(cutoff_ts)).await
}

/// Prefix covering every `(org, database)` row in `SYS_NOTIFY_LOG`.
pub fn notify_log_prefix() -> Vec<u8> {
  NOTIFY_CODE_PREFIX.to_vec()
}

/// Garbage-collects at most `page_limit` rows across all `(org, db)` logs whose
/// time bucket is strictly below `cutoff_bucket`, resuming from `cursor`.
///
/// Once a live bucket is encountered inside one `(org, db)` prefix, the cursor
/// jumps directly to the next `(org, db)` prefix instead of scanning live rows.
/// Returns `(deleted_cnt, next_cursor)`; `next_cursor` is `None` at table end.
pub async fn gc_expired_page(
  store: &mut impl NotifyLogStore,
  cutoff_bucket: u64,
  cursor: Option<&[u8]>,
  page_limit: u32,
) -> Result<(usize, Option<Vec<u8>>)> {
  let table_prefix = notify_log_prefix();
  let table_end = strinc(&table_prefix).unwrap_or_default();
  let cur = match cursor {
    Some(c) if c > table_prefix.as_slice() => c.to_vec(),
    _ => table_prefix,
  };
  if !table_end.is_empty() && cur >= table_end {
    return Ok((0, None));
  }
  let limit = page_limit.max(1);
  let page = store.scan(&cur, &table_end, limit).await?;
  let Some((last_key, _)) = page.last() else {
    return Ok((0, None));
  };
  let mut deleted = 0_usize;
  for (key, _) in &page {
    let Some(parsed) = parse_notify_log_key(key) else {
      continue;
    };
    if parsed.bucket < cutoff_bucket {
      store.delete(key).await?;
      deleted = deleted.saturating_add(1);
      continue;
    }
    let db_prefix = notify_db_prefix(parsed.org, parsed.db);
    let next_cursor = strinc(&db_prefix).filter(|next| table_end.is_empty() || next < &table_end);
    return Ok((deleted, next_cursor));
  }
  if page.len() < limit as usize {
    return Ok((deleted, None));
  }
  let mut next = last_key.clone();
  next.push(0);
  let next_cursor = if !table_end.is_empty() && next >= table_end {
    None
  } else {
    Some(next)
  };
  Ok((deleted, next_cursor))
}
