//! `pgoutput` decoding state machine shared by the live subscriber and tests.

use anydb_pg_proto::{DynamicOidMap, OldTuple, PgOutputMsg, PgOutputVersion, TupleData};
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt, hash64};
use vacuum_filter::Vf16;

use crate::{
  error::{Error, Result},
  source::REPL_SOURCE_TAG,
  subscriber::decode::{
    InboundRelation, InboundRow, InboundSink, InboundValue, check_old_width, check_width,
    identity_index_li, key_row, key_row_from_old, relation_column, row_from_tuple,
    row_from_value_li, tuple_value_li,
  },
};

fn build_vf16_from_hashes(hashes: impl Iterator<Item = u64> + Clone) -> Vf16 {
  let count = hashes.clone().count();
  let mut cap = count.max(16);
  loop {
    let mut filter = Vf16::with_capacity(cap);
    let mut ok = true;
    for h in hashes.clone() {
      if filter.insert_hash(h).is_err() {
        ok = false;
        break;
      }
    }
    if ok {
      return filter;
    }
    cap = cap.saturating_mul(2).max(32);
  }
}

fn rel_name_hash(nspname: &str, relname: &str) -> u64 {
  let mut buf = Vec::with_capacity(nspname.len() + 1 + relname.len());
  buf.extend_from_slice(nspname.as_bytes());
  buf.push(b'.');
  buf.extend_from_slice(relname.as_bytes());
  hash64(&buf)
}

struct InboundRelFilter {
  subscribed_vf: Vf16,
  subscribed_exact: HashSet<String>,
  skipped_rel_vf: Vf16,
  skipped_exact: HashSet<u32>,
}

impl InboundRelFilter {
  fn new(table_li: &[&str]) -> Self {
    let mut subscribed_exact = HashSet::with_capacity(table_li.len());
    for &name in table_li {
      subscribed_exact.insert(name.to_owned());
    }
    let subscribed_vf =
      build_vf16_from_hashes(subscribed_exact.iter().map(|name| hash64(name.as_bytes())));
    Self {
      subscribed_vf,
      subscribed_exact,
      skipped_rel_vf: Vf16::with_capacity(16),
      skipped_exact: HashSet::new(),
    }
  }

  fn matches_relation(&self, nspname: &str, relname: &str) -> bool {
    let hash = rel_name_hash(nspname, relname);
    if !self.subscribed_vf.contains_hash(hash) {
      return false;
    }
    let full = format!("{nspname}.{relname}");
    self.subscribed_exact.contains(full.as_str())
  }

  fn mark_skipped(&mut self, rel_id: u32) {
    if !self.skipped_exact.insert(rel_id) {
      return;
    }
    let hash = hash64(&rel_id.to_le_bytes());
    if self.skipped_rel_vf.insert_hash(hash).is_err() {
      self.skipped_rel_vf = build_vf16_from_hashes(
        self
          .skipped_exact
          .iter()
          .map(|id| hash64(&id.to_le_bytes())),
      );
    }
  }

  fn unmark_skipped(&mut self, rel_id: u32) {
    if self.skipped_exact.remove(&rel_id) {
      self.skipped_rel_vf = build_vf16_from_hashes(
        self
          .skipped_exact
          .iter()
          .map(|id| hash64(&id.to_le_bytes())),
      );
    }
  }

  #[inline]
  fn is_skipped(&self, rel_id: u32) -> bool {
    self
      .skipped_rel_vf
      .contains_hash(hash64(&rel_id.to_le_bytes()))
      && self.skipped_exact.contains(&rel_id)
  }
}

/// Decoding state shared by a live subscriber and its unit tests.
pub struct InboundState {
  version: PgOutputVersion,
  relation_map: HashMap<u32, InboundRelation>,
  rel_filter: Option<InboundRelFilter>,
  pub(crate) oid_map: DynamicOidMap,
  applied_lsn: u64,
  /// Xid of the open streamed transaction; survives segment boundaries.
  active_stream_xid: Option<u32>,
  /// Whether a `StreamStart` segment is currently open.
  in_segment: bool,
  last_origin: Option<(u64, String)>,
}

impl InboundState {
  /// Creates empty decoding state.
  #[must_use]
  pub fn new(version: PgOutputVersion) -> Self {
    Self {
      version,
      relation_map: HashMap::new(),
      rel_filter: None,
      oid_map: DynamicOidMap::new(),
      applied_lsn: 0,
      active_stream_xid: None,
      in_segment: false,
      last_origin: None,
    }
  }

  /// Most recent replication `Origin` record received by this subscriber.
  #[inline]
  pub fn last_origin(&self) -> Option<(u64, &str)> {
    self
      .last_origin
      .as_ref()
      .map(|(lsn, name)| (*lsn, name.as_str()))
  }

  /// Last commit LSN applied successfully.
  #[inline]
  pub const fn applied_lsn(&self) -> u64 {
    self.applied_lsn
  }

  /// Dynamic extension OID registry learned from `Type ('Y')` or `pg_type`.
  #[inline]
  pub const fn oid_map(&self) -> &DynamicOidMap {
    &self.oid_map
  }

  /// Seeds the resume position, for example from `confirmed_flush_lsn`.
  #[inline]
  pub fn set_applied_lsn(&mut self, lsn: u64) {
    self.applied_lsn = lsn;
  }

  /// Creates decoding state resumed at `lsn`.
  #[must_use]
  pub fn with_applied_lsn(version: PgOutputVersion, lsn: u64) -> Self {
    let mut state = Self::new(version);
    state.applied_lsn = lsn;
    state
  }

  /// Creates decoding state filtering row events to `schema.table` entries in `table_li`.
  #[must_use]
  pub fn with_subscribed_tables(version: PgOutputVersion, table_li: &[&str]) -> Self {
    let mut state = Self::new(version);
    state.set_subscribed_tables(table_li);
    state
  }

  /// Replaces the subscriber relation filter used to skip unsubscribed tables.
  pub fn set_subscribed_tables(&mut self, table_li: &[&str]) {
    self.rel_filter = Some(InboundRelFilter::new(table_li));
  }

  /// Whether `rel_id` was filtered out at `Relation` registration time.
  #[inline]
  fn is_skipped_rel(&self, rel_id: u32) -> bool {
    self
      .rel_filter
      .as_ref()
      .is_some_and(|filter| filter.is_skipped(rel_id))
  }

  /// Clears the open streaming transaction and segment state at stream end.
  pub fn reset_stream(&mut self) {
    self.active_stream_xid = None;
    self.in_segment = false;
  }

  /// Registered relation, if any.
  #[inline]
  pub fn relation(&self, rel_id: u32) -> Option<&InboundRelation> {
    self.relation_map.get(&rel_id)
  }

  /// Applies one `pgoutput` message with the default replica source tag.
  pub async fn apply<S: InboundSink>(&mut self, raw: &[u8], sink: &mut S) -> Result<()> {
    self.apply_with_tag(raw, sink, REPL_SOURCE_TAG).await
  }

  /// Applies one `pgoutput` message, tagging every write with `tag`.
  pub async fn apply_with_tag<S: InboundSink>(
    &mut self,
    raw: &[u8],
    sink: &mut S,
    tag: u8,
  ) -> Result<()> {
    self.apply_message(raw, sink, tag).await
  }

  /// Applies one decoded message body.
  async fn apply_message<S: InboundSink>(
    &mut self,
    raw: &[u8],
    sink: &mut S,
    tag: u8,
  ) -> Result<()> {
    let txn_source = u64::from(tag);
    let message = PgOutputMsg::parse_in_stream(self.version, self.in_segment, raw)
      .map_err(|err| Error::Protocol(err.to_string()))?;
    match message {
      PgOutputMsg::Begin { .. } => {
        if self.active_stream_xid.is_some() {
          return Err(Error::Protocol(
            "interleaved transaction started inside an open stream".into(),
          ));
        }
        sink.begin(txn_source).await?;
      }
      PgOutputMsg::Commit {
        commit_lsn,
        end_lsn,
        ..
      } => {
        sink.commit(end_lsn).await?;
        self.applied_lsn = self.applied_lsn.max(end_lsn).max(commit_lsn);
      }
      PgOutputMsg::Origin { origin_lsn, name } => {
        self.last_origin = Some((origin_lsn, name.to_owned()));
      }
      PgOutputMsg::Message { .. } => {
        // Logical decoding messages carry application data the sink does not
        // subscribe to; consuming them keeps the stream positioned correctly.
      }
      PgOutputMsg::Type {
        remote_oid,
        typname,
        ..
      } => {
        self.oid_map.learn(remote_oid, typname);
      }
      PgOutputMsg::Relation {
        rel_id,
        nspname,
        relname,
        replica_identity,
        col_li,
        ..
      } => {
        if let Some(filter) = self.rel_filter.as_mut() {
          if !filter.matches_relation(nspname, relname) {
            filter.mark_skipped(rel_id);
            self.relation_map.remove(&rel_id);
            return Ok(());
          }
          filter.unmark_skipped(rel_id);
        }
        let relation = self.build_relation(rel_id, nspname, relname, replica_identity, &col_li);
        self.relation_map.insert(rel_id, relation.clone());
        sink.relation(&relation).await?;
      }
      PgOutputMsg::Insert { rel_id, tuple, .. } => {
        if self.is_skipped_rel(rel_id) {
          return Ok(());
        }
        let relation = self.require_relation(rel_id)?;
        check_width(relation, &tuple)?;
        let row = row_from_tuple(&tuple)?;
        sink.insert(relation, &row).await?;
      }
      PgOutputMsg::Update {
        rel_id, old, tuple, ..
      } => {
        if self.is_skipped_rel(rel_id) {
          return Ok(());
        }
        let relation = self.require_relation(rel_id)?;
        check_width(relation, &tuple)?;
        // Validate the replica identity for every update, including updates
        // that need no unchanged-TOAST lookup.
        let _ = identity_index_li(relation)?;
        let old_row = match old.as_ref() {
          Some(old) => {
            let tuple = old_tuple(old);
            check_old_width(relation, tuple)?;
            Some(row_from_tuple(tuple)?)
          }
          None => None,
        };
        let value_li = tuple_value_li(&tuple);
        let has_toast = value_li
          .iter()
          .any(|value| matches!(value, InboundValue::Toast));
        let row = if has_toast {
          // Only a TOAST-bearing update needs the identity columns, so the key
          // extraction and point lookup stay off the common path.
          let key = match old_row.as_ref() {
            Some(row) => key_row_from_old(relation, row)?,
            None => key_row(relation, &value_li)?,
          };
          self
            .merge_toast_values(relation, value_li, &key, sink)
            .await?
        } else {
          row_from_value_li(value_li)?
        };
        sink.update(relation, old_row.as_ref(), &row).await?;
      }
      PgOutputMsg::Delete { rel_id, old, .. } => {
        if self.is_skipped_rel(rel_id) {
          return Ok(());
        }
        let relation = self.require_relation(rel_id)?;
        let tuple = old_tuple(&old);
        check_old_width(relation, tuple)?;
        let full = row_from_tuple(tuple)?;
        let key = key_row_from_old(relation, &full)?;
        sink.delete(relation, &key).await?;
      }
      PgOutputMsg::Truncate { rel_id_li, opt, .. } => {
        if self.rel_filter.is_some() {
          let kept: Vec<u32> = rel_id_li
            .into_iter()
            .filter(|rel_id| !self.is_skipped_rel(*rel_id))
            .collect();
          if !kept.is_empty() {
            sink.truncate(&kept, opt).await?;
          }
        } else {
          sink.truncate(&rel_id_li, opt).await?;
        }
      }
      PgOutputMsg::StreamStart { xid, first_seg } => {
        if self.in_segment {
          return Err(Error::Protocol(
            "streaming segment started inside an open segment".into(),
          ));
        }
        if first_seg == 0 {
          // A continuation belongs to the transaction opened by the first
          // segment; `StreamStop` only closes segments, not the transaction.
          if self.active_stream_xid != Some(xid) {
            return Err(Error::Protocol(
              "streaming segment without a matching StreamStart".into(),
            ));
          }
        } else {
          if self.active_stream_xid.is_some() {
            return Err(Error::Protocol(
              "interleaved streaming transactions are not supported".into(),
            ));
          }
          self.active_stream_xid = Some(xid);
          sink.begin(txn_source).await?;
        }
        self.in_segment = true;
      }
      PgOutputMsg::StreamAbort { xid, subxid, .. } => {
        if subxid == xid {
          // PostgreSQL signals a top-level abort with `subxid == xid`.
          sink.abort().await?;
          if self.active_stream_xid == Some(xid) {
            self.active_stream_xid = None;
          }
        } else if self.active_stream_xid == Some(xid) {
          // A subtransaction abort cannot be rolled back through this sink: its
          // changes may already be applied inside the open transaction. Fail
          // loudly instead of committing the rolled-back rows with the parent.
          return Err(Error::Protocol(format!(
            "cannot roll back streaming subtransaction {subxid} of {xid}"
          )));
        }
        self.in_segment = false;
      }
      PgOutputMsg::StreamStop => {
        // The segment ends here; the transaction continues until the next
        // `StreamStart` with `first_seg == 0` or a `StreamCommit`/`StreamAbort`.
        self.in_segment = false;
      }
      PgOutputMsg::StreamCommit {
        commit_lsn,
        end_lsn,
        ..
      } => {
        self.active_stream_xid = None;
        self.in_segment = false;
        sink.commit(end_lsn).await?;
        self.applied_lsn = self.applied_lsn.max(end_lsn).max(commit_lsn);
      }
      // Two-phase prepared messages are not negotiated on this stream.
      PgOutputMsg::BeginPrepare { .. } => return Err(unnegotiated_prepared("BeginPrepare")),
      PgOutputMsg::Prepare { .. } => return Err(unnegotiated_prepared("Prepare")),
      PgOutputMsg::StreamPrepare { .. } => return Err(unnegotiated_prepared("StreamPrepare")),
      PgOutputMsg::CommitPrepared { .. } => return Err(unnegotiated_prepared("CommitPrepared")),
      PgOutputMsg::RollbackPrepared { .. } => {
        return Err(unnegotiated_prepared("RollbackPrepared"));
      }
    }
    Ok(())
  }

  /// Builds a relation descriptor, resolving each column type.
  ///
  /// Checks dynamic extension mappings learned from `Type ('Y')` or `pg_type`
  /// before static `OidMap` constants so a remote PostgreSQL cluster's dynamic
  /// OIDs can never collide with the extension range.
  fn build_relation(
    &self,
    rel_id: u32,
    nspname: &str,
    relname: &str,
    replica_identity: u8,
    col_li: &[anydb_pg_proto::PgOutputColumn<'_>],
  ) -> InboundRelation {
    InboundRelation {
      rel_id,
      nspname: nspname.to_owned(),
      relname: relname.to_owned(),
      replica_identity,
      col_li: col_li
        .iter()
        .map(|column| relation_column(&self.oid_map, column))
        .collect(),
    }
  }

  /// Resolves a registered relation or reports a protocol failure.
  fn require_relation(&self, rel_id: u32) -> Result<&InboundRelation> {
    self
      .relation_map
      .get(&rel_id)
      .ok_or_else(|| Error::Protocol(format!("no Relation message for relation {rel_id}")))
  }

  /// Replaces every `'u'` TOAST column with the value already stored in TiKV.
  async fn merge_toast_values<S: InboundSink>(
    &self,
    relation: &InboundRelation,
    mut value_li: Vec<InboundValue>,
    key: &InboundRow,
    sink: &mut S,
  ) -> Result<InboundRow> {
    let existing = sink.read_row(relation, key).await?.ok_or_else(|| {
      Error::Hook(format!(
        "cannot preserve unchanged TOAST columns of {}.{}: row missing",
        relation.nspname, relation.relname
      ))
    })?;
    if existing.value_li.len() != value_li.len() {
      return Err(Error::Protocol("existing row width mismatch".into()));
    }
    for (index, value) in value_li.iter_mut().enumerate() {
      if matches!(value, InboundValue::Toast) {
        *value = match existing.value_li.get(index) {
          Some(Some(raw)) => InboundValue::Payload {
            binary: existing.is_binary(index),
            data: raw.clone(),
          },
          _ => InboundValue::Null,
        };
      }
    }
    row_from_value_li(value_li)
  }
}

/// Borrows the tuple of an old tuple regardless of its key/full flavour.
fn old_tuple<'a, 'b>(old: &'a anydb_pg_proto::OldTuple<'b>) -> &'a TupleData<'b> {
  match old {
    OldTuple::Key(tuple) | OldTuple::Full(tuple) => tuple,
  }
}

/// Rejects a two-phase message received without negotiating two-phase output.
fn unnegotiated_prepared(kind: &str) -> Error {
  Error::Protocol(format!(
    "unnegotiated two-phase message {kind} is not supported"
  ))
}
