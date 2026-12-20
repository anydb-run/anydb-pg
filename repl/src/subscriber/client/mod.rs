//! Live publisher connection and initial synchronization.

use core::str::FromStr;

use anydb_engine_spi::{ReplSourceSpi, ReplicaTag};
use anydb_pg_proto::{DynamicOidMap, PgLsn, PgOutputVersion, ReplMsg};
use hio::{Either, select};
use hio_sync::AbortToken;

use crate::{
  error::{Error, Result},
  lsn::{LsnTsoCodec, lsn_text},
  repl_client::PgReplClient,
  snapshot::SnapshotAction,
  source::{PgReplBatch, PgReplSource},
  subscriber::{
    cfg::SubscriberCfg,
    decode::{InboundSink, error_text, parse_data_row, quote_ident, text},
    state::InboundState,
  },
};

mod copy_table;

/// Interval between unsolicited status updates.
const REPORT_INTERVAL_MICRO: i64 = 10_000_000;

/// Identity row of `IDENTIFY_SYSTEM`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SystemIdentity {
  /// Publisher system identifier.
  pub system_id: String,
  /// Timeline.
  pub timeline: u32,
  /// Current end position.
  pub xlogpos: u64,
  /// Database name.
  pub dbname: String,
}

/// Row returned by `CREATE_REPLICATION_SLOT`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlotCreated {
  /// Slot name.
  pub slot_name: String,
  /// Consistent point.
  pub consistent_point: u64,
}

/// Row filter aggregated across every publication that includes one table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PublishedRowFilter {
  /// At least one publication has no row filter, so every row is copied.
  Unrestricted,
  /// Every publication restricts rows; a row must satisfy at least one expression.
  Restricted(Vec<String>),
}

impl PublishedRowFilter {
  /// Merges another publication's filter for the same source table.
  fn merge(&mut self, other: Self) {
    match (&mut *self, other) {
      (Self::Unrestricted, _) | (_, Self::Unrestricted) => {
        *self = Self::Unrestricted;
      }
      (Self::Restricted(expr_li), Self::Restricted(other_li)) => {
        for expr in other_li {
          if !expr_li.contains(&expr) {
            expr_li.push(expr);
          }
        }
      }
    }
  }

  /// Builds the `WHERE` predicate for a filtered source query.
  fn predicate(&self) -> Option<String> {
    match self {
      Self::Unrestricted => None,
      Self::Restricted(expr_li) if expr_li.is_empty() => {
        // A restricted table never falls back to a whole-table copy.
        Some(String::from("false"))
      }
      Self::Restricted(expr_li) => {
        let mut out = String::new();
        for (idx, expr) in expr_li.iter().enumerate() {
          if idx > 0 {
            out.push_str(" OR ");
          }
          out.push('(');
          out.push_str(expr);
          out.push(')');
        }
        Some(out)
      }
    }
  }
}

/// One published table and its effective row filter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishedTable {
  /// Schema name.
  pub schema: String,
  /// Table name.
  pub table: String,
  /// Effective row filter across the subscribed publications.
  pub row_filter: PublishedRowFilter,
}

/// Live subscriber connection.
pub struct PgReplSubscriber {
  client: PgReplClient,
  cfg: SubscriberCfg,
  state: InboundState,
}

impl PgReplSubscriber {
  /// Last commit position applied by this subscriber.
  #[inline]
  pub const fn applied_lsn(&self) -> u64 {
    self.state.applied_lsn()
  }

  /// Seeds the position a later `start_replication` should resume from.
  #[inline]
  pub fn resume_from(&mut self, lsn: u64) {
    self.state.set_applied_lsn(lsn);
  }

  /// Borrows the decoder state.
  #[inline]
  pub const fn state(&self) -> &InboundState {
    &self.state
  }

  /// Borrows the dynamic extension OID map learned from `Type ('Y')` or `pg_type`.
  #[inline]
  pub const fn oid_map(&self) -> &DynamicOidMap {
    self.state.oid_map()
  }

  /// Dials and authenticates the publisher.
  pub async fn connect(cfg: SubscriberCfg) -> Result<Self> {
    let version = cfg.proto_version;
    let repl_cfg = cfg.repl_cfg()?;
    let client = match PgReplClient::connect(repl_cfg).await {
      Ok(client) => client,
      Err(err) => {
        // `allow` retries the rejected plaintext dial over TLS; `prefer`
        // retries a declined TLS upgrade in plaintext. An authentication
        // failure is never retried.
        let Some(use_tls) = cfg.tls_retry_use_tls(&err) else {
          return Err(Error::Backend(err.to_string()));
        };
        if use_tls && cfg.tls.is_none() {
          return Err(Error::Backend(err.to_string()));
        }
        PgReplClient::connect(cfg.repl_cfg_with(use_tls)?)
          .await
          .map_err(|err| Error::Backend(err.to_string()))?
      }
    };
    Ok(Self {
      client,
      cfg,
      state: InboundState::new(version),
    })
  }

  /// Publisher identity returned by `IDENTIFY_SYSTEM`.
  pub async fn identify_system(&mut self) -> Result<SystemIdentity> {
    let row_li = self.query("IDENTIFY_SYSTEM").await?;
    let row = row_li
      .first()
      .ok_or_else(|| Error::Protocol("IDENTIFY_SYSTEM returned no row".into()))?;
    let system_id = text(row.first().and_then(Option::as_deref), "systemid")?;
    let timeline = text(row.get(1).and_then(Option::as_deref), "timeline")?;
    let xlogpos = text(row.get(2).and_then(Option::as_deref), "xlogpos")?;
    let dbname = text(row.get(3).and_then(Option::as_deref), "dbname")?;
    Ok(SystemIdentity {
      system_id,
      timeline: timeline
        .parse()
        .map_err(|_| Error::Protocol("invalid timeline".into()))?,
      xlogpos: PgLsn::from_str(&xlogpos)
        .map_err(|_| Error::Protocol("invalid xlogpos".into()))?
        .as_u64(),
      dbname,
    })
  }

  /// Creates the logical slot and returns its consistent point.
  ///
  /// `SNAPSHOT 'use'` must run inside the read-only repeatable-read
  /// transaction opened by [`Self::begin_snapshot_txn`], so the slot consistent
  /// point and every initial `COPY` read the same snapshot without exporting
  /// a snapshot name that the next command on this connection would discard.
  pub async fn create_replication_slot(&mut self, snapshot: SnapshotAction) -> Result<SlotCreated> {
    let query = format!(
      "CREATE_REPLICATION_SLOT {} LOGICAL pgoutput (SNAPSHOT '{}')",
      quote_ident(&self.cfg.slot_name),
      snapshot.as_str(),
    );
    let row_li = self.query(&query).await?;
    let row = row_li
      .first()
      .ok_or_else(|| Error::Protocol("CREATE_REPLICATION_SLOT returned no row".into()))?;
    let consistent_point = text(row.get(1).and_then(Option::as_deref), "consistent_point")?;
    Ok(SlotCreated {
      slot_name: text(row.first().and_then(Option::as_deref), "slot_name")?,
      consistent_point: PgLsn::from_str(&consistent_point)
        .map_err(|_| Error::Protocol("invalid consistent_point".into()))?
        .as_u64(),
    })
  }

  /// Drops the logical slot.
  pub async fn drop_replication_slot(&mut self) -> Result<()> {
    let query = format!("DROP_REPLICATION_SLOT {}", quote_ident(&self.cfg.slot_name));
    self.query(&query).await.map(|_| ())
  }

  /// Sends `START_REPLICATION ... LOGICAL` with `origin 'none'`.
  pub async fn start_replication(&mut self, start_lsn: u64) -> Result<()> {
    let publication = if self.cfg.publication_li.is_empty() {
      String::new()
    } else {
      let joined = self
        .cfg
        .publication_li
        .iter()
        .map(|name| quote_ident(name))
        .collect::<Vec<String>>()
        .join(",");
      let escaped = joined.replace('\'', "''");
      format!(", publication_names '{escaped}'")
    };
    let binary_opt = if self.cfg.binary {
      ", binary 'true'"
    } else {
      ""
    };
    let query = format!(
      "START_REPLICATION SLOT {} LOGICAL {} (proto_version '{}', origin 'none'{publication}{binary_opt})",
      quote_ident(&self.cfg.slot_name),
      lsn_text(start_lsn),
      self.cfg.proto_version.as_u8(),
    );
    self
      .client
      .start_replication(&query)
      .await
      .map_err(|err| Error::Backend(err.to_string()))
  }

  /// Opens the read-only repeatable-read transaction that pins a slot's
  /// consistent snapshot during initial copy.
  pub async fn begin_snapshot_txn(&mut self) -> Result<()> {
    self
      .query("BEGIN READ ONLY ISOLATION LEVEL REPEATABLE READ")
      .await
      .map(|_| ())
  }

  /// Commits the snapshot transaction, returning any publisher failure.
  pub async fn commit_snapshot_txn(&mut self) -> Result<()> {
    self.query("COMMIT").await.map(|_| ())
  }

  /// Rolls back the snapshot transaction.
  pub async fn abort_snapshot_txn(&mut self) -> Result<()> {
    self.query("ROLLBACK").await.map(|_| ())
  }

  /// Queries remote `pg_type` for `anydb_pgext` scalar and array OIDs and
  /// pre-seeds [`DynamicOidMap`].
  pub async fn load_remote_extension_type(&mut self) -> Result<usize> {
    let sql = "SELECT t.oid, t.typname \
               FROM pg_catalog.pg_type t \
               JOIN pg_catalog.pg_namespace n ON n.oid = t.typnamespace \
               WHERE t.typname IN ('i8','u8','u16','u32','u64','i128','u128','vector',\
                                   '_i8','_u8','_u16','_u32','_u64','_i128','_u128','_vector') \
                 AND n.nspname IN ('public','pg_catalog')";
    let row_li = self.query(sql).await?;
    let mut learned = 0_usize;
    for row in row_li {
      let oid_txt = text(row.first().and_then(Option::as_deref), "pg_type.oid")?;
      let name = text(row.get(1).and_then(Option::as_deref), "pg_type.typname")?;
      if let Ok(oid) = oid_txt.parse::<u32>()
        && self.state.oid_map.learn(oid, &name).is_some()
      {
        learned += 1;
      }
    }
    Ok(learned)
  }

  /// Applies `pgoutput` frames of one stream until the publisher closes it.
  ///
  /// Every stream owns its transaction context: stream end, receive failure,
  /// decode failure and cancellation all roll back any uncommitted sink
  /// transaction, clear its trigger and index staging, and reset the decoder's
  /// streaming transaction state before the next connection starts.
  pub async fn run<S: InboundSink>(&mut self, sink: &mut S, abort: &AbortToken) -> Result<()> {
    let stream_res = self.run_stream(sink, abort).await;
    self.state.reset_stream();
    let abort_res = sink.abort().await;
    match stream_res {
      Ok(()) => abort_res,
      Err(err) => Err(Error::with_abort(err, abort_res)),
    }
  }

  /// Applies frames until the stream ends, fails or is cancelled.
  async fn run_stream<S: InboundSink>(&mut self, sink: &mut S, abort: &AbortToken) -> Result<()> {
    sink.set_session_replication_role(true).await?;
    let mut last_report = LsnTsoCodec::now_micro();
    loop {
      if abort.is_aborted() {
        let _ = self.send_status().await;
        return Ok(());
      }
      // Only the readiness wait races the abort token. A frame read must never
      // be cancelled mid-transfer: `PgStream` marks a cancelled transfer as
      // poisoned, which would permanently desynchronize the stream and drop
      // every later position report.
      match select(abort.aborted(), self.client.stream_mut().wait_readable()).await {
        Either::Left(()) => {
          let _ = self.send_status().await;
          return Ok(());
        }
        Either::Right(Ok(())) => {}
        Either::Right(Err(err)) => return Err(Error::Backend(err.to_string())),
      }
      let message = match self.client.recv().await {
        Ok(Some(message)) => message,
        Ok(None) => {
          let _ = self.send_status().await;
          return Ok(());
        }
        Err(err) => return Err(Error::Backend(err.to_string())),
      };
      let mut applied = false;
      match message {
        ReplMsg::XLogData { data, .. } => {
          let record_li = [data];
          let batch = PgReplBatch {
            source_tag: ReplicaTag::MIN,
            record_li: &record_li,
            // The publisher WAL position only seeds diagnostics; the durable
            // checkpoint comes from the applied commit records themselves.
            checkpoint_lsn: 0,
          };
          let mut source = PgReplSource::new(&mut self.state, &mut *sink);
          source
            .apply_batch(&batch, abort)
            .await
            .map_err(|err| Error::Backend(err.to_string()))?;
          applied = true;
        }
        ReplMsg::PrimaryKeepalive {
          reply_requested, ..
        } => {
          let now = LsnTsoCodec::now_micro();
          if reply_requested || now.saturating_sub(last_report) >= REPORT_INTERVAL_MICRO {
            self.send_status().await?;
            last_report = now;
          }
        }
        // Feedback from a peer subscriber is not addressed to us.
        ReplMsg::StandbyStatusUpdate { .. } | ReplMsg::HotStandbyFeedback { .. } => {}
      }
      if applied {
        let now = LsnTsoCodec::now_micro();
        if now.saturating_sub(last_report) >= REPORT_INTERVAL_MICRO {
          self.send_status().await?;
          last_report = now;
        }
      }
    }
  }

  /// Sends one `StandbyStatusUpdate` with the last applied position.
  async fn send_status(&mut self) -> Result<()> {
    let message = standby_status(self.state.applied_lsn(), LsnTsoCodec::now_micro());
    self
      .client
      .send(&message)
      .await
      .map_err(|err| Error::Backend(err.to_string()))?;
    self
      .client
      .flush()
      .await
      .map_err(|err| Error::Backend(err.to_string()))
  }

  /// Runs a simple query and returns its data rows.
  async fn query(&mut self, sql: &str) -> Result<Vec<Vec<Option<Vec<u8>>>>> {
    let mut body = sql.as_bytes().to_vec();
    body.push(0);
    self
      .client
      .stream_mut()
      .write_frame(b'Q', &body)
      .await
      .map_err(|err| Error::Backend(err.to_string()))?;
    self
      .client
      .flush()
      .await
      .map_err(|err| Error::Backend(err.to_string()))?;
    let mut row_li = Vec::new();
    let mut err_msg: Option<String> = None;
    loop {
      let Some(frame) = self
        .client
        .stream_mut()
        .read_frame()
        .await
        .map_err(|err| Error::Backend(err.to_string()))?
      else {
        return Err(Error::Protocol(
          "replication query ended unexpectedly".into(),
        ));
      };
      match frame.tag {
        b'D' if err_msg.is_none() => row_li.push(parse_data_row(frame.body)?),
        b'E' => err_msg = Some(error_text(frame.body)),
        b'Z' => {
          return match err_msg {
            Some(msg) => Err(Error::Protocol(msg)),
            None => Ok(row_li),
          };
        }
        // EmptyQueryResponse, CommandComplete, RowDescription,
        // NoticeResponse, ParameterStatus and NotificationResponse.
        b'I' | b'C' | b'T' | b'N' | b'S' | b'A' => {}
        tag => {
          return Err(Error::Protocol(format!(
            "unexpected message 0x{tag:02x} during replication query"
          )));
        }
      }
    }
  }
}

/// Builds a `StandbyStatusUpdate` acknowledging only applied work.
///
/// A keepalive's `wal_end` may point past an open transaction. Acknowledging
/// it would advance the publisher's confirmed position over rows that were
/// only received, not committed, losing them after a reconnect; every LSN field
/// therefore repeats [`InboundState::applied_lsn`].
#[must_use]
pub fn standby_status(applied_lsn: u64, reply_time: i64) -> ReplMsg<'static> {
  ReplMsg::StandbyStatusUpdate {
    write_lsn: applied_lsn,
    flush_lsn: applied_lsn,
    apply_lsn: applied_lsn,
    reply_time,
    reply_requested: false,
  }
}

impl PgReplSubscriber {
  /// Version negotiated with the publisher.
  #[inline]
  pub const fn proto_version(&self) -> PgOutputVersion {
    self.cfg.proto_version
  }
}
