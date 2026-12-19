//! Live publisher connection and initial synchronization.

use core::{
  result::Result as CoreResult,
  str::{FromStr, from_utf8},
};

use anydb_engine_spi::{ReplSourceSpi, ReplicaTag};
use anydb_pg_proto::{COLUMN_FLAG_PART_OF_KEY, DynamicOidMap, PgLsn, PgOutputVersion, ReplMsg};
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
    copy::{BinaryCopyParser, CopyBatch, TextCopyParser},
    decode::{
      InboundColumn, InboundRelation, InboundSink, error_text, parse_data_row, quote_ident,
      resolve_wire_type, text,
    },
    state::InboundState,
  },
};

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

  /// Streams one initial `COPY` query into `sink`.
  pub async fn copy_initial<S: InboundSink>(&mut self, query: &str, sink: &mut S) -> Result<()> {
    sink.set_session_replication_role(true).await?;
    let mut batch = CopyBatch::begin(sink).await?;
    let mut body = query.as_bytes().to_vec();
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
    let mut err_msg: Option<String> = None;
    let copy_res: Result<()> = async {
      loop {
        let Some(frame) = self
          .client
          .stream_mut()
          .read_frame()
          .await
          .map_err(|err| Error::Backend(err.to_string()))?
        else {
          return Err(Error::Protocol("COPY stream ended unexpectedly".into()));
        };
        match frame.tag {
          b'd' if err_msg.is_none() => {
            sink.copy_row(frame.body).await?;
            batch.account(sink, frame.body.len()).await?;
          }
          b'Z' => {
            return match err_msg {
              Some(msg) => Err(Error::Protocol(msg)),
              None => Ok(()),
            };
          }
          b'E' => err_msg = Some(error_text(frame.body)),
          // CopyOutResponse, CommandComplete, RowDescription, DataRow,
          // NoticeResponse and ParameterStatus carry no state for this path.
          b'H' | b'C' | b'T' | b'N' | b'S' | b'A' => {}
          tag => {
            return Err(Error::Protocol(format!(
              "unexpected message 0x{tag:02x} during COPY"
            )));
          }
        }
      }
    }
    .await;
    match copy_res {
      Ok(()) => batch.finish(sink).await,
      Err(err) => {
        let _ = sink.abort().await;
        Err(err)
      }
    }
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

  /// Discovers published tables and all of their publication row filters.
  ///
  /// Every row must carry the `rowfilter` field: SQL `NULL` proves the table
  /// is published unrestricted by that publication, while a missing field is
  /// rejected instead of falling back to a whole-table copy.
  pub async fn discover_publication_table_li(&mut self) -> Result<Vec<PublishedTable>> {
    if self.cfg.publication_li.is_empty() {
      return Ok(Vec::new());
    }
    let quoted_li: Vec<String> = self
      .cfg
      .publication_li
      .iter()
      .map(|name| format!("'{}'", name.replace('\'', "''")))
      .collect();
    let sql = format!(
      "SELECT DISTINCT schemaname, tablename, rowfilter \
       FROM pg_catalog.pg_publication_tables \
       WHERE pubname IN ({}) \
       ORDER BY schemaname, tablename, rowfilter",
      quoted_li.join(", ")
    );
    let row_li = self.query(&sql).await?;
    let mut out: Vec<PublishedTable> = Vec::with_capacity(row_li.len());
    for row in row_li {
      let schema = text(row.first().and_then(Option::as_deref), "schemaname")?;
      let table = text(row.get(1).and_then(Option::as_deref), "tablename")?;
      let Some(filter_field) = row.get(2) else {
        return Err(Error::Protocol(format!(
          "publication metadata for {schema}.{table} is missing rowfilter"
        )));
      };
      let filter = match filter_field {
        None => PublishedRowFilter::Unrestricted,
        Some(raw) => {
          let expr = from_utf8(raw)
            .map_err(|_| Error::Protocol("rowfilter is not UTF-8".into()))?
            .trim();
          if expr.is_empty() {
            return Err(Error::Protocol(format!(
              "publication metadata for {schema}.{table} has an empty rowfilter"
            )));
          }
          PublishedRowFilter::Restricted(vec![expr.to_owned()])
        }
      };
      if let Some(last) = out.last_mut()
        && last.schema == schema
        && last.table == table
      {
        last.row_filter.merge(filter);
      } else {
        out.push(PublishedTable {
          schema,
          table,
          row_filter: filter,
        });
      }
    }
    Ok(out)
  }

  /// Fetches the publication attribute set that governs initial copy of one table.
  ///
  /// The publisher normalizes a publication that lists every ordinary column to
  /// SQL `NULL`. One row means every subscribed publication agrees on the same
  /// column list; multiple rows mean the publications disagree and replication
  /// must stop instead of guessing a union.
  async fn fetch_published_attnum_li(
    &mut self,
    schema: &str,
    table: &str,
    rel_id: u32,
  ) -> Result<Option<Vec<i16>>> {
    let quoted_li: Vec<String> = self
      .cfg
      .publication_li
      .iter()
      .map(|name| format!("'{}'", name.replace('\'', "''")))
      .collect();
    let sql = format!(
      "SELECT DISTINCT (CASE WHEN (array_length(gpt.attrs, 1) = c.relnatts) \
       THEN NULL ELSE gpt.attrs END) \
       FROM pg_get_publication_tables(ARRAY[{}], {rel_id}) gpt, \
       pg_class c \
       WHERE c.oid = gpt.relid",
      quoted_li.join(", ")
    );
    let row_li = self.query(&sql).await?;
    if row_li.is_empty() {
      return Err(Error::Protocol(format!(
        "publication metadata for {schema}.{table} returned no column list"
      )));
    }
    if row_li.len() > 1 {
      return Err(Error::Protocol(format!(
        "cannot use different column lists for table \"{schema}.{table}\" in different publications"
      )));
    }
    let row = &row_li[0];
    let Some(field) = row.first() else {
      return Err(Error::Protocol(format!(
        "publication metadata for {schema}.{table} is missing attrs"
      )));
    };
    match field {
      None => Ok(None),
      Some(raw) => {
        let attnum_li = parse_int2vector(raw).map_err(|msg| {
          Error::Protocol(format!(
            "publication metadata for {schema}.{table} has invalid attrs: {msg}"
          ))
        })?;
        if attnum_li.is_empty() {
          return Err(Error::Protocol(format!(
            "publication metadata for {schema}.{table} has an empty column list"
          )));
        }
        Ok(Some(attnum_li))
      }
    }
  }

  /// Performs initial snapshot `COPY` synchronization of one remote table into `sink`.
  ///
  /// The publication row filter is always explicit; an unrestricted table is
  /// the only case that copies the relation without a `WHERE` clause.
  pub async fn copy_initial_table<S: InboundSink>(
    &mut self,
    schema: &str,
    table: &str,
    row_filter: &PublishedRowFilter,
    sink: &mut S,
  ) -> Result<u64> {
    let schema_lit = schema.replace('\'', "''");
    let table_lit = table.replace('\'', "''");
    let meta_sql = format!(
      "SELECT c.oid, c.relreplident, a.attnum, a.attname, a.atttypid, a.atttypmod, \
              COALESCE(a.attnum = ANY(i.indkey), false) \
       FROM pg_catalog.pg_class c \
       JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
       JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid \
       LEFT JOIN pg_catalog.pg_index i ON i.indexrelid = pg_get_replica_identity_index(c.oid) \
       WHERE n.nspname = '{schema_lit}' AND c.relname = '{table_lit}' \
         AND a.attnum > 0 AND NOT a.attisdropped AND a.attgenerated = '' \
       ORDER BY a.attnum"
    );
    let meta_row_li = self.query(&meta_sql).await?;
    if meta_row_li.is_empty() {
      return Ok(0);
    }
    let rel_id = text(meta_row_li[0].first().and_then(Option::as_deref), "c.oid")?
      .parse::<u32>()
      .map_err(|_| Error::Protocol("invalid remote relation oid".into()))?;
    let replica_identity = meta_row_li[0]
      .get(1)
      .and_then(Option::as_deref)
      .and_then(|raw| raw.first().copied())
      .unwrap_or(b'd');
    let mut meta_col_li = Vec::with_capacity(meta_row_li.len());
    for row in &meta_row_li {
      let attnum = text(row.get(2).and_then(Option::as_deref), "attnum")?
        .parse::<i16>()
        .map_err(|_| Error::Protocol("invalid remote attnum".into()))?;
      let name = text(row.get(3).and_then(Option::as_deref), "attname")?;
      let remote_oid = text(row.get(4).and_then(Option::as_deref), "atttypid")?
        .parse::<u32>()
        .map_err(|_| Error::Protocol("invalid remote atttypid".into()))?;
      let type_modifier = text(row.get(5).and_then(Option::as_deref), "atttypmod")?
        .parse::<i32>()
        .map_err(|_| Error::Protocol("invalid remote atttypmod".into()))?;
      let is_key = row
        .get(6)
        .and_then(Option::as_deref)
        .is_some_and(|raw| raw == b"t" || raw == b"true");
      let (sql_type, elem_type) = resolve_wire_type(&self.state.oid_map, remote_oid);
      meta_col_li.push((
        attnum,
        InboundColumn {
          name,
          flag: if is_key { COLUMN_FLAG_PART_OF_KEY } else { 0 },
          remote_oid,
          type_modifier,
          sql_type,
          elem_type,
        },
      ));
    }
    // The publication attribute set and the remote column metadata are read
    // inside the same snapshot transaction. Both the source projection and the
    // relation descriptor are derived from this one ordered mapping.
    let col_li: Vec<InboundColumn> =
      match self.fetch_published_attnum_li(schema, table, rel_id).await? {
        None => meta_col_li.into_iter().map(|(_, col)| col).collect(),
        Some(attnum_li) => {
          let mut seen = Vec::with_capacity(attnum_li.len());
          for attnum in &attnum_li {
            if seen.contains(attnum) {
              return Err(Error::Protocol(format!(
                "publication metadata for {schema}.{table} repeats attribute {attnum}"
              )));
            }
            if !meta_col_li
              .iter()
              .any(|(meta_attnum, _)| meta_attnum == attnum)
            {
              return Err(Error::Protocol(format!(
                "publication metadata for {schema}.{table} references missing attribute {attnum}"
              )));
            }
            seen.push(*attnum);
          }
          meta_col_li
            .into_iter()
            .filter(|(attnum, _)| attnum_li.contains(attnum))
            .map(|(_, col)| col)
            .collect()
        }
      };
    if col_li.is_empty() {
      return Err(Error::Protocol(format!(
        "publication column list for {schema}.{table} is empty"
      )));
    }
    let col_name_li: Vec<String> = col_li
      .iter()
      .map(|col| quote_ident(&col.name))
      .collect();
    let relation = InboundRelation {
      rel_id,
      nspname: schema.to_owned(),
      relname: table.to_owned(),
      replica_identity,
      col_li,
    };
    sink.relation(&relation).await?;
    let fmt_opt = if self.cfg.binary {
      " WITH (FORMAT binary)"
    } else {
      ""
    };
    let projection = col_name_li.join(", ");
    let copy_sql = match row_filter.predicate() {
      Some(where_sql) => format!(
        "COPY (SELECT {projection} FROM {}.{} WHERE {where_sql}) TO STDOUT{fmt_opt}",
        quote_ident(schema),
        quote_ident(table),
      ),
      None => format!(
        "COPY {}.{} ({projection}) TO STDOUT{fmt_opt}",
        quote_ident(schema),
        quote_ident(table),
      ),
    };
    sink.set_session_replication_role(true).await?;
    let mut batch = CopyBatch::begin(sink).await?;
    let mut body = copy_sql.into_bytes();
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

    let mut applied_cnt = 0_u64;
    let mut is_binary_stream = self.cfg.binary;
    let mut bin_parser = BinaryCopyParser::new();
    let mut bin_buf = Vec::new();
    let mut text_parser = TextCopyParser::new();
    let mut text_buf = Vec::new();
    let col_cnt = relation.col_li.len();

    let mut err_msg: Option<String> = None;
    let copy_res: Result<()> = async {
      loop {
        let Some(frame) = self
          .client
          .stream_mut()
          .read_frame()
          .await
          .map_err(|err| Error::Backend(err.to_string()))?
        else {
          return Err(Error::Protocol("COPY stream ended unexpectedly".into()));
        };
        match frame.tag {
          b'H' if err_msg.is_none() => {
            if let Some(&mode) = frame.body.first() {
              is_binary_stream = mode != 0;
            }
          }
          b'd' if err_msg.is_none() => {
            if is_binary_stream {
              bin_buf.extend_from_slice(frame.body);
              applied_cnt = applied_cnt.saturating_add(
                bin_parser
                  .drain(&mut bin_buf, col_cnt, &relation, sink, &mut batch)
                  .await?,
              );
            } else {
              text_buf.extend_from_slice(frame.body);
              applied_cnt = applied_cnt.saturating_add(
                text_parser
                  .drain(&mut text_buf, col_cnt, &relation, sink, &mut batch)
                  .await?,
              );
            }
          }
          b'c' if err_msg.is_none() => {
            if is_binary_stream {
              if !bin_parser.is_complete() || !bin_buf.is_empty() {
                return Err(Error::Protocol("truncated binary COPY stream".into()));
              }
            } else if !text_buf.is_empty() {
              applied_cnt = applied_cnt.saturating_add(
                text_parser
                  .finish_line(&mut text_buf, col_cnt, &relation, sink, &mut batch)
                  .await?,
              );
            }
          }
          b'C' | b'T' | b'N' | b'S' | b'A' => {}
          b'Z' => {
            return match err_msg {
              Some(msg) => Err(Error::Protocol(msg)),
              None => Ok(()),
            };
          }
          b'E' => err_msg = Some(error_text(frame.body)),
          // CopyOutResponse, CopyDone and the row/command trailers may still
          // arrive after the publisher reported an error.
          b'H' | b'c' => {}
          tag => {
            return Err(Error::Protocol(format!(
              "unexpected message 0x{tag:02x} during COPY"
            )));
          }
        }
      }
    }
    .await;
    match copy_res {
      Ok(()) => {
        batch.finish(sink).await?;
        Ok(applied_cnt)
      }
      Err(err) => {
        let _ = sink.abort().await;
        Err(err)
      }
    }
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
      Err(err) => Err(err),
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

/// Parses an `int2vector` text value into attribute numbers.
fn parse_int2vector(raw: &[u8]) -> CoreResult<Vec<i16>, String> {
  let text = from_utf8(raw).map_err(|_| String::from("attrs is not UTF-8"))?;
  let trimmed = text.trim();
  let body = trimmed
    .strip_prefix('{')
    .and_then(|value| value.strip_suffix('}'))
    .unwrap_or(trimmed);
  let mut out = Vec::new();
  for part in body.split(|ch: char| ch.is_whitespace() || ch == ',') {
    if part.is_empty() {
      continue;
    }
    let attnum = part
      .parse::<i16>()
      .map_err(|_| format!("invalid attribute number {part}"))?;
    if attnum <= 0 {
      return Err(format!("invalid attribute number {part}"));
    }
    out.push(attnum);
  }
  Ok(out)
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
