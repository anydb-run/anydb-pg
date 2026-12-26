//! Publication table discovery and initial snapshot `COPY` synchronization.

use core::{
  result::Result as CoreResult,
  str::{FromStr, from_utf8},
};

use anydb_base::cold_stack;
use anydb_pg_proto::{COLUMN_FLAG_PART_OF_KEY, PgLsn, quote_ident};
use ihash::{HashSet, HashSetExt};

use super::{PgReplSubscriber, PublishedRowFilter, PublishedTable, SlotCreated};
use crate::{
  error::{Error, Result},
  subscriber::{
    copy::{BinaryCopyParser, CopyBatch, TextCopyParser},
    decode::{InboundColumn, InboundRelation, InboundSink, error_text, resolve_wire_type, text},
  },
};

impl PgReplSubscriber {
  /// Reads one logical slot's consistent point and reusable exported snapshot.
  ///
  /// Stock PostgreSQL returns three columns for `READ_REPLICATION_SLOT`; an
  /// embedded publisher appends the exported snapshot name when it is still
  /// live. Callers use the snapshot to align a prebuilt-slot initial copy with
  /// the slot's consistent point and fall back to a fresh slot when absent.
  pub async fn read_slot_snapshot(&mut self, slot_name: &str) -> Result<(u64, Option<String>)> {
    let query = format!("READ_REPLICATION_SLOT {}", quote_ident(slot_name));
    let row_li = self.query(&query).await?;
    let row = row_li
      .first()
      .ok_or_else(|| Error::Protocol("READ_REPLICATION_SLOT returned no row".into()))?;
    let consistent_point =
      PgLsn::from_str(&text(row.get(1).and_then(Option::as_deref), "restart_lsn")?)
        .map_err(|_| Error::Protocol("invalid restart_lsn".into()))?
        .as_u64();
    let snapshot_name = match row.get(3) {
      Some(Some(raw)) => Some(text(Some(raw), "snapshot_name")?),
      _ => None,
    };
    Ok((consistent_point, snapshot_name))
  }

  /// Imports one exported snapshot into the already-open snapshot transaction.
  pub async fn import_snapshot(&mut self, snapshot_name: &str) -> Result<()> {
    let escaped = snapshot_name.replace('\'', "''");
    self
      .query(&format!("SET TRANSACTION SNAPSHOT '{escaped}'"))
      .await
      .map(|_| ())
  }

  /// Opens a repeatable-read transaction pinned to one exported snapshot.
  pub async fn begin_imported_snapshot_txn(&mut self, snapshot_name: &str) -> Result<()> {
    self.begin_snapshot_txn().await?;
    if let Err(err) = self.import_snapshot(snapshot_name).await {
      let _ = self.abort_snapshot_txn().await;
      return Err(err);
    }
    Ok(())
  }

  /// Creates the remote logical slot with an exported snapshot and imports
  /// that exact snapshot into the already-open snapshot transaction.
  ///
  /// The slot's consistent point and every initial `COPY` then read the same
  /// timestamp `T2`, so rows committed between `BEGIN` and slot creation are
  /// neither lost nor replayed twice.
  pub async fn create_exported_slot_use_snapshot(
    &mut self,
    slot_name: &str,
  ) -> Result<SlotCreated> {
    let query = format!(
      "CREATE_REPLICATION_SLOT {} LOGICAL pgoutput (SNAPSHOT 'export')",
      quote_ident(slot_name),
    );
    let row_li = self.query(&query).await?;
    let row = row_li
      .first()
      .ok_or_else(|| Error::Protocol("CREATE_REPLICATION_SLOT returned no row".into()))?;
    let created = SlotCreated {
      slot_name: text(row.first().and_then(Option::as_deref), "slot_name")?,
      consistent_point: PgLsn::from_str(&text(
        row.get(1).and_then(Option::as_deref),
        "consistent_point",
      )?)
      .map_err(|_| Error::Protocol("invalid consistent_point".into()))?
      .as_u64(),
    };
    let snapshot = text(row.get(2).and_then(Option::as_deref), "snapshot_name")?;
    let escaped = snapshot.replace('\'', "''");
    self
      .query(&format!("SET TRANSACTION SNAPSHOT '{escaped}'"))
      .await?;
    Ok(created)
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
  #[inline(never)]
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
    let meta_row_li = cold_stack(self.query(&meta_sql)).await?;
    if meta_row_li.is_empty() {
      return Ok(0);
    }
    let rel_id = text(meta_row_li[0].first().and_then(Option::as_deref), "c.oid")?
      .parse::<u32>()
      .map_err(|_| Error::Protocol("invalid remote relation oid".into()))?;
    let replica_identity = match meta_row_li[0].get(1).and_then(Option::as_deref) {
      Some([ident @ (b'd' | b'n' | b'f' | b'i')]) => *ident,
      _ => return Err(Error::Protocol("invalid remote relreplident".into())),
    };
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
      match cold_stack(self.fetch_published_attnum_li(schema, table, rel_id)).await? {
        None => meta_col_li.into_iter().map(|(_, col)| col).collect(),
        Some(attnum_li) => {
          let meta_set: HashSet<i16> = meta_col_li.iter().map(|(attnum, _)| *attnum).collect();
          let mut seen = HashSet::with_capacity(attnum_li.len());
          for &attnum in &attnum_li {
            if !seen.insert(attnum) {
              return Err(Error::Protocol(format!(
                "publication metadata for {schema}.{table} repeats attribute {attnum}"
              )));
            }
            if !meta_set.contains(&attnum) {
              return Err(Error::Protocol(format!(
                "publication metadata for {schema}.{table} references missing attribute {attnum}"
              )));
            }
          }
          meta_col_li
            .into_iter()
            .filter(|(attnum, _)| seen.contains(attnum))
            .map(|(_, col)| col)
            .collect()
        }
      };
    if col_li.is_empty() {
      return Err(Error::Protocol(format!(
        "publication column list for {schema}.{table} is empty"
      )));
    }
    let col_name_li: Vec<String> = col_li.iter().map(|col| quote_ident(&col.name)).collect();
    let relation = InboundRelation {
      rel_id,
      nspname: schema.to_owned(),
      relname: table.to_owned(),
      replica_identity,
      col_li,
    };
    cold_stack(sink.relation(&relation)).await?;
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
    cold_stack(sink.set_session_replication_role(true)).await?;
    let mut batch = cold_stack(CopyBatch::begin(sink)).await?;
    let mut body = copy_sql.into_bytes();
    body.push(0);

    let mut applied_cnt = 0_u64;
    let mut is_binary_stream = self.cfg.binary;
    let mut bin_parser = BinaryCopyParser::new();
    let mut bin_buf = Vec::new();
    let mut text_parser = TextCopyParser::new();
    let mut text_buf = Vec::new();
    let col_cnt = relation.col_li.len();

    let mut err_msg: Option<String> = None;
    let copy_res: Result<()> = cold_stack(async {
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
    })
    .await;
    match copy_res {
      Ok(()) => {
        cold_stack(batch.finish(sink)).await?;
        Ok(applied_cnt)
      }
      Err(err) => Err(Error::with_abort(err, cold_stack(sink.abort()).await)),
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
