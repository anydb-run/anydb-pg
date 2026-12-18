use super::*;

/// `pg_stat_subscription` rows.
pub(super) fn stat_subscription_row_li<S: MetaSource>(
  source: &S,
  ctx: &SysContext,
  scope_li: &[Scope],
) -> Vec<Row> {
  let mut row_li = Vec::new();
  for &scope in scope_li {
    for subscription in source.subscription_li(scope.org, scope.db) {
      if !subscription.active {
        continue;
      }
      row_li.push(vec![
        datum::oid(subscription.oid),
        datum::text(subscription.name.as_str()),
        datum::text("apply"),
        datum::int(i64::from(subscription.worker_pid)),
        OwnedDatum::Null,
        OwnedDatum::Null,
        datum::text(pg_lsn_text(subscription.received_lsn)),
        datum::int(sec_micros(ctx.now_ts)),
        datum::int(sec_micros(ctx.now_ts)),
        datum::text(pg_lsn_text(subscription.latest_end_lsn)),
        datum::int(sec_micros(ctx.now_ts)),
      ]);
    }
  }
  row_li
}

/// Renders a replication LSN in PostgreSQL `pg_lsn` text form.
pub(super) fn pg_lsn_text(lsn: u64) -> String {
  format!("{:X}/{:X}", lsn >> 32, lsn & 0xFFFF_FFFF)
}

/// Cluster-wide `pg_stat_replication` rows visible to the session.
pub(super) fn replication_row_li<S: MetaSource>(source: &S, ctx: &SysContext) -> Vec<Row> {
  let clamp = ctx.session.clamp();
  // A WAL sender carries no database id of its own, so a database-scoped
  // session resolves it through the live backend evidence of the same pid.
  let activity_li = source.activity_li();
  source
    .replication_li()
    .into_iter()
    .filter(|item| clamp.org.is_none_or(|org| org == item.org_id))
    .filter(|item| {
      clamp.db.is_none_or(|db| {
        // A sender without backend evidence cannot be attributed to another
        // database, so it stays visible; one attached to a sibling database is
        // hidden from a database-scoped session.
        activity_li
          .iter()
          .find(|activity| activity.pid == item.pid)
          .is_none_or(|activity| activity.db_id == db)
      })
    })
    .map(replication_meta_row)
    .collect()
}

fn replication_meta_row(item: ReplicationMeta) -> Row {
  vec![
    datum::int(i64::from(item.pid)),
    datum::oid(item.usesysid),
    datum::text(item.usename),
    datum::text(item.application_name),
    item.client_addr.map_or(OwnedDatum::Null, datum::text),
    item.client_hostname.map_or(OwnedDatum::Null, datum::text),
    item
      .client_port
      .map_or(OwnedDatum::Null, |port| datum::int(i64::from(port))),
    datum::int(sec_micros(item.backend_start)),
    item.backend_xmin.map_or(OwnedDatum::Null, datum::oid),
    datum::text(item.state),
    item
      .sent_lsn
      .map_or(OwnedDatum::Null, |lsn| datum::text(pg_lsn_text(lsn))),
    item
      .write_lsn
      .map_or(OwnedDatum::Null, |lsn| datum::text(pg_lsn_text(lsn))),
    item
      .flush_lsn
      .map_or(OwnedDatum::Null, |lsn| datum::text(pg_lsn_text(lsn))),
    item
      .replay_lsn
      .map_or(OwnedDatum::Null, |lsn| datum::text(pg_lsn_text(lsn))),
    item
      .write_lag
      .map_or(OwnedDatum::Null, |lag| datum::text(interval_text(lag))),
    item
      .flush_lag
      .map_or(OwnedDatum::Null, |lag| datum::text(interval_text(lag))),
    item
      .replay_lag
      .map_or(OwnedDatum::Null, |lag| datum::text(interval_text(lag))),
    datum::int(i64::from(item.sync_priority)),
    datum::text(item.sync_state),
    item
      .reply_time
      .map_or(OwnedDatum::Null, |second| datum::int(sec_micros(second))),
  ]
}

/// Renders microsecond lag as a PostgreSQL `interval` text literal.
fn interval_text(micros: i64) -> String {
  let sign = if micros < 0 { "-" } else { "" };
  let abs = micros.unsigned_abs();
  let second = abs / 1_000_000;
  let fraction = abs % 1_000_000;
  format!(
    "{sign}{:02}:{:02}:{:02}.{fraction:06}",
    second / 3600,
    (second / 60) % 60,
    second % 60
  )
}

/// One `pg_depend` row per index that backs a primary-key or unique constraint.
pub(super) fn depend_row_li<S: MetaSource>(
  source: &S,
  ctx: &SysContext,
  scope_li: &[Scope],
) -> Vec<Row> {
  let mut row_li = Vec::new();
  let oid_map = cached_oid_map(ctx, source);
  for scope in scope_li {
    let mut table_index = 0;
    while let Some(table) = source.table_at(scope.org, scope.db, table_index) {
      let index_li = effective_index_li(&table, &oid_map);
      for constraint in &table.meta.constraint_li {
        if !matches!(
          constraint.kind,
          ConstraintKind::PrimaryKey | ConstraintKind::Unique
        ) {
          continue;
        }
        let con_oid = constraint.pg_oid.get();
        let index_oid = index_li
          .iter()
          .find(|(index, _)| {
            index.name.as_str() == constraint.name.as_str()
              || (index.unique
                && !constraint.col_li.is_empty()
                && index.key_col_li == constraint.col_li)
          })
          .map(|(index, _)| index.pg_oid);
        let Some(index_oid) = index_oid else {
          continue;
        };
        row_li.push(vec![
          datum::oid(1_259),
          datum::oid(index_oid),
          datum::int(0),
          datum::oid(2_606),
          datum::oid(con_oid),
          datum::int(0),
          datum::text("i"),
        ]);
      }
      table_index += 1;
    }
  }
  row_li
}

/// One `pg_statio_all_sequences` row per visible sequence.
pub(super) fn statio_sequence_row_li<S: MetaSource>(source: &S, ctx: &SysContext) -> Vec<Row> {
  let mut row_li = Vec::new();
  for (org, db) in ctx.scope_li(source) {
    let scope = Scope { org, db };
    let mut index = 0;
    while let Some(sequence) = source.sequence_at(org, db, index) {
      row_li.push(vec![
        datum::oid(sequence_oid(&sequence)),
        datum::text(schema_name_for(source, scope, sequence.schema_id)),
        datum::text(sequence.name.as_str()),
        datum::int(0),
        datum::int(0),
      ]);
      index += 1;
    }
  }
  row_li
}

/// One `information_schema.sequences` row carrying the sequence's real
/// boundary and step parameters as text, like the SQL standard view.
pub(super) fn info_sequence_row<S: MetaSource>(
  source: &S,
  ctx: &SysContext,
  scope: Scope,
  sequence: &SequenceMeta,
) -> Row {
  vec![
    datum::text(ctx.session.db_name.clone()),
    datum::text(schema_name_for(source, scope, sequence.schema_id)),
    datum::text(sequence.name.as_str()),
    datum::text("bigint"),
    datum::int(64),
    datum::int(2),
    datum::int(0),
    datum::text(sequence.start.to_string()),
    datum::text(sequence.min_value.to_string()),
    datum::text(sequence.max_value.to_string()),
    datum::text(sequence.increment.to_string()),
    datum::text(if sequence.cycle { "YES" } else { "NO" }),
  ]
}

/// One foreign-key trigger row of `information_schema.triggers`.
pub(super) fn info_fk_trigger_row(
  ctx: &SysContext,
  schema: &str,
  table: &str,
  fk_name: &str,
  event: &str,
  order: i64,
) -> Row {
  vec![
    datum::text(ctx.session.db_name.clone()),
    datum::text(schema),
    datum::text(format!("RI_ConstraintTrigger_{fk_name}_{order}")),
    datum::text(event),
    datum::text(ctx.session.db_name.clone()),
    datum::text(schema),
    datum::text(table),
    datum::int(order),
    OwnedDatum::Null,
    datum::text("RI_FKey_check()"),
    datum::text("ROW"),
    datum::text("AFTER"),
    OwnedDatum::Null,
    OwnedDatum::Null,
    OwnedDatum::Null,
    OwnedDatum::Null,
    datum::int(sec_micros(ctx.now_ts)),
  ]
}

/// One user-trigger row of `information_schema.triggers`.
pub(super) fn info_user_trigger_row(
  ctx: &SysContext,
  schema: &str,
  table: &str,
  trigger: &TriggerMeta,
  event: &str,
) -> Row {
  let timing = match trigger.timing {
    'B' => "BEFORE",
    'I' => "INSTEAD OF",
    _ => "AFTER",
  };
  vec![
    datum::text(ctx.session.db_name.clone()),
    datum::text(schema),
    datum::text(trigger.name.as_str()),
    datum::text(event),
    datum::text(ctx.session.db_name.clone()),
    datum::text(schema),
    datum::text(table),
    datum::int(1),
    trigger
      .when_expr
      .as_ref()
      .map_or(OwnedDatum::Null, |text| datum::text(text.as_str())),
    datum::text(trigger_action_statement(&trigger.function)),
    datum::text(if trigger.for_each_row {
      "ROW"
    } else {
      "STATEMENT"
    }),
    datum::text(timing),
    trigger
      .old_table
      .as_ref()
      .map_or(OwnedDatum::Null, |name| datum::text(name.as_str())),
    trigger
      .new_table
      .as_ref()
      .map_or(OwnedDatum::Null, |name| datum::text(name.as_str())),
    OwnedDatum::Null,
    OwnedDatum::Null,
    datum::int(sec_micros(ctx.now_ts)),
  ]
}

pub(super) fn stat_database_row<S: MetaSource>(
  scan: &VirtualSysTableScan<'_, S>,
  scope: Scope,
  counter: &UsageCounter,
) -> Row {
  vec![
    datum::oid(database_oid(scan.source, scope)),
    datum::text(database_name(scan.source, scope)),
    datum::int(1),
    datum::int(counter.txn_commit_cnt as i64),
    datum::int(counter.txn_rollback_cnt as i64),
    datum::int(counter.kv_read_byte as i64),
    datum::int(counter.kv_read_byte as i64),
    datum::int(counter.row_read_cnt as i64),
    datum::int(counter.row_read_cnt as i64),
    datum::int(counter.row_write_cnt as i64),
    datum::int(0),
    datum::int(0),
    datum::int(0),
    datum::int(0),
    datum::int(0),
    datum::int(0),
    OwnedDatum::Null,
    OwnedDatum::Null,
    datum::float(0.0),
    datum::float(0.0),
    datum::float(counter.active_ms as f64),
    datum::float(counter.active_ms as f64),
    datum::float(0.0),
    datum::int(1),
    datum::int(0),
    datum::int(0),
    datum::int(0),
    OwnedDatum::Null,
  ]
}

pub(super) fn info_schema_data_type(sql_type: SqlType) -> &'static str {
  match sql_type {
    SqlType::Int2 => "smallint",
    SqlType::Int4 => "integer",
    SqlType::Int8 => "bigint",
    SqlType::Bool => "boolean",
    SqlType::Float4 => "real",
    SqlType::Float8 => "double precision",
    SqlType::Varchar => "character varying",
    SqlType::Bpchar => "character",
    SqlType::Timestamp => "timestamp without time zone",
    SqlType::TimestampTz => "timestamp with time zone",
    SqlType::Time => "time without time zone",
    SqlType::TimeTz => "time with time zone",
    SqlType::AnyArray => "ARRAY",
    other => other.name(),
  }
}

/// Collation OID of a column type; non-collatable types expose `0`.
pub(super) fn collation_oid(sql_type: SqlType) -> u32 {
  match sql_type {
    SqlType::Text | SqlType::Varchar | SqlType::Bpchar | SqlType::Name => 100,
    _ => 0,
  }
}

/// `information_schema.triggers.action_statement` without doubled parentheses.
pub(super) fn trigger_action_statement(function: &str) -> String {
  if function.ends_with(')') {
    format!("EXECUTE FUNCTION {function}")
  } else {
    format!("EXECUTE FUNCTION {function}()")
  }
}
