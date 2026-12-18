use super::*;

pub(super) fn activity_row<S: MetaSource>(source: &S, ctx: &SysContext) -> Row {
  let scope = Scope {
    org: ctx.session.org_id,
    db: ctx.session.db_id,
  };
  vec![
    datum::oid(database_oid(source, scope)),
    datum::text(ctx.session.db_name.clone()),
    datum::int(i64::from(ctx.backend_pid)),
    OwnedDatum::Null,
    datum::oid(ctx.session.role_id.get() as u32),
    datum::text(ctx.session.user_name.clone()),
    datum::text(
      ctx
        .setting_li
        .iter()
        .find(|(name, _)| name == "application_name")
        .map_or("", |(_, value)| value.as_str()),
    ),
    OwnedDatum::Null,
    OwnedDatum::Null,
    OwnedDatum::Null,
    datum::int(sec_micros(ctx.now_ts)),
    OwnedDatum::Null,
    datum::int(sec_micros(ctx.now_ts)),
    datum::int(sec_micros(ctx.now_ts)),
    OwnedDatum::Null,
    OwnedDatum::Null,
    datum::text("active"),
    OwnedDatum::Null,
    OwnedDatum::Null,
    OwnedDatum::Null,
    datum::text(""),
    datum::text("client backend"),
  ]
}

/// Cluster-wide `pg_stat_activity` rows, falling back to this backend when the
/// source reports no live sessions.
pub(super) fn activity_row_li<S: MetaSource>(source: &S, ctx: &SysContext) -> Vec<Row> {
  let mut row_li: Vec<Row> = source
    .activity_li()
    .into_iter()
    .filter(|item| ctx.session.admits(item.org_id, item.db_id))
    .map(activity_meta_row)
    .collect();
  if row_li.is_empty() {
    row_li.push(activity_row(source, ctx));
  }
  row_li
}

fn activity_meta_row(item: ActivityMeta) -> Row {
  vec![
    datum::oid(item.datid),
    datum::text(item.datname),
    datum::int(i64::from(item.pid)),
    item
      .leader_pid
      .map_or(OwnedDatum::Null, |pid| datum::int(i64::from(pid))),
    datum::oid(item.usesysid),
    datum::text(item.usename),
    datum::text(item.application_name),
    item.client_addr.map_or(OwnedDatum::Null, datum::text),
    item.client_hostname.map_or(OwnedDatum::Null, datum::text),
    item
      .client_port
      .map_or(OwnedDatum::Null, |port| datum::int(i64::from(port))),
    datum::int(sec_micros(item.backend_start)),
    item
      .xact_start
      .map_or(OwnedDatum::Null, |second| datum::int(sec_micros(second))),
    item
      .query_start
      .map_or(OwnedDatum::Null, |second| datum::int(sec_micros(second))),
    item
      .state_change
      .map_or(OwnedDatum::Null, |second| datum::int(sec_micros(second))),
    item.wait_event_type.map_or(OwnedDatum::Null, datum::text),
    item.wait_event.map_or(OwnedDatum::Null, datum::text),
    datum::text(item.state),
    item.backend_xid.map_or(OwnedDatum::Null, datum::oid),
    item.backend_xmin.map_or(OwnedDatum::Null, datum::oid),
    item.query_id.map_or(OwnedDatum::Null, datum::int),
    datum::text(item.query),
    datum::text(item.backend_type),
  ]
}
