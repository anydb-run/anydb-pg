use super::*;

/// Builds one information-schema row by column name, filling unspecified
/// non-null columns with their type default.
pub(super) fn named_row(schema: &str, name: &str, item_li: &[(&str, OwnedDatum)]) -> Row {
  let Some(spec) = relation_in(schema, name) else {
    return Vec::new();
  };
  spec
    .col_li
    .iter()
    .map(|column| {
      if let Some((_, value)) = item_li.iter().find(|(key, _)| *key == column.name) {
        return value.clone();
      }
      if column.not_null {
        default_datum(column.sql_type)
      } else {
        OwnedDatum::Null
      }
    })
    .collect()
}

pub(super) fn default_datum(sql_type: SqlType) -> OwnedDatum {
  match sql_type {
    SqlType::Bool => OwnedDatum::Bool(false),
    SqlType::Float4 | SqlType::Float8 => datum::float(0.0),
    SqlType::Numeric => datum::numeric_u128(0),
    SqlType::Oid
    | SqlType::Regclass
    | SqlType::Regtype
    | SqlType::Regproc
    | SqlType::Xid
    | SqlType::Cid => datum::oid(0),
    SqlType::Int2 | SqlType::Int4 | SqlType::Int8 => datum::int(0),
    _ => datum::text(""),
  }
}

/// One `information_schema.key_column_usage` row.
pub(super) fn info_key_column_row(
  ctx: &SysContext,
  schema: &str,
  table: &TableSnapshot,
  constraint: &ConstraintMeta,
  column: &anydb_catalog::ColumnMeta,
  ordinal: usize,
) -> Row {
  named_row(
    INFORMATION_SCHEMA,
    "key_column_usage",
    &[
      ("constraint_catalog", datum::text(&ctx.session.db_name)),
      ("constraint_schema", datum::text(schema)),
      ("constraint_name", datum::text(constraint.name.as_str())),
      ("table_catalog", datum::text(&ctx.session.db_name)),
      ("table_schema", datum::text(schema)),
      ("table_name", datum::text(table.meta.name.as_str())),
      ("column_name", datum::text(column.name.as_str())),
      ("ordinal_position", datum::int((ordinal + 1) as i64)),
    ],
  )
}

/// One `information_schema.referential_constraints` row.
pub(super) fn info_referential_row<S: MetaSource>(
  source: &S,
  ctx: &SysContext,
  scope: Scope,
  table: &TableSnapshot,
  fk: &anydb_plan::ForeignKey,
) -> Option<Row> {
  let schema = schema_name_for(source, scope, table.meta.schema_id);
  let ref_schema_id = fk
    .ref_schema
    .as_ref()
    .and_then(|name| {
      let mut index = 0;
      while let Some(candidate) = source.schema_at(scope.org, scope.db, index) {
        if candidate.name.as_str().eq_ignore_ascii_case(name.as_str()) {
          return Some(candidate.schema_id);
        }
        index += 1;
      }
      None
    })
    .unwrap_or(table.meta.schema_id);
  let ref_table =
    source.table_by_name(scope.org, scope.db, ref_schema_id, fk.ref_table.as_str())?;
  let ref_schema = schema_name_for(source, scope, ref_schema_id);
  let unique = ref_table
    .meta
    .constraint_li
    .iter()
    .find(|constraint| {
      matches!(
        constraint.kind,
        ConstraintKind::PrimaryKey | ConstraintKind::Unique
      )
    })
    .map_or_else(String::new, |constraint| constraint.name.to_string());
  Some(named_row(
    INFORMATION_SCHEMA,
    "referential_constraints",
    &[
      ("constraint_catalog", datum::text(&ctx.session.db_name)),
      ("constraint_schema", datum::text(schema.as_str())),
      ("constraint_name", datum::text(fk.name.as_str())),
      (
        "unique_constraint_catalog",
        datum::text(&ctx.session.db_name),
      ),
      ("unique_constraint_schema", datum::text(ref_schema)),
      ("unique_constraint_name", datum::text(unique)),
      ("match_option", datum::text("NONE")),
      ("update_rule", datum::text("NO ACTION")),
      ("delete_rule", datum::text("NO ACTION")),
    ],
  ))
}

pub(super) fn schema_name_by_pg_oid<S: MetaSource>(source: &S, scope: Scope, oid: u32) -> String {
  let mut index = 0;
  while let Some(schema) = source.schema_at(scope.org, scope.db, index) {
    if schema_pg_oid(schema.schema_id) == oid {
      return schema.name.to_string();
    }
    index += 1;
  }
  String::from(PG_CATALOG)
}

pub(super) struct RoutineInfo<'a> {
  pub(super) db_name: &'a str,
  pub(super) schema: &'a str,
  pub(super) oid: u32,
  pub(super) name: &'a str,
  pub(super) kind: char,
  pub(super) data_type: &'a str,
  pub(super) src: &'a str,
  pub(super) language: &'a str,
  pub(super) volatile: char,
  pub(super) is_null_call: bool,
}

pub(super) fn routine_info_row(info: RoutineInfo<'_>) -> Row {
  let oid_text = info.oid.to_string();
  named_row(
    INFORMATION_SCHEMA,
    "routines",
    &[
      ("specific_catalog", datum::text(info.db_name)),
      ("specific_schema", datum::text(info.schema)),
      ("specific_name", datum::text(oid_text.as_str())),
      ("routine_catalog", datum::text(info.db_name)),
      ("routine_schema", datum::text(info.schema)),
      ("routine_name", datum::text(info.name)),
      (
        "routine_type",
        datum::text(if info.kind == 'p' {
          "PROCEDURE"
        } else {
          "FUNCTION"
        }),
      ),
      ("data_type", datum::text(info.data_type)),
      ("routine_body", datum::text("EXTERNAL")),
      ("routine_definition", datum::text(info.src)),
      ("external_language", datum::text(info.language)),
      (
        "is_deterministic",
        datum::text(if info.volatile == 'i' { "YES" } else { "NO" }),
      ),
      ("sql_data_access", datum::text("READS")),
      (
        "is_null_call",
        datum::text(if info.is_null_call { "YES" } else { "NO" }),
      ),
      ("schema_level_routine", datum::text("YES")),
      ("security_type", datum::text("INVOKER")),
    ],
  )
}

pub(super) fn parameter_info_row(
  db_name: &str,
  schema: &str,
  oid: u32,
  ordinal: usize,
  name: Option<&str>,
  data_type: &str,
) -> Row {
  let oid_text = oid.to_string();
  let mut item_li = vec![
    ("specific_catalog", datum::text(db_name)),
    ("specific_schema", datum::text(schema)),
    ("specific_name", datum::text(oid_text.as_str())),
    ("ordinal_position", datum::int(ordinal as i64)),
    ("parameter_mode", datum::text("IN")),
    ("is_result", datum::text("NO")),
    ("as_locator", datum::text("NO")),
    ("data_type", datum::text(data_type)),
  ];
  if let Some(name) = name {
    item_li.push(("parameter_name", datum::text(name)));
  }
  named_row(INFORMATION_SCHEMA, "parameters", &item_li)
}

pub(super) fn constraint_kind_name(kind: ConstraintKind) -> &'static str {
  match kind {
    ConstraintKind::Check => "CHECK",
    ConstraintKind::ForeignKey => "FOREIGN KEY",
    ConstraintKind::PrimaryKey => "PRIMARY KEY",
    ConstraintKind::Unique => "UNIQUE",
    ConstraintKind::Trigger => "TRIGGER",
    ConstraintKind::Exclusion => "EXCLUDE",
    ConstraintKind::NotNull => "NOT NULL",
  }
}

/// Number of rows a full scan yields, used by tests.
pub fn count_row<S: MetaSource>(
  spec: &'static RelationSpec,
  source: &S,
  ctx: &SysContext,
) -> usize {
  VirtualSysTableScan::new(spec, source, ctx, Lookup::none())
    .collect()
    .len()
}

/// Builds a billing scan for one OID.
pub fn billing_scan<'s, S: MetaSource>(
  oid: u32,
  source: &'s S,
  ctx: &'s SysContext,
) -> Option<VirtualSysTableScan<'s, S>> {
  let spec = relation_by_oid(oid)?;
  Some(VirtualSysTableScan::new(spec, source, ctx, Lookup::none()))
}

pub(super) fn gssapi_row(ctx: &SysContext) -> Row {
  vec![
    datum::int(i64::from(ctx.backend_pid)),
    datum::boolean(false),
    OwnedDatum::Null,
    datum::boolean(false),
    datum::boolean(false),
  ]
}

pub(super) fn ssl_row(ctx: &SysContext) -> Row {
  vec![
    datum::int(i64::from(ctx.backend_pid)),
    datum::boolean(false),
    OwnedDatum::Null,
    OwnedDatum::Null,
    OwnedDatum::Null,
    OwnedDatum::Null,
    OwnedDatum::Null,
    OwnedDatum::Null,
  ]
}

/// `pg_stat_subscription_stats` is empty until a subscription records errors.
pub(super) fn subscription_stats_row_li<S: MetaSource>(_source: &S, _ctx: &SysContext) -> Vec<Row> {
  Vec::new()
}

/// Renders a PostgreSQL text array literal.
pub(super) fn text_array_literal(item_li: &[String]) -> String {
  let mut out = String::from("{");
  for (idx, item) in item_li.iter().enumerate() {
    if idx != 0 {
      out.push(',');
    }
    out.push('"');
    out.push_str(&item.replace('\\', "\\\\").replace('"', "\\\""));
    out.push('"');
  }
  out.push('}');
  out
}

/// Resolves one relation OID by schema and table name.
pub(super) fn table_oid_by_name<S: MetaSource>(
  source: &S,
  scope: Scope,
  schema: &str,
  name: &str,
) -> u32 {
  let mut index = 0;
  while let Some(table) = source.table_at(scope.org, scope.db, index) {
    if table.meta.name.as_str() == name
      && schema_name_for(source, scope, table.meta.schema_id) == schema
    {
      return table.meta.pg_oid;
    }
    index += 1;
  }
  0
}

/// `pg_publication` rows.
pub(super) fn publication_row_li<S: MetaSource>(source: &S, scope_li: &[Scope]) -> Vec<Row> {
  let mut row_li = Vec::new();
  for &scope in scope_li {
    for publication in source.publication_li(scope.org, scope.db) {
      row_li.push(vec![
        datum::oid(publication.oid),
        datum::text(publication.name),
        datum::oid(publication.owner_oid),
        datum::boolean(publication.all_tables),
        datum::boolean(true),
        datum::boolean(true),
        datum::boolean(true),
        datum::boolean(true),
        datum::boolean(false),
        datum::text("n"),
      ]);
    }
  }
  row_li
}

/// `pg_publication_tables` rows.
pub(super) fn publication_table_row_li<S: MetaSource>(source: &S, scope_li: &[Scope]) -> Vec<Row> {
  let mut row_li = Vec::new();
  for &scope in scope_li {
    for publication in source.publication_li(scope.org, scope.db) {
      if publication.all_tables {
        let mut table_index = 0;
        while let Some(table) = source.table_at(scope.org, scope.db, table_index) {
          row_li.push(vec![
            datum::text(publication.name.as_str()),
            datum::text(schema_name_for(source, scope, table.meta.schema_id)),
            datum::text(table.meta.name.as_str()),
            OwnedDatum::Null,
            OwnedDatum::Null,
            datum::text("n"),
          ]);
          table_index += 1;
        }
        continue;
      }
      for table in &publication.table_li {
        row_li.push(vec![
          datum::text(publication.name.as_str()),
          datum::text(table.schema.as_str()),
          datum::text(table.name.as_str()),
          table
            .attnames
            .as_ref()
            .map_or(OwnedDatum::Null, |value| datum::text(value.as_str())),
          table
            .rowfilter
            .as_ref()
            .map_or(OwnedDatum::Null, |value| datum::text(value.as_str())),
          datum::text("n"),
        ]);
      }
    }
  }
  row_li
}

/// `pg_publication_rel` rows.
pub(super) fn publication_rel_row_li<S: MetaSource>(source: &S, scope_li: &[Scope]) -> Vec<Row> {
  let mut row_li = Vec::new();
  for &scope in scope_li {
    for publication in source.publication_li(scope.org, scope.db) {
      for (slot, table) in publication.table_li.iter().enumerate() {
        row_li.push(vec![
          datum::oid(
            publication
              .oid
              .saturating_add(slot as u32)
              .saturating_add(1),
          ),
          datum::oid(publication.oid),
          datum::oid(table_oid_by_name(source, scope, &table.schema, &table.name)),
          OwnedDatum::Null,
          datum::text(""),
        ]);
      }
    }
  }
  row_li
}

/// `pg_subscription` rows.
pub(super) fn subscription_row_li<S: MetaSource>(source: &S, scope_li: &[Scope]) -> Vec<Row> {
  let mut row_li = Vec::new();
  for &scope in scope_li {
    let datoid = database_oid(source, scope);
    for subscription in source.subscription_li(scope.org, scope.db) {
      row_li.push(vec![
        datum::oid(subscription.oid),
        datum::oid(datoid),
        datum::text("0/0"),
        datum::text(subscription.name.as_str()),
        datum::oid(subscription.owner_oid),
        datum::boolean(subscription.enabled),
        datum::boolean(subscription.binary),
        datum::text("f"),
        datum::text("d"),
        datum::boolean(false),
        datum::boolean(true),
        datum::boolean(false),
        datum::boolean(false),
        datum::text(subscription.conninfo.as_str()),
        subscription
          .slot_name
          .as_ref()
          .map_or(OwnedDatum::Null, |name| datum::text(name.as_str())),
        datum::text("off"),
        datum::text(text_array_literal(&subscription.pub_li)),
        datum::text("any"),
      ]);
    }
  }
  row_li
}

/// `pg_subscription_rel` rows.
pub(super) fn subscription_rel_row_li<S: MetaSource>(source: &S, scope_li: &[Scope]) -> Vec<Row> {
  let mut row_li = Vec::new();
  for &scope in scope_li {
    for subscription in source.subscription_li(scope.org, scope.db) {
      for publication in source.publication_li(scope.org, scope.db) {
        if !subscription
          .pub_li
          .iter()
          .any(|name| name.eq_ignore_ascii_case(&publication.name))
        {
          continue;
        }
        if publication.all_tables {
          let mut table_index = 0;
          while let Some(table) = source.table_at(scope.org, scope.db, table_index) {
            row_li.push(vec![
              datum::oid(subscription.oid),
              datum::oid(table.meta.pg_oid),
              datum::text("r"),
              datum::text("0/0"),
            ]);
            table_index += 1;
          }
          continue;
        }
        for table in &publication.table_li {
          let relid = table_oid_by_name(source, scope, &table.schema, &table.name);
          if relid == 0 {
            continue;
          }
          row_li.push(vec![
            datum::oid(subscription.oid),
            datum::oid(relid),
            datum::text("r"),
            datum::text("0/0"),
          ]);
        }
      }
    }
  }
  row_li
}

/// `pg_replication_slots` rows.
pub(super) fn replication_slot_row_li<S: MetaSource>(
  source: &S,
  _ctx: &SysContext,
  scope_li: &[Scope],
) -> Vec<Row> {
  let mut row_li = Vec::new();
  for &scope in scope_li {
    let datoid = database_oid(source, scope);
    for slot in source.replication_slot_li(scope.org, scope.db) {
      row_li.push(vec![
        datum::text(slot.name.as_str()),
        datum::text(slot.plugin.as_str()),
        datum::text(slot.slot_type.as_str()),
        datum::oid(if slot.datoid == 0 {
          datoid
        } else {
          slot.datoid
        }),
        slot
          .database
          .as_ref()
          .map_or(OwnedDatum::Null, |name| datum::text(name.as_str())),
        datum::boolean(slot.temporary),
        datum::boolean(slot.active),
        slot
          .active_pid
          .map_or(OwnedDatum::Null, |pid| datum::int(i64::from(pid))),
        OwnedDatum::Null,
        OwnedDatum::Null,
        datum::text(pg_lsn_text(slot.restart_lsn)),
        datum::text(pg_lsn_text(slot.confirmed_flush_lsn)),
        OwnedDatum::Null,
        OwnedDatum::Null,
        datum::boolean(slot.two_phase),
        OwnedDatum::Null,
        slot
          .inactive_since
          .map_or(OwnedDatum::Null, |second| datum::int(sec_micros(second))),
        datum::boolean(false),
        OwnedDatum::Null,
        datum::boolean(slot.failover),
        datum::boolean(false),
        OwnedDatum::Null,
      ]);
    }
  }
  row_li
}
