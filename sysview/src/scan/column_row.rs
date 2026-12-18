//! `pg_attribute` and `information_schema.columns` rows for tables and views.

use super::*;

/// `pg_attribute` rows for every table and view visible in `scope_li`.
pub(super) fn attribute_row_li<S: MetaSource>(source: &S, scope_li: &[Scope]) -> Vec<Row> {
  let mut row_li = Vec::new();
  for scope in scope_li {
    let mut table_index = 0;
    while let Some(table) = source.table_at(scope.org, scope.db, table_index) {
      let mut inner = 0;
      while let Some((row, next)) = attribute_row(source, *scope, &table, inner) {
        row_li.push(row);
        inner = next;
      }
      table_index += 1;
    }
    let mut view_index = 0;
    while let Some(view) = source.view_at(scope.org, scope.db, view_index) {
      row_li.extend(view_attribute_row_li(&view));
      view_index += 1;
    }
  }
  row_li
}

/// `pg_attribute` rows of one view, in declaration order.
pub(super) fn view_attribute_row_li(view: &ViewMeta) -> Vec<Row> {
  view
    .col_li
    .iter()
    .enumerate()
    .map(|(idx, column)| {
      let wire_oid = OidMap::oid(column.sql_type).0;
      let type_row = type_by_oid(wire_oid);
      let attlen = type_row.map_or(-1, |row| row.len);
      let attbyval = type_row.is_some_and(|row| row.byval);
      let attalign = type_row.map_or('i', |row| row.align);
      vec![
        datum::oid(view.view_id),
        datum::text(column.name.as_str()),
        datum::oid(wire_oid),
        datum::int(-1),
        datum::int(i64::from(attlen)),
        datum::int((idx + 1) as i64),
        datum::int(0),
        datum::int(-1),
        datum::int(-1),
        datum::boolean(attbyval),
        datum::text(String::from(attalign)),
        datum::text("p"),
        datum::text(""),
        datum::boolean(!column.nullable),
        datum::boolean(false),
        datum::boolean(false),
        datum::text(""),
        datum::text(""),
        datum::boolean(false),
        datum::boolean(true),
        datum::int(0),
        datum::oid(collation_oid(column.sql_type)),
        OwnedDatum::Null,
        OwnedDatum::Null,
        OwnedDatum::Null,
        OwnedDatum::Null,
        datum::oid(1_249),
        datum::int(0),
      ]
    })
    .collect()
}

/// One `information_schema.columns` row for a table or view column.
pub(super) struct ColumnInfo<'a> {
  pub(super) name: &'a str,
  pub(super) ordinal: i64,
  pub(super) nullable: bool,
  pub(super) sql_type: SqlType,
  pub(super) typmod: i32,
  pub(super) default: Option<&'a OwnedDatum>,
  pub(super) generated: GeneratedKind,
  pub(super) identity: bool,
  pub(super) enum_type_oid: Option<u32>,
}

pub(super) fn info_column_row<S: MetaSource>(
  source: &S,
  ctx: &SysContext,
  scope: Scope,
  schema: &str,
  relation: &str,
  info: ColumnInfo<'_>,
) -> Row {
  let enum_meta = info
    .enum_type_oid
    .and_then(|oid| source.enum_by_oid(scope.org, scope.db, oid));
  let (udt_schema, udt_name) = enum_meta.as_ref().map_or_else(
    || (String::from(PG_CATALOG), info.sql_type.name().to_owned()),
    |item| {
      (
        schema_name_for(source, scope, item.schema_id),
        item.name.to_string(),
      )
    },
  );
  let char_len = match info.sql_type {
    SqlType::Varchar | SqlType::Bpchar if info.typmod >= 4 => Some(info.typmod - 4),
    _ => None,
  };
  let (precision, scale, radix) = numeric_shape(info.sql_type, info.typmod);
  let datetime_precision = match info.sql_type {
    SqlType::Timestamp | SqlType::TimestampTz | SqlType::Time | SqlType::TimeTz => {
      // No explicit modifier means PostgreSQL's six-digit default precision.
      Some(if info.typmod < 0 { 6 } else { info.typmod })
    }
    SqlType::Date => Some(0),
    _ => None,
  };
  let generated = info.generated != GeneratedKind::None;
  let default_text = info
    .default
    .filter(|_| !generated)
    .map(|value| attrdef_sql_text(value, GeneratedKind::None));
  let generation_text = info
    .default
    .filter(|_| generated)
    .map(|value| attrdef_sql_text(value, info.generated));
  vec![
    datum::text(&ctx.session.db_name),
    datum::text(schema),
    datum::text(relation),
    datum::text(info.name),
    datum::int(info.ordinal),
    default_text.map_or(OwnedDatum::Null, datum::text),
    datum::text(if info.nullable { "YES" } else { "NO" }),
    datum::text(info_schema_data_type(info.sql_type)),
    char_len.map_or(OwnedDatum::Null, |value| datum::int(i64::from(value))),
    OwnedDatum::Null,
    precision.map_or(OwnedDatum::Null, |value| datum::int(i64::from(value))),
    radix.map_or(OwnedDatum::Null, |value| datum::int(i64::from(value))),
    scale.map_or(OwnedDatum::Null, |value| datum::int(i64::from(value))),
    datetime_precision.map_or(OwnedDatum::Null, |value| datum::int(i64::from(value))),
    OwnedDatum::Null,
    OwnedDatum::Null,
    OwnedDatum::Null,
    OwnedDatum::Null,
    OwnedDatum::Null,
    OwnedDatum::Null,
    OwnedDatum::Null,
    OwnedDatum::Null,
    OwnedDatum::Null,
    OwnedDatum::Null,
    OwnedDatum::Null,
    datum::text(&ctx.session.db_name),
    datum::text(udt_schema),
    datum::text(udt_name),
    OwnedDatum::Null,
    OwnedDatum::Null,
    OwnedDatum::Null,
    OwnedDatum::Null,
    datum::text(info.ordinal.to_string()),
    datum::text("NO"),
    datum::text(if info.identity { "YES" } else { "NO" }),
    if info.identity {
      datum::text("BY DEFAULT")
    } else {
      OwnedDatum::Null
    },
    if info.identity {
      datum::text("1")
    } else {
      OwnedDatum::Null
    },
    if info.identity {
      datum::text("1")
    } else {
      OwnedDatum::Null
    },
    OwnedDatum::Null,
    OwnedDatum::Null,
    if info.identity {
      datum::text("NO")
    } else {
      OwnedDatum::Null
    },
    datum::text(if generated { "ALWAYS" } else { "NEVER" }),
    generation_text.map_or(OwnedDatum::Null, datum::text),
    datum::text("YES"),
  ]
}

/// `(precision, scale, radix)` of one numeric column type.
type NumericShape = (Option<i32>, Option<i32>, Option<i32>);

/// PostgreSQL numeric metadata derived from a type modifier.
const fn numeric_shape(sql_type: SqlType, typmod: i32) -> NumericShape {
  match sql_type {
    SqlType::Int2 => (Some(16), Some(0), Some(2)),
    SqlType::Int4 => (Some(32), Some(0), Some(2)),
    SqlType::Int8 => (Some(64), Some(0), Some(2)),
    SqlType::Float4 => (Some(24), None, Some(2)),
    SqlType::Float8 => (Some(53), None, Some(2)),
    SqlType::Numeric => {
      if typmod >= 4 {
        (
          Some((typmod - 4) >> 16 & 0xffff),
          Some((typmod - 4) & 0xffff),
          Some(10),
        )
      } else {
        (None, None, Some(10))
      }
    }
    _ => (None, None, None),
  }
}
