//! Composite row types and the array cells used by `pg_proc`.

use anydb_base::{Datum, OwnedDatum, SchemaId, SqlArray, SqlArrayBuilder, SqlType};

use super::{MetaSource, Row, Scope, SysContext};
use crate::{datum, oid::cached_oid_map, source::schema_pg_oid};

/// Packs one OID list as an array with an explicit lower bound.
///
/// `pg_proc.proargtypes` is synthesized as the `oidvector` text form, while the
/// one-based `proallargtypes` / `protrftypes` arrays keep `lbound = 1`.
pub(super) fn oid_array(item_li: &[u32], lbound: i32) -> OwnedDatum {
  let Ok(len) = i32::try_from(item_li.len()) else {
    return OwnedDatum::Null;
  };
  let Ok(mut builder) = SqlArrayBuilder::with_dim_li(SqlType::Oid, &[len], &[lbound], false, 0)
  else {
    return OwnedDatum::Null;
  };
  for oid in item_li {
    if builder.push_datum(Datum::Oid(*oid)).is_err() {
      return OwnedDatum::Null;
    }
  }
  builder.finish().map_or(OwnedDatum::Null, OwnedDatum::Array)
}

/// Packs one text-name list, returning SQL NULL when no name is present.
pub(super) fn name_array(item_li: &[String]) -> OwnedDatum {
  if item_li.is_empty() {
    return OwnedDatum::Null;
  }
  let ref_li: Vec<&str> = item_li.iter().map(String::as_str).collect();
  SqlArray::from_text_slice(&ref_li).map_or(OwnedDatum::Null, OwnedDatum::Array)
}

/// Packs one argument-mode list as a single-character array.
pub(super) fn mode_array(mode_li: &[char]) -> OwnedDatum {
  if mode_li.is_empty() {
    return OwnedDatum::Null;
  }
  let item_li: Vec<String> = mode_li.iter().map(char::to_string).collect();
  name_array(&item_li)
}

/// Renders stored default expressions as the opaque `proargdefaults` node tree.
pub(super) fn default_tree(default_li: &[String]) -> OwnedDatum {
  if default_li.is_empty() {
    return OwnedDatum::Null;
  }
  let mut out = String::from("{LIST");
  for default in default_li {
    out.push_str(" :item {DEFAULTEXPR :expr ");
    out.push_str(default);
    out.push('}');
  }
  out.push('}');
  datum::text(out)
}

/// One composite row type backing a relation's `pg_class.reltype`.
fn composite_type_row(name: &str, schema_id: SchemaId, relid: u32, oid: u32) -> Row {
  vec![
    datum::oid(oid),
    datum::text(name),
    datum::oid(schema_pg_oid(schema_id)),
    datum::oid(10),
    datum::int(-1),
    datum::boolean(false),
    datum::text("c"),
    datum::text("C"),
    datum::boolean(false),
    datum::boolean(true),
    datum::text(","),
    datum::oid(relid),
    datum::oid(0),
    datum::oid(0),
    datum::oid(0),
    datum::oid(0),
    datum::oid(0),
    datum::oid(0),
    datum::oid(0),
    datum::oid(0),
    datum::oid(0),
    datum::text("d"),
    datum::text("x"),
    datum::boolean(false),
    datum::oid(0),
    datum::int(-1),
    datum::int(0),
    datum::oid(0),
    OwnedDatum::Null,
    OwnedDatum::Null,
    OwnedDatum::Null,
  ]
}

/// Every visible table and view composite row type in `pg_type`, optionally
/// narrowed to the composite whose OID is `target`.
///
/// Introspection clients such as PostgREST resolve rows through
/// `pg_class.reltype = pg_type.oid` for tables and views alike, so a view must
/// advertise the same kind of composite row type as a table.
pub(super) fn composite_type_row_li<S: MetaSource>(
  source: &S,
  ctx: &SysContext,
  scope_li: &[Scope],
  target: Option<u32>,
) -> Vec<Row> {
  let oid_map = cached_oid_map(ctx, source);
  let mut row_li = Vec::new();
  for scope in scope_li {
    let mut index = 0;
    while let Some(table) = source.table_at(scope.org, scope.db, index) {
      if let Some(rel_type) = oid_map.rel_type(table.meta.pg_oid)
        && target.is_none_or(|oid| oid == rel_type)
      {
        row_li.push(composite_type_row(
          table.meta.name.as_str(),
          table.meta.schema_id,
          table.meta.pg_oid,
          rel_type,
        ));
      }
      index += 1;
    }
    let mut view_index = 0;
    while let Some(view) = source.view_at(scope.org, scope.db, view_index) {
      if let Some(rel_type) = oid_map.rel_type(view.view_id)
        && target.is_none_or(|oid| oid == rel_type)
      {
        row_li.push(composite_type_row(
          view.name.as_str(),
          view.schema_id,
          view.view_id,
          rel_type,
        ));
      }
      view_index += 1;
    }
  }
  row_li
}
