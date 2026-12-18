//! View definition rendering.

use core::str::from_utf8;

use anydb_pg_parser::{CreateObject, Stmt, ViewDef, parse};

use super::{
  select::write_select,
  stmt::{write_stmt, write_stmt_at},
};
use crate::deparse::{
  Error, Result,
  render::{check_depth, map_parse},
  writer::{SqlWriter, wrap_pretty, write_comma_name_li, write_name_part_li},
};

/// Appends one `CREATE [MATERIALIZED] VIEW` body.
pub(crate) fn write_view_def_at(
  view: &ViewDef,
  arena: &anydb_pg_parser::AstArena,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  out.push_str("CREATE ");
  if view.materialized {
    out.push_str("MATERIALIZED ");
  }
  out.push_str("VIEW ");
  if view.if_not_exists {
    out.push_str("IF NOT EXISTS ");
  }
  write_name_part_li(arena, view.name, out, depth.saturating_add(1))?;
  if !view.column_li.is_empty() {
    out.push_char('(');
    write_comma_name_li(arena, view.column_li, out, depth.saturating_add(1))?;
    out.push_char(')');
  }
  out.push_str(" AS ");
  match view.query {
    Some(query) => write_stmt_at(arena, query, out, depth.saturating_add(1)),
    None => Err(Error::Parse(String::from("view without query"))),
  }
}

/// `pg_get_viewdef(view_raw, pretty)` returning the defining `SELECT`.
pub fn pg_get_viewdef(raw: &[u8], pretty: bool) -> Result<String> {
  let text = from_utf8(raw).map_err(|_| Error::InvalidExpression)?;
  let parsed = parse(text).map_err(map_parse)?;
  let Some(id) = parsed.stmt_li.first().copied() else {
    return Err(Error::Parse(String::from("empty view definition")));
  };
  let mut out = SqlWriter::with_capacity(text.len());
  match parsed.arena.stmt(id) {
    Stmt::Select(select) => write_select(&parsed.arena, select, &mut out)?,
    Stmt::Create(create) => {
      let anydb_pg_parser::CreateStmt {
        object: CreateObject::View(view),
        ..
      } = &**create
      else {
        return Err(Error::UndefinedObject(String::from("view")));
      };
      let Some(query) = view.query else {
        return Err(Error::UndefinedObject(String::from("view")));
      };
      write_stmt(&parsed.arena, query, &mut out)?;
    }
    _ => return Err(Error::UndefinedObject(String::from("view"))),
  }
  let mut text = out.finish();
  if pretty {
    text = wrap_pretty(&text);
  }
  Ok(text)
}
