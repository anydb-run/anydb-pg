//! AST to PostgreSQL 19 SQL rendering.
//!
//! Every recursive call appends to one [`SqlWriter`], so deparsing a whole
//! view allocates a single output buffer. Infix forms are fully parenthesized
//! and single-part calls to builtin functions are qualified with
//! `pg_catalog.`, which keeps the re-parsed tree semantically identical even
//! when `search_path` changes later.
//!
//! Each statement, query, DDL and expression family lives in its own module;
//! this facade owns the public entry points, the shared depth guard, and the
//! parser error mapping.

mod ddl;
mod expr;
mod select;
mod stmt;
mod view;

use anydb_pg_parser::{ErrorKind, ExprAstId, SelectStmt, StmtId, parse};

pub(crate) use self::expr::write_expr_at;
pub use self::{expr::write_expr, stmt::write_stmt, view::pg_get_viewdef};
use crate::deparse::{Error, Result, writer::SqlWriter};

/// Maximum AST depth the deparser walks before reporting a stack limit.
const MAX_DEPTH: usize = anydb_pg_parser::DEFAULT_MAX_DEPTH as usize;

/// Rejects a tree deeper than [`MAX_DEPTH`].
pub(crate) fn check_depth(depth: usize) -> Result<()> {
  if depth > MAX_DEPTH {
    return Err(Error::DepthLimit);
  }
  Ok(())
}

/// Maps a parser limit failure to `54001` and other failures to `42601`.
pub(crate) fn map_parse(error: anydb_pg_parser::Error) -> Error {
  match error.kind {
    ErrorKind::Limit => Error::DepthLimit,
    _ => Error::Parse(error.to_string()),
  }
}

/// Deparses one expression into fresh SQL text.
pub fn deparse_expr(arena: &anydb_pg_parser::AstArena, id: ExprAstId) -> Result<String> {
  let mut out = SqlWriter::new();
  write_expr(arena, id, &mut out)?;
  Ok(out.finish())
}

/// Deparses one statement into fresh SQL text.
pub fn deparse_stmt(arena: &anydb_pg_parser::AstArena, id: StmtId) -> Result<String> {
  let mut out = SqlWriter::with_capacity(128);
  write_stmt(arena, id, &mut out)?;
  Ok(out.finish())
}

/// Parses `sql` as one statement and deparses it.
pub fn deparse_sql(sql: &str) -> Result<String> {
  let parsed = parse(sql).map_err(map_parse)?;
  let Some(id) = parsed.stmt_li.first().copied() else {
    return Err(Error::Parse(String::from("no statement")));
  };
  deparse_stmt(&parsed.arena, id)
}

/// Parses `sql` as one expression and deparses it.
pub fn deparse_expr_sql(sql: &str) -> Result<String> {
  let (arena, expr) = anydb_pg_parser::parse_expression(sql).map_err(map_parse)?;
  deparse_expr(&arena, expr)
}

/// Deparses one `SELECT` node.
pub fn deparse_select(arena: &anydb_pg_parser::AstArena, select: &SelectStmt) -> Result<String> {
  let mut out = SqlWriter::with_capacity(128);
  select::write_select(arena, select, &mut out)?;
  Ok(out.finish())
}
