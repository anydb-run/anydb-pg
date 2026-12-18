//! `pg_get_*` definition renderers built from catalog metadata.
//!
//! The catalog stores compact descriptors rather than source SQL, so the
//! renderers resolve column names from [`TableMeta`] and reuse the AST
//! deparser for stored expression trees. All entry points return the same text
//! PostgreSQL 19 emits for `psql \d`, `pg_dump` and `pgAdmin 4`.

use core::str::from_utf8;

use anydb_catalog::{
  ColumnMeta, ConstraintKind, ConstraintMeta, FkAction, FkMatch, IndexKind, IndexMeta, TableMeta,
};
use anydb_index::{EXPR_MAGIC, compile_expr, deparse_expr};
use anydb_pg_parser::{ErrorKind, Node, SetExpr, Stmt, parse, parse_expression};

use crate::deparse::{
  Error, Result,
  render::{deparse_expr_sql, map_parse, write_expr},
  writer::{SqlWriter, format_type, wrap_pretty},
};

/// Partitioning strategy of a partitioned table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PartitionStrategy {
  /// `RANGE`.
  Range,
  /// `LIST`.
  List,
  /// `HASH`.
  Hash,
}

impl PartitionStrategy {
  /// SQL keyword spelling.
  pub const fn keyword(self) -> &'static str {
    match self {
      Self::Range => "RANGE",
      Self::List => "LIST",
      Self::Hash => "HASH",
    }
  }
}

/// One partition bound expression, kept as source text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PartitionBound {
  /// `FOR VALUES FROM (low) TO (high)`.
  Range {
    /// Inclusive lower bound.
    low: String,
    /// Exclusive upper bound.
    high: String,
  },
  /// `FOR VALUES IN (value, ...)`.
  List(Vec<String>),
  /// `FOR VALUES WITH (MODULUS m, REMAINDER r)`.
  Hash {
    /// Number of hash buckets.
    modulus: u32,
    /// Bucket owned by this partition.
    remainder: u32,
  },
  /// `DEFAULT`.
  Default,
}

/// One event a trigger fires on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TriggerEvent {
  /// `INSERT`.
  Insert,
  /// `UPDATE`.
  Update,
  /// `DELETE`.
  Delete,
  /// `TRUNCATE`.
  Truncate,
}

impl TriggerEvent {
  /// SQL keyword spelling.
  pub const fn keyword(self) -> &'static str {
    match self {
      Self::Insert => "INSERT",
      Self::Update => "UPDATE",
      Self::Delete => "DELETE",
      Self::Truncate => "TRUNCATE",
    }
  }
}

/// Trigger timing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TriggerTiming {
  /// `BEFORE`.
  Before,
  /// `AFTER`.
  After,
  /// `INSTEAD OF`.
  InsteadOf,
}

impl TriggerTiming {
  /// SQL keyword spelling.
  pub const fn keyword(self) -> &'static str {
    match self {
      Self::Before => "BEFORE",
      Self::After => "AFTER",
      Self::InsteadOf => "INSTEAD OF",
    }
  }
}

/// Catalog-side trigger descriptor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TriggerMeta {
  /// Whether declared as `CREATE CONSTRAINT TRIGGER`.
  pub is_constraint: bool,
  /// Trigger name.
  pub name: String,
  /// Schema owning the target relation.
  pub schema: String,
  /// Target relation name.
  pub table: String,
  /// Firing timing.
  pub timing: TriggerTiming,
  /// Fired events.
  pub event_li: Vec<TriggerEvent>,
  /// `UPDATE OF` column names.
  pub update_col_li: Vec<String>,
  /// Whether the trigger fires once per row.
  pub for_each_row: bool,
  /// `REFERENCING OLD TABLE AS` alias.
  pub old_table: Option<String>,
  /// `REFERENCING NEW TABLE AS` alias.
  pub new_table: Option<String>,
  /// Schema of `FROM` referenced table for constraint triggers.
  pub constr_rel_schema: Option<String>,
  /// Name of `FROM` referenced table for constraint triggers.
  pub constr_rel_table: Option<String>,
  /// Whether declared `DEFERRABLE`.
  pub deferrable: bool,
  /// Whether declared `INITIALLY DEFERRED`.
  pub initially_deferred: bool,
  /// `WHEN` predicate source text.
  pub when_expr: Option<String>,
  /// Trigger function name, optionally schema-qualified.
  pub function: String,
  /// Trigger function arguments, kept in source notation.
  pub arg_li: Vec<String>,
}

/// Argument mode of one function parameter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArgMode {
  /// `IN`.
  In,
  /// `OUT`.
  Out,
  /// `INOUT`.
  InOut,
  /// `VARIADIC`.
  Variadic,
  /// `RETURNS TABLE` output column: printed bare, like `proargmodes` `'t'`.
  Table,
}

impl ArgMode {
  /// SQL keyword spelling; [`ArgMode::In`] and [`ArgMode::Table`] are implicit.
  pub const fn keyword(self) -> Option<&'static str> {
    match self {
      Self::In | Self::Table => None,
      Self::Out => Some("OUT"),
      Self::InOut => Some("INOUT"),
      Self::Variadic => Some("VARIADIC"),
    }
  }

  /// Whether the mode consumes a caller-supplied value; only input modes
  /// belong to the identity signature.
  pub const fn is_input(self) -> bool {
    matches!(self, Self::In | Self::InOut | Self::Variadic)
  }
}

/// One function parameter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FunctionArgMeta {
  /// Argument mode.
  pub mode: ArgMode,
  /// Argument name.
  pub name: Option<String>,
  /// Declared type.
  pub sql_type: anydb_base::SqlType,
  /// Type modifier, `-1` when absent.
  pub typmod: i32,
  /// Default expression source text.
  pub default_expr: Option<String>,
}

/// Catalog-side function descriptor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FunctionMeta {
  /// Schema owning the function.
  pub schema: String,
  /// Function name.
  pub name: String,
  /// Parameters.
  pub arg_li: Vec<FunctionArgMeta>,
  /// Result type.
  pub return_type: anydb_base::SqlType,
  /// `LANGUAGE` name.
  pub language: String,
  /// Function body in source notation.
  pub body: String,
  /// Whether the body is a single expression rather than a block.
  pub expression_body: bool,
}

/// Catalog-side foreign key target: referenced identity and referential
/// actions resolved from the owning table's stored foreign key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FkTargetMeta {
  /// Referenced schema name, `None` when it shares the referencing schema.
  pub ref_schema: Option<String>,
  /// Referenced table name.
  pub ref_table: String,
  /// Referenced column names, aligned with the constraint's `col_li`.
  pub ref_col_name_li: Vec<String>,
  /// `confupdtype`.
  pub on_update: FkAction,
  /// `confdeltype`.
  pub on_delete: FkAction,
  /// `confmatchtype`.
  pub match_type: FkMatch,
}

/// One rule action.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RuleAction {
  /// `NOTHING`.
  Nothing,
  /// A query statement in source notation.
  Query(String),
}

/// Catalog-side rewrite rule descriptor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuleMeta {
  /// Rule name.
  pub name: String,
  /// Schema owning the rule.
  pub schema: String,
  /// Target relation.
  pub table: String,
  /// Event name such as `SELECT`, `INSERT`, `UPDATE` or `DELETE`.
  pub event: String,
  /// Whether the rule fires `INSTEAD`.
  pub instead: bool,
  /// Optional `WHERE` predicate.
  pub where_expr: Option<String>,
  /// Action performed by the rule.
  pub action: RuleAction,
}

mod object;

pub use self::object::{
  pg_get_function_arguments, pg_get_function_identity_arguments, pg_get_function_result,
  pg_get_functiondef, pg_get_partbounddef, pg_get_partkeydef, pg_get_ruledef, pg_get_triggerdef,
};

// --- expressions -----------------------------------------------------------

/// Parses one expression and appends its SQL form to `out`.
fn write_expr_sql(text: &str, out: &mut SqlWriter) -> Result<()> {
  let (arena, expr) = parse_expression(text).map_err(map_parse)?;
  write_expr(&arena, expr, out)
}

/// Appends stored index expression or predicate bytes (either `EXPR_MAGIC`
/// binary or UTF-8 SQL text) to `out`.
fn write_index_expr_bytes(table: &TableMeta, raw: &[u8], out: &mut SqlWriter) -> Result<()> {
  if raw.starts_with(&EXPR_MAGIC.to_le_bytes()) {
    let slot_col_li = table
      .column_li
      .iter()
      .filter(|col| !col.dropped)
      .map(|col| col.col_id)
      .collect();
    let plan = compile_expr(raw, slot_col_li).map_err(|_| Error::InvalidExpression)?;
    let sql = deparse_expr(&plan, |col_id| column_name(table, col_id).map(String::from))
      .map_err(|_| Error::InvalidExpression)?;
    return write_expr_sql(&sql, out);
  }
  let text = from_utf8(raw).map_err(|_| Error::InvalidExpression)?;
  write_expr_sql(text, out)
}

/// SQL text of one stored index expression or predicate byte string.
///
/// An `EXPR_MAGIC` binary plan renders as SQL text; UTF-8 SQL text passes
/// through verbatim, which is the stored named-text form the catalog
/// reports. Catalog renderers such as `pg_index.indpred` reuse this instead
/// of re-implementing the stored-form dispatch.
pub fn index_expr_text(table: &TableMeta, raw: &[u8]) -> Result<String> {
  if raw.starts_with(&EXPR_MAGIC.to_le_bytes()) {
    let mut out = SqlWriter::with_capacity(64);
    write_index_expr_bytes(table, raw, &mut out)?;
    return Ok(out.finish());
  }
  let text = from_utf8(raw)
    .map_err(|_| Error::InvalidExpression)?
    .to_owned();
  Ok(text)
}

/// `pg_get_expr(expr_raw, pretty)`.
///
/// Stored expression bytes are UTF-8 SQL text; the text is re-parsed and
/// deparsed so the result is normalized and fully parenthesized. PostgreSQL's
/// second `relation oid` argument only qualifies printed column names in its
/// node-tree model, and this catalog stores named SQL text, so it takes no
/// part in the rendering.
pub fn pg_get_expr(raw: &[u8], pretty: bool) -> Result<String> {
  let text = from_utf8(raw).map_err(|_| Error::InvalidExpression)?;
  let mut out = deparse_expr_sql(text)?;
  if pretty && out.len() > 64 {
    out = wrap_pretty(&out);
  }
  Ok(out)
}

// --- index and constraint definitions --------------------------------------

/// Resolves one column name inside a table descriptor.
fn column_name(table: &TableMeta, col_id: anydb_base::ColId) -> Option<&str> {
  table
    .column_li
    .iter()
    .find(|col| col.col_id == col_id && !col.dropped)
    .map(|col| col.name.as_str())
}

/// Appends one column identifier from a table descriptor.
///
/// A dropped or unknown column has no name to render, so the caller reports
/// the missing metadata instead of printing PostgreSQL's internal `att<n>`
/// placeholder.
fn write_column(table: &TableMeta, col_id: anydb_base::ColId, out: &mut SqlWriter) -> Result<()> {
  match column_name(table, col_id) {
    Some(name) => {
      out.ident(name);
      Ok(())
    }
    None => Err(Error::UndefinedObject(format!(
      "column {} of {}",
      col_id.get(),
      table.name.as_str()
    ))),
  }
}

/// `pg_get_indexdef(table, index, col_no, pretty)`.
///
/// `col_no == 0` renders the whole `CREATE INDEX`; a positive `col_no` renders
/// only that index column, which is what `psql \d` asks for.
pub fn pg_get_indexdef(
  schema: &str,
  table: &TableMeta,
  index: &IndexMeta,
  col_no: i32,
  pretty: bool,
) -> Result<String> {
  if col_no > 0 {
    let slot = usize::try_from(col_no - 1)
      .map_err(|_| Error::UndefinedObject(String::from("index column")))?;
    return index_column(table, index, slot);
  }
  let mut out = SqlWriter::with_capacity(128);
  out.push_str("CREATE ");
  if index.unique {
    out.push_str("UNIQUE ");
  }
  out.push_str("INDEX ");
  out.ident(index.name.as_str());
  out.push_str(" ON ");
  out.ident(schema);
  out.push_char('.');
  out.ident(table.name.as_str());
  out.push_str(" USING ");
  out.push_str(index_am_name(&index.kind));
  out.push_str(" (");
  let key_len = index.key_col_li.len();
  if let Some(raw) = &index.expr_raw {
    write_index_expr_bytes(table, raw, &mut out)?;
    if key_len > 1 {
      write_key_column_li(table, index, 1, &mut out, true)?;
    }
  } else {
    write_key_column_li(table, index, 0, &mut out, false)?;
  }
  out.push_char(')');
  if !index.include_col_li.is_empty() {
    out.push_str(" INCLUDE (");
    let mut first = true;
    for col_id in &index.include_col_li {
      if !first {
        out.push_str(", ");
      }
      first = false;
      write_column(table, *col_id, &mut out)?;
    }
    out.push_char(')');
  }
  if let Some(raw) = &index.pred_raw {
    out.push_str(" WHERE ");
    write_index_expr_bytes(table, raw, &mut out)?;
  }
  let mut text = out.finish();
  if pretty {
    text = wrap_pretty(&text);
  }
  Ok(text)
}

/// Appends key columns starting at `skip`.
fn write_key_column_li(
  table: &TableMeta,
  index: &IndexMeta,
  skip: usize,
  out: &mut SqlWriter,
  comma_first: bool,
) -> Result<()> {
  let mut first = !comma_first;
  for col_id in index.key_col_li.iter().skip(skip) {
    if !first {
      out.push_str(", ");
    }
    first = false;
    write_column(table, *col_id, out)?;
  }
  Ok(())
}

/// Renders one index column by slot.
fn index_column(table: &TableMeta, index: &IndexMeta, slot: usize) -> Result<String> {
  let mut out = SqlWriter::with_capacity(32);
  if let Some(col_id) = index.key_col_li.get(slot) {
    write_column(table, *col_id, &mut out)?;
    return Ok(out.finish());
  }
  if let Some(col_id) = index
    .include_col_li
    .get(slot.saturating_sub(index.key_col_li.len()))
  {
    write_column(table, *col_id, &mut out)?;
    return Ok(out.finish());
  }
  Err(Error::UndefinedObject(String::from("index column")))
}

/// `pg_am.amname` of one index access method.
fn index_am_name(kind: &IndexKind) -> &'static str {
  match kind {
    IndexKind::BTree => "btree",
    IndexKind::Gin { .. } => "gin",
    IndexKind::Hnsw { .. } => "hnsw",
  }
}

/// `pg_get_constraintdef(table, constraint, fk_target, pretty)`.
///
/// `fk_target` carries the referenced identity and the referential actions of
/// a foreign key; a foreign key without it reports the missing metadata.
pub fn pg_get_constraintdef(
  schema: &str,
  table: &TableMeta,
  constraint: &ConstraintMeta,
  fk_target: Option<&FkTargetMeta>,
  pretty: bool,
) -> Result<String> {
  let _ = schema;
  let mut out = SqlWriter::with_capacity(64);
  match constraint.kind {
    ConstraintKind::NotNull => {
      out.push_str("NOT NULL");
      if let Some(col_id) = constraint.col_li.first() {
        out.push_char(' ');
        write_column(table, *col_id, &mut out)?;
      }
    }
    ConstraintKind::PrimaryKey => {
      out.push_str("PRIMARY KEY (");
      write_constraint_column_li(table, constraint, &mut out)?;
      out.push_char(')');
    }
    ConstraintKind::Unique => {
      out.push_str("UNIQUE (");
      write_constraint_column_li(table, constraint, &mut out)?;
      out.push_char(')');
    }
    ConstraintKind::Check => {
      out.push_str("CHECK (");
      write_stored_constraint_expr(constraint, &mut out)?;
      out.push_char(')');
    }
    ConstraintKind::Exclusion => {
      // The access method is the one of the backing index; PostgreSQL spells
      // it out in `EXCLUDE USING <am>`.
      let am = table
        .index_li
        .iter()
        .find(|index| index.name.as_str() == constraint.name.as_str())
        .map(|index| index_am_name(&index.kind))
        .ok_or_else(|| Error::UndefinedObject(String::from("exclusion index")))?;
      out.push_str("EXCLUDE USING ");
      out.push_str(am);
      out.push_str(" (");
      write_stored_constraint_expr(constraint, &mut out)?;
      out.push_char(')');
    }
    ConstraintKind::ForeignKey => {
      let target =
        fk_target.ok_or_else(|| Error::UndefinedObject(String::from("foreign key target")))?;
      out.push_str("FOREIGN KEY (");
      write_constraint_column_li(table, constraint, &mut out)?;
      out.push_str(") REFERENCES ");
      if let Some(ref_schema) = &target.ref_schema {
        out.ident(ref_schema);
        out.push_char('.');
      }
      out.ident(target.ref_table.as_str());
      if !target.ref_col_name_li.is_empty() {
        out.push_str(" (");
        let mut first = true;
        for name in &target.ref_col_name_li {
          if !first {
            out.push_str(", ");
          }
          first = false;
          out.ident(name.as_str());
        }
        out.push_char(')');
      }
      if let Some(word) = fk_match_keyword(target.match_type) {
        out.push_str(" MATCH ");
        out.push_str(word);
      }
      if let Some(word) = fk_action_keyword(target.on_update) {
        out.push_str(" ON UPDATE ");
        out.push_str(word);
      }
      if let Some(word) = fk_action_keyword(target.on_delete) {
        out.push_str(" ON DELETE ");
        out.push_str(word);
      }
    }
    ConstraintKind::Trigger => out.push_str("TRIGGER"),
  }
  if !constraint.conenforced {
    out.push_str(" NOT ENFORCED");
  }
  if constraint.conperiod {
    out.push_str(" PERIOD");
  }
  let mut text = out.finish();
  if pretty {
    text = wrap_pretty(&text);
  }
  Ok(text)
}

fn write_constraint_column_li(
  table: &TableMeta,
  constraint: &ConstraintMeta,
  out: &mut SqlWriter,
) -> Result<()> {
  let mut first = true;
  for col_id in &constraint.col_li {
    if !first {
      out.push_str(", ");
    }
    first = false;
    write_column(table, *col_id, out)?;
  }
  Ok(())
}

/// SQL keyword of one referential action; PostgreSQL omits the silent default.
fn fk_action_keyword(action: FkAction) -> Option<&'static str> {
  match action {
    FkAction::NoAction => None,
    FkAction::Restrict => Some("RESTRICT"),
    FkAction::Cascade => Some("CASCADE"),
    FkAction::SetNull => Some("SET NULL"),
    FkAction::SetDefault => Some("SET DEFAULT"),
  }
}

/// SQL keyword of one match type; PostgreSQL omits the default `SIMPLE`.
fn fk_match_keyword(kind: FkMatch) -> Option<&'static str> {
  match kind {
    FkMatch::Simple => None,
    FkMatch::Full => Some("FULL"),
    FkMatch::Partial => Some("PARTIAL"),
  }
}

fn write_stored_constraint_expr(constraint: &ConstraintMeta, out: &mut SqlWriter) -> Result<()> {
  let Some(raw) = &constraint.expr_raw else {
    return Err(Error::UndefinedObject(String::from(
      "constraint expression",
    )));
  };
  let text = from_utf8(raw).map_err(|_| Error::InvalidExpression)?;
  write_expr_sql(text, out)
}

// --- column lists and stored expressions ------------------------------------

/// Renders a column list as `name type` pairs for `information_schema`.
pub fn render_column_list(table: &TableMeta) -> Vec<(String, String)> {
  table
    .column_li
    .iter()
    .filter(|col| !col.dropped)
    .map(|col: &ColumnMeta| {
      (
        String::from(col.name.as_str()),
        format_type(col.pg_type, col.typmod),
      )
    })
    .collect()
}

/// Quotes a table name for a `regclass` literal.
pub fn regclass_literal(schema: &str, table: &str) -> String {
  let mut out = SqlWriter::with_capacity(schema.len() + table.len() + 3);
  out.ident(schema);
  out.push_char('.');
  out.ident(table);
  out.finish()
}

/// Re-deparses one stored expression into `out`.
pub fn write_stored_expr(
  _arena: &anydb_pg_parser::AstArena,
  raw: &[u8],
  out: &mut SqlWriter,
) -> Result<()> {
  let text = from_utf8(raw).map_err(|_| Error::InvalidExpression)?;
  match parse_expression(text) {
    Ok((arena, expr)) => return write_expr(&arena, expr, out),
    Err(error) if matches!(error.kind, ErrorKind::Limit) => return Err(Error::DepthLimit),
    Err(_) => {}
  }
  let parsed = parse(text).map_err(map_parse)?;
  let Some(id) = parsed.stmt_li.first().copied() else {
    return Err(Error::Parse(String::from("empty expression")));
  };
  let Stmt::Select(select) = parsed.arena.stmt(id) else {
    return Err(Error::Parse(String::from("not an expression")));
  };
  let Node::SetExpr(SetExpr::Select(core)) = parsed.arena.node(select.body) else {
    return Err(Error::Parse(String::from("not a plain select")));
  };
  let Some(first) = parsed.arena.list_slice(core.target_li).first().copied() else {
    return Err(Error::Parse(String::from("empty expression")));
  };
  let Node::Target(target) = parsed.arena.node(first) else {
    return Err(Error::Parse(String::from("not a select target")));
  };
  write_expr(&parsed.arena, target.expr, out)?;
  Ok(())
}
