//! INSERT, UPDATE, DELETE, MERGE and COPY nodes.

use anydb_base::LockStrength;
use anydb_sql_ir::MergeMatch;
use hipstr::LocalHipStr;

use super::{
  ExprAstId, Ident, NodeId, NodeList, StmtId,
  select::{Alias, WithClause},
};
use crate::span::Span;

/// `INSERT` statement.
#[derive(Debug, Clone)]
pub struct InsertStmt<'a> {
  /// Optional `WITH` clause.
  pub with: Option<WithClause>,
  /// Target relation.
  pub relation: NodeList,
  /// Target alias.
  pub alias: Option<Alias<'a>>,
  /// Optional target column list.
  pub column_li: NodeList,
  /// Row source.
  pub source: InsertSource,
  /// `ON CONFLICT` clause.
  pub on_conflict: Option<OnConflict>,
  /// `RETURNING` items.
  pub returning_li: NodeList,
  /// `RETURNING WITH (OLD, NEW)` aliases.
  pub returning: Option<Returning<'a>>,
  /// Source span.
  pub span: Span,
}

/// Source of inserted rows.
#[derive(Debug, Clone)]
pub enum InsertSource {
  /// `VALUES (...), (...)`; nodes are [`crate::Expr::Row`].
  Values(NodeList),
  /// `INSERT ... SELECT`.
  Query(StmtId),
  /// `DEFAULT VALUES`.
  DefaultValues,
}

/// `ON CONFLICT` specification.
#[derive(Debug, Clone)]
pub struct OnConflict {
  /// Conflict target.
  pub target: ConflictTarget,
  /// Index predicate after the target.
  pub where_clause: Option<ExprAstId>,
  /// Conflict action.
  pub action: ConflictAction,
  /// Source span.
  pub span: Span,
}

/// Conflict target of `ON CONFLICT`.
#[derive(Debug, Clone)]
pub enum ConflictTarget {
  /// No target: `ON CONFLICT DO ...`.
  None,
  /// `(index_expression, ...)`.
  Column(NodeList),
  /// `ON CONSTRAINT name`.
  Constraint(NodeList),
}

/// Action taken on a conflict.
#[derive(Debug, Clone)]
pub enum ConflictAction {
  /// `DO NOTHING`.
  Nothing,
  /// `DO UPDATE SET ... [WHERE ...]`.
  Update {
    /// Assignment nodes.
    set_li: NodeList,
    /// Optional `WHERE`.
    where_clause: Option<ExprAstId>,
  },
  /// `DO SELECT [FOR ...] [WHERE ...]`.
  Select {
    /// Optional row-locking strength taken on the conflicting row.
    lock_mode: Option<LockStrength>,
    /// Optional `WHERE`.
    where_clause: Option<ExprAstId>,
  },
}

/// `RETURNING WITH (OLD AS ..., NEW AS ...)` aliases.
#[derive(Debug, Clone)]
pub struct Returning<'a> {
  /// Alias for the old row.
  pub old_alias: Option<Ident<'a>>,
  /// Alias for the new row.
  pub new_alias: Option<Ident<'a>>,
  /// Source span.
  pub span: Span,
}

/// One `SET target = value` assignment.
#[derive(Debug, Clone, Copy)]
pub struct Assign {
  /// Assignment target expression.
  pub target: ExprAstId,
  /// Assigned value.
  pub value: ExprAstId,
  /// Source span.
  pub span: Span,
}

/// `UPDATE` statement.
#[derive(Debug, Clone)]
pub struct UpdateStmt<'a> {
  /// Optional `WITH` clause.
  pub with: Option<WithClause>,
  /// Target relation.
  pub relation: NodeList,
  /// Target alias.
  pub alias: Option<Alias<'a>>,
  /// `SET` assignments.
  pub set_li: NodeList,
  /// `FROM` items.
  pub from_li: NodeList,
  /// `WHERE` predicate.
  pub where_clause: Option<ExprAstId>,
  /// `RETURNING` items.
  pub returning_li: NodeList,
  /// `RETURNING WITH` aliases.
  pub returning: Option<Returning<'a>>,
  /// Source span.
  pub span: Span,
}

/// `DELETE` statement.
#[derive(Debug, Clone)]
pub struct DeleteStmt<'a> {
  /// Optional `WITH` clause.
  pub with: Option<WithClause>,
  /// Target relation.
  pub relation: NodeList,
  /// Target alias.
  pub alias: Option<Alias<'a>>,
  /// `USING` items.
  pub using_li: NodeList,
  /// `WHERE` predicate.
  pub where_clause: Option<ExprAstId>,
  /// `RETURNING` items.
  pub returning_li: NodeList,
  /// `RETURNING WITH` aliases.
  pub returning: Option<Returning<'a>>,
  /// Source span.
  pub span: Span,
}

/// `MERGE` statement.
#[derive(Debug, Clone)]
pub struct MergeStmt<'a> {
  /// Optional `WITH` clause.
  pub with: Option<WithClause>,
  /// Target relation.
  pub target: NodeList,
  /// Target alias.
  pub target_alias: Option<Alias<'a>>,
  /// Source relation or subquery.
  pub source: MergeSource,
  /// Source alias.
  pub source_alias: Option<Alias<'a>>,
  /// `ON` join condition.
  pub on: ExprAstId,
  /// `WHEN` clauses.
  pub when_li: NodeList,
  /// `RETURNING` items.
  pub returning_li: NodeList,
  /// `RETURNING WITH` aliases.
  pub returning: Option<Returning<'a>>,
  /// Source span.
  pub span: Span,
}

/// Source of a `MERGE` statement.
#[derive(Debug, Clone)]
pub enum MergeSource {
  /// Relation name.
  Relation(NodeList),
  /// Parsed `FROM` item, including joins.
  Item(NodeId),
  /// Subquery.
  Query(StmtId),
}

/// One `WHEN` clause of a `MERGE`.
#[derive(Debug, Clone)]
pub struct MergeWhen {
  /// Match side.
  pub matched: MergeMatch,
  /// Optional `AND` condition.
  pub condition: Option<ExprAstId>,
  /// Action to perform.
  pub action: MergeAction,
  /// Source span.
  pub span: Span,
}

/// Action of a `MERGE` clause.
#[derive(Debug, Clone)]
pub enum MergeAction {
  /// `UPDATE SET ...`.
  Update(NodeList),
  /// `DELETE`.
  Delete,
  /// `INSERT [(columns)] { VALUES (...) | DEFAULT VALUES }`.
  Insert {
    /// Optional column list.
    column_li: NodeList,
    /// Values; empty for `DEFAULT VALUES`.
    value_li: NodeList,
    /// Whether `DEFAULT VALUES` was used.
    default_values: bool,
  },
  /// `DO NOTHING`.
  DoNothing,
}

/// `COPY` statement.
#[derive(Debug, Clone)]
pub struct CopyStmt {
  /// Copied relation.
  pub relation: Option<NodeList>,
  /// Copied query.
  pub query: Option<StmtId>,
  /// Optional column list.
  pub column_li: NodeList,
  /// Copy direction.
  pub direction: CopyDirection,
  /// Data target.
  pub target: CopyTarget,
  /// Options.
  pub option_li: NodeList,
  /// `WHERE` predicate of a `COPY FROM`.
  pub where_clause: Option<ExprAstId>,
  /// Source span.
  pub span: Span,
}

/// Direction of a `COPY`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CopyDirection {
  /// `FROM`.
  From,
  /// `TO`.
  To,
}

/// Destination of a `COPY`.
#[derive(Debug, Clone, Copy)]
pub enum CopyTarget {
  /// `STDIN`.
  Stdin,
  /// `STDOUT`.
  Stdout,
  /// A file path expression.
  File(ExprAstId),
  /// `PROGRAM 'command'`.
  Program(ExprAstId),
}

/// One `COPY` option.
#[derive(Debug, Clone)]
pub struct CopyOption<'a> {
  /// Option name.
  pub name: Ident<'a>,
  /// Optional option value.
  pub value: Option<CopyValue<'a>>,
  /// Source span.
  pub span: Span,
}

/// Value of a `COPY` option.
#[derive(Debug, Clone)]
pub enum CopyValue<'a> {
  /// Bare identifier or keyword.
  Name(Ident<'a>),
  /// String literal.
  String(LocalHipStr<'a>),
  /// Numeric literal text.
  Number(&'a str),
  /// Parenthesized column list.
  Column(NodeList),
  /// Boolean literal.
  Bool(bool),
}
