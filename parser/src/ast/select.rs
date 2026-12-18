//! Query, set-expression, FROM and window nodes.

use anydb_base::{LockStrength, LockWait, SqlType};
use anydb_sql_ir::{FrameExclusion, FrameUnit, JoinKind, NullOrder, SortDir};
use hipstr::LocalHipStr;

use super::{ExprAstId, Ident, NodeId, NodeList, StmtId};
use crate::span::Span;

/// Whole query expression with `WITH`, ordering and row limits.
#[derive(Debug, Clone)]
pub struct SelectStmt {
  /// Optional common table expressions.
  pub with: Option<WithClause>,
  /// Set-expression body.
  pub body: NodeId,
  /// Final `ORDER BY` list.
  pub order_li: NodeList,
  /// `LIMIT`.
  pub limit: Option<Limit>,
  /// `OFFSET`.
  pub offset: Option<ExprAstId>,
  /// `FETCH FIRST/NEXT`.
  pub fetch: Option<FetchClause>,
  /// Row-locking clauses.
  pub locking_li: NodeList,
  /// Source span.
  pub span: Span,
}

/// `LIMIT` payload.
#[derive(Debug, Clone, Copy)]
pub enum Limit {
  /// `LIMIT ALL`.
  All,
  /// Row count expression.
  Expr(ExprAstId),
}

/// `FETCH FIRST/NEXT` clause.
#[derive(Debug, Clone, Copy)]
pub struct FetchClause {
  /// Row count; `None` means the default of one.
  pub count: Option<ExprAstId>,
  /// Whether `WITH TIES` was used.
  pub with_ties: bool,
  /// Source span.
  pub span: Span,
}

/// `WITH` clause.
#[derive(Debug, Clone)]
pub struct WithClause {
  /// Whether `RECURSIVE` was present.
  pub recursive: bool,
  /// CTE nodes.
  pub cte_li: NodeList,
  /// Source span.
  pub span: Span,
}

/// One common table expression.
#[derive(Debug, Clone)]
pub struct Cte<'a> {
  /// CTE name.
  pub name: Ident<'a>,
  /// Optional column aliases.
  pub column_li: NodeList,
  /// `Some(true)` for `MATERIALIZED`, `Some(false)` for `NOT MATERIALIZED`.
  pub materialized: Option<bool>,
  /// Defining statement.
  pub query: StmtId,
  /// Source span.
  pub span: Span,
}

/// Set-expression tree node.
#[derive(Debug, Clone)]
pub enum SetExpr {
  /// A plain `SELECT` core.
  Select(SelectCore),
  /// `UNION`, `INTERSECT` or `EXCEPT`.
  SetOp {
    /// Set operator.
    op: SetOp,
    /// Whether `ALL` was present.
    all: bool,
    /// Left operand.
    left: NodeId,
    /// Right operand.
    right: NodeId,
    /// Source span.
    span: Span,
  },
  /// `VALUES (row), (row), ...`.
  Values {
    /// Row nodes.
    row_li: NodeList,
    /// Source span.
    span: Span,
  },
  /// Parenthesized query.
  Paren {
    /// Inner statement.
    query: StmtId,
    /// Source span.
    span: Span,
  },
}

impl SetExpr {
  /// Source span of the set expression.
  pub const fn span(&self) -> Span {
    match self {
      Self::Select(core) => core.span,
      Self::SetOp { span, .. } | Self::Values { span, .. } | Self::Paren { span, .. } => *span,
    }
  }
}

/// Set operator.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SetOp {
  /// `UNION`.
  Union,
  /// `INTERSECT`.
  Intersect,
  /// `EXCEPT`.
  Except,
}

/// One `SELECT` core.
#[derive(Debug, Clone)]
pub struct SelectCore {
  /// `ALL`, `DISTINCT` or `DISTINCT ON`.
  pub distinct: Distinct,
  /// Output columns.
  pub target_li: NodeList,
  /// `INTO` target relation.
  pub into: Option<NodeList>,
  /// `FROM` items.
  pub from_li: NodeList,
  /// `WHERE` predicate.
  pub where_clause: Option<ExprAstId>,
  /// `GROUP BY` elements.
  pub group_li: NodeList,
  /// Whether `GROUP BY DISTINCT` was present.
  pub group_distinct: bool,
  /// `HAVING` predicate.
  pub having: Option<ExprAstId>,
  /// `WINDOW` definitions.
  pub window_li: NodeList,
  /// `QUALIFY` predicate.
  pub qualify: Option<ExprAstId>,
  /// Source span.
  pub span: Span,
}

/// `SELECT` distinct modifier.
#[derive(Debug, Clone, Copy)]
pub enum Distinct {
  /// `ALL` or no modifier.
  All,
  /// `DISTINCT`.
  Distinct,
  /// `DISTINCT ON (...)`.
  On(NodeList),
}

/// One output column.
#[derive(Debug, Clone)]
pub struct SelectTarget<'a> {
  /// Output expression.
  pub expr: ExprAstId,
  /// Optional alias.
  pub alias: Option<Ident<'a>>,
  /// Source span.
  pub span: Span,
}

/// One `FROM` item.
#[derive(Debug, Clone)]
pub struct FromItem<'a> {
  /// Source rows.
  pub kind: FromKind,
  /// Optional alias.
  pub alias: Option<Alias<'a>>,
  /// Optional `TABLESAMPLE` clause.
  pub sample: Option<TableSample<'a>>,
  /// Whether `LATERAL` was present.
  pub lateral: bool,
  /// Whether `WITH ORDINALITY` was present.
  pub with_ordinality: bool,
  /// Source span.
  pub span: Span,
}

/// `TABLESAMPLE method (args...) [REPEATABLE (seed)]` decoration.
#[derive(Debug, Clone)]
pub struct TableSample<'a> {
  /// Method name.
  pub method: Ident<'a>,
  /// Method arguments.
  pub arg_li: NodeList,
  /// Optional `REPEATABLE` seed expression.
  pub repeatable: Option<ExprAstId>,
  /// Source span.
  pub span: Span,
}

/// What a `FROM` item selects from.
#[derive(Debug, Clone)]
pub enum FromKind {
  /// Qualified relation name.
  Relation(NodeList),
  /// Set-returning function call.
  Function(ExprAstId),
  /// Subquery.
  Subquery(StmtId),
  /// Joined table node.
  Join(NodeId),
  /// `VALUES` body.
  Values(NodeId),
  /// `ROWS FROM (...)` list.
  RowsFrom(NodeList),
  /// Parenthesized `FROM` item.
  Paren(NodeId),
}

/// Table alias.
#[derive(Debug, Clone)]
pub struct Alias<'a> {
  /// Alias name.
  pub name: Ident<'a>,
  /// Optional column aliases.
  pub column_li: NodeList,
  /// Optional column definition types, parallel to `column_li`.
  ///
  /// `AS alias("col" type, ...)` keeps each declared type here so a
  /// record-returning function can bind its output columns; a plain
  /// `AS alias(a, b)` leaves the list empty.
  pub col_type_li: NodeList,
  /// Source span.
  pub span: Span,
}

/// Joined table.
#[derive(Debug, Clone)]
pub struct Join {
  /// Join kind.
  pub kind: JoinKind,
  /// Whether `NATURAL` was present.
  pub natural: bool,
  /// Left input.
  pub left: NodeId,
  /// Right input.
  pub right: NodeId,
  /// `ON` predicate.
  pub on: Option<ExprAstId>,
  /// `USING` column names.
  pub using_li: NodeList,
  /// Source span.
  pub span: Span,
}

/// One `ORDER BY` element.
#[derive(Debug, Clone)]
pub struct OrderByItem<'a> {
  /// Sort key.
  pub expr: ExprAstId,
  /// Direction.
  pub dir: SortDir,
  /// Null placement.
  pub null_order: NullOrder,
  /// `USING operator`.
  pub using_op: Option<LocalHipStr<'a>>,
  /// Source span.
  pub span: Span,
}

/// `WINDOW` definition or `OVER` specification.
#[derive(Debug, Clone)]
pub struct WindowDef<'a> {
  /// Window definition name from a `WINDOW` clause.
  pub name: Option<Ident<'a>>,
  /// Optional base window referenced by this specification.
  pub base: Option<Ident<'a>>,
  /// `PARTITION BY` expressions.
  pub partition_li: NodeList,
  /// `ORDER BY` items.
  pub order_li: NodeList,
  /// Frame clause.
  pub frame: Option<FrameClause>,
  /// Source span.
  pub span: Span,
}

/// Window frame clause.
#[derive(Debug, Clone, Copy)]
pub struct FrameClause {
  /// Frame unit.
  pub unit: FrameUnit,
  /// Frame start.
  pub start: FrameBound,
  /// Optional frame end.
  pub end: Option<FrameBound>,
  /// Frame exclusion.
  pub exclusion: FrameExclusion,
}

/// Window frame bound.
#[derive(Debug, Clone, Copy)]
pub enum FrameBound {
  /// `UNBOUNDED PRECEDING`.
  UnboundedPreceding,
  /// `expr PRECEDING`; `None` means the default offset.
  Preceding(Option<ExprAstId>),
  /// `CURRENT ROW`.
  CurrentRow,
  /// `expr FOLLOWING`; `None` means the default offset.
  Following(Option<ExprAstId>),
  /// `UNBOUNDED FOLLOWING`.
  UnboundedFollowing,
}

/// `GROUP BY` element.
#[derive(Debug, Clone)]
pub enum GroupingSet {
  /// Plain expression.
  Expr {
    /// Grouping expression.
    expr: ExprAstId,
    /// Source span.
    span: Span,
  },
  /// `ROLLUP (...)`.
  Rollup {
    /// Grouping element list.
    item_li: NodeList,
    /// Source span.
    span: Span,
  },
  /// `CUBE (...)`.
  Cube {
    /// Grouping element list.
    item_li: NodeList,
    /// Source span.
    span: Span,
  },
  /// `GROUPING SETS (...)`.
  SetList {
    /// Grouping element list.
    item_li: NodeList,
    /// Source span.
    span: Span,
  },
  /// Empty grouping set `()`.
  Empty(Span),
}

impl GroupingSet {
  /// Source span of the grouping element.
  pub const fn span(&self) -> Span {
    match self {
      Self::Expr { span, .. }
      | Self::Rollup { span, .. }
      | Self::Cube { span, .. }
      | Self::SetList { span, .. }
      | Self::Empty(span) => *span,
    }
  }
}

/// `CASE ... WHEN` arm.
#[derive(Debug, Clone, Copy)]
pub struct WhenClause {
  /// Condition.
  pub when: ExprAstId,
  /// Result.
  pub then: ExprAstId,
  /// Source span.
  pub span: Span,
}

/// Parsed type name.
#[derive(Debug, Clone)]
pub struct TypeName {
  /// Qualified name.
  pub name: NodeList,
  /// Type modifiers such as `varchar(10)`.
  pub typmod_li: NodeList,
  /// Number of trailing `[]` pairs.
  pub array_dim: u16,
  /// Resolved built-in or anydb extension type.
  pub builtin: Option<SqlType>,
  /// Source span.
  pub span: Span,
}

/// One row-locking clause.
#[derive(Debug, Clone)]
pub struct LockingClause {
  /// Lock strength.
  pub strength: LockStrength,
  /// Wait policy.
  pub wait: LockWait,
  /// `OF` relation names.
  pub of_li: NodeList,
  /// Source span.
  pub span: Span,
}
