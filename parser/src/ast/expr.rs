//! Expression nodes and their literal payloads.

use hipstr::LocalHipStr;

use super::{ExprAstId, NodeId, NodeList, StmtId};
use crate::{
  span::Span,
  token::{NumKind, StrKind},
};

/// Literal value.
#[derive(Debug, Clone)]
pub enum Literal<'a> {
  /// Numeric literal; `text` keeps the original spelling and separators.
  Number {
    /// Source spelling.
    text: &'a str,
    /// Numeric family.
    kind: NumKind,
  },
  /// String literal.
  String {
    /// Decoded contents.
    value: LocalHipStr<'a>,
    /// String family.
    kind: StrKind,
  },
  /// `TRUE` or `FALSE`.
  Bool(bool),
  /// `NULL`.
  Null,
}

/// Unary operator.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum UnaryOp<'a> {
  /// `+`.
  Plus,
  /// `-`.
  Minus,
  /// `NOT`.
  Not,
  /// `~`.
  BitNot,
  /// Any other prefix operator such as `@` or `|/`.
  Other(LocalHipStr<'a>),
}

/// One expression node.
#[derive(Debug, Clone)]
pub enum Expr<'a> {
  /// Qualified column reference; fields are [`crate::Node::Ident`] or [`crate::Node::Star`].
  ColumnRef {
    /// Identifier chain.
    field_li: NodeList,
    /// Source span.
    span: Span,
  },
  /// Literal constant.
  Literal {
    /// Constant value.
    lit: Literal<'a>,
    /// Source span.
    span: Span,
  },
  /// `$n` positional parameter.
  Param {
    /// One-based parameter number.
    id: u32,
    /// Source span.
    span: Span,
  },
  /// `:name` named parameter.
  NamedParam {
    /// Name without the leading colon.
    name: LocalHipStr<'a>,
    /// Source span.
    span: Span,
  },
  /// Prefix operator.
  Unary {
    /// Operator.
    op: UnaryOp<'a>,
    /// Operand.
    expr: ExprAstId,
    /// Source span.
    span: Span,
  },
  /// Infix operator, including JSON and regular-expression operators.
  Binary {
    /// Original operator text.
    op: LocalHipStr<'a>,
    /// Left operand.
    left: ExprAstId,
    /// Right operand.
    right: ExprAstId,
    /// Source span.
    span: Span,
  },
  /// `expr IS [NOT] NULL`.
  IsNull {
    /// Tested expression.
    expr: ExprAstId,
    /// Whether `NOT` was present.
    negated: bool,
    /// Source span.
    span: Span,
  },
  /// `expr IS [NOT] TRUE|FALSE|UNKNOWN`.
  IsBool {
    /// Tested expression.
    expr: ExprAstId,
    /// `None` for `UNKNOWN`.
    value: Option<bool>,
    /// Whether `NOT` was present.
    negated: bool,
    /// Source span.
    span: Span,
  },
  /// `expr IS [NOT] DISTINCT FROM other`.
  IsDistinct {
    /// Left expression.
    expr: ExprAstId,
    /// Right expression.
    other: ExprAstId,
    /// Whether `NOT` was present.
    negated: bool,
    /// Source span.
    span: Span,
  },
  /// `expr [NOT] BETWEEN [SYMMETRIC] low AND high`.
  Between {
    /// Tested expression.
    expr: ExprAstId,
    /// Lower bound.
    low: ExprAstId,
    /// Upper bound.
    high: ExprAstId,
    /// Whether `NOT` was present.
    negated: bool,
    /// Whether `SYMMETRIC` was present.
    symmetric: bool,
    /// Source span.
    span: Span,
  },
  /// `expr [NOT] IN (list)`.
  InList {
    /// Tested expression.
    expr: ExprAstId,
    /// Value list.
    value_li: NodeList,
    /// Whether `NOT` was present.
    negated: bool,
    /// Source span.
    span: Span,
  },
  /// `expr IS [NOT] <predicate>` such as `IS JSON` or `IS DOCUMENT`.
  IsPredicate {
    /// Tested expression.
    expr: ExprAstId,
    /// Whether `NOT` was present.
    negated: bool,
    /// Predicate name.
    kind: LocalHipStr<'a>,
    /// Source span.
    span: Span,
  },
  /// `expr [NOT] IN (subquery)`.
  InSubquery {
    /// Tested expression.
    expr: ExprAstId,
    /// Subquery statement.
    query: StmtId,
    /// Whether `NOT` was present.
    negated: bool,
    /// Source span.
    span: Span,
  },
  /// `expr operator ANY|SOME|ALL (array)` quantified comparison.
  Quantified {
    /// Left comparison operand.
    expr: ExprAstId,
    /// Comparison operator text.
    op: LocalHipStr<'a>,
    /// Whether `ALL` was used; `ANY` and `SOME` leave this false.
    all: bool,
    /// Whether the pattern operator was negated (`NOT LIKE ANY`).
    negated: bool,
    /// Array or subquery operand.
    array: ExprAstId,
    /// Source span.
    span: Span,
  },
  /// `expr [NOT] LIKE|ILIKE pattern [ESCAPE escape]`.
  Like {
    /// Tested expression.
    expr: ExprAstId,
    /// Pattern.
    pattern: ExprAstId,
    /// Whether `NOT` was present.
    negated: bool,
    /// Whether `ILIKE` was used.
    case_insensitive: bool,
    /// Optional `ESCAPE` expression.
    escape: Option<ExprAstId>,
    /// Source span.
    span: Span,
  },
  /// `expr [NOT] SIMILAR TO pattern [ESCAPE escape]`.
  Similar {
    /// Tested expression.
    expr: ExprAstId,
    /// Pattern.
    pattern: ExprAstId,
    /// Whether `NOT` was present.
    negated: bool,
    /// Optional `ESCAPE` expression.
    escape: Option<ExprAstId>,
    /// Source span.
    span: Span,
  },
  /// `CAST(expr AS type)` or `type 'literal'`.
  Cast {
    /// Cast operand.
    expr: ExprAstId,
    /// Target type node.
    type_name: NodeId,
    /// Source span.
    span: Span,
  },
  /// Array subscript or slice.
  Subscript {
    /// Subscripted expression.
    expr: ExprAstId,
    /// Lower index or slice start.
    lower: Option<ExprAstId>,
    /// Slice end.
    upper: Option<ExprAstId>,
    /// Whether the colon form was used.
    is_slice: bool,
    /// Source span.
    span: Span,
  },
  /// Field selection after a general expression.
  Field {
    /// Container expression.
    expr: ExprAstId,
    /// Field name; empty when `star` is set.
    field: LocalHipStr<'a>,
    /// Whether the field is `*`.
    star: bool,
    /// Source span.
    span: Span,
  },
  /// Function call.
  Func {
    /// Qualified function name.
    name: NodeList,
    /// Arguments.
    arg_li: NodeList,
    /// Whether `DISTINCT` was present.
    distinct: bool,
    /// Whether `VARIADIC` was present.
    variadic: bool,
    /// Aggregate `ORDER BY` list.
    order_li: NodeList,
    /// `FILTER (WHERE ...)`.
    filter: Option<ExprAstId>,
    /// `OVER` window node.
    over: Option<NodeId>,
    /// Source span.
    span: Span,
  },
  /// `CASE` expression.
  Case {
    /// Optional `CASE operand`.
    operand: Option<ExprAstId>,
    /// `WHEN ... THEN ...` arms.
    when_li: NodeList,
    /// Optional `ELSE` result.
    else_expr: Option<ExprAstId>,
    /// Source span.
    span: Span,
  },
  /// `ARRAY[...]` or `ARRAY(subquery)`.
  Array {
    /// Elements.
    element_li: NodeList,
    /// Subquery form.
    query: Option<StmtId>,
    /// Source span.
    span: Span,
  },
  /// Row constructor.
  Row {
    /// Elements.
    element_li: NodeList,
    /// Source span.
    span: Span,
  },
  /// Scalar subquery.
  Subquery {
    /// Subquery statement.
    query: StmtId,
    /// Source span.
    span: Span,
  },
  /// `[NOT] EXISTS (subquery)`.
  Exists {
    /// Subquery statement.
    query: StmtId,
    /// Whether `NOT` was present.
    negated: bool,
    /// Source span.
    span: Span,
  },
  /// `expr COLLATE collation`.
  Collate {
    /// Input expression.
    expr: ExprAstId,
    /// Qualified collation name.
    collation: NodeList,
    /// Source span.
    span: Span,
  },
  /// `expr AT TIME ZONE zone` or `expr AT LOCAL`.
  AtTimeZone {
    /// Input expression.
    expr: ExprAstId,
    /// Zone expression; `None` for `AT LOCAL`.
    zone: Option<ExprAstId>,
    /// Source span.
    span: Span,
  },
  /// `DEFAULT` in a `VALUES` row or assignment.
  Default {
    /// Source span.
    span: Span,
  },
}

impl Expr<'_> {
  /// Source span of the expression.
  pub const fn span(&self) -> Span {
    match self {
      Self::ColumnRef { span, .. }
      | Self::Literal { span, .. }
      | Self::Param { span, .. }
      | Self::NamedParam { span, .. }
      | Self::Unary { span, .. }
      | Self::Binary { span, .. }
      | Self::IsNull { span, .. }
      | Self::IsBool { span, .. }
      | Self::IsDistinct { span, .. }
      | Self::Between { span, .. }
      | Self::InList { span, .. }
      | Self::IsPredicate { span, .. }
      | Self::InSubquery { span, .. }
      | Self::Quantified { span, .. }
      | Self::Like { span, .. }
      | Self::Similar { span, .. }
      | Self::Cast { span, .. }
      | Self::Subscript { span, .. }
      | Self::Field { span, .. }
      | Self::Func { span, .. }
      | Self::Case { span, .. }
      | Self::Array { span, .. }
      | Self::Row { span, .. }
      | Self::Subquery { span, .. }
      | Self::Exists { span, .. }
      | Self::Collate { span, .. }
      | Self::AtTimeZone { span, .. }
      | Self::Default { span } => *span,
    }
  }

  /// Replaces the source span, used when a parenthesized expression is
  /// returned as-is and its outer parentheses must stay visible to callers
  /// that reconstruct SQL from spans.
  pub fn set_span(&mut self, new_span: Span) {
    match self {
      Self::ColumnRef { span, .. }
      | Self::Literal { span, .. }
      | Self::Param { span, .. }
      | Self::NamedParam { span, .. }
      | Self::Unary { span, .. }
      | Self::Binary { span, .. }
      | Self::IsNull { span, .. }
      | Self::IsBool { span, .. }
      | Self::IsDistinct { span, .. }
      | Self::Between { span, .. }
      | Self::InList { span, .. }
      | Self::IsPredicate { span, .. }
      | Self::InSubquery { span, .. }
      | Self::Quantified { span, .. }
      | Self::Like { span, .. }
      | Self::Similar { span, .. }
      | Self::Cast { span, .. }
      | Self::Subscript { span, .. }
      | Self::Field { span, .. }
      | Self::Func { span, .. }
      | Self::Case { span, .. }
      | Self::Array { span, .. }
      | Self::Row { span, .. }
      | Self::Subquery { span, .. }
      | Self::Exists { span, .. }
      | Self::Collate { span, .. }
      | Self::AtTimeZone { span, .. }
      | Self::Default { span } => *span = new_span,
    }
  }
}
