//! Syntax tree produced by the PL/pgSQL parser.
//!
//! Nodes are plain owned values: function bodies are compiled once and then
//! cached, so borrowing the source would extend the lifetime of every cached
//! plan for no benefit. Spans are kept for diagnostics.

use anydb_base::OwnedDatum;
use anydb_pg_parser::Span;

mod drop_impl;

use crate::value::{BinOp, UnOp};

/// Procedure or function declaration kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FunctionKind {
  /// `CREATE FUNCTION`.
  Function,
  /// `CREATE PROCEDURE`.
  Procedure,
  /// Anonymous `DO` block.
  Do,
}

/// Argument passing mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParamMode {
  /// Input only.
  In,
  /// Output only.
  Out,
  /// Input and output.
  InOut,
  /// Variadic input.
  Variadic,
}

impl ParamMode {
  /// Whether the mode consumes a caller-supplied value.
  #[inline]
  pub const fn is_input(self) -> bool {
    matches!(self, Self::In | Self::InOut | Self::Variadic)
  }

  /// Whether the mode contributes a result column.
  #[inline]
  pub const fn is_output(self) -> bool {
    matches!(self, Self::Out | Self::InOut)
  }
}

/// Function volatility declared in the header.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Volatility {
  /// `IMMUTABLE`.
  Immutable,
  /// `STABLE`.
  Stable,
  /// `VOLATILE`, PostgreSQL's default when no clause is written.
  #[default]
  Volatile,
}

/// Declared return shape.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReturnAst {
  /// `RETURNS void` or a procedure.
  Void,
  /// One scalar or composite value.
  One(String),
  /// `RETURNS SETOF type`.
  SetOf(String),
  /// `RETURNS TABLE (name type, ...)`.
  Table(Vec<ColAst>),
}

/// One `RETURNS TABLE` column.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColAst {
  /// Column name.
  pub name: String,
  /// Column type text.
  pub type_name: String,
}

/// One function argument.
#[derive(Debug, Clone)]
pub struct ParamAst {
  /// Optional name; unnamed arguments can still be referenced by position.
  pub name: Option<String>,
  /// Passing mode.
  pub mode: ParamMode,
  /// Type text as written.
  pub type_name: String,
  /// Default expression.
  pub default: Option<ExprAst>,
}

/// A parsed `CREATE FUNCTION` / `CREATE PROCEDURE` / `DO` header.
#[derive(Debug, Clone)]
pub struct FunctionAst {
  /// Schema-qualified name; empty for `DO`.
  pub name: String,
  /// Declaration kind.
  pub kind: FunctionKind,
  /// Arguments.
  pub param_li: Vec<ParamAst>,
  /// Return shape.
  pub ret: ReturnAst,
  /// `LANGUAGE` name, lower-case.
  pub lang: String,
  /// Volatility.
  pub volatility: Volatility,
  /// `STRICT` / `RETURNS NULL ON NULL INPUT`.
  pub strict: bool,
  /// `SECURITY DEFINER`.
  pub security_definer: bool,
  /// Whether a function-level `SET` clause is present.
  pub set_guc: bool,
  /// Compiled body.
  pub body: BlockAst,
  /// Original body text.
  pub body_src: String,
}

/// One declared variable.
#[derive(Debug, Clone)]
pub struct DeclAst {
  /// Variable name.
  pub name: String,
  /// Type text as written, including `%TYPE` and `%ROWTYPE`.
  pub type_name: String,
  /// `CONSTANT`.
  pub constant: bool,
  /// `NOT NULL`.
  pub not_null: bool,
  /// Initial value.
  pub default: Option<ExprAst>,
  /// `ALIAS FOR`.
  pub alias: Option<AliasAst>,
}

/// Alias target.
#[derive(Debug, Clone)]
pub enum AliasAst {
  /// `$n` positional argument.
  Param(u32),
  /// Another variable in an enclosing scope.
  Var(String),
}

/// One assignment destination.
#[derive(Debug, Clone)]
pub enum Target {
  /// Scalar variable.
  Var(String),
  /// Field of a record variable.
  Field {
    /// Record variable.
    base: String,
    /// Field name.
    field: String,
  },
  /// Array element.
  Index {
    /// Array variable.
    base: String,
    /// Subscript expression.
    index: ExprAst,
  },
}

/// One expression node.
#[derive(Debug, Clone)]
pub struct ExprAst {
  /// Node payload.
  pub kind: ExprKind,
  /// Source span.
  pub span: Span,
}

/// Expression payload.
#[derive(Debug, Clone)]
pub enum ExprKind {
  /// Literal value.
  Const(OwnedDatum),
  /// Variable reference.
  Var(String),
  /// `$n` positional argument.
  Arg(u32),
  /// `base.field`.
  Field(Box<ExprAst>, String),
  /// `base[index]`.
  Index(Box<ExprAst>, Box<ExprAst>),
  /// Function call evaluated by the host.
  Call(String, Vec<ExprAst>),
  /// `ARRAY[elem, ...]` constructor evaluated by the host.
  Array(Vec<ExprAst>),
  /// Parenthesized scalar subquery evaluated by the host.
  Query(SqlAst),
  /// `EXISTS (subquery)` evaluated by the host.
  Exists(SqlAst),
  /// Unary operator.
  Unary(UnOp, Box<ExprAst>),
  /// Binary operator.
  Binary(BinOp, Box<ExprAst>, Box<ExprAst>),
  /// `IS [NOT] NULL`.
  IsNull(Box<ExprAst>, bool),
  /// `IS [NOT] TRUE/FALSE`.
  IsTruth(Box<ExprAst>, bool, bool),
  /// `expr [NOT] IN (...)`.
  InList(Box<ExprAst>, Vec<ExprAst>, bool),
  /// `expr [NOT] BETWEEN low AND high`.
  Between(Box<ExprAst>, Box<ExprAst>, Box<ExprAst>, bool),
  /// `expr [NOT] LIKE pattern`.
  Like {
    /// Input value.
    expr: Box<ExprAst>,
    /// Pattern value.
    pattern: Box<ExprAst>,
    /// `NOT LIKE`.
    negated: bool,
    /// `ILIKE`.
    case_insensitive: bool,
  },
  /// `expr::type`.
  Cast(Box<ExprAst>, String),
  /// `CASE [operand] WHEN ... THEN ... ELSE ... END`.
  Case {
    /// Simple-case operand.
    operand: Option<Box<ExprAst>>,
    /// Condition/result pairs.
    when_li: Vec<(ExprAst, ExprAst)>,
    /// Else result.
    else_expr: Option<Box<ExprAst>>,
  },
}

/// One RAISE severity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RaiseLevel {
  /// `DEBUG`.
  Debug,
  /// `LOG`.
  Log,
  /// `INFO`.
  Info,
  /// `NOTICE`.
  Notice,
  /// `WARNING`.
  Warning,
  /// `EXCEPTION`.
  Exception,
}

/// A `USING` option on `RAISE`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RaiseOption {
  /// `MESSAGE`.
  Message,
  /// `DETAIL`.
  Detail,
  /// `HINT`.
  Hint,
  /// `ERRCODE`.
  Errcode,
  /// `COLUMN`.
  Column,
  /// `CONSTRAINT`.
  Constraint,
  /// `DATATYPE`.
  Datatype,
  /// `TABLE`.
  Table,
  /// `SCHEMA`.
  Schema,
}

/// Parsed `RAISE`.
#[derive(Debug, Clone)]
pub struct RaiseAst {
  /// Severity.
  pub level: RaiseLevel,
  /// Bare `RAISE;` inside a handler.
  pub rethrow: bool,
  /// Literal `SQLSTATE 'xxxxx'`.
  pub sqlstate: Option<String>,
  /// Format string expression.
  pub format: Option<ExprAst>,
  /// Format arguments.
  pub arg_li: Vec<ExprAst>,
  /// `USING` options.
  pub option_li: Vec<(RaiseOption, ExprAst)>,
}

/// `GET DIAGNOSTICS` item.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DiagItem {
  /// `RETURNED_SQLSTATE`.
  ReturnedSqlstate,
  /// `MESSAGE_TEXT`.
  MessageText,
  /// `PG_EXCEPTION_DETAIL`.
  ExceptionDetail,
  /// `PG_EXCEPTION_HINT`.
  ExceptionHint,
  /// `PG_EXCEPTION_CONTEXT`.
  ExceptionContext,
  /// `COLUMN_NAME`.
  ColumnName,
  /// `CONSTRAINT_NAME`.
  ConstraintName,
  /// `PG_DATATYPE_NAME`.
  DatatypeName,
  /// `TABLE_NAME`.
  TableName,
  /// `SCHEMA_NAME`.
  SchemaName,
  /// `ROW_COUNT`.
  RowCount,
}

/// One piece of an embedded SQL statement.
#[derive(Debug, Clone)]
pub enum SqlPiece {
  /// Verbatim text.
  Raw(String),
  /// A name that may resolve to a PL/pgSQL variable.
  Var {
    /// Original text used when the name is not a variable.
    text: String,
    /// Candidate variable name.
    name: String,
    /// Optional field when the source was `name.field`.
    field: Option<String>,
  },
}

/// Embedded SQL plus optional `INTO` targets.
#[derive(Debug, Clone)]
pub struct SqlAst {
  /// Statement text split around candidate variables.
  pub piece_li: Vec<SqlPiece>,
  /// `INTO` target list.
  pub into: Option<IntoAst>,
  /// Output column names inferred for a static `SELECT` / `RETURNING`.
  ///
  /// Lowering uses this to give a `record` variable the schema a `FOR` or
  /// `INTO` assignment installs. Dynamic SQL leaves it empty.
  pub out_col_li: Vec<String>,
}

/// `INTO [STRICT] target, ...`.
#[derive(Debug, Clone)]
pub struct IntoAst {
  /// Destinations.
  pub target_li: Vec<Target>,
  /// `STRICT`.
  pub strict: bool,
}

/// One statement `CASE` branch: conditions followed by a body.
pub type CaseBranch = (Vec<ExprAst>, Vec<Stmt>);

/// One statement.
#[derive(Debug, Clone)]
pub enum Stmt {
  /// Assignment.
  Assign {
    /// Destination.
    target: Box<Target>,
    /// Value.
    expr: Box<ExprAst>,
  },
  /// Nested `DECLARE ... BEGIN ... END` block.
  Block(Box<BlockAst>),
  /// `IF` / `ELSIF` / `ELSE`.
  If {
    /// Condition and body pairs.
    branch_li: Vec<(ExprAst, Vec<Stmt>)>,
    /// Else body.
    else_li: Vec<Stmt>,
  },
  /// Statement `CASE`.
  Case {
    /// Simple-case operand.
    operand: Option<Box<ExprAst>>,
    /// Conditions and bodies.
    when_li: Vec<CaseBranch>,
    /// Else body.
    else_li: Vec<Stmt>,
  },
  /// `LOOP ... END LOOP`.
  Loop {
    /// Optional label.
    label: Option<String>,
    /// Body.
    body: Vec<Stmt>,
  },
  /// `WHILE cond LOOP`.
  While {
    /// Optional label.
    label: Option<Box<String>>,
    /// Condition.
    cond: Box<ExprAst>,
    /// Body.
    body: Vec<Stmt>,
  },
  /// Integer `FOR` loop.
  ForRange {
    /// Optional label.
    label: Option<Box<String>>,
    /// Loop variable.
    var: Box<String>,
    /// `REVERSE`.
    reverse: bool,
    /// Lower bound.
    lo: Box<ExprAst>,
    /// Upper bound.
    hi: Box<ExprAst>,
    /// `BY` step.
    step: Option<Box<ExprAst>>,
    /// Body.
    body: Vec<Stmt>,
  },
  /// `FOR rec IN query LOOP`.
  ForQuery {
    /// Optional label.
    label: Option<Box<String>>,
    /// Record or row variable.
    rec: Box<String>,
    /// Query or dynamic `EXECUTE`.
    query: Box<QueryAst>,
    /// `USING` parameters for `EXECUTE`.
    using_li: Vec<ExprAst>,
    /// Body.
    body: Vec<Stmt>,
  },
  /// `FOREACH var IN ARRAY expr LOOP`.
  Foreach {
    /// Optional label.
    label: Option<Box<String>>,
    /// Target loop variable.
    var: Box<String>,
    /// Array expression to iterate over.
    array: Box<ExprAst>,
    /// Body.
    body: Vec<Stmt>,
  },
  /// `EXIT [label] [WHEN cond]`.
  Exit {
    /// Optional target label.
    label: Option<String>,
    /// Guard condition.
    when: Option<Box<ExprAst>>,
  },
  /// `CONTINUE [label] [WHEN cond]`.
  Continue {
    /// Optional target label.
    label: Option<String>,
    /// Guard condition.
    when: Option<Box<ExprAst>>,
  },
  /// `RETURN [expr]`.
  Return(Option<Box<ExprAst>>),
  /// `RETURN NEXT [expr]`.
  ReturnNext(Option<Box<ExprAst>>),
  /// `RETURN QUERY ...`.
  ReturnQuery(Box<QueryAst>),
  /// `RETURN QUERY EXECUTE ...`.
  ReturnQueryExecute {
    /// Dynamic SQL expression.
    sql: Box<ExprAst>,
    /// `USING` parameters.
    using_li: Vec<ExprAst>,
  },
  /// `RAISE`.
  Raise(Box<RaiseAst>),
  /// Dynamic `EXECUTE`.
  Execute {
    /// SQL text expression.
    sql: Box<ExprAst>,
    /// `INTO` targets.
    into: Option<IntoAst>,
    /// `USING` parameters.
    using_li: Vec<ExprAst>,
  },
  /// `GET DIAGNOSTICS`.
  GetDiag {
    /// `STACKED` rather than `CURRENT`.
    stacked: bool,
    /// Destination/item pairs.
    assign_li: Vec<(Target, DiagItem)>,
  },
  /// `COMMIT`.
  Commit,
  /// `ROLLBACK`.
  Rollback,
  /// `PERFORM query`.
  Perform(Box<QueryAst>),
  /// Embedded SQL statement.
  Sql(Box<SqlAst>),
  /// `NULL;`.
  Null,
}

/// Dynamic `EXECUTE` query description.
#[derive(Debug, Clone)]
pub struct QueryAst {
  /// Static statement, or empty for a dynamic query.
  pub stmt: SqlAst,
  /// Dynamic SQL expression.
  pub sql: Option<ExprAst>,
}

/// One `EXCEPTION` handler.
#[derive(Debug, Clone)]
pub struct HandlerAst {
  /// Condition names or SQLSTATEs; empty means `OTHERS`.
  pub cond_li: Vec<String>,
  /// Handler body.
  pub body: Vec<Stmt>,
}

/// `DECLARE ... BEGIN ... [EXCEPTION ...] END`.
#[derive(Debug, Clone)]
pub struct BlockAst {
  /// Optional `<<label>>`.
  pub label: Option<String>,
  /// Declarations.
  pub decl_li: Vec<DeclAst>,
  /// Statements.
  pub stmt_li: Vec<Stmt>,
  /// Exception handlers.
  pub handler_li: Vec<HandlerAst>,
}

#[cfg(test)]
mod tests {
  use std::thread;

  use super::*;

  #[test]
  fn deep_expr_and_stmt_drop_iteratively_on_small_stack() {
    let handle = thread::Builder::new()
      .stack_size(512 * 1024)
      .spawn(|| {
        let mut expr = ExprAst {
          kind: ExprKind::Arg(1),
          span: Span::default(),
        };
        for _ in 0..10_000 {
          expr = ExprAst {
            kind: ExprKind::Unary(UnOp::Neg, Box::new(expr)),
            span: Span::default(),
          };
        }
        drop(expr);

        let mut block = BlockAst {
          label: None,
          decl_li: Vec::new(),
          stmt_li: vec![Stmt::Null],
          handler_li: Vec::new(),
        };
        for _ in 0..10_000 {
          block = BlockAst {
            label: None,
            decl_li: Vec::new(),
            stmt_li: vec![Stmt::Block(Box::new(block))],
            handler_li: Vec::new(),
          };
        }
        drop(Stmt::Block(Box::new(block)));
      })
      .expect("spawn small stack thread");
    handle.join().expect("iterative drop must not overflow");
  }
}
