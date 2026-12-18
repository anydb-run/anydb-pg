//! CREATE object bodies and table, column and constraint nodes.

use anydb_sql_ir::{NullOrder, PolicyCommand, ReferentialAction, SortDir};

use super::{ExprAstId, Ident, NodeId, NodeList, StmtId, stmt::GenericDef};
use crate::span::Span;

/// `CREATE` statement.
#[derive(Debug, Clone)]
pub struct CreateStmt {
  /// Created object.
  pub object: CreateObject,
  /// Whether `IF NOT EXISTS` was present.
  pub if_not_exists: bool,
  /// Source span.
  pub span: Span,
}

/// Created object.
#[derive(Debug, Clone)]
pub enum CreateObject {
  /// Org.
  Org(OrgDef),
  /// Database.
  Database(DatabaseDef),
  /// Schema.
  Schema(SchemaDef),
  /// Table.
  Table(TableDef),
  /// Index.
  Index(IndexDef),
  /// View or materialized view.
  View(ViewDef),
  /// Sequence.
  Sequence(SequenceDef),
  /// Type, domain or enum.
  Type(TypeDef),
  /// Role or user.
  Role(RoleDef),
  /// Row-level security policy.
  Policy(PolicyDef),
  /// Trigger.
  Trigger(TriggerDef),
  /// Function or procedure.
  Function(FunctionDef),
  /// Publication.
  Publication(PublicationDef),
  /// Subscription.
  Subscription(SubscriptionDef),
  /// Extension.
  Extension(CreateExtensionDef),
  /// Operator class declaration.
  OperatorClass(OperatorClassDef),
  /// Object kind outside the modelled grammar.
  Generic(GenericDef),
}

/// `CREATE OPERATOR CLASS` body.
#[derive(Debug, Clone)]
pub struct OperatorClassDef {
  /// Qualified operator class name; `None` when `CLASS` was omitted.
  pub name: Option<NodeList>,
  /// Source span.
  pub span: Span,
}

/// `CREATE EXTENSION` body.
#[derive(Debug, Clone)]
pub struct CreateExtensionDef {
  /// Extension name.
  pub name: NodeList,
  /// Whether `IF NOT EXISTS` was present.
  pub if_not_exists: bool,
  /// Optional target schema (`SCHEMA`).
  pub schema: Option<NodeList>,
  /// Optional version (`VERSION`).
  pub version: Option<ExprAstId>,
  /// Whether `CASCADE` was present.
  pub cascade: bool,
  /// Source span.
  pub span: Span,
}

/// `CREATE ORG` body.
#[derive(Debug, Clone)]
pub struct OrgDef {
  /// Org name.
  pub name: NodeList,
  /// Whether `IF NOT EXISTS` was present.
  pub if_not_exists: bool,
  /// Option nodes.
  pub option_li: NodeList,
  /// Source span.
  pub span: Span,
}

/// `CREATE DATABASE` body.
#[derive(Debug, Clone)]
pub struct DatabaseDef {
  /// Database name.
  pub name: NodeList,
  /// Option nodes.
  pub option_li: NodeList,
  /// `OWNER TO` role of `ALTER DATABASE`.
  pub owner: Option<NodeList>,
  /// Source span.
  pub span: Span,
}

/// `CREATE SCHEMA` body.
#[derive(Debug, Clone)]
pub struct SchemaDef {
  /// Schema name.
  pub name: NodeList,
  /// Whether `IF NOT EXISTS` was present.
  pub if_not_exists: bool,
  /// `AUTHORIZATION` role.
  pub authorization: NodeList,
  /// `OWNER TO` role of `ALTER SCHEMA`.
  pub owner: Option<NodeList>,
  /// Source span.
  pub span: Span,
}

/// `CREATE TABLE` body.
#[derive(Debug, Clone)]
pub struct TableDef {
  /// Table name.
  pub name: NodeList,
  /// Whether `IF NOT EXISTS` was present.
  pub if_not_exists: bool,
  /// Whether `TEMP`/`TEMPORARY` was present.
  pub temporary: bool,
  /// Whether `UNLOGGED` was present.
  pub unlogged: bool,
  /// Column and table-constraint nodes.
  pub element_li: NodeList,
  /// Explicit column names of `CREATE TABLE ... AS`.
  pub column_li: NodeList,
  /// Option nodes.
  pub option_li: NodeList,
  /// `CREATE TABLE ... AS` query.
  pub query: Option<StmtId>,
  /// `WITH [NO] DATA` of `CREATE TABLE ... AS`; `None` defaults to data.
  pub with_data: Option<bool>,
  /// Partition declaration or partition-child clause.
  pub partition: Option<TablePartition>,
  /// Source span.
  pub span: Span,
}

/// Partition declaration of one `CREATE TABLE`.
#[derive(Debug, Clone)]
pub enum TablePartition {
  /// `PARTITION BY strategy (keys) [PARTITIONS n]`.
  By(PartitionBy),
  /// `PARTITION OF parent ... bound [PARTITION BY ...]`.
  Of(PartitionOf),
}

/// `PARTITION BY` clause.
#[derive(Debug, Clone)]
pub struct PartitionBy {
  /// Partition strategy name (`RANGE`, `LIST` or `HASH`).
  pub strategy: NodeList,
  /// Partition key expressions.
  pub key_li: NodeList,
  /// Optional `PARTITIONS n` count.
  pub modulus: Option<ExprAstId>,
  /// Source span.
  pub span: Span,
}

/// `PARTITION OF` clause.
#[derive(Debug, Clone)]
pub struct PartitionOf {
  /// Parent relation name.
  pub parent: NodeList,
  /// Partition bound.
  pub bound: PartitionBound,
  /// Optional subpartition declaration for the new child.
  pub subpartition: Option<PartitionBy>,
  /// Source span.
  pub span: Span,
}

/// Bound of a partition child.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PartitionBound {
  /// `DEFAULT`.
  Default,
  /// `FOR VALUES IN (value, ...)`.
  List {
    /// One expression or row expression per list entry.
    value_li: NodeList,
  },
  /// `FOR VALUES FROM (lower) TO (upper)`.
  Range {
    /// Lower bound values.
    lower_li: NodeList,
    /// Upper bound values.
    upper_li: NodeList,
  },
  /// `FOR VALUES WITH (MODULUS m, REMAINDER r)`.
  Hash {
    /// `MODULUS` value expression.
    modulus: Option<ExprAstId>,
    /// `REMAINDER` value expression.
    remainder: Option<ExprAstId>,
  },
}

/// `CREATE INDEX` body.
#[derive(Debug, Clone)]
pub struct IndexDef {
  /// Optional index name.
  pub name: Option<NodeList>,
  /// Whether `IF NOT EXISTS` was present.
  pub if_not_exists: bool,
  /// Indexed relation.
  pub table: NodeList,
  /// Whether `ONLY` was present.
  pub only: bool,
  /// Whether `UNIQUE` was present.
  pub unique: bool,
  /// Whether `CONCURRENTLY` was present.
  pub concurrently: bool,
  /// Whether `NULLS NOT DISTINCT` was present.
  pub nulls_not_distinct: bool,
  /// Access method.
  pub method: NodeList,
  /// Index elements.
  pub element_li: NodeList,
  /// `INCLUDE` columns.
  pub include_li: NodeList,
  /// Partial-index predicate.
  pub where_clause: Option<ExprAstId>,
  /// Option nodes.
  pub option_li: NodeList,
  /// Source span.
  pub span: Span,
}

/// `CREATE VIEW` body.
#[derive(Debug, Clone)]
pub struct ViewDef {
  /// View name.
  pub name: NodeList,
  /// Whether `IF NOT EXISTS` was present.
  pub if_not_exists: bool,
  /// Column aliases.
  pub column_li: NodeList,
  /// Whether the view is materialized.
  pub materialized: bool,
  /// Defining query.
  pub query: Option<StmtId>,
  /// `WITH [NO] DATA`; `None` defaults to populated.
  pub with_data: Option<bool>,
  /// Option nodes.
  pub option_li: NodeList,
  /// Source span.
  pub span: Span,
}

/// `CREATE SEQUENCE` body.
#[derive(Debug, Clone)]
pub struct SequenceDef {
  /// Sequence name.
  pub name: NodeList,
  /// Whether `IF NOT EXISTS` was present.
  pub if_not_exists: bool,
  /// Option words the parser does not model, kept verbatim.
  pub option_li: NodeList,
  /// Structured sequence options.
  pub spec: SequenceSpec,
  /// Source span.
  pub span: Span,
}

/// Structured options of `CREATE SEQUENCE`.
#[derive(Debug, Clone, Default)]
pub struct SequenceSpec {
  /// `AS type`.
  pub data_type: Option<NodeId>,
  /// `INCREMENT [BY] value`.
  pub increment: Option<ExprAstId>,
  /// `START [WITH] value`.
  pub start: Option<ExprAstId>,
  /// `MINVALUE value`.
  pub min_value: Option<ExprAstId>,
  /// Whether `NO MINVALUE` was present.
  pub no_min_value: bool,
  /// `MAXVALUE value`.
  pub max_value: Option<ExprAstId>,
  /// Whether `NO MAXVALUE` was present.
  pub no_max_value: bool,
  /// `CACHE value`.
  pub cache: Option<ExprAstId>,
  /// `CYCLE` (`Some(true)`) or `NO CYCLE` (`Some(false)`).
  pub cycle: Option<bool>,
  /// `OWNED BY` clause.
  pub owned_by: Option<SequenceOwner>,
}

/// `OWNED BY` clause of a sequence.
#[derive(Debug, Clone)]
pub enum SequenceOwner {
  /// `OWNED BY table.column`.
  Column(NodeList),
  /// `OWNED BY NONE`.
  NoOwner,
}

/// `CREATE TYPE` body.
#[derive(Debug, Clone)]
pub struct TypeDef {
  /// Type name.
  pub name: NodeList,
  /// Whether `IF NOT EXISTS` was present.
  pub if_not_exists: bool,
  /// Type flavour.
  pub kind: TypeDefKind,
  /// Base type of a domain.
  pub base_type: Option<NodeId>,
  /// Enum labels or attributes.
  pub element_li: NodeList,
  /// Option nodes.
  pub option_li: NodeList,
  /// Source span.
  pub span: Span,
}

/// `CREATE TYPE` flavour.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TypeDefKind {
  /// `ENUM`.
  Enum,
  /// `DOMAIN`.
  Domain,
  /// Composite attributes.
  Composite,
  /// `RANGE`.
  Range,
  /// Shell type.
  Shell,
  /// Unmodelled flavour.
  Generic,
}

/// `CREATE ROLE`/`CREATE USER` body.
#[derive(Debug, Clone)]
pub struct RoleDef {
  /// Role name.
  pub name: NodeList,
  /// Option nodes.
  pub option_li: NodeList,
  /// Source span.
  pub span: Span,
}

/// `CREATE POLICY` body.
#[derive(Debug, Clone)]
pub struct PolicyDef {
  /// Policy name.
  pub name: NodeList,
  /// Target table.
  pub table: NodeList,
  /// Whether `AS PERMISSIVE` (`Some(true)`) or `RESTRICTIVE` was present.
  pub permissive: Option<bool>,
  /// Command this policy applies to.
  pub command: Option<PolicyCommand>,
  /// Roles.
  pub role_li: NodeList,
  /// `USING` predicate.
  pub using: Option<ExprAstId>,
  /// `WITH CHECK` predicate.
  pub check: Option<ExprAstId>,
  /// Source span.
  pub span: Span,
}

/// `CREATE [OR REPLACE] [CONSTRAINT] TRIGGER` body.
#[derive(Debug, Clone)]
pub struct TriggerDef {
  /// Whether `OR REPLACE` was present.
  pub or_replace: bool,
  /// Whether `CONSTRAINT` was present.
  pub is_constraint: bool,
  /// Trigger name.
  pub name: NodeList,
  /// Target table or view.
  pub table: NodeList,
  /// Timing.
  pub timing: Option<TriggerTiming>,
  /// Event names.
  pub event_li: NodeList,
  /// `UPDATE OF` column names (`Node::Ident`).
  pub update_col_li: NodeList,
  /// Whether `FOR EACH ROW` was present.
  pub for_each_row: bool,
  /// `REFERENCING OLD TABLE AS` alias (`Node::Ident`).
  pub referencing_old: Option<NodeId>,
  /// `REFERENCING NEW TABLE AS` alias (`Node::Ident`).
  pub referencing_new: Option<NodeId>,
  /// Whether `REFERENCING` used unsupported `OLD ROW` / `NEW ROW` syntax.
  pub referencing_has_row: bool,
  /// `FROM` referenced table for constraint triggers.
  pub from_table: Option<NodeList>,
  /// `[NOT] DEFERRABLE` (`Some(true)` = `DEFERRABLE`, `Some(false)` = `NOT DEFERRABLE`).
  pub deferrable: Option<bool>,
  /// `INITIALLY DEFERRED|IMMEDIATE` (`Some(true)` = `DEFERRED`, `Some(false)` = `IMMEDIATE`).
  pub initially_deferred: Option<bool>,
  /// Trigger function call name.
  pub function: NodeList,
  /// Trigger function argument nodes (`EXECUTE FUNCTION fn(arg, ...)`).
  pub arg_li: NodeList,
  /// `WHEN` predicate.
  pub when: Option<ExprAstId>,
  /// Source span.
  pub span: Span,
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

/// `CREATE FUNCTION` body.
#[derive(Debug, Clone)]
pub struct FunctionDef {
  /// Whether `OR REPLACE` was present.
  pub or_replace: bool,
  /// Function name.
  pub name: NodeList,
  /// Arguments.
  pub arg_li: NodeList,
  /// Whether the argument list parentheses were present.
  pub arg_list_present: bool,
  /// `OWNER TO` role of `ALTER FUNCTION`.
  pub owner: Option<NodeList>,
  /// Return type.
  pub return_type: Option<NodeId>,
  /// Whether `RETURNS SETOF` or `RETURNS TABLE` was present.
  pub returns_set: bool,
  /// `LANGUAGE` name.
  pub language: NodeList,
  /// Function body or object pathname expression.
  pub body: Option<ExprAstId>,
  /// Second `AS 'obj_file', 'link_symbol'` expression for C-language functions.
  pub link_symbol: Option<ExprAstId>,
  /// `STRICT` / `RETURNS NULL ON NULL INPUT` flag.
  pub strict: bool,
  /// Whether `SECURITY DEFINER` was declared instead of `SECURITY INVOKER`.
  pub security_definer: bool,
  /// Volatility (`0` = Immutable, `1` = Stable, `2` = Volatile).
  pub volatility: u8,
  /// Option nodes.
  pub option_li: NodeList,
  /// Source span.
  pub span: Span,
}

/// One function argument.
#[derive(Debug, Clone)]
pub struct FunctionArg<'a> {
  /// `IN`, `OUT`, `INOUT` or `VARIADIC`.
  pub mode: Option<Ident<'a>>,
  /// Argument name.
  pub name: Option<Ident<'a>>,
  /// Argument type.
  pub type_name: NodeId,
  /// Default expression.
  pub default: Option<ExprAstId>,
  /// Source span.
  pub span: Span,
}

/// One table column definition.
#[derive(Debug, Clone)]
pub struct ColumnDef<'a> {
  /// Column name.
  pub name: Ident<'a>,
  /// Column type.
  pub type_name: NodeId,
  /// Column constraints.
  pub constraint_li: NodeList,
  /// Source span.
  pub span: Span,
}

/// `MATCH` type of one `REFERENCES` clause; PostgreSQL-specific.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefMatch {
  /// `MATCH FULL`.
  Full,
  /// `MATCH PARTIAL` (accepted, not enforced by PostgreSQL either).
  Partial,
  /// `MATCH SIMPLE`, the default.
  Simple,
}

/// One column or table constraint.
#[derive(Debug, Clone)]
pub enum Constraint {
  /// `NOT NULL`.
  NotNull,
  /// `NULL`.
  Null,
  /// `DEFAULT expr`.
  Default(ExprAstId),
  /// `PRIMARY KEY`.
  PrimaryKey,
  /// `UNIQUE`.
  Unique,
  /// `CHECK (expr)`.
  Check(ExprAstId),
  /// `REFERENCES table [(columns)] [MATCH] [ON UPDATE] [ON DELETE]`.
  References {
    /// Referenced table.
    table: NodeList,
    /// Referenced columns.
    column_li: NodeList,
    /// Declared `MATCH` type, `None` when implicit (`MATCH SIMPLE`).
    match_type: Option<RefMatch>,
    /// `ON UPDATE` action, `None` when implicit (`NO ACTION`).
    on_update: Option<ReferentialAction>,
    /// `ON DELETE` action, `None` when implicit (`NO ACTION`).
    on_delete: Option<ReferentialAction>,
  },
  /// `GENERATED ALWAYS AS (expr) [STORED | VIRTUAL]`.
  Generated {
    /// Generation expression.
    expr: ExprAstId,
    /// `Some(true)` for `STORED`, `Some(false)` for `VIRTUAL`.
    stored: Option<bool>,
  },
  /// `GENERATED ... AS IDENTITY`.
  Identity {
    /// Whether `ALWAYS` was used instead of `BY DEFAULT`.
    always: bool,
  },
  /// `COLLATE collation`.
  Collate(NodeList),
  /// `CONSTRAINT name` wrapper is flattened; other clauses.
  Generic,
}

/// One table constraint.
#[derive(Debug, Clone)]
pub struct TableConstraint<'a> {
  /// Optional constraint name.
  pub name: Option<Ident<'a>>,
  /// Constraint body.
  pub constraint: Constraint,
  /// Index elements for key constraints.
  pub column_li: NodeList,
  /// Source span.
  pub span: Span,
}

/// `CREATE PUBLICATION` body.
#[derive(Debug, Clone)]
pub struct PublicationDef {
  /// Publication name.
  pub name: NodeList,
  /// Whether `ALL TABLES` was present.
  pub all_relation: bool,
  /// Whether `ALL SEQUENCES` was present.
  pub all_sequence: bool,
  /// `TABLE` entries.
  pub table_li: NodeList,
  /// `TABLES IN SCHEMA` schemas.
  pub schema_li: NodeList,
  /// Tables excluded by `EXCEPT (TABLE ...)`.
  pub except_li: NodeList,
  /// Option nodes.
  pub option_li: NodeList,
  /// Source span.
  pub span: Span,
}

/// One table listed by a publication statement.
#[derive(Debug, Clone)]
pub struct PublicationTable {
  /// Table name.
  pub table: NodeList,
  /// Published columns.
  pub column_li: NodeList,
  /// `WHERE (expr)` row filter.
  pub where_clause: Option<ExprAstId>,
  /// Source span.
  pub span: Span,
}

/// `CREATE SUBSCRIPTION` body.
#[derive(Debug, Clone)]
pub struct SubscriptionDef {
  /// Subscription name.
  pub name: NodeList,
  /// Connection string literal.
  pub conninfo: Option<ExprAstId>,
  /// Published publication names.
  pub publication_li: NodeList,
  /// Option nodes.
  pub option_li: NodeList,
  /// Source span.
  pub span: Span,
}

/// One index element.
#[derive(Debug, Clone)]
pub struct IndexElem {
  /// Indexed expression.
  pub expr: ExprAstId,
  /// Optional collation.
  pub collation: NodeList,
  /// Optional operator class.
  pub opclass: NodeList,
  /// Sort direction.
  pub dir: SortDir,
  /// Null placement.
  pub null_order: NullOrder,
  /// Source span.
  pub span: Span,
}
