//! Statement nodes and the transaction, utility and session statements.

use core::mem::size_of;

use hipstr::LocalHipStr;

use super::{
  ExprAstId, Ident, NodeList, StmtId,
  alter::{AlterStmt, DropBehavior, DropStmt, ReassignOwnedStmt},
  ddl::CreateStmt,
  dml::{CopyStmt, CopyValue, DeleteStmt, InsertStmt, MergeStmt, UpdateStmt},
  expr::Literal,
  select::SelectStmt,
};
use crate::span::Span;

/// Statement node.
#[derive(Debug, Clone)]
pub enum Stmt<'a> {
  /// A `SELECT`, `VALUES` or parenthesized query.
  Select(Box<SelectStmt>),
  /// `INSERT`.
  Insert(Box<InsertStmt<'a>>),
  /// `UPDATE`.
  Update(Box<UpdateStmt<'a>>),
  /// `DELETE`.
  Delete(Box<DeleteStmt<'a>>),
  /// `MERGE`.
  Merge(Box<MergeStmt<'a>>),
  /// `COPY`.
  Copy(Box<CopyStmt>),
  /// `CREATE ...`.
  Create(Box<CreateStmt>),
  /// `ALTER ...`.
  Alter(Box<AlterStmt>),
  /// `DROP ...`.
  Drop(DropStmt),
  /// `GRANT` or `REVOKE`.
  Grant(GrantStmt),
  /// `REASSIGN OWNED`.
  ReassignOwned(ReassignOwnedStmt),
  /// `TRUNCATE`.
  Truncate(TruncateStmt),
  /// `COMMENT ON`.
  Comment(CommentStmt),
  /// `LISTEN`.
  Listen(ListenStmt),
  /// `NOTIFY`.
  Notify(NotifyStmt),
  /// Transaction control.
  Transaction(TransactionStmt),
  /// `PREPARE`.
  Prepare(PrepareStmt),
  /// `EXECUTE`.
  Execute(ExecuteStmt),
  /// `DEALLOCATE`.
  Deallocate(DeallocateStmt),
  /// `SET`.
  Set(SetStmt),
  /// `SET CONSTRAINTS`.
  SetConstraints(SetConstraintsStmt),
  /// `SHOW`.
  Show(ShowStmt),
  /// `RESET`.
  Reset(ResetStmt),
  /// `EXPLAIN`.
  Explain(ExplainStmt),
  /// `DO`.
  Do(DoStmt),
  /// `USE ORG`.
  UseOrg(UseOrgStmt),
  /// `VACUUM`.
  Vacuum(VacuumStmt),
  /// `ANALYZE` or `ANALYSE`.
  Analyze(AnalyzeStmt),
  /// `CALL`.
  Call(CallStmt),
  /// `REFRESH MATERIALIZED VIEW`.
  RefreshMaterializedView(RefreshMatViewStmt),
  /// `UNLISTEN`.
  Unlisten(UnlistenStmt),
  /// `DISCARD`.
  Discard(DiscardStmt),
  /// `DECLARE CURSOR`.
  Declare(Box<DeclareStmt>),
  /// `FETCH` or `MOVE`.
  Fetch(FetchStmt),
  /// `CLOSE`.
  Close(CloseStmt),
  /// `CLUSTER`.
  Cluster(ClusterStmt),
  /// `REINDEX`.
  Reindex(ReindexStmt),
  /// `LOCK TABLE`.
  Lock(LockStmt),
  /// Statement family not modelled beyond its token span.
  Generic(GenericStmt<'a>),
}

impl<'a> Stmt<'a> {
  /// Source span of the statement.
  pub const fn span(&self) -> Span {
    match self {
      Self::Select(stmt) => stmt.span,
      Self::Insert(stmt) => stmt.span,
      Self::Update(stmt) => stmt.span,
      Self::Delete(stmt) => stmt.span,
      Self::Merge(stmt) => stmt.span,
      Self::Copy(stmt) => stmt.span,
      Self::Create(stmt) => stmt.span,
      Self::Alter(stmt) => stmt.span,
      Self::Drop(stmt) => stmt.span,
      Self::Grant(stmt) => stmt.span,
      Self::ReassignOwned(stmt) => stmt.span,
      Self::Truncate(stmt) => stmt.span,
      Self::Comment(stmt) => stmt.span,
      Self::Listen(stmt) => stmt.span,
      Self::Notify(stmt) => stmt.span,
      Self::Transaction(stmt) => stmt.span,
      Self::Prepare(stmt) => stmt.span,
      Self::Execute(stmt) => stmt.span,
      Self::Deallocate(stmt) => stmt.span,
      Self::Set(stmt) => stmt.span,
      Self::SetConstraints(stmt) => stmt.span,
      Self::Show(stmt) => stmt.span,
      Self::Reset(stmt) => stmt.span,
      Self::Explain(stmt) => stmt.span,
      Self::Do(stmt) => stmt.span,
      Self::UseOrg(stmt) => stmt.span,
      Self::Vacuum(stmt) => stmt.span,
      Self::Analyze(stmt) => stmt.span,
      Self::Call(stmt) => stmt.span,
      Self::RefreshMaterializedView(stmt) => stmt.span,
      Self::Unlisten(stmt) => stmt.span,
      Self::Discard(stmt) => stmt.span,
      Self::Declare(stmt) => stmt.span,
      Self::Fetch(stmt) => stmt.span,
      Self::Close(stmt) => stmt.span,
      Self::Cluster(stmt) => stmt.span,
      Self::Reindex(stmt) => stmt.span,
      Self::Lock(stmt) => stmt.span,
      Self::Generic(stmt) => stmt.span,
    }
  }

  /// Borrows the statement when it is a query.
  pub const fn as_select(&self) -> Option<&SelectStmt> {
    match self {
      Self::Select(stmt) => Some(stmt),
      _ => None,
    }
  }
}
/// `GRANT` or `REVOKE` statement.
#[derive(Debug, Clone)]
pub struct GrantStmt {
  /// Whether this is a `REVOKE`.
  pub revoke: bool,
  /// Granted privileges or roles.
  pub privilege_li: NodeList,
  /// Structured privilege set built from `privilege_li`.
  pub privilege_set: PrivilegeSet,
  /// Optional object kind after `ON`.
  pub object: Option<GrantObject>,
  /// Schema-wide family of `ALL TABLES/SEQUENCES/FUNCTIONS/ROUTINES IN SCHEMA`.
  pub all_in_schema: Option<GrantFamily>,
  /// Object names; the schema names for `ALL ... IN SCHEMA`.
  pub object_li: NodeList,
  /// Grantees.
  pub role_li: NodeList,
  /// `WITH GRANT OPTION` or `GRANT OPTION FOR`.
  pub grant_option: bool,
  /// `CASCADE` (`Some(true)`) or `RESTRICT` (`Some(false)`).
  pub behavior: Option<DropBehavior>,
  /// Source span.
  pub span: Span,
}

/// Structured privilege set of one `GRANT`/`REVOKE`.
///
/// The bit per privilege mirrors the table ACL bitmap, so a consumer can map
/// the set onto its storage without re-reading privilege words.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct PrivilegeSet {
  /// One bit per [`Privilege`], positioned by `Privilege::BIT`.
  pub mask: u16,
}

impl PrivilegeSet {
  /// Records `kind` in the set.
  #[inline]
  pub const fn insert(&mut self, kind: Privilege) {
    self.mask |= kind.bit();
  }

  /// Whether `kind` is part of the set.
  #[inline]
  pub const fn contains(self, kind: Privilege) -> bool {
    self.mask & kind.bit() != 0
  }

  /// Whether no privilege was recorded.
  #[inline]
  pub const fn is_empty(self) -> bool {
    self.mask == 0
  }
}

/// Privilege named by a `GRANT`/`REVOKE` statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Privilege {
  /// `SELECT`.
  Select,
  /// `INSERT`.
  Insert,
  /// `UPDATE`.
  Update,
  /// `DELETE`.
  Delete,
  /// `TRUNCATE`.
  Truncate,
  /// `REFERENCES`.
  References,
  /// `TRIGGER`.
  Trigger,
  /// `EXECUTE`.
  Execute,
  /// `USAGE`.
  Usage,
  /// `CREATE`.
  Create,
  /// `CONNECT`.
  Connect,
  /// `TEMPORARY`/`TEMP`.
  Temporary,
  /// `ALL`/`ALL PRIVILEGES`.
  All,
}

impl Privilege {
  /// Bit position of the privilege inside [`PrivilegeSet::mask`].
  #[inline]
  pub const fn bit(self) -> u16 {
    match self {
      Self::Select => 1,
      Self::Insert => 1 << 1,
      Self::Update => 1 << 2,
      Self::Delete => 1 << 3,
      Self::Truncate => 1 << 4,
      Self::References => 1 << 5,
      Self::Trigger => 1 << 6,
      Self::Execute => 1 << 7,
      Self::Usage => 1 << 8,
      Self::Create => 1 << 9,
      Self::Connect => 1 << 10,
      Self::Temporary => 1 << 11,
      Self::All => 1 << 12,
    }
  }
}

/// Schema-wide object family of `GRANT ALL ... IN SCHEMA`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GrantFamily {
  /// `ALL TABLES IN SCHEMA`.
  Table,
  /// `ALL SEQUENCES IN SCHEMA`.
  Sequence,
  /// `ALL FUNCTIONS IN SCHEMA`.
  Function,
  /// `ALL ROUTINES IN SCHEMA`.
  Routine,
}

/// Object kind of a privilege statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GrantObject {
  /// `TABLE`.
  Table,
  /// `SCHEMA`.
  Schema,
  /// `DATABASE`.
  Database,
  /// `SEQUENCE`.
  Sequence,
  /// `FUNCTION`/`PROCEDURE`/`ROUTINE`.
  Function,
  /// `TYPE`.
  Type,
  /// `DOMAIN`.
  Domain,
  /// `LANGUAGE`.
  Language,
  /// Unmodelled kind.
  Generic,
}

/// `TRUNCATE` statement.
#[derive(Debug, Clone)]
pub struct TruncateStmt {
  /// Truncated relations.
  pub table_li: NodeList,
  /// Relations in `table_li` preceded by `ONLY`.
  pub only_li: NodeList,
  /// Whether `RESTART IDENTITY` was present.
  pub restart_identity: bool,
  /// Whether `CASCADE` was present.
  pub cascade: bool,
  /// Source span.
  pub span: Span,
}

/// `COMMENT ON` statement.
#[derive(Debug, Clone)]
pub struct CommentStmt {
  /// Object kind words.
  pub kind: NodeList,
  /// Object name.
  pub object: NodeList,
  /// Comment text; `None` for `IS NULL`.
  pub comment: Option<ExprAstId>,
  /// Source span.
  pub span: Span,
}

/// `LISTEN` statement.
#[derive(Debug, Clone)]
pub struct ListenStmt {
  /// Channel name.
  pub channel: NodeList,
  /// Source span.
  pub span: Span,
}

/// `NOTIFY` statement.
#[derive(Debug, Clone)]
pub struct NotifyStmt {
  /// Channel name.
  pub channel: NodeList,
  /// Optional payload expression.
  pub payload: Option<ExprAstId>,
  /// Source span.
  pub span: Span,
}

/// Transaction control statement.
#[derive(Debug, Clone)]
pub struct TransactionStmt {
  /// Statement kind.
  pub kind: TransactionKind,
  /// Isolation and read-only mode words.
  pub mode_li: NodeList,
  /// Savepoint name.
  pub savepoint: Option<NodeList>,
  /// Source span.
  pub span: Span,
}

/// Transaction control kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransactionKind {
  /// `BEGIN`.
  Begin,
  /// `START TRANSACTION`.
  Start,
  /// `COMMIT`/`END`.
  Commit,
  /// `ROLLBACK`/`ABORT`.
  Rollback,
  /// `SAVEPOINT`.
  Savepoint,
  /// `RELEASE`.
  Release,
  /// `ROLLBACK TO`.
  RollbackTo,
  /// `PREPARE TRANSACTION`.
  Prepare,
  /// `COMMIT PREPARED`.
  CommitPrepared,
  /// `ROLLBACK PREPARED`.
  RollbackPrepared,
}

/// `PREPARE` statement.
#[derive(Debug, Clone)]
pub struct PrepareStmt {
  /// Statement name.
  pub name: NodeList,
  /// Optional parameter types.
  pub type_li: NodeList,
  /// Prepared statement.
  pub query: StmtId,
  /// Source span.
  pub span: Span,
}

/// `EXECUTE` statement.
#[derive(Debug, Clone)]
pub struct ExecuteStmt {
  /// Statement name.
  pub name: NodeList,
  /// Arguments.
  pub arg_li: NodeList,
  /// Source span.
  pub span: Span,
}

/// `DEALLOCATE` statement.
#[derive(Debug, Clone)]
pub struct DeallocateStmt {
  /// Statement name; `None` for `ALL`.
  pub name: Option<NodeList>,
  /// Source span.
  pub span: Span,
}

/// `SET` statement.
#[derive(Debug, Clone)]
pub struct SetStmt {
  /// Whether `LOCAL` was present.
  pub local: bool,
  /// Whether `SESSION` was present.
  pub session: bool,
  /// Parameter name.
  pub name: NodeList,
  /// Values.
  pub value_li: NodeList,
  /// Whether `DEFAULT` was used.
  pub is_default: bool,
  /// Source span.
  pub span: Span,
}

/// `SET CONSTRAINTS { ALL | name [, ...] } { DEFERRED | IMMEDIATE }` statement.
#[derive(Debug, Clone)]
pub struct SetConstraintsStmt {
  /// Constraint names; empty when `all` is true.
  pub name_li: NodeList,
  /// Whether `ALL` was specified.
  pub all: bool,
  /// `true` for `DEFERRED`, `false` for `IMMEDIATE`.
  pub deferred: bool,
  /// Source span.
  pub span: Span,
}

/// `SHOW` statement.
#[derive(Debug, Clone)]
pub struct ShowStmt {
  /// Parameter words; `ALL` is stored as a single word.
  pub name: NodeList,
  /// Source span.
  pub span: Span,
}

/// `RESET` statement.
#[derive(Debug, Clone)]
pub struct ResetStmt {
  /// Parameter words; `ALL` is stored as a single word.
  pub name: NodeList,
  /// Source span.
  pub span: Span,
}

/// `EXPLAIN` statement.
#[derive(Debug, Clone)]
pub struct ExplainStmt {
  /// Option nodes.
  pub option_li: NodeList,
  /// Explained statement.
  pub query: StmtId,
  /// Source span.
  pub span: Span,
}

/// One `EXPLAIN` option.
#[derive(Debug, Clone)]
pub struct ExplainOption<'a> {
  /// Option name.
  pub name: Ident<'a>,
  /// Option value.
  pub value: Option<CopyValue<'a>>,
  /// Source span.
  pub span: Span,
}

/// `DO` statement.
#[derive(Debug, Clone)]
pub struct DoStmt {
  /// Code expression.
  pub code: ExprAstId,
  /// `LANGUAGE` name.
  pub language: NodeList,
  /// Source span.
  pub span: Span,
}

/// `USE ORG` statement.
#[derive(Debug, Clone)]
pub struct UseOrgStmt {
  /// Org name.
  pub name: NodeList,
  /// Source span.
  pub span: Span,
}

/// `VACUUM` statement.
#[derive(Debug, Clone)]
pub struct VacuumStmt {
  /// Option nodes.
  pub option_li: NodeList,
  /// Vacuumed relations.
  pub table_li: NodeList,
  /// Source span.
  pub span: Span,
}

/// `ANALYZE` or `ANALYSE` statement.
#[derive(Debug, Clone)]
pub struct AnalyzeStmt {
  /// Option nodes.
  pub option_li: NodeList,
  /// Analyzed relations.
  pub table_li: NodeList,
  /// Source span.
  pub span: Span,
}

/// `CALL` statement.
#[derive(Debug, Clone)]
pub struct CallStmt {
  /// Called procedure name.
  pub function: NodeList,
  /// Argument expressions.
  pub arg_li: NodeList,
  /// Source span.
  pub span: Span,
}

/// `REFRESH MATERIALIZED VIEW` statement.
#[derive(Debug, Clone)]
pub struct RefreshMatViewStmt {
  /// Whether `CONCURRENTLY` was present.
  pub concurrently: bool,
  /// Materialized view name.
  pub name: NodeList,
  /// `WITH [NO] DATA`; `None` keeps the current contents.
  pub with_data: Option<bool>,
  /// Source span.
  pub span: Span,
}

/// `UNLISTEN` statement.
#[derive(Debug, Clone)]
pub struct UnlistenStmt {
  /// Channel name.
  pub name: NodeList,
  /// Whether `*` was used.
  pub star: bool,
  /// Source span.
  pub span: Span,
}

/// `DISCARD` statement.
#[derive(Debug, Clone)]
pub struct DiscardStmt {
  /// Discarded resource.
  pub kind: DiscardKind,
  /// Source span.
  pub span: Span,
}

/// Resource discarded by [`DiscardStmt`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DiscardKind {
  /// `ALL`.
  All,
  /// `PLANS`.
  Plan,
  /// `SEQUENCES`.
  Sequence,
  /// `TEMP` or `TEMPORARY`.
  Temporary,
}

/// `DECLARE` cursor statement.
#[derive(Debug, Clone)]
pub struct DeclareStmt {
  /// Cursor name (`Ident`).
  pub name: NodeList,
  /// Whether `BINARY` was specified.
  pub binary: bool,
  /// Whether `INSENSITIVE` was specified.
  pub insensitive: bool,
  /// `Some(true)` for `SCROLL`, `Some(false)` for `NO SCROLL`.
  pub scroll: Option<bool>,
  /// `Some(true)` for `WITH HOLD`, `Some(false)` for `WITHOUT HOLD`.
  pub with_hold: Option<bool>,
  /// Cursor query statement.
  pub query: StmtId,
  /// Source span.
  pub span: Span,
}

/// Direction of a `FETCH` or `MOVE` statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CursorDirection {
  /// `NEXT`.
  Next,
  /// `PRIOR`.
  Prior,
  /// `FIRST`.
  First,
  /// `LAST`.
  Last,
  /// `ABSOLUTE count`.
  Absolute(i64),
  /// `RELATIVE count`.
  Relative(i64),
  /// `FORWARD [count]`.
  Forward(Option<i64>),
  /// `BACKWARD [count]`.
  Backward(Option<i64>),
  /// `ALL`.
  All,
  /// `FORWARD ALL`.
  ForwardAll,
  /// `BACKWARD ALL`.
  BackwardAll,
  /// Bare signed row count (`FETCH count` / `FETCH -count`).
  Count(i64),
}

/// `FETCH` or `MOVE` cursor statement.
#[derive(Debug, Clone)]
pub struct FetchStmt {
  /// `true` for `MOVE`, `false` for `FETCH`.
  pub move_only: bool,
  /// Fetch/move direction and count.
  pub direction: CursorDirection,
  /// Cursor name (`Ident`).
  pub name: NodeList,
  /// Source span.
  pub span: Span,
}

/// `CLOSE` cursor statement.
#[derive(Debug, Clone)]
pub struct CloseStmt {
  /// Cursor name (`Ident`); `None` for `CLOSE ALL`.
  pub name: Option<NodeList>,
  /// Source span.
  pub span: Span,
}

/// `CLUSTER` statement.
#[derive(Debug, Clone)]
pub struct ClusterStmt {
  /// Parenthesized option nodes.
  pub option_li: NodeList,
  /// Whether bare `VERBOSE` was specified.
  pub verbose: bool,
  /// Optional target table (`Node::Ident` chain).
  pub table: NodeList,
  /// Optional index name after `USING` (`Node::Ident` chain).
  pub index: Option<NodeList>,
  /// Source span.
  pub span: Span,
}

/// Target kind of a `REINDEX` statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReindexKind {
  /// `INDEX`.
  Index,
  /// `TABLE`.
  Table,
  /// `SCHEMA`.
  Schema,
  /// `DATABASE`.
  Database,
  /// `SYSTEM`.
  System,
}

/// `REINDEX` statement.
#[derive(Debug, Clone)]
pub struct ReindexStmt {
  /// Parenthesized option nodes.
  pub option_li: NodeList,
  /// Reindex target kind.
  pub kind: ReindexKind,
  /// Whether `CONCURRENTLY` was specified.
  pub concurrently: bool,
  /// Target name (`Node::Ident` chain); empty when omitted (`REINDEX SYSTEM`).
  pub target: NodeList,
  /// Source span.
  pub span: Span,
}

/// Statement family captured without a detailed grammar.
#[derive(Debug, Clone)]
pub struct GenericStmt<'a> {
  /// Leading keyword, if any.
  pub keyword: Option<LocalHipStr<'a>>,
  /// Source span.
  pub span: Span,
}

/// Unmodelled `CREATE`/`ALTER` object kind.
#[derive(Debug, Clone)]
pub struct GenericDef {
  /// Object kind words.
  pub kind: NodeList,
  /// Source span.
  pub span: Span,
}

/// One generic statement option such as `OWNER = x`.
#[derive(Debug, Clone)]
pub struct StmtOption<'a> {
  /// Option name.
  pub name: Ident<'a>,
  /// Option value.
  pub value: Option<StmtOptionValue<'a>>,
  /// Source span.
  pub span: Span,
}

/// Value of a generic statement option.
#[derive(Debug, Clone)]
pub enum StmtOptionValue<'a> {
  /// Bare name.
  Name(Ident<'a>),
  /// Parenthesized name list.
  NameList(NodeList),
  /// Literal value.
  Literal(Literal<'a>),
}

/// A statement node is pointer-sized plus its tag.
const _: [(); 1] = [(); (size_of::<Stmt<'static>>() <= 48) as usize];

/// Table lock mode of a `LOCK TABLE` statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TableLockMode {
  /// `ACCESS SHARE`.
  AccessShare,
  /// `ROW SHARE`.
  RowShare,
  /// `ROW EXCLUSIVE`.
  RowExclusive,
  /// `SHARE UPDATE EXCLUSIVE`.
  ShareUpdateExclusive,
  /// `SHARE`.
  Share,
  /// `SHARE ROW EXCLUSIVE`.
  ShareRowExclusive,
  /// `EXCLUSIVE`.
  Exclusive,
  /// `ACCESS EXCLUSIVE`.
  AccessExclusive,
}

/// `LOCK TABLE` statement.
#[derive(Debug, Clone)]
pub struct LockStmt {
  /// Locked relations.
  pub table_li: NodeList,
  /// Requested lock mode.
  pub mode: TableLockMode,
  /// Whether `NOWAIT` was specified.
  pub nowait: bool,
  /// Source span.
  pub span: Span,
}
