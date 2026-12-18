//! PostgreSQL 19 SQL front end: a single-pass DFA lexer, a flat `AstArena`
//! and a recursive-descent parser covering queries, DML, DDL, privileges,
//! transactions and diagnostic statements.
//!
//! The lexer borrows identifiers and literals from the source, probes a
//! compile-time `phf` keyword table, and never backtracks. Expressions and
//! statements live in one contiguous node pool addressed by [`ExprAstId`] and
//! [`StmtId`], so parsing allocates no per-node `Box` or nested `Vec`.
//! Statement families outside the modelled grammar are validated token by
//! token and kept as [`Stmt::Generic`].
//!
//! Native types `i8`, `u8`, `u16`, `u32`, `u64`, `i128`, `u128` and the
//! aliases `i16`, `i32`, `i64`, `f32`, `f64` resolve to [`anydb_base::SqlType`],
//! and `:name` named parameters are accepted beside PostgreSQL `$n`.

mod ast;
mod comment;
mod error;
mod keyword;
mod keyword_table;
mod lexer;
mod parser;
mod span;
mod token;

pub use ast::{
  AstArena, ExprAstId, Ident, NamedArg, Node, NodeId, NodeList, Parsed, ParsedType, StmtId,
  alter::{
    AlterAction, AlterActionDetail, AlterActionKind, AlterDefaultPrivileges, AlterExtensionAction,
    AlterExtensionDef, AlterObject, AlterOrg, AlterPublication, AlterStmt, AlterSubscription,
    AlterTable, AlterTrigger, AlterTriggerAction, DefaultPrivilegeObject, DropBehavior, DropKind,
    DropStmt, EnumAnchor, OrgAction, PublicationAction, ReassignOwnedStmt, RlsToggle,
    SubscriptionAction, TriggerEnable, TriggerTarget,
  },
  ddl::{
    ColumnDef, Constraint, CreateExtensionDef, CreateObject, CreateStmt, DatabaseDef, FunctionArg,
    FunctionDef, IndexDef, IndexElem, OperatorClassDef, OrgDef, PartitionBound, PartitionBy,
    PartitionOf, PolicyDef, PublicationDef, PublicationTable, RefMatch, RoleDef, SchemaDef,
    SequenceDef, SequenceOwner, SequenceSpec, SubscriptionDef, TableConstraint, TableDef,
    TablePartition, TriggerDef, TriggerTiming, TypeDef, TypeDefKind, ViewDef,
  },
  dml::{
    Assign, ConflictAction, ConflictTarget, CopyDirection, CopyOption, CopyStmt, CopyTarget,
    CopyValue, DeleteStmt, InsertSource, InsertStmt, MergeAction, MergeSource, MergeStmt,
    MergeWhen, OnConflict, Returning, UpdateStmt,
  },
  expr::{Expr, Literal, UnaryOp},
  select::{
    Alias, Cte, Distinct, FetchClause, FrameBound, FrameClause, FromItem, FromKind, GroupingSet,
    Join, Limit, LockingClause, OrderByItem, SelectCore, SelectStmt, SelectTarget, SetExpr, SetOp,
    TypeName, WhenClause, WindowDef, WithClause,
  },
  stmt::{
    AnalyzeStmt, CallStmt, CloseStmt, ClusterStmt, CommentStmt, CursorDirection, DeallocateStmt,
    DeclareStmt, DiscardKind, DiscardStmt, DoStmt, ExecuteStmt, ExplainOption, ExplainStmt,
    FetchStmt, GenericDef, GenericStmt, GrantFamily, GrantObject, GrantStmt, ListenStmt, LockStmt,
    NotifyStmt, PrepareStmt, Privilege, PrivilegeSet, RefreshMatViewStmt, ReindexKind, ReindexStmt,
    ResetStmt, SetConstraintsStmt, SetStmt, ShowStmt, Stmt, StmtOption, StmtOptionValue,
    TableLockMode, TransactionKind, TransactionStmt, TruncateStmt, UnlistenStmt, UseOrgStmt,
    VacuumStmt,
  },
};
pub use comment::strip_sql_comments;
pub use error::{Error, ErrorKind, Result};
pub use keyword::{KeywordCategory, KeywordInfo, lookup, word};
pub use lexer::Lexer;
pub use parser::{
  DEFAULT_MAX_DEPTH, ParseOpt, parse, parse_expression, parse_expression_with,
  parse_qualified_name, parse_type, parse_type_with, parse_with,
};
pub use span::Span;
pub use token::{NumKind, StrKind, Tag, Token, TokenKind};
