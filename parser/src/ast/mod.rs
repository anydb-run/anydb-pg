//! Flat AST arena, typed node handles and PostgreSQL 19 statement nodes.
//!
//! Recursive `Box`/`Vec` trees are replaced by one `Vec<Node>` plus index
//! handles (`ExprAstId`, `StmtId`, `NodeId`) and contiguous child slices
//! (`NodeList`). Child references are stored in a second flat `Vec<NodeId>`,
//! so the whole statement is a handful of allocations and identifiers and
//! numbers borrow the source text directly.

use hipstr::LocalHipStr;

use crate::span::Span;

pub mod alter;
pub mod ddl;
pub mod dml;
pub mod expr;
pub mod select;
pub mod stmt;

use self::{
  alter::AlterAction,
  ddl::{ColumnDef, Constraint, FunctionArg, IndexElem, PublicationTable, TableConstraint},
  dml::{Assign, CopyOption, MergeWhen},
  expr::Expr,
  select::{
    Cte, FromItem, GroupingSet, Join, LockingClause, OrderByItem, SelectTarget, SetExpr, TypeName,
    WhenClause, WindowDef,
  },
  stmt::{ExplainOption, GenericStmt, Stmt, StmtOption},
};

/// Handle to an expression node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(transparent)]
pub struct ExprAstId(pub u32);

impl ExprAstId {
  /// Converts to the arena-wide handle without re-checking the kind.
  #[inline]
  pub const fn node(self) -> NodeId {
    NodeId(self.0)
  }
}

/// Handle to a statement node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(transparent)]
pub struct StmtId(pub u32);

/// Handle to any arena node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(transparent)]
pub struct NodeId(pub u32);

/// Contiguous range in the arena's child-link pool.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[repr(C)]
pub struct NodeList {
  /// First link index.
  pub start: u32,
  /// Number of links.
  pub len: u32,
}

impl NodeList {
  /// No children.
  pub const EMPTY: Self = Self { start: 0, len: 0 };

  /// Whether the list has no elements.
  #[inline]
  pub const fn is_empty(self) -> bool {
    self.len == 0
  }

  /// Number of elements.
  #[inline]
  pub const fn len(self) -> usize {
    self.len as usize
  }
}

/// Empty expression returned only for an id that did not come from this arena.
const EMPTY_EXPR: Expr<'static> = Expr::Default { span: Span(0, 0) };

/// Empty statement returned only for an id that did not come from this arena.
const EMPTY_STMT: Stmt<'static> = Stmt::Generic(GenericStmt {
  keyword: None,
  span: Span(0, 0),
});

/// Empty node returned only for an id that did not come from this arena.
const EMPTY_NODE: Node<'static> = Node::Star(Span(0, 0));

/// Maximum nodes one arena accepts before the parse is rejected.
///
/// A flat statement of `1+1+...` builds several nodes and links per token, so
/// without this bound a syntactically valid multi-megabyte statement could
/// exhaust the worker's memory.
pub const MAX_NODE_CNT: usize = 1 << 20;
/// Maximum child links one arena accepts.
pub const MAX_LINK_CNT: usize = 1 << 21;

/// One `name => value` or `name := value` function argument.
#[derive(Debug, Clone)]
pub struct NamedArg<'a> {
  /// Argument name.
  pub name: Ident<'a>,
  /// Argument value expression.
  pub value: ExprAstId,
  /// Source span.
  pub span: Span,
}

/// One node in the flat pool.
#[derive(Debug, Clone)]
pub enum Node<'a> {
  /// Expression.
  Expr(Expr<'a>),
  /// Statement.
  Stmt(Stmt<'a>),
  /// Set-operation tree node.
  SetExpr(SetExpr),
  /// `FROM` item.
  From(FromItem<'a>),
  /// Joined table.
  Join(Join),
  /// Select output column.
  Target(SelectTarget<'a>),
  /// `ORDER BY` item.
  OrderBy(OrderByItem<'a>),
  /// Window definition.
  Window(WindowDef<'a>),
  /// Common table expression.
  Cte(Cte<'a>),
  /// Grouping element.
  Grouping(GroupingSet),
  /// `CASE ... WHEN` arm.
  When(WhenClause),
  /// Identifier.
  Ident(Ident<'a>),
  /// Type name.
  Type(TypeName),
  /// Row-locking clause.
  Locking(LockingClause),
  /// Qualified relation name used where a list of names is expected.
  Name {
    /// Identifier chain.
    part_li: NodeList,
    /// Source span.
    span: Span,
  },
  /// Relation name with an optional parenthesized column list (`ANALYZE` / `VACUUM`).
  RelationTarget {
    /// Qualified relation identifier chain.
    part_li: NodeList,
    /// Optional column identifiers (`Node::Ident`).
    col_li: NodeList,
    /// Source span.
    span: Span,
  },
  /// Routine name with an optional argument signature.
  RoutineName {
    /// Identifier chain.
    part_li: NodeList,
    /// Parenthesized argument list; `None` when absent.
    arg_li: Option<NodeList>,
    /// Source span.
    span: Span,
  },
  /// `*` in a column reference or function argument.
  Star(Span),
  /// One `name => value` function argument.
  NamedArg(NamedArg<'a>),
  /// One table column definition.
  Column(ColumnDef<'a>),
  /// One column or table constraint.
  Constraint {
    /// Constraint body.
    node: Constraint,
    /// Source span.
    span: Span,
  },
  /// One table constraint.
  TableConstraint(TableConstraint<'a>),
  /// One table listed by a publication statement.
  PublicationTable(PublicationTable),
  /// One `SET target = value` assignment.
  Assign(Assign),
  /// One `COPY` option.
  CopyOption(CopyOption<'a>),
  /// One `MERGE` `WHEN` clause.
  MergeWhen(MergeWhen),
  /// One `ALTER TABLE` action.
  AlterAction(AlterAction),
  /// One index element.
  IndexElem(IndexElem),
  /// One function argument.
  FuncArg(FunctionArg<'a>),
  /// One generic statement option.
  Option(StmtOption<'a>),
  /// One `EXPLAIN` option.
  ExplainOption(ExplainOption<'a>),
}

impl Node<'_> {
  /// Source span of the node.
  pub fn span(&self) -> Span {
    match self {
      Self::Expr(expr) => expr.span(),
      Self::Stmt(stmt) => stmt.span(),
      Self::SetExpr(expr) => expr.span(),
      Self::From(item) => item.span,
      Self::Join(join) => join.span,
      Self::Target(target) => target.span,
      Self::OrderBy(item) => item.span,
      Self::Window(window) => window.span,
      Self::Cte(cte) => cte.span,
      Self::Grouping(grouping) => grouping.span(),
      Self::When(when) => when.span,
      Self::Ident(ident) => ident.span,
      Self::Type(ty) => ty.span,
      Self::Locking(locking) => locking.span,
      Self::Name { span, .. }
      | Self::RelationTarget { span, .. }
      | Self::RoutineName { span, .. } => *span,
      Self::Star(span) => *span,
      Self::NamedArg(arg) => arg.span,
      Self::Column(column) => column.span,
      Self::Constraint { span, .. } => *span,
      Self::TableConstraint(constraint) => constraint.span,
      Self::PublicationTable(table) => table.span,
      Self::Assign(assign) => assign.span,
      Self::CopyOption(option) => option.span,
      Self::MergeWhen(when) => when.span,
      Self::AlterAction(action) => action.span,
      Self::IndexElem(elem) => elem.span,
      Self::FuncArg(arg) => arg.span,
      Self::Option(option) => option.span,
      Self::ExplainOption(option) => option.span,
    }
  }
}

/// Flat arena owning every node of one or more parsed statements.
#[derive(Debug, Clone)]
pub struct AstArena<'a> {
  node_li: Vec<Node<'a>>,
  link_li: Vec<NodeId>,
  /// Node and link budgets of this arena.
  max_node_cnt: usize,
  max_link_cnt: usize,
  /// Set once a push exceeded a budget; the parser then reports a diagnostic.
  over_budget: bool,
}

impl Default for AstArena<'_> {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

impl<'a> AstArena<'a> {
  /// Creates an empty arena.
  #[inline]
  pub const fn new() -> Self {
    Self {
      node_li: Vec::new(),
      link_li: Vec::new(),
      max_node_cnt: MAX_NODE_CNT,
      max_link_cnt: MAX_LINK_CNT,
      over_budget: false,
    }
  }

  /// Allocation mark used before a speculative parse.
  #[inline]
  pub(crate) fn mark(&self) -> (usize, usize) {
    (self.node_li.len(), self.link_li.len())
  }

  /// Discards every node and link allocated after `mark`.
  #[inline]
  pub(crate) fn truncate_to(&mut self, mark: (usize, usize)) {
    self.node_li.truncate(mark.0);
    self.link_li.truncate(mark.1);
  }

  /// Creates an empty arena with room for `node_cap` nodes and `link_cap` children.
  #[inline]
  pub fn with_capacity(node_cap: usize, link_cap: usize) -> Self {
    Self {
      node_li: Vec::with_capacity(node_cap),
      link_li: Vec::with_capacity(link_cap),
      max_node_cnt: MAX_NODE_CNT,
      max_link_cnt: MAX_LINK_CNT,
      over_budget: false,
    }
  }

  /// Whether a push crossed the node or link budget.
  #[inline]
  pub const fn over_budget(&self) -> bool {
    self.over_budget
  }

  /// Number of stored nodes.
  #[inline]
  pub fn node_count(&self) -> usize {
    self.node_li.len()
  }

  /// Number of stored child links.
  #[inline]
  pub fn link_count(&self) -> usize {
    self.link_li.len()
  }

  /// Appends a node and returns its handle.
  #[inline]
  pub fn push(&mut self, node: Node<'a>) -> NodeId {
    let index = self.node_li.len();
    if index >= self.max_node_cnt {
      // Keep the pool bounded. Id zero always resolves, so the half-built tree
      // stays safe to inspect until the parser reports the diagnostic.
      self.over_budget = true;
      return NodeId(0);
    }
    let id = NodeId(index as u32);
    self.node_li.push(node);
    id
  }

  /// Appends an expression node.
  #[inline]
  pub fn push_expr(&mut self, expr: Expr<'a>) -> ExprAstId {
    ExprAstId(self.push(Node::Expr(expr)).0)
  }

  /// Appends a statement node.
  #[inline]
  pub fn push_stmt(&mut self, stmt: Stmt<'a>) -> StmtId {
    StmtId(self.push(Node::Stmt(stmt)).0)
  }

  /// Appends an identifier node.
  #[inline]
  pub fn push_ident(&mut self, ident: Ident<'a>) -> NodeId {
    self.push(Node::Ident(ident))
  }

  /// Copies `id_li` into the link pool and returns their range.
  pub fn push_list(&mut self, id_li: impl IntoIterator<Item = NodeId>) -> NodeList {
    let start = self.link_li.len() as u32;
    for id in id_li {
      if self.link_li.len() >= self.max_link_cnt {
        self.over_budget = true;
        break;
      }
      self.link_li.push(id);
    }
    NodeList {
      start,
      len: self.link_li.len() as u32 - start,
    }
  }

  /// Borrows a node.
  ///
  /// A foreign id trips a debug assertion and yields an empty node in release
  /// builds; ids produced by this arena always resolve.
  #[inline]
  pub fn node(&self, id: NodeId) -> &Node<'a> {
    match self.node_li.get(id.0 as usize) {
      Some(node) => node,
      None => {
        debug_assert!(false, "node id out of arena bounds");
        &EMPTY_NODE
      }
    }
  }

  /// Borrows an expression node.
  ///
  /// A foreign id trips a debug assertion and yields an empty expression in
  /// release builds; ids produced by this arena always resolve.
  #[inline]
  pub fn expr(&self, id: ExprAstId) -> &Expr<'a> {
    match self.node_li.get(id.0 as usize) {
      Some(Node::Expr(expr)) => expr,
      _ => {
        debug_assert!(false, "expression id points at a non-expression node");
        &EMPTY_EXPR
      }
    }
  }

  /// Replaces the span of one expression node.
  pub fn set_expr_span(&mut self, id: ExprAstId, span: Span) {
    if let Some(Node::Expr(expr)) = self.node_li.get_mut(id.0 as usize) {
      expr.set_span(span);
    }
  }

  /// Borrows a statement node.
  ///
  /// A foreign id trips a debug assertion and yields an empty statement in
  /// release builds; ids produced by this arena always resolve.
  #[inline]
  pub fn stmt(&self, id: StmtId) -> &Stmt<'_> {
    match self.node_li.get(id.0 as usize) {
      Some(Node::Stmt(stmt)) => stmt,
      _ => {
        debug_assert!(false, "statement id points at a non-statement node");
        &EMPTY_STMT
      }
    }
  }

  /// Borrows the children of a list.
  #[inline]
  pub fn list_slice(&self, node_li: NodeList) -> &[NodeId] {
    let start = node_li.start as usize;
    &self.link_li[start..start + node_li.len as usize]
  }

  /// Iterates over the children of a list.
  #[inline]
  pub fn list_iter(&self, node_li: NodeList) -> impl Iterator<Item = NodeId> + '_ {
    self.list_slice(node_li).iter().copied()
  }
}

/// Parsed statements plus the arena that owns them.
#[derive(Debug, Clone)]
pub struct Parsed<'a> {
  /// Flat node pool.
  pub arena: AstArena<'a>,
  /// Top-level statements in source order.
  pub stmt_li: Vec<StmtId>,
}

impl<'a> Parsed<'a> {
  /// Borrows a top-level statement.
  #[inline]
  pub fn stmt(&self, id: StmtId) -> &Stmt<'_> {
    self.arena.stmt(id)
  }

  /// Borrows any expression.
  #[inline]
  pub fn expr(&self, id: ExprAstId) -> &Expr<'a> {
    self.arena.expr(id)
  }
}

/// Parsed type name plus the arena that owns its child nodes.
///
/// The root [`TypeName`] is stored directly and the arena stays encapsulated,
/// so callers cannot construct a type root from an unrelated node id or hit a
/// runtime kind mismatch.
#[derive(Debug, Clone)]
pub struct ParsedType<'a> {
  arena: AstArena<'a>,
  root: TypeName,
}

impl<'a> ParsedType<'a> {
  /// Pairs a parsed [`TypeName`] root with the arena owning its children.
  #[inline]
  pub(crate) const fn new(arena: AstArena<'a>, root: TypeName) -> Self {
    Self { arena, root }
  }

  /// Borrows the arena owning this type's identifier and modifier nodes.
  #[inline]
  pub const fn arena(&self) -> &AstArena<'a> {
    &self.arena
  }

  /// Borrows the parsed [`TypeName`].
  #[inline]
  pub const fn type_name(&self) -> &TypeName {
    &self.root
  }
}

/// One identifier, quoted or folded.
#[derive(Debug, Clone)]
pub struct Ident<'a> {
  /// Name text; unquoted names are lower-cased and truncated to 63 bytes.
  pub name: LocalHipStr<'a>,
  /// Whether the identifier was double-quoted.
  pub quoted: bool,
  /// Source span.
  pub span: Span,
}

impl Ident<'_> {
  /// Borrows the name text.
  #[inline]
  pub fn as_str(&self) -> &str {
    self.name.as_str()
  }
}
