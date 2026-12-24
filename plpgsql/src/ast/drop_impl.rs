use core::{
  cell::Cell,
  mem::{replace, size_of, take},
};

use super::*;

/// A routine statement node stays within 1.5 cache lines; the loop variants
/// carry their statement body inline, which dominates the size.
const _: [(); 1] = [(); (size_of::<Stmt>() <= 80) as usize];

thread_local! {
  static DROPPING_AST: Cell<bool> = const { Cell::new(false) };
}

struct DropGuard {
  prev: bool,
}

impl DropGuard {
  fn enter() -> Self {
    let prev = DROPPING_AST.with(|flag| flag.replace(true));
    Self { prev }
  }
}

impl Drop for DropGuard {
  fn drop(&mut self) {
    DROPPING_AST.with(|flag| flag.set(self.prev));
  }
}

enum DropNode {
  Expr(ExprKind),
  Stmt(Stmt),
  Block(BlockAst),
}

fn push_target_expr(target: &mut Target, stack: &mut Vec<DropNode>) {
  if let Target::Index { index, .. } = target {
    stack.push(DropNode::Expr(replace(&mut index.kind, ExprKind::Arg(0))));
  }
}

fn push_sql_ast_expr(sql: &mut SqlAst, stack: &mut Vec<DropNode>) {
  if let Some(into) = &mut sql.into {
    for target in &mut into.target_li {
      push_target_expr(target, stack);
    }
  }
}

fn push_query_ast_expr(query: &mut QueryAst, stack: &mut Vec<DropNode>) {
  push_sql_ast_expr(&mut query.stmt, stack);
  if let Some(expr) = &mut query.sql {
    stack.push(DropNode::Expr(replace(&mut expr.kind, ExprKind::Arg(0))));
  }
}

fn push_expr_li(expr_li: Vec<ExprAst>, stack: &mut Vec<DropNode>) {
  for mut expr in expr_li {
    stack.push(DropNode::Expr(replace(&mut expr.kind, ExprKind::Arg(0))));
  }
}

fn push_stmt_li(stmt_li: Vec<Stmt>, stack: &mut Vec<DropNode>) {
  for mut stmt in stmt_li {
    stack.push(DropNode::Stmt(replace(&mut stmt, Stmt::Null)));
  }
}

const fn empty_block() -> BlockAst {
  BlockAst {
    label: None,
    decl_li: Vec::new(),
    stmt_li: Vec::new(),
    handler_li: Vec::new(),
  }
}

fn drop_ast_iter(initial: DropNode) {
  let _guard = DropGuard::enter();
  let mut stack = vec![initial];
  while let Some(mut node) = stack.pop() {
    match &mut node {
      DropNode::Expr(kind) => match kind {
        ExprKind::Const(_) | ExprKind::Var(_) | ExprKind::Arg(_) => {}
        ExprKind::Query(sql) | ExprKind::Exists(sql) => {
          push_sql_ast_expr(sql, &mut stack);
        }
        ExprKind::Field(base, _)
        | ExprKind::Unary(_, base)
        | ExprKind::IsNull(base, _)
        | ExprKind::IsTruth(base, ..)
        | ExprKind::Cast(base, _) => {
          stack.push(DropNode::Expr(replace(&mut base.kind, ExprKind::Arg(0))));
        }
        ExprKind::Index(a, b)
        | ExprKind::Binary(_, a, b)
        | ExprKind::Like {
          expr: a,
          pattern: b,
          ..
        } => {
          stack.push(DropNode::Expr(replace(&mut a.kind, ExprKind::Arg(0))));
          stack.push(DropNode::Expr(replace(&mut b.kind, ExprKind::Arg(0))));
        }
        ExprKind::Call(_, vec) | ExprKind::Array(vec) => {
          push_expr_li(take(vec), &mut stack);
        }
        ExprKind::InList(base, vec, _) => {
          stack.push(DropNode::Expr(replace(&mut base.kind, ExprKind::Arg(0))));
          push_expr_li(take(vec), &mut stack);
        }
        ExprKind::Between(a, b, c, _) => {
          stack.push(DropNode::Expr(replace(&mut a.kind, ExprKind::Arg(0))));
          stack.push(DropNode::Expr(replace(&mut b.kind, ExprKind::Arg(0))));
          stack.push(DropNode::Expr(replace(&mut c.kind, ExprKind::Arg(0))));
        }
        ExprKind::Case {
          operand,
          when_li,
          else_expr,
        } => {
          if let Some(op) = operand.as_mut() {
            stack.push(DropNode::Expr(replace(&mut op.kind, ExprKind::Arg(0))));
          }
          for (mut cond, mut res) in take(when_li) {
            stack.push(DropNode::Expr(replace(&mut cond.kind, ExprKind::Arg(0))));
            stack.push(DropNode::Expr(replace(&mut res.kind, ExprKind::Arg(0))));
          }
          if let Some(el) = else_expr.as_mut() {
            stack.push(DropNode::Expr(replace(&mut el.kind, ExprKind::Arg(0))));
          }
        }
      },
      DropNode::Stmt(stmt) => match stmt {
        Stmt::Commit | Stmt::Rollback | Stmt::Null => {}
        Stmt::Assign { target, expr } => {
          push_target_expr(target, &mut stack);
          stack.push(DropNode::Expr(replace(&mut expr.kind, ExprKind::Arg(0))));
        }
        Stmt::Block(block) => {
          stack.push(DropNode::Block(replace(&mut **block, empty_block())));
        }
        Stmt::If { branch_li, else_li } => {
          for (mut cond, body) in take(branch_li) {
            stack.push(DropNode::Expr(replace(&mut cond.kind, ExprKind::Arg(0))));
            push_stmt_li(body, &mut stack);
          }
          push_stmt_li(take(else_li), &mut stack);
        }
        Stmt::Case {
          operand,
          when_li,
          else_li,
        } => {
          if let Some(op) = operand.as_mut() {
            stack.push(DropNode::Expr(replace(&mut op.kind, ExprKind::Arg(0))));
          }
          for (cond_li, body) in take(when_li) {
            push_expr_li(cond_li, &mut stack);
            push_stmt_li(body, &mut stack);
          }
          push_stmt_li(take(else_li), &mut stack);
        }
        Stmt::Loop { body, .. } => {
          push_stmt_li(take(body), &mut stack);
        }
        Stmt::While { cond, body, .. } => {
          stack.push(DropNode::Expr(replace(&mut cond.kind, ExprKind::Arg(0))));
          push_stmt_li(take(body), &mut stack);
        }
        Stmt::ForRange {
          lo, hi, step, body, ..
        } => {
          stack.push(DropNode::Expr(replace(&mut lo.kind, ExprKind::Arg(0))));
          stack.push(DropNode::Expr(replace(&mut hi.kind, ExprKind::Arg(0))));
          if let Some(step) = step.as_mut() {
            stack.push(DropNode::Expr(replace(&mut step.kind, ExprKind::Arg(0))));
          }
          push_stmt_li(take(body), &mut stack);
        }
        Stmt::ForQuery {
          query,
          using_li,
          body,
          ..
        } => {
          push_query_ast_expr(query, &mut stack);
          push_expr_li(take(using_li), &mut stack);
          push_stmt_li(take(body), &mut stack);
        }
        Stmt::Foreach { array, body, .. } => {
          stack.push(DropNode::Expr(replace(&mut array.kind, ExprKind::Arg(0))));
          push_stmt_li(take(body), &mut stack);
        }
        Stmt::Exit { when, .. }
        | Stmt::Continue { when, .. }
        | Stmt::Return(when)
        | Stmt::ReturnNext(when) => {
          if let Some(expr) = when.as_mut() {
            stack.push(DropNode::Expr(replace(&mut expr.kind, ExprKind::Arg(0))));
          }
        }
        Stmt::ReturnQuery(query) | Stmt::Perform(query) => {
          push_query_ast_expr(query, &mut stack);
        }
        Stmt::ReturnQueryExecute { sql, using_li } => {
          stack.push(DropNode::Expr(replace(&mut sql.kind, ExprKind::Arg(0))));
          push_expr_li(take(using_li), &mut stack);
        }
        Stmt::Raise(raise) => {
          if let Some(fmt) = &mut raise.format {
            stack.push(DropNode::Expr(replace(&mut fmt.kind, ExprKind::Arg(0))));
          }
          push_expr_li(take(&mut raise.arg_li), &mut stack);
          for (_, mut expr) in take(&mut raise.option_li) {
            stack.push(DropNode::Expr(replace(&mut expr.kind, ExprKind::Arg(0))));
          }
        }
        Stmt::Execute {
          sql,
          into,
          using_li,
        } => {
          stack.push(DropNode::Expr(replace(&mut sql.kind, ExprKind::Arg(0))));
          if let Some(into) = into {
            for target in &mut into.target_li {
              push_target_expr(target, &mut stack);
            }
          }
          push_expr_li(take(using_li), &mut stack);
        }
        Stmt::GetDiag { assign_li, .. } => {
          for (target, _) in assign_li {
            push_target_expr(target, &mut stack);
          }
        }
        Stmt::Sql(sql) => {
          push_sql_ast_expr(sql, &mut stack);
        }
      },
      DropNode::Block(block) => {
        for mut decl in take(&mut block.decl_li) {
          if let Some(expr) = &mut decl.default {
            stack.push(DropNode::Expr(replace(&mut expr.kind, ExprKind::Arg(0))));
          }
        }
        push_stmt_li(take(&mut block.stmt_li), &mut stack);
        for handler in take(&mut block.handler_li) {
          push_stmt_li(handler.body, &mut stack);
        }
      }
    }
  }
}

impl Drop for ExprAst {
  fn drop(&mut self) {
    if DROPPING_AST.with(Cell::get) || matches!(self.kind, ExprKind::Arg(_)) {
      return;
    }
    let kind = replace(&mut self.kind, ExprKind::Arg(0));
    drop_ast_iter(DropNode::Expr(kind));
  }
}

impl Drop for ExprKind {
  fn drop(&mut self) {
    if DROPPING_AST.with(Cell::get) || matches!(self, Self::Const(_) | Self::Var(_) | Self::Arg(_))
    {
      return;
    }
    let kind = replace(self, Self::Arg(0));
    drop_ast_iter(DropNode::Expr(kind));
  }
}

impl Drop for Stmt {
  fn drop(&mut self) {
    if DROPPING_AST.with(Cell::get) || matches!(self, Self::Commit | Self::Rollback | Self::Null) {
      return;
    }
    let stmt = replace(self, Self::Null);
    drop_ast_iter(DropNode::Stmt(stmt));
  }
}

impl Drop for BlockAst {
  fn drop(&mut self) {
    if DROPPING_AST.with(Cell::get)
      || (self.decl_li.is_empty() && self.stmt_li.is_empty() && self.handler_li.is_empty())
    {
      return;
    }
    let block = replace(self, empty_block());
    drop_ast_iter(DropNode::Block(block));
  }
}
