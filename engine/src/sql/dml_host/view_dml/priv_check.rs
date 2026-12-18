//! View DML privilege analysis over parsed statements.

use super::*;

/// Computes the view privileges required by one DML statement.
pub(super) fn view_required_priv(
  parsed: &Parsed<'_>,
  stmt_id: StmtId,
  meta: &TableMeta,
  event: Event,
) -> u16 {
  let mut required = match event {
    Event::Insert => PRIV_INSERT,
    Event::Update => PRIV_UPDATE,
    Event::Delete => PRIV_DELETE,
    _ => 0,
  };
  let reads = match parsed.stmt(stmt_id) {
    Stmt::Insert(insert) => returning_reads_col(parsed, meta, insert.returning_li),
    Stmt::Update(update) => {
      let mut reads = update
        .where_clause
        .is_some_and(|root| expr_reads_col(parsed, meta, root));
      if !reads {
        for &id in parsed.arena.list_slice(update.set_li) {
          if let Node::Assign(assign) = parsed.arena.node(id)
            && expr_reads_col(parsed, meta, assign.value)
          {
            reads = true;
            break;
          }
        }
      }
      reads || returning_reads_col(parsed, meta, update.returning_li)
    }
    Stmt::Delete(delete) => {
      delete
        .where_clause
        .is_some_and(|root| expr_reads_col(parsed, meta, root))
        || returning_reads_col(parsed, meta, delete.returning_li)
    }
    _ => false,
  };
  if reads {
    required |= PRIV_SELECT;
  }
  required
}

/// Whether any `RETURNING` item reads a view column.
fn returning_reads_col(parsed: &Parsed<'_>, meta: &TableMeta, returning_li: NodeList) -> bool {
  parsed
    .arena
    .list_slice(returning_li)
    .iter()
    .any(|&id| match parsed.arena.node(id) {
      Node::Target(target) => expr_reads_col(parsed, meta, target.expr),
      Node::Expr(_) => expr_reads_col(parsed, meta, ExprAstId(id.0)),
      _ => false,
    })
}

/// Whether an expression reads any non-dropped column of `meta`.
fn expr_reads_col(parsed: &Parsed<'_>, meta: &TableMeta, root: ExprAstId) -> bool {
  let arena = &parsed.arena;
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    match parsed.expr(id) {
      Expr::ColumnRef { field_li, .. } => {
        let mut last_name = None;
        for &node_id in arena.list_slice(*field_li) {
          match arena.node(node_id) {
            Node::Star(_) => return !meta.column_li.iter().all(|col| col.dropped),
            Node::Ident(ident) => last_name = Some(ident.as_str()),
            _ => {}
          }
        }
        if let Some(name) = last_name
          && meta
            .column_li
            .iter()
            .any(|col| !col.dropped && col.name.as_str().eq_ignore_ascii_case(name))
        {
          return true;
        }
      }
      Expr::Unary { expr, .. }
      | Expr::IsNull { expr, .. }
      | Expr::IsBool { expr, .. }
      | Expr::IsPredicate { expr, .. }
      | Expr::Cast { expr, .. }
      | Expr::Field { expr, .. }
      | Expr::Collate { expr, .. } => stack.push(*expr),
      Expr::Binary { left, right, .. } => {
        stack.push(*left);
        stack.push(*right);
      }
      Expr::IsDistinct { expr, other, .. } => {
        stack.push(*expr);
        stack.push(*other);
      }
      Expr::Between {
        expr, low, high, ..
      } => {
        stack.push(*expr);
        stack.push(*low);
        stack.push(*high);
      }
      Expr::InList { expr, value_li, .. } => {
        stack.push(*expr);
        push_expr_node_li(arena, *value_li, &mut stack);
      }
      Expr::InSubquery { .. } | Expr::Exists { .. } => return true,
      Expr::Quantified { expr, array, .. } => {
        stack.push(*expr);
        stack.push(*array);
      }
      Expr::Like {
        expr,
        pattern,
        escape,
        ..
      }
      | Expr::Similar {
        expr,
        pattern,
        escape,
        ..
      } => {
        stack.push(*expr);
        stack.push(*pattern);
        if let Some(escape) = escape {
          stack.push(*escape);
        }
      }
      Expr::Subscript {
        expr, lower, upper, ..
      } => {
        stack.push(*expr);
        if let Some(lower) = lower {
          stack.push(*lower);
        }
        if let Some(upper) = upper {
          stack.push(*upper);
        }
      }
      Expr::Func {
        arg_li,
        order_li,
        filter,
        over,
        ..
      } => {
        if over.is_some() {
          return true;
        }
        for &arg_id in arena.list_slice(*arg_li) {
          match arena.node(arg_id) {
            Node::Star(_) => return true,
            Node::Expr(_) => stack.push(ExprAstId(arg_id.0)),
            Node::NamedArg(named) => stack.push(named.value),
            _ => {}
          }
        }
        for &item_id in arena.list_slice(*order_li) {
          if let Node::OrderBy(item) = arena.node(item_id) {
            stack.push(item.expr);
          }
        }
        if let Some(filter) = filter {
          stack.push(*filter);
        }
      }
      Expr::Case {
        operand,
        when_li,
        else_expr,
        ..
      } => {
        if let Some(operand) = operand {
          stack.push(*operand);
        }
        for &when_id in arena.list_slice(*when_li) {
          if let Node::When(when) = arena.node(when_id) {
            stack.push(when.when);
            stack.push(when.then);
          }
        }
        if let Some(else_expr) = else_expr {
          stack.push(*else_expr);
        }
      }
      Expr::Array {
        element_li, query, ..
      } => {
        if query.is_some() {
          return true;
        }
        push_expr_node_li(arena, *element_li, &mut stack);
      }
      Expr::Row { element_li, .. } => push_expr_node_li(arena, *element_li, &mut stack),
      Expr::AtTimeZone { expr, zone, .. } => {
        stack.push(*expr);
        if let Some(zone) = zone {
          stack.push(*zone);
        }
      }
      Expr::Subquery { .. } => return true,
      Expr::Literal { .. }
      | Expr::Param { .. }
      | Expr::NamedParam { .. }
      | Expr::Default { .. } => {}
    }
  }
  false
}

/// Pushes expression nodes from `list` onto `stack`.
fn push_expr_node_li(
  arena: &anydb_pg_parser::AstArena<'_>,
  list: NodeList,
  stack: &mut Vec<ExprAstId>,
) {
  for &id in arena.list_slice(list) {
    if matches!(arena.node(id), Node::Expr(_)) {
      stack.push(ExprAstId(id.0));
    }
  }
}
