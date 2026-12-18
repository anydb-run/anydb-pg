//! Column default evaluation and distributed sequence prefetching.

use anydb_kv::KvClient;
use anydb_pg_parser::{AstArena, Expr, ExprAstId, Literal, Node, NodeList};

use super::*;

/// Rejects explicit updates to a `GENERATED ALWAYS` column.
pub(super) fn reject_generated_update_col(table: &TableMeta, col_id: ColId) -> PgResult<()> {
  if let Some(col) = table.column(col_id)
    && col.attgenerated != GeneratedKind::None
  {
    return Err(pg_error(
      "428C9",
      format!(
        "column \"{}\" can only be updated to DEFAULT",
        col.name.as_str()
      ),
    ));
  }
  Ok(())
}

/// Rejects explicit `INSERT` target lists naming `GENERATED ALWAYS` columns.
pub(super) fn reject_generated_insert(table: &TableMeta, target_col_li: &[ColId]) -> PgResult<()> {
  for col_id in target_col_li {
    if let Some(col) = table.column(*col_id)
      && col.attgenerated != GeneratedKind::None
    {
      return Err(pg_error(
        "428C9",
        format!(
          "cannot insert a non-DEFAULT value into column \"{}\"",
          col.name.as_str()
        ),
      ));
    }
  }
  Ok(())
}

/// Reserves one value for every `nextval('...')` call in a default expression.
pub(crate) async fn prefetch_default_nextval_li<B: KvClient>(
  bridge: &BridgeCtx<'_, B>,
  expr: &str,
) -> PgResult<()> {
  let engine = bridge.engine;
  let auth = bridge.auth;
  for name in nextval_name_li(expr) {
    let Ok(part_li) = anydb_pg_parser::parse_qualified_name(&name) else {
      continue;
    };
    let resolved = {
      let dir = engine.catalog.dir.borrow();
      match part_li.as_slice() {
        [schema_name, seq_name] => {
          dir
            .schema(auth.org_id, auth.db_id, schema_name)
            .and_then(|schema| {
              dir
                .sequence_in(auth.org_id, auth.db_id, schema.schema_id, seq_name)
                .map(|entry| (schema.schema_id, entry.meta.name.to_string()))
            })
        }
        [seq_name] => dir
          .sequence_in(auth.org_id, auth.db_id, DEFAULT_SCHEMA_ID, seq_name)
          .or_else(|| {
            dir
              .sequence_li(auth.org_id, auth.db_id)
              .find(|entry| entry.meta.name.as_str().eq_ignore_ascii_case(seq_name))
          })
          .map(|entry| (entry.meta.schema_id, entry.meta.name.to_string())),
        _ => None,
      }
    };
    let Some((schema_id, seq_name)) = resolved else {
      continue;
    };
    let value = engine
      .alloc_sequence_nextval_for(
        &bridge.sequence,
        (auth.org_id, auth.db_id, schema_id, &seq_name),
        bridge.budget,
      )
      .await
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
    bridge.sequence.borrow_mut().push_allocated(
      auth.org_id,
      auth.db_id,
      schema_id,
      &seq_name,
      value,
    );
  }
  Ok(())
}

/// Extracts the sequence names of `nextval('...')` calls from parsed AST nodes.
pub(crate) fn nextval_name_li(expr: &str) -> Vec<String> {
  let mut out = Vec::new();
  visit_parsed_expr(expr, |arena, node| {
    let Expr::Func { name, arg_li, .. } = node else {
      return;
    };
    let fn_part_li = ident_part_li(arena, *name);
    let is_nextval = match fn_part_li.as_slice() {
      [fn_name] => fn_name.eq_ignore_ascii_case("nextval"),
      [schema, fn_name] => {
        (schema.eq_ignore_ascii_case("pg_catalog") || schema.eq_ignore_ascii_case("public"))
          && fn_name.eq_ignore_ascii_case("nextval")
      }
      _ => false,
    };
    if !is_nextval {
      return;
    }
    let Some(&first_arg) = arena.list_slice(*arg_li).first() else {
      return;
    };
    let mut expr_id = match arena.node(first_arg) {
      Node::Expr(_) => Some(ExprAstId(first_arg.0)),
      Node::NamedArg(named) => Some(named.value),
      _ => None,
    };
    while let Some(id) = expr_id {
      match arena.expr(id) {
        Expr::Cast { expr, .. } => expr_id = Some(*expr),
        Expr::Literal {
          lit: Literal::String { value, .. },
          ..
        } => {
          let seq_name = value.as_str().trim();
          if !seq_name.is_empty() {
            out.push(seq_name.to_owned());
          }
          break;
        }
        _ => break,
      }
    }
  });
  out
}

/// Returns whether any AST function call or niladic reference in `expr` satisfies `pred`.
pub(crate) fn any_expr_callable(expr: &str, mut pred: impl FnMut(&str) -> bool) -> bool {
  let mut matched = false;
  visit_parsed_expr(expr, |arena, node| {
    if matched {
      return;
    }
    match node {
      Expr::Func { name, .. } => {
        let part_li = ident_part_li(arena, *name);
        if let Some(last) = part_li.last()
          && pred(last)
        {
          matched = true;
        }
      }
      Expr::ColumnRef { field_li, .. } => {
        let part_li = ident_part_li(arena, *field_li);
        if let [single] = part_li.as_slice()
          && pred(single)
        {
          matched = true;
        }
      }
      _ => {}
    }
  });
  matched
}

/// Collects identifier strings from an AST identifier list.
fn ident_part_li<'a>(arena: &'a AstArena<'a>, list: NodeList) -> Vec<&'a str> {
  arena
    .list_slice(list)
    .iter()
    .filter_map(|&id| match arena.node(id) {
      Node::Ident(ident) => Some(ident.as_str()),
      _ => None,
    })
    .collect()
}

/// Walks every expression node in `expr_sql` iteratively without recursion.
fn visit_parsed_expr(expr_sql: &str, mut on_expr: impl FnMut(&AstArena<'_>, &Expr<'_>)) {
  let Ok((arena, root)) = anydb_pg_parser::parse_expression(expr_sql) else {
    return;
  };
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    let expr = arena.expr(id);
    on_expr(&arena, expr);
    match expr {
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
        push_expr_list(&arena, *value_li, &mut stack);
      }
      Expr::InSubquery { expr, .. } => stack.push(*expr),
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
        ..
      } => {
        for &arg_id in arena.list_slice(*arg_li) {
          match arena.node(arg_id) {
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
      Expr::Array { element_li, .. } | Expr::Row { element_li, .. } => {
        push_expr_list(&arena, *element_li, &mut stack);
      }
      Expr::AtTimeZone { expr, zone, .. } => {
        stack.push(*expr);
        if let Some(zone) = zone {
          stack.push(*zone);
        }
      }
      Expr::ColumnRef { .. }
      | Expr::Literal { .. }
      | Expr::Param { .. }
      | Expr::NamedParam { .. }
      | Expr::Subquery { .. }
      | Expr::Exists { .. }
      | Expr::Default { .. } => {}
    }
  }
}

/// Pushes expression nodes from `list` onto `stack`.
fn push_expr_list(arena: &AstArena<'_>, list: NodeList, stack: &mut Vec<ExprAstId>) {
  for &id in arena.list_slice(list) {
    if matches!(arena.node(id), Node::Expr(_)) {
      stack.push(ExprAstId(id.0));
    }
  }
}
