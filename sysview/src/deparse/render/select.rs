//! Query, join and window rendering.

use anydb_base::{LockStrength, LockWait};
use anydb_pg_parser::{
  Alias, Distinct, ExprAstId, FrameBound, FrameClause, FromItem, FromKind, GroupingSet, Join,
  Limit, Node, NodeId, NodeList, OrderByItem, SelectCore, SelectStmt, SetExpr, SetOp, WindowDef,
};
use anydb_sql_ir::{FrameExclusion, FrameUnit, JoinKind, NullOrder, SortDir};

use super::{
  expr::{write_expr_at, write_expr_list_at},
  stmt::{write_stmt_at, write_values_row_at},
};
use crate::deparse::{
  Result,
  render::check_depth,
  writer::{SqlWriter, write_comma_name_li, write_name_part_li},
};

// --- queries ---------------------------------------------------------------

/// Appends a `WITH [RECURSIVE]` clause and its trailing space.
pub(crate) fn write_with_at(
  arena: &anydb_pg_parser::AstArena,
  with: Option<&anydb_pg_parser::WithClause>,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  let Some(with) = with else {
    return Ok(());
  };
  out.push_str("WITH ");
  if with.recursive {
    out.push_str("RECURSIVE ");
  }
  let mut first = true;
  for id in arena.list_slice(with.cte_li) {
    let Node::Cte(cte) = arena.node(*id) else {
      continue;
    };
    if !first {
      out.push_str(", ");
    }
    first = false;
    out.ident(cte.name.as_str());
    if !cte.column_li.is_empty() {
      out.push_char('(');
      write_comma_name_li(arena, cte.column_li, out, depth.saturating_add(1))?;
      out.push_char(')');
    }
    out.push_str(" AS ");
    if let Some(materialized) = cte.materialized {
      out.push_str(if materialized {
        "MATERIALIZED "
      } else {
        "NOT MATERIALIZED "
      });
    }
    out.push_char('(');
    write_stmt_at(arena, cte.query, out, depth.saturating_add(1))?;
    out.push_char(')');
  }
  out.push_char(' ');
  Ok(())
}

pub(crate) fn write_select(
  arena: &anydb_pg_parser::AstArena,
  select: &SelectStmt,
  out: &mut SqlWriter,
) -> Result<()> {
  write_select_at(arena, select, out, 0)
}

pub(crate) fn write_select_at(
  arena: &anydb_pg_parser::AstArena,
  select: &SelectStmt,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  write_with_at(arena, select.with.as_ref(), out, depth.saturating_add(1))?;
  write_set_expr_node_at(arena, select.body, out, depth.saturating_add(1))?;
  write_order_list_if_at(arena, select.order_li, out, depth.saturating_add(1))?;
  if let Some(limit) = &select.limit {
    match limit {
      Limit::All => out.push_str(" LIMIT ALL"),
      Limit::Expr(expr) => {
        out.push_str(" LIMIT ");
        write_expr_at(arena, *expr, out, depth.saturating_add(1))?;
      }
    }
  }
  if let Some(offset) = select.offset {
    out.push_str(" OFFSET ");
    write_expr_at(arena, offset, out, depth.saturating_add(1))?;
  }
  if let Some(fetch) = &select.fetch {
    out.push_str(" FETCH FIRST ");
    if let Some(count) = fetch.count {
      write_expr_at(arena, count, out, depth.saturating_add(1))?;
    } else {
      out.push_char('1');
    }
    out.push_str(if fetch.with_ties {
      " ROWS WITH TIES"
    } else {
      " ROWS ONLY"
    });
  }
  write_locking_li(arena, select.locking_li, out, depth.saturating_add(1))?;
  Ok(())
}

/// Row-lock strength without the leading `FOR`.
pub(crate) fn lock_strength_text(strength: LockStrength) -> &'static str {
  match strength {
    LockStrength::Update => "UPDATE",
    LockStrength::NoKeyUpdate => "NO KEY UPDATE",
    LockStrength::Share => "SHARE",
    LockStrength::KeyShare => "KEY SHARE",
  }
}

/// Appends every `FOR UPDATE`/`FOR SHARE` row-locking clause.
fn write_locking_li(
  arena: &anydb_pg_parser::AstArena,
  list: NodeList,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  for id in arena.list_slice(list) {
    let Node::Locking(locking) = arena.node(*id) else {
      continue;
    };
    out.push_str(" FOR ");
    out.push_str(lock_strength_text(locking.strength));
    if !locking.of_li.is_empty() {
      out.push_str(" OF ");
      write_comma_name_li(arena, locking.of_li, out, depth.saturating_add(1))?;
    }
    out.push_str(match locking.wait {
      LockWait::Block => "",
      LockWait::NoWait => " NOWAIT",
      LockWait::SkipLocked => " SKIP LOCKED",
    });
  }
  Ok(())
}

fn write_set_expr_node_at(
  arena: &anydb_pg_parser::AstArena,
  id: NodeId,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  match arena.node(id) {
    Node::SetExpr(SetExpr::Select(core)) => {
      write_select_core_at(arena, core, out, depth.saturating_add(1))?
    }
    Node::SetExpr(SetExpr::SetOp {
      op,
      all,
      left,
      right,
      ..
    }) => {
      write_set_expr_node_at(arena, *left, out, depth.saturating_add(1))?;
      out.push_str(match op {
        SetOp::Union => " UNION ",
        SetOp::Intersect => " INTERSECT ",
        SetOp::Except => " EXCEPT ",
      });
      if *all {
        out.push_str("ALL ");
      }
      write_set_expr_node_at(arena, *right, out, depth.saturating_add(1))?;
    }
    Node::SetExpr(SetExpr::Values { row_li, .. }) => {
      out.push_str("VALUES ");
      for (index, row_id) in arena.list_slice(*row_li).iter().enumerate() {
        if index != 0 {
          out.push_str(", ");
        }
        write_values_row_at(arena, *row_id, out, depth.saturating_add(1))?;
      }
    }
    Node::SetExpr(SetExpr::Paren { query, .. }) => {
      out.push_char('(');
      write_stmt_at(arena, *query, out, depth.saturating_add(1))?;
      out.push_char(')');
    }
    _ => {}
  }
  Ok(())
}

fn write_select_core_at(
  arena: &anydb_pg_parser::AstArena,
  core: &SelectCore,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  out.push_str("SELECT ");
  match &core.distinct {
    Distinct::All => {}
    Distinct::Distinct => out.push_str("DISTINCT "),
    Distinct::On(list) => {
      out.push_str("DISTINCT ON (");
      write_expr_list_at(arena, *list, out, depth.saturating_add(1))?;
      out.push_str(") ");
    }
  }
  let mut first = true;
  for id in arena.list_slice(core.target_li) {
    match arena.node(*id) {
      Node::Target(target) => {
        if !first {
          out.push_str(", ");
        }
        first = false;
        write_expr_at(arena, target.expr, out, depth.saturating_add(1))?;
        if let Some(alias) = &target.alias {
          out.push_str(" AS ");
          out.ident(alias.as_str());
        }
      }
      Node::Expr(_) => {
        if !first {
          out.push_str(", ");
        }
        first = false;
        write_expr_at(arena, ExprAstId(id.0), out, depth.saturating_add(1))?;
      }
      _ => {}
    }
  }
  if let Some(into) = core.into {
    out.push_str(" INTO ");
    write_name_part_li(arena, into, out, depth.saturating_add(1))?;
  }
  if !core.from_li.is_empty() {
    out.push_str(" FROM ");
    write_from_list_at(arena, core.from_li, out, depth.saturating_add(1))?;
  }
  if let Some(where_clause) = core.where_clause {
    out.push_str(" WHERE ");
    write_expr_at(arena, where_clause, out, depth.saturating_add(1))?;
  }
  if !core.group_li.is_empty() {
    out.push_str(" GROUP BY ");
    if core.group_distinct {
      out.push_str("DISTINCT ");
    }
    write_group_list_at(arena, core.group_li, false, out, depth.saturating_add(1))?;
  }
  if let Some(having) = core.having {
    out.push_str(" HAVING ");
    write_expr_at(arena, having, out, depth.saturating_add(1))?;
  }
  if !core.window_li.is_empty() {
    out.push_str(" WINDOW ");
    let mut first = true;
    for id in arena.list_slice(core.window_li) {
      let Node::Window(window) = arena.node(*id) else {
        continue;
      };
      if !first {
        out.push_str(", ");
      }
      first = false;
      if let Some(name) = &window.name {
        out.ident(name.as_str());
        out.push_str(" AS ");
      }
      write_window_at(arena, window, out, depth.saturating_add(1))?;
    }
  }
  if let Some(qualify) = core.qualify {
    out.push_str(" QUALIFY ");
    write_expr_at(arena, qualify, out, depth.saturating_add(1))?;
  }
  Ok(())
}

pub(crate) fn write_from_list_at(
  arena: &anydb_pg_parser::AstArena,
  list: NodeList,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  let mut first = true;
  for id in arena.list_slice(list) {
    let Node::From(item) = arena.node(*id) else {
      continue;
    };
    if !first {
      out.push_str(", ");
    }
    first = false;
    write_from_item_at(arena, item, out, depth.saturating_add(1))?;
  }
  Ok(())
}

pub(crate) fn write_from_item_at(
  arena: &anydb_pg_parser::AstArena,
  item: &FromItem,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  if item.lateral {
    out.push_str("LATERAL ");
  }
  match &item.kind {
    FromKind::Relation(list) => write_name_part_li(arena, *list, out, depth.saturating_add(1))?,
    FromKind::Function(expr) => write_expr_at(arena, *expr, out, depth.saturating_add(1))?,
    FromKind::Subquery(query) => {
      out.push_char('(');
      write_stmt_at(arena, *query, out, depth.saturating_add(1))?;
      out.push_char(')');
    }
    FromKind::Join(join) => write_join_node_at(arena, *join, out, depth.saturating_add(1))?,
    FromKind::Values(node) => {
      out.push_char('(');
      write_set_expr_node_at(arena, *node, out, depth.saturating_add(1))?;
      out.push_char(')');
    }
    FromKind::RowsFrom(list) => {
      out.push_str("ROWS FROM (");
      write_expr_list_at(arena, *list, out, depth.saturating_add(1))?;
      out.push_char(')');
    }
    FromKind::Paren(node) => {
      out.push_char('(');
      if let Node::From(inner) = arena.node(*node) {
        write_from_item_at(arena, inner, out, depth.saturating_add(1))?;
      }
      out.push_char(')');
    }
  }
  if item.with_ordinality {
    out.push_str(" WITH ORDINALITY");
  }
  write_alias(arena, item.alias.as_ref(), out, depth.saturating_add(1))?;
  Ok(())
}

fn write_join_node_at(
  arena: &anydb_pg_parser::AstArena,
  id: NodeId,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  let Node::Join(join) = arena.node(id) else {
    return Ok(());
  };
  write_join_at(arena, join, out, depth.saturating_add(1))
}

fn write_join_at(
  arena: &anydb_pg_parser::AstArena,
  join: &Join,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  if let Node::From(left) = arena.node(join.left) {
    write_from_item_at(arena, left, out, depth.saturating_add(1))?;
  }
  if join.natural {
    out.push_str(" NATURAL");
  }
  out.push_str(match join.kind {
    JoinKind::Inner => " JOIN ",
    JoinKind::Left => " LEFT JOIN ",
    JoinKind::Right => " RIGHT JOIN ",
    JoinKind::Full => " FULL JOIN ",
    JoinKind::Cross => " CROSS JOIN ",
    JoinKind::Semi => " SEMI JOIN ",
    JoinKind::AntiSemi => " ANTI SEMI JOIN ",
    JoinKind::LeftOuterSemi => " LEFT OUTER SEMI JOIN ",
    JoinKind::AntiLeftOuterSemi => " ANTI LEFT OUTER SEMI JOIN ",
  });
  if let Node::From(right) = arena.node(join.right) {
    write_from_item_at(arena, right, out, depth.saturating_add(1))?;
  }
  if let Some(on) = join.on {
    out.push_str(" ON ");
    write_expr_at(arena, on, out, depth.saturating_add(1))?;
  } else if !join.using_li.is_empty() {
    out.push_str(" USING (");
    write_comma_name_li(arena, join.using_li, out, depth.saturating_add(1))?;
    out.push_char(')');
  }
  Ok(())
}

pub(crate) fn write_alias(
  arena: &anydb_pg_parser::AstArena,
  alias: Option<&Alias>,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  let Some(alias) = alias else {
    return Ok(());
  };
  out.push_str(" AS ");
  if !alias.name.as_str().is_empty() {
    out.ident(alias.name.as_str());
  }
  if !alias.column_li.is_empty() {
    out.push_char('(');
    write_comma_name_li(arena, alias.column_li, out, depth.saturating_add(1))?;
    out.push_char(')');
  }
  Ok(())
}

fn write_order_list_if_at(
  arena: &anydb_pg_parser::AstArena,
  list: NodeList,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  if list.is_empty() {
    return Ok(());
  }
  out.push_str(" ORDER BY ");
  write_order_list_at(arena, list, out, depth.saturating_add(1))
}

pub(crate) fn write_order_list_at(
  arena: &anydb_pg_parser::AstArena,
  list: NodeList,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  let mut first = true;
  for id in arena.list_slice(list) {
    let Node::OrderBy(item) = arena.node(*id) else {
      continue;
    };
    if !first {
      out.push_str(", ");
    }
    first = false;
    write_order_item_at(arena, item, out, depth.saturating_add(1))?;
  }
  Ok(())
}

fn write_order_item_at(
  arena: &anydb_pg_parser::AstArena,
  item: &OrderByItem,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  write_expr_at(arena, item.expr, out, depth.saturating_add(1))?;
  if let Some(op) = &item.using_op {
    out.push_str(" USING ");
    out.push_str(op);
  } else {
    match item.dir {
      SortDir::Default => {}
      SortDir::Asc => out.push_str(" ASC"),
      SortDir::Desc => out.push_str(" DESC"),
    }
  }
  match item.null_order {
    NullOrder::Default => {}
    NullOrder::First => out.push_str(" NULLS FIRST"),
    NullOrder::Last => out.push_str(" NULLS LAST"),
  }
  Ok(())
}

pub(crate) fn write_window_node_at(
  arena: &anydb_pg_parser::AstArena,
  id: NodeId,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  match arena.node(id) {
    Node::Window(window) => write_window_at(arena, window, out, depth.saturating_add(1)),
    Node::Ident(name) => {
      out.ident(name.as_str());
      Ok(())
    }
    _ => {
      out.push_str("()");
      Ok(())
    }
  }
}

fn write_window_at(
  arena: &anydb_pg_parser::AstArena,
  window: &WindowDef,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  out.push_char('(');
  let mut first = true;
  if let Some(base) = &window.base {
    out.ident(base.as_str());
    first = false;
  }
  if !window.partition_li.is_empty() {
    if !first {
      out.push_char(' ');
    }
    first = false;
    out.push_str("PARTITION BY ");
    write_expr_list_at(arena, window.partition_li, out, depth.saturating_add(1))?;
  }
  if !window.order_li.is_empty() {
    if !first {
      out.push_char(' ');
    }
    first = false;
    out.push_str("ORDER BY ");
    write_order_list_at(arena, window.order_li, out, depth.saturating_add(1))?;
  }
  if let Some(frame) = &window.frame {
    if !first {
      out.push_char(' ');
    }
    write_frame_at(arena, frame, out, depth.saturating_add(1))?;
  }
  out.push_char(')');
  Ok(())
}

fn write_frame_at(
  arena: &anydb_pg_parser::AstArena,
  frame: &FrameClause,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  out.push_str(match frame.unit {
    FrameUnit::Rows => "ROWS ",
    FrameUnit::Range => "RANGE ",
    FrameUnit::Groups => "GROUPS ",
  });
  if frame.end.is_some() {
    out.push_str("BETWEEN ");
  }
  write_frame_bound_at(arena, &frame.start, out, depth.saturating_add(1))?;
  if let Some(end) = &frame.end {
    out.push_str(" AND ");
    write_frame_bound_at(arena, end, out, depth.saturating_add(1))?;
  }
  if let FrameExclusion::NoOthers = frame.exclusion {
  } else {
    out.push_str(match frame.exclusion {
      FrameExclusion::CurrentRow => " EXCLUDE CURRENT ROW",
      FrameExclusion::Group => " EXCLUDE GROUP",
      FrameExclusion::Ties => " EXCLUDE TIES",
      FrameExclusion::NoOthers => "",
    });
  }
  Ok(())
}

fn write_frame_bound_at(
  arena: &anydb_pg_parser::AstArena,
  bound: &FrameBound,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  match bound {
    FrameBound::UnboundedPreceding => out.push_str("UNBOUNDED PRECEDING"),
    FrameBound::Preceding(expr) => {
      if let Some(expr) = expr {
        write_expr_at(arena, *expr, out, depth.saturating_add(1))?;
        out.push_char(' ');
      }
      out.push_str("PRECEDING");
    }
    FrameBound::CurrentRow => out.push_str("CURRENT ROW"),
    FrameBound::Following(expr) => {
      if let Some(expr) = expr {
        write_expr_at(arena, *expr, out, depth.saturating_add(1))?;
        out.push_char(' ');
      }
      out.push_str("FOLLOWING");
    }
    FrameBound::UnboundedFollowing => out.push_str("UNBOUNDED FOLLOWING"),
  }
  Ok(())
}

fn write_group_list_at(
  arena: &anydb_pg_parser::AstArena,
  list: NodeList,
  nested: bool,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  let mut first = true;
  for id in arena.list_slice(list) {
    let Node::Grouping(grouping) = arena.node(*id) else {
      continue;
    };
    if !first {
      out.push_str(", ");
    }
    first = false;
    match grouping {
      GroupingSet::Expr { expr, .. } => write_expr_at(arena, *expr, out, depth.saturating_add(1))?,
      GroupingSet::Rollup { item_li, .. } => {
        out.push_str("ROLLUP (");
        write_group_list_at(arena, *item_li, true, out, depth.saturating_add(1))?;
        out.push_char(')');
      }
      GroupingSet::Cube { item_li, .. } => {
        out.push_str("CUBE (");
        write_group_list_at(arena, *item_li, true, out, depth.saturating_add(1))?;
        out.push_char(')');
      }
      GroupingSet::SetList { item_li, .. } => {
        if nested {
          out.push_char('(');
        } else {
          out.push_str("GROUPING SETS (");
        }
        write_group_list_at(arena, *item_li, true, out, depth.saturating_add(1))?;
        out.push_char(')');
      }
      GroupingSet::Empty(_) => out.push_str("()"),
    }
  }
  Ok(())
}
