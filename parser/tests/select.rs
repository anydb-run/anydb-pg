//! Full SELECT, CTE, set-operation, join and window coverage.

use anydb_pg_parser::{ErrorKind, GroupingSet};
mod common;

use anydb_base::{LockStrength, LockWait, SqlType};
use anydb_pg_parser::{Distinct, Expr, FrameBound, FromKind, Node, SetExpr, SetOp, parse};
use anydb_sql_ir::{JoinKind, NullOrder, SortDir};

#[test]
fn recursive_cte_and_set_operation() {
  let sql = "WITH RECURSIVE t(n) AS \
             (SELECT 1 UNION ALL SELECT n + 1 FROM t WHERE n < 5) \
             SELECT * FROM t";
  let parsed = parse(sql).unwrap();
  assert_eq!(parsed.stmt_li.len(), 1);
  let stmt = parsed.stmt(parsed.stmt_li[0]).as_select().unwrap();
  let with = stmt.with.as_ref().expect("WITH");
  assert!(with.recursive);
  assert_eq!(parsed.arena.list_slice(with.cte_li).len(), 1);
  let Node::Cte(cte) = parsed.arena.node(parsed.arena.list_slice(with.cte_li)[0]) else {
    panic!("expected CTE");
  };
  assert_eq!(cte.name.as_str(), "t");
  assert_eq!(parsed.arena.list_slice(cte.column_li).len(), 1);
  let inner = parsed.arena.stmt(cte.query).as_select().unwrap();
  let Node::SetExpr(SetExpr::SetOp { op, all, .. }) = parsed.arena.node(inner.body) else {
    panic!("expected UNION");
  };
  assert_eq!(*op, SetOp::Union);
  assert!(*all);

  let Node::SetExpr(SetExpr::Select(core)) = parsed.arena.node(stmt.body) else {
    panic!("expected outer SELECT core");
  };
  assert_eq!(parsed.arena.list_slice(core.target_li).len(), 1);
}

#[test]
fn cte_materialized_clauses() {
  let sql = "WITH a AS MATERIALIZED (SELECT 1), \
             b AS NOT MATERIALIZED (SELECT 2), \
             c AS (SELECT 3) \
             SELECT * FROM a, b, c";
  let parsed = parse(sql).unwrap();
  let stmt = parsed.stmt(parsed.stmt_li[0]).as_select().unwrap();
  let with = stmt.with.as_ref().expect("WITH");
  let cte_li = parsed.arena.list_slice(with.cte_li);
  assert_eq!(cte_li.len(), 3);
  let flags: Vec<Option<bool>> = cte_li
    .iter()
    .map(|&id| match parsed.arena.node(id) {
      Node::Cte(cte) => cte.materialized,
      _ => panic!("expected CTE"),
    })
    .collect();
  assert_eq!(flags, vec![Some(true), Some(false), None]);
}

#[test]
fn full_select_shape() {
  let sql = "SELECT DISTINCT ON (a) a AS x, b, count(*) OVER w \
             FROM t AS t1 \
             JOIN u ON t1.id = u.id \
             LEFT JOIN LATERAL (SELECT 1) s ON true \
             WHERE a > 1 \
             GROUP BY DISTINCT ROLLUP (a, b) \
             HAVING count(*) > 1 \
             WINDOW w AS (PARTITION BY b ORDER BY c NULLS LAST \
               ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) \
             QUALIFY row_number() OVER w = 1 \
             ORDER BY a DESC NULLS FIRST, b USING > \
             OFFSET 5 ROWS FETCH NEXT 3 ROWS ONLY \
             FOR UPDATE OF t1 NOWAIT";
  let parsed = parse(sql).unwrap();
  let stmt = parsed.stmt(parsed.stmt_li[0]).as_select().unwrap();
  let Node::SetExpr(SetExpr::Select(core)) = parsed.arena.node(stmt.body) else {
    panic!("expected SELECT core");
  };
  let Distinct::On(expr_li) = core.distinct else {
    panic!("expected DISTINCT ON");
  };
  assert_eq!(parsed.arena.list_slice(expr_li).len(), 1);
  assert_eq!(parsed.arena.list_slice(core.target_li).len(), 3);
  let Node::Target(target) = parsed
    .arena
    .node(parsed.arena.list_slice(core.target_li)[0])
  else {
    panic!("expected target");
  };
  assert_eq!(target.alias.as_ref().expect("alias").as_str(), "x");
  assert!(core.where_clause.is_some());
  assert!(core.group_distinct);
  assert_eq!(parsed.arena.list_slice(core.group_li).len(), 1);
  assert!(core.having.is_some());
  assert!(core.qualify.is_some());
  let Node::Grouping(grouping) = parsed.arena.node(parsed.arena.list_slice(core.group_li)[0])
  else {
    panic!("expected grouping");
  };
  assert!(matches!(grouping, GroupingSet::Rollup { .. }));
  let Node::Window(window) = parsed
    .arena
    .node(parsed.arena.list_slice(core.window_li)[0])
  else {
    panic!("expected window");
  };
  assert_eq!(window.name.as_ref().expect("window name").as_str(), "w");
  let frame = window.frame.expect("frame");
  assert!(matches!(frame.start, FrameBound::UnboundedPreceding));
  assert!(matches!(frame.end, Some(FrameBound::CurrentRow)));

  let from = parsed.arena.list_slice(core.from_li);
  assert_eq!(from.len(), 1);
  let Node::From(root) = parsed.arena.node(from[0]) else {
    panic!("expected FROM item");
  };
  let FromKind::Join(join) = &root.kind else {
    panic!("expected join");
  };
  let Node::Join(join) = parsed.arena.node(*join) else {
    panic!("expected join node");
  };
  assert_eq!(join.kind, JoinKind::Left);
  assert!(join.on.is_some());
  let Node::From(left) = parsed.arena.node(join.left) else {
    panic!("expected left join input");
  };
  let FromKind::Join(inner) = &left.kind else {
    panic!("expected inner join");
  };
  let Node::Join(inner) = parsed.arena.node(*inner) else {
    panic!("expected inner join node");
  };
  assert_eq!(inner.kind, JoinKind::Inner);
  assert!(matches!(
    parsed.arena.node(inner.right),
    Node::From(item) if matches!(item.kind, FromKind::Relation(_))
  ));

  assert_eq!(parsed.arena.list_slice(stmt.order_li).len(), 2);
  let Node::OrderBy(first) = parsed.arena.node(parsed.arena.list_slice(stmt.order_li)[0]) else {
    panic!("expected ORDER BY");
  };
  assert_eq!(first.dir, SortDir::Desc);
  assert_eq!(first.null_order, NullOrder::First);
  let Node::OrderBy(second) = parsed.arena.node(parsed.arena.list_slice(stmt.order_li)[1]) else {
    panic!("expected ORDER BY");
  };
  assert_eq!(second.using_op.as_ref().expect("USING").as_str(), ">");
  assert!(stmt.limit.is_none());
  assert!(stmt.offset.is_some());
  let fetch = stmt.fetch.expect("FETCH");
  assert!(!fetch.with_ties);
  assert!(fetch.count.is_some());
  assert_eq!(parsed.arena.list_slice(stmt.locking_li).len(), 1);
  let Node::Locking(locking) = parsed
    .arena
    .node(parsed.arena.list_slice(stmt.locking_li)[0])
  else {
    panic!("expected locking clause");
  };
  assert_eq!(locking.strength, LockStrength::Update);
  assert_eq!(locking.wait, LockWait::NoWait);
  assert_eq!(parsed.arena.list_slice(locking.of_li).len(), 1);
}

#[test]
fn set_operations_respect_intersect_precedence() {
  let parsed = parse("SELECT 1 UNION SELECT 2 INTERSECT SELECT 3").unwrap();
  let stmt = parsed.stmt(parsed.stmt_li[0]).as_select().unwrap();
  let Node::SetExpr(SetExpr::SetOp { op, right, .. }) = parsed.arena.node(stmt.body) else {
    panic!("expected UNION");
  };
  assert_eq!(*op, SetOp::Union);
  let Node::SetExpr(SetExpr::SetOp { op, .. }) = parsed.arena.node(*right) else {
    panic!("expected INTERSECT");
  };
  assert_eq!(*op, SetOp::Intersect);
}

#[test]
fn values_and_multiple_statements() {
  let parsed = parse("VALUES (1, 2), (3, 4); SELECT $1::u64").unwrap();
  assert_eq!(parsed.stmt_li.len(), 2);
  let stmt = parsed.stmt(parsed.stmt_li[0]).as_select().unwrap();
  let Node::SetExpr(SetExpr::Values { row_li, .. }) = parsed.arena.node(stmt.body) else {
    panic!("expected VALUES body");
  };
  assert_eq!(parsed.arena.list_slice(*row_li).len(), 2);
  let stmt = parsed.stmt(parsed.stmt_li[1]).as_select().unwrap();
  let Node::SetExpr(SetExpr::Select(core)) = parsed.arena.node(stmt.body) else {
    panic!("expected SELECT core");
  };
  let Node::Target(target) = parsed
    .arena
    .node(parsed.arena.list_slice(core.target_li)[0])
  else {
    panic!("expected target");
  };
  let Expr::Cast { type_name, .. } = parsed.arena.expr(target.expr) else {
    panic!("expected cast");
  };
  let Node::Type(ty) = parsed.arena.node(*type_name) else {
    panic!("expected type");
  };
  assert_eq!(ty.builtin, Some(SqlType::Uint8));
}

#[test]
fn typed_literals_and_named_parameters() {
  let parsed = parse("SELECT u64 '42', :p, a[1:2] FROM t QUALIFY :p > 0").unwrap();
  let stmt = parsed.stmt(parsed.stmt_li[0]).as_select().unwrap();
  let Node::SetExpr(SetExpr::Select(core)) = parsed.arena.node(stmt.body) else {
    panic!("expected SELECT core");
  };
  assert_eq!(parsed.arena.list_slice(core.target_li).len(), 3);
  assert!(core.qualify.is_some());
}

#[test]
fn grouping_expressions_and_nested_sets() {
  let parsed = parse("SELECT 1 GROUP BY (a)::text, rollup").unwrap();
  let stmt = parsed.stmt(parsed.stmt_li[0]).as_select().unwrap();
  let Node::SetExpr(SetExpr::Select(core)) = parsed.arena.node(stmt.body) else {
    panic!("expected SELECT core");
  };
  assert_eq!(parsed.arena.list_slice(core.group_li).len(), 2);

  let parsed = parse("SELECT 1 GROUP BY GROUPING SETS ((a, b), c)").unwrap();
  let stmt = parsed.stmt(parsed.stmt_li[0]).as_select().unwrap();
  let Node::SetExpr(SetExpr::Select(core)) = parsed.arena.node(stmt.body) else {
    panic!("expected SELECT core");
  };
  let Node::Grouping(GroupingSet::SetList { item_li, .. }) =
    parsed.arena.node(parsed.arena.list_slice(core.group_li)[0])
  else {
    panic!("expected GROUPING SETS");
  };
  assert_eq!(parsed.arena.list_slice(*item_li).len(), 2);
}

#[test]
fn order_by_using_allows_nulls_and_locking_groups_names() {
  let parsed = parse(
    "SELECT * FROM schema.t ORDER BY a USING > NULLS LAST      FOR UPDATE OF schema.t, u SKIP LOCKED",
  )
  .unwrap();
  let stmt = parsed.stmt(parsed.stmt_li[0]).as_select().unwrap();
  let Node::OrderBy(item) = parsed.arena.node(parsed.arena.list_slice(stmt.order_li)[0]) else {
    panic!("expected ORDER BY");
  };
  assert_eq!(item.null_order, NullOrder::Last);
  assert_eq!(item.using_op.as_ref().unwrap().as_str(), ">");
  let Node::Locking(locking) = parsed
    .arena
    .node(parsed.arena.list_slice(stmt.locking_li)[0])
  else {
    panic!("expected locking");
  };
  assert_eq!(locking.wait, LockWait::SkipLocked);
  let of = parsed.arena.list_slice(locking.of_li);
  assert_eq!(of.len(), 2);
  let Node::Name { part_li, .. } = parsed.arena.node(of[0]) else {
    panic!("expected qualified name");
  };
  assert_eq!(parsed.arena.list_slice(*part_li).len(), 2);
}

#[test]
fn window_base_name_is_preserved() {
  let parsed =
    parse("SELECT count(*) OVER w FROM t      WINDOW w AS (base PARTITION BY b)").unwrap();
  let stmt = parsed.stmt(parsed.stmt_li[0]).as_select().unwrap();
  let Node::SetExpr(SetExpr::Select(core)) = parsed.arena.node(stmt.body) else {
    panic!("expected SELECT core");
  };
  let Node::Window(window) = parsed
    .arena
    .node(parsed.arena.list_slice(core.window_li)[0])
  else {
    panic!("expected window");
  };
  assert_eq!(window.name.as_ref().unwrap().as_str(), "w");
  assert_eq!(window.base.as_ref().unwrap().as_str(), "base");
}

#[test]
fn recursive_structures_stop_at_the_depth_limit() {
  let deep = format!("SELECT 1 FROM {}t{}", "(".repeat(400), ")".repeat(400));
  let error = parse(&deep).unwrap_err();
  assert_eq!(error.kind, ErrorKind::Limit);
  assert_eq!(error.sqlstate(), "54001");

  let deep = format!("SELECT 1 GROUP BY {}a{}", "(".repeat(400), ")".repeat(400));
  let error = parse(&deep).unwrap_err();
  assert_eq!(error.kind, ErrorKind::Limit);
}

#[test]
fn syntax_errors_have_pg_positions() {
  let error = parse("SELECT FROM").unwrap_err();
  assert_eq!((error.line, error.column), (1, 12));
  assert!(error.message.contains("end of input"));

  let error = parse("SELECT\n  FROM").unwrap_err();
  assert_eq!((error.line, error.column), (2, 7));

  let error = parse("SELECT 1 +").unwrap_err();
  assert!(error.message.contains("end of input"));
  assert_eq!((error.line, error.column), (1, 11));

  let error = parse("SELECT * FROM t WHERE").unwrap_err();
  assert!(error.message.contains("end of input"));
}

#[test]
fn order_by_expression_keeps_desc_direction() {
  let parsed = parse(
    "SELECT 1 ORDER BY ts_rank(a, b) - extract(epoch from now())::float * 0.0000001 DESC, id DESC",
  )
  .unwrap();
  let stmt = parsed.stmt(parsed.stmt_li[0]).as_select().unwrap();
  let dir_li: Vec<SortDir> = parsed
    .arena
    .list_slice(stmt.order_li)
    .iter()
    .map(|&node_id| {
      let Node::OrderBy(item) = parsed.arena.node(node_id) else {
        panic!("expected ORDER BY item");
      };
      item.dir
    })
    .collect();
  assert_eq!(dir_li, vec![SortDir::Desc, SortDir::Desc]);
}
