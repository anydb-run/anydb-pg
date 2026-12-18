//! Top-down column pruning tests across `Scan`, `Filter`, `Project`, `Aggregate`, `Join`,
//! `Distinct`, `Sort`, `Limit`, and unprunable barriers.

use anydb_base::{ColId, RoleId};
use anydb_expr::ExprNode;
use anydb_pg_binder::{SchemaSnapshotExt, bind_sql};
use anydb_plan::{
  Error, PlanIr, PlanNode, RoleContext, SchemaSnapshot, SystemColumn, opt::prune_columns,
};

use crate::support::{ctx, role};

fn wide_schema() -> Result<SchemaSnapshot, Error> {
  SchemaSnapshot::from_ddl(
    "CREATE TABLE wide_tbl (id int8 NOT NULL, a int8, b text, c int8, d text, e float8);
     CREATE TABLE left_tbl (id int8 NOT NULL, a int8, b text, c int8);
     CREATE TABLE right_tbl (id int8 NOT NULL, x int8, y text, z int8);",
  )
}

fn scan_col_li(plan: &PlanIr, table_idx: usize) -> Vec<ColId> {
  let plan_ref = plan.as_ref();
  let mut scans = plan_ref.node_li.iter().filter_map(|node| match node {
    PlanNode::Scan(scan) => Some(scan.col_li.clone()),
    _ => None,
  });
  let range = scans.nth(table_idx).expect("missing scan");
  plan_ref.col_ref_li[range.start as usize..range.end as usize].to_vec()
}

fn scan_sys_col_li(plan: &PlanIr, table_idx: usize) -> Vec<SystemColumn> {
  let plan_ref = plan.as_ref();
  let mut scans = plan_ref.node_li.iter().filter_map(|node| match node {
    PlanNode::Scan(scan) => Some(scan.sys_col_li.as_slice()),
    _ => None,
  });
  scans.nth(table_idx).expect("missing scan").to_vec()
}

#[test]
fn prune_count_star_shrinks_scan_to_zero_columns() -> Result<(), Error> {
  let schema = wide_schema()?;
  let mut plan = bind_sql(&schema, ctx(), role(), "SELECT COUNT(*) FROM wide_tbl")?;
  assert_eq!(scan_col_li(&plan, 0).len(), 6);
  assert_eq!(scan_sys_col_li(&plan, 0).len(), 6);
  assert!(prune_columns(&mut plan));
  assert!(scan_col_li(&plan, 0).is_empty());
  assert!(scan_sys_col_li(&plan, 0).is_empty());

  let mut sys_plan = bind_sql(
    &schema,
    ctx(),
    role(),
    "SELECT tableoid, COUNT(*) FROM wide_tbl GROUP BY tableoid",
  )?;
  assert!(prune_columns(&mut sys_plan));
  assert!(scan_col_li(&sys_plan, 0).is_empty());
  assert_eq!(scan_sys_col_li(&sys_plan, 0), vec![SystemColumn::TableOid]);
  Ok(())
}

#[test]
fn prune_agg_filter_sort_limit_keeps_only_referenced_columns() -> Result<(), Error> {
  let schema = wide_schema()?;
  let mut plan = bind_sql(
    &schema,
    ctx(),
    role(),
    "SELECT b, SUM(c) FROM wide_tbl WHERE a > 10 GROUP BY b ORDER BY b LIMIT 5",
  )?;
  assert!(prune_columns(&mut plan));
  // wide_tbl columns: id=1, a=2, b=3, c=4, d=5, e=6 -> keeps a(2), b(3), c(4).
  assert_eq!(
    scan_col_li(&plan, 0),
    vec![ColId::new(2), ColId::new(3), ColId::new(4)]
  );
  // Verify remapped expression nodes never share or out-of-bounds reference slots.
  let plan_ref = plan.as_ref();
  for node in plan_ref.node_li {
    if let PlanNode::Aggregate(agg) = node {
      let group_expr = plan_ref.expr_ref_li[agg.group_li.start as usize];
      assert_eq!(plan_ref.expr.node(group_expr), Some(&ExprNode::Column(1)));
    }
  }
  Ok(())
}

#[test]
fn prune_join_shrinks_both_sides_and_rebases_on() -> Result<(), Error> {
  let schema = wide_schema()?;
  let mut plan = bind_sql(
    &schema,
    ctx(),
    role(),
    "SELECT l.b, r.y FROM left_tbl l JOIN right_tbl r ON l.a = r.x WHERE r.z = 1",
  )?;
  assert!(prune_columns(&mut plan));
  // left_tbl keeps a(2), b(3); right_tbl keeps x(2), y(3), z(4).
  assert_eq!(scan_col_li(&plan, 0), vec![ColId::new(2), ColId::new(3)]);
  assert_eq!(
    scan_col_li(&plan, 1),
    vec![ColId::new(2), ColId::new(3), ColId::new(4)]
  );
  let plan_ref = plan.as_ref();
  let join_on = plan_ref
    .node_li
    .iter()
    .find_map(|node| match node {
      PlanNode::Join(j) => j.on,
      _ => None,
    })
    .expect("join.on");
  let Some(ExprNode::Binary { left, right, .. }) = plan_ref.expr.node(join_on) else {
    panic!("expected equality join predicate");
  };
  assert_eq!(plan_ref.expr.node(*left), Some(&ExprNode::Column(0)));
  // Right scan width is 3 after left width 2, so r.x is now slot 2 + 0 = 2.
  assert_eq!(plan_ref.expr.node(*right), Some(&ExprNode::Column(2)));
  Ok(())
}

#[test]
fn prune_bails_out_on_distinct_window_and_rls_and_prunes_in_subquery() -> Result<(), Error> {
  let schema = wide_schema()?;
  let mut distinct_plan = bind_sql(&schema, ctx(), role(), "SELECT DISTINCT a, b FROM wide_tbl")?;
  assert!(prune_columns(&mut distinct_plan));
  assert_eq!(
    scan_col_li(&distinct_plan, 0),
    vec![ColId::new(2), ColId::new(3)]
  );

  let mut win_plan = bind_sql(
    &schema,
    ctx(),
    role(),
    "SELECT a, ROW_NUMBER() OVER (ORDER BY c) FROM wide_tbl",
  )?;
  assert!(!prune_columns(&mut win_plan));
  assert_eq!(scan_col_li(&win_plan, 0).len(), 6);

  let mut subq_plan = bind_sql(
    &schema,
    ctx(),
    role(),
    "SELECT a FROM wide_tbl WHERE c IN (SELECT x FROM right_tbl)",
  )?;
  assert!(prune_columns(&mut subq_plan));
  // wide_tbl keeps a(2), c(4); right_tbl keeps x(2).
  assert_eq!(
    scan_col_li(&subq_plan, 0),
    vec![ColId::new(2), ColId::new(4)]
  );
  assert_eq!(scan_col_li(&subq_plan, 1), vec![ColId::new(2)]);

  let mut setop_plan = bind_sql(
    &schema,
    ctx(),
    role(),
    "SELECT a FROM left_tbl UNION ALL SELECT x FROM right_tbl",
  )?;
  assert!(!prune_columns(&mut setop_plan));

  // RLS-guarded scan must never prune.
  let rls_schema = SchemaSnapshot::from_ddl(
    "CREATE TABLE sec_tbl (id int8 NOT NULL, secret text);\
     CREATE POLICY sec_read ON sec_tbl USING (id >= 42);\
     ALTER TABLE sec_tbl ENABLE ROW LEVEL SECURITY;",
  )?;
  let mut rls_plan = bind_sql(
    &rls_schema,
    ctx(),
    RoleContext::role(RoleId::new(2)),
    "SELECT COUNT(*) FROM sec_tbl",
  )?;
  assert!(!rls_plan.as_ref().rls_scan_li.is_empty());
  assert!(!prune_columns(&mut rls_plan));
  assert_eq!(scan_col_li(&rls_plan, 0).len(), 2);

  // Superuser bypasses RLS and prunes COUNT(*) to zero columns.
  let mut bypass_plan = bind_sql(
    &rls_schema,
    ctx(),
    RoleContext::superuser(RoleId::new(1)),
    "SELECT COUNT(*) FROM sec_tbl",
  )?;
  assert!(prune_columns(&mut bypass_plan));
  assert!(scan_col_li(&bypass_plan, 0).is_empty());
  Ok(())
}
