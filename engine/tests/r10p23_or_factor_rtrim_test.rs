//! End-to-end Q19 OR factor extraction and bpchar `Rtrim` pushdown (r10p23).

use std::error;

use anydb_base::{
  ColId, DatabaseId, OrgId, RoleId, SchemaId, ScopeId, SqlType, TableId, TierPolicy,
};
use anydb_catalog::{ColumnMeta, FIRST_USER_OID, ReplicaIdentity, TableMeta};
use anydb_expr::{ExprId, ExprNode, FuncId};
use anydb_plan::{
  BindContext, CatalogSnapshotView, NoStatsCatalog, OFFLINE_DB_ID, OFFLINE_DB_NAME, OFFLINE_ORG_ID,
  PlanIr, PlanNode, RoleContext, SchemaMeta, TableSnapshot,
  ir::{BoundValue, Slot},
  opt::{
    LocalExec, SplitterCtx, TiKvExec, TiKvPushdownSplitter, factor_or_predicates, reorder_join,
  },
};
use anydb_pg_binder::bind_sql;
use anydb_sql_dialect::PgDialect;
use hipstr::LocalHipStr;

type TestResult = Result<(), Box<dyn error::Error>>;

struct Fixture {
  schema_li: Vec<SchemaMeta>,
  table_li: Vec<TableSnapshot>,
}

impl Fixture {
  fn new() -> Self {
    Self {
      schema_li: vec![SchemaMeta {
        schema_id: SchemaId::new(1),
        db_id: OFFLINE_DB_ID,
        name: LocalHipStr::from(String::from("public")),
        owner_role_id: RoleId::new(1),
      }],
      table_li: vec![
        fixture_table(
          TableId::new(1),
          "lineitem",
          &[
            ("l_partkey", SqlType::Int8),
            ("l_quantity", SqlType::Int4),
            ("l_shipmode", SqlType::Bpchar),
            ("l_shipinstruct", SqlType::Bpchar),
            ("l_extendedprice", SqlType::Float8),
            ("l_discount", SqlType::Float8),
          ],
        ),
        fixture_table(
          TableId::new(2),
          "part",
          &[
            ("p_partkey", SqlType::Int8),
            ("p_brand", SqlType::Bpchar),
            ("p_container", SqlType::Bpchar),
            ("p_size", SqlType::Int4),
          ],
        ),
      ],
    }
  }

  fn view(&self) -> CatalogSnapshotView<'_> {
    CatalogSnapshotView::new(&[], &self.schema_li, &self.table_li, &[], &[])
  }
}

fn fixture_table(table_id: TableId, name: &str, col_li: &[(&str, SqlType)]) -> TableSnapshot {
  let column_li = col_li
    .iter()
    .enumerate()
    .map(|(index, (col_name, ty))| {
      let col_id = u32::try_from(index + 1).unwrap_or(1);
      ColumnMeta::new(ColId::new(col_id), col_name, *ty)
    })
    .collect();
  let meta = TableMeta {
    org_id: OFFLINE_ORG_ID,
    db_id: OFFLINE_DB_ID,
    schema_id: SchemaId::new(1),
    table_id,
    name: LocalHipStr::from(String::from(name)),
    pg_oid: FIRST_USER_OID + u32::try_from(table_id.get()).unwrap_or(1),
    phys_table_id: 1_024 + table_id.get() as i64,
    scope_id: Some(ScopeId::new(7)),
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li,
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  };
  TableSnapshot::from_meta(meta)
}

fn bind(fixture: &Fixture, sql: &str) -> Result<PlanIr, Box<dyn error::Error>> {
  let ctx = BindContext::<PgDialect>::new(OrgId::new(1), DatabaseId::new(1), OFFLINE_DB_NAME, "alice");
  let view = fixture.view();
  let plan = bind_sql(&view, ctx, RoleContext::role(RoleId::new(1)), sql)?;
  Ok(plan)
}

const Q19_SQL: &str = "\
SELECT sum(l_extendedprice * (1 - l_discount)) AS revenue
FROM lineitem, part
WHERE
  (p_partkey = l_partkey
   AND p_brand = 'Brand#12'
   AND p_container IN ('SM CASE', 'SM BOX', 'SM PACK', 'SM PKG')
   AND l_quantity >= 1 AND l_quantity <= 11
   AND p_size BETWEEN 1 AND 5
   AND l_shipmode IN ('AIR', 'AIR REG')
   AND l_shipinstruct = 'DELIVER IN PERSON')
  OR
  (p_partkey = l_partkey
   AND p_brand = 'Brand#23'
   AND p_container IN ('MED BAG', 'MED BOX', 'MED PKG', 'MED PACK')
   AND l_quantity >= 10 AND l_quantity <= 20
   AND p_size BETWEEN 1 AND 10
   AND l_shipmode IN ('AIR', 'AIR REG')
   AND l_shipinstruct = 'DELIVER IN PERSON')
  OR
  (p_partkey = l_partkey
   AND p_brand = 'Brand#34'
   AND p_container IN ('LG CASE', 'LG BOX', 'LG PACK', 'LG PKG')
   AND l_quantity >= 20 AND l_quantity <= 30
   AND p_size BETWEEN 1 AND 15
   AND l_shipmode IN ('AIR', 'AIR REG')
   AND l_shipinstruct = 'DELIVER IN PERSON')";

const REJECT_SQL: &str = "\
SELECT p_partkey
FROM part
WHERE (regexp_replace(p_brand, '(', 'x') IS NOT NULL AND p_partkey = 1)
   OR (regexp_replace(p_brand, '(', 'x') IS NOT NULL AND p_partkey = 2)
   OR (random() > 0 AND p_partkey = 3)
   OR (random() > 1 AND p_partkey = 4)";

fn walk_expr(plan: &PlanIr, root: ExprId, visit: &mut impl FnMut(ExprId, &ExprNode)) {
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    let Some(node) = plan.expr_ir().node(id) else {
      continue;
    };
    visit(id, node);
    match node {
      ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg) => {
        stack.push(*arg);
      }
      ExprNode::Binary { left, right, .. }
      | ExprNode::And(left, right)
      | ExprNode::Or(left, right)
      | ExprNode::IsDistinct { left, right, .. }
      | ExprNode::NullIf(left, right) => {
        stack.push(*left);
        stack.push(*right);
      }
      ExprNode::FuncCall { arg_li, .. } => {
        for index in arg_li.start as usize..arg_li.end as usize {
          if let Some(&arg) = plan.expr_arg_li.get(index) {
            stack.push(arg);
          }
        }
      }
      _ => {}
    }
  }
}

fn count_func(plan: &PlanIr, root: ExprId, pred: impl Fn(FuncId) -> bool) -> usize {
  let mut count = 0;
  walk_expr(plan, root, &mut |_, node| {
    if let ExprNode::FuncCall { id, .. } = node
      && pred(*id)
    {
      count += 1;
    }
  });
  count
}

fn expr_has_column(plan: &PlanIr, root: ExprId) -> bool {
  let mut found = false;
  walk_expr(plan, root, &mut |_, node| {
    if matches!(node, ExprNode::Column(_)) {
      found = true;
    }
  });
  found
}

fn is_join_key(plan: &PlanIr, root: ExprId) -> bool {
  let mut found = false;
  walk_expr(plan, root, &mut |_, node| {
    if let ExprNode::Binary {
      op: anydb_expr::BinaryOp::Eq,
      left,
      right,
    } = node
      && expr_has_column(plan, *left)
      && expr_has_column(plan, *right)
    {
      found = true;
    }
  });
  found
}

fn join_on_li(plan: &PlanIr) -> Vec<ExprId> {
  plan
    .node_li
    .iter()
    .filter_map(|node| match node {
      PlanNode::Join(join) => join.on,
      _ => None,
    })
    .collect()
}

fn text_literals(plan: &PlanIr, root: ExprId) -> Vec<String> {
  let mut out = Vec::new();
  walk_expr(plan, root, &mut |_, node| {
    if let ExprNode::Param(slot) = node
      && let Some(Slot::Literal(BoundValue::Text(text))) = plan.slot_li.get(*slot as usize)
    {
      out.push(text.clone());
    }
  });
  out
}

fn has_or(plan: &PlanIr, root: ExprId) -> bool {
  let mut found = false;
  walk_expr(plan, root, &mut |_, node| {
    if matches!(node, ExprNode::Or(..)) {
      found = true;
    }
  });
  found
}

fn find_pred(plan: &PlanIr) -> Result<ExprId, Box<dyn error::Error>> {
  for node in &plan.node_li {
    if let PlanNode::Filter { pred, .. } = node {
      return Ok(*pred);
    }
  }
  Err("no filter".into())
}

#[test]
fn q19_or_common_predicates_reach_lineitem_tikv_selection() -> TestResult {
  let fixture = Fixture::new();
  let mut plan = bind(&fixture, Q19_SQL)?;
  let report = reorder_join(&mut plan, &NoStatsCatalog);
  assert!(report.changed, "reorder must rewrite the Q19 join");

  let on_li = join_on_li(&plan);
  let on = on_li
    .iter()
    .copied()
    .find(|&on| is_join_key(&plan, on))
    .ok_or("Join.on must expose p_partkey = l_partkey as a join key")?;
  assert!(has_or(&plan, on), "Join.on must keep the cross-table OR");
  let on_text = text_literals(&plan, on);
  assert!(
    on_text.iter().any(|text| text.starts_with("Brand#")),
    "remaining cross-table OR must keep branch-specific brand filters: {on_text:?}"
  );
  assert!(
    !on_text
      .iter()
      .any(|text| text == "DELIVER IN PERSON" || text == "AIR REG"),
    "common lineitem predicates must leave the cross-table OR: {on_text:?}"
  );

  let splitter = TiKvPushdownSplitter::<PgDialect>::new(plan.as_ref(), SplitterCtx::default());
  let leaf_li = splitter.split_per_leaf(plan.root())?;
  let lineitem = leaf_li
    .iter()
    .find(|leaf| leaf.table_id == Some(TableId::new(1)))
    .ok_or("lineitem leaf must be present")?;
  let selection = lineitem
    .plan
    .exec_li
    .iter()
    .find_map(|exec| match exec {
      TiKvExec::Selection { pred_li } => Some(pred_li),
      _ => None,
    })
    .ok_or("lineitem must have a TiKV Selection")?;
  assert!(
    selection
      .iter()
      .any(|&pred| count_func(&plan, pred, |id| id == FuncId::Rtrim) > 0),
    "lineitem TiKV Selection must carry bpchar Rtrim predicates: {selection:?}"
  );
  let mut selection_text = Vec::new();
  for &pred in selection {
    selection_text.extend(text_literals(&plan, pred));
  }
  assert!(
    selection_text.iter().any(|text| text == "DELIVER IN PERSON")
      && selection_text.iter().any(|text| text == "AIR")
      && selection_text.iter().any(|text| text == "AIR REG"),
    "lineitem TiKV Selection must carry the shared ship predicates: {selection_text:?}"
  );
  assert!(
    !selection_text.iter().any(|text| text.starts_with("Brand#")),
    "lineitem TiKV Selection must not carry part-side filters: {selection_text:?}"
  );
  assert!(
    !lineitem
      .plan
      .local_li
      .iter()
      .any(|local| matches!(local, LocalExec::LocalFilter { .. })),
    "lineitem must not keep a local filter: {:?}",
    lineitem.plan.local_li
  );
  Ok(())
}

#[test]
fn volatile_and_throwing_functions_are_not_factored_out_of_or() -> TestResult {
  let fixture = Fixture::new();
  let mut plan = bind(&fixture, REJECT_SQL)?;
  let pred = find_pred(&plan)?;
  assert_eq!(
    count_func(&plan, pred, |id| id == FuncId::RegexpReplace),
    2
  );
  assert_eq!(count_func(&plan, pred, |id| id == FuncId::Random), 2);

  assert!(!factor_or_predicates(&mut plan));
  let pred = find_pred(&plan)?;
  assert!(
    matches!(plan.expr_ir().node(pred), Some(ExprNode::Or(..))),
    "rejected calls must keep the OR at the top level"
  );
  assert_eq!(
    count_func(&plan, pred, |id| id == FuncId::RegexpReplace),
    2
  );
  assert_eq!(count_func(&plan, pred, |id| id == FuncId::Random), 2);
  Ok(())
}
