//! Regression tests migrated from `exec_bridge::{analyze, ctx::dag}` inline modules.

use core::num::NonZeroU32;
use std::rc::Rc;

use anydb_base::{
  ColId, DatabaseId, KeyspaceId, OrgId, RoleId, SchemaId, SqlType, TableId, TierPolicy,
  TimeoutCeiling,
};
use anydb_catalog::{
  ColumnMeta, ConstraintKind, ConstraintMeta, FIRST_USER_OID, ReplicaIdentity, TableMeta,
};
use anydb_expr::{ExprId, ExprNode};
use anydb_kv::{ExecNode, KeyspaceCodec};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_pg_err::SQLSTATE_INSUFFICIENT_PRIVILEGE;
use anydb_pg_engine::{
  EngineCtx,
  auth::auth_lookup,
  engine::temp_schema_id,
  sql::exec_bridge::{
    analyze::check_temp_schema_usage,
    ctx::dag::compile_leaf_scan_dag,
  },
};
use anydb_plan::{
  ExprTy, PlanId, PlanIr, PlanNode, ScanNode, ScanRoute, SchemaMeta, Slot, SubqueryKind,
  SubqueryRef,
  opt::{PushdownPlan, REQ_TYPE_DAG, ReadStrategy, TiKvExec},
};
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use hipstr::LocalHipStr;

#[test]
fn temp_schema_usage_allows_only_matching_backend_pid() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let cluster = MockCluster::new();
    let ks = cluster.add_keyspace(&cfg.keyspace);
    let keyspace_id = KeyspaceId::new(ks.id.expect("ks id").min(0x00FF_FFFF)).expect("ks");
    let engine = Rc::new(
      EngineCtx::from_backend(
        MockTiKvClient::new(cluster, KeyspaceCodec::new(keyspace_id, &cfg.keyspace)),
        &cfg,
      )
      .expect("engine"),
    );
    let (org, db, role) = engine
      .seed("t_org", "t_db", "t_role", TimeoutCeiling::default())
      .await
      .expect("seed");
    let auth = auth_lookup(org, db, role).identity;
    let owner_pid = u32::try_from(auth.role_id.get()).unwrap_or(101);
    let other_pid = owner_pid.saturating_add(1);
    let schema_id = temp_schema_id(owner_pid);
    engine.catalog.dir.borrow_mut().insert_schema(
      auth.org_id,
      SchemaMeta {
        schema_id,
        db_id: auth.db_id,
        name: LocalHipStr::from(format!("pg_temp_{owner_pid}")),
        owner_role_id: auth.role_id,
      },
    );
    let role_id_li = [auth.role_id, RoleId::new(0)];

    let denied = check_temp_schema_usage(
      &engine,
      &auth,
      schema_id,
      &role_id_li,
      Some(other_pid),
    )
    .expect_err("sibling session must be denied access to another session temp schema");
    assert_eq!(denied.sqlstate, SQLSTATE_INSUFFICIENT_PRIVILEGE);

    let denied_none = check_temp_schema_usage(&engine, &auth, schema_id, &role_id_li, None)
      .expect_err("missing backend_pid and catalog must be denied");
    assert_eq!(denied_none.sqlstate, SQLSTATE_INSUFFICIENT_PRIVILEGE);

    check_temp_schema_usage(&engine, &auth, schema_id, &role_id_li, Some(owner_pid))
      .expect("owning session backend_pid must be allowed");
  });
}

fn meta() -> TableMeta {
  let mut meta = TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(4),
    name: "t".into(),
    pg_oid: FIRST_USER_OID,
    phys_table_id: 1024,
    scope_id: None,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: vec![ColumnMeta::new(ColId::new(1), "id", SqlType::Int8)],
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  };
  meta.constraint_li.push(ConstraintMeta {
    name: "t_pkey".into(),
    pg_oid: NonZeroU32::new(FIRST_USER_OID + 1).expect("non-zero test OID"),
    kind: ConstraintKind::PrimaryKey,
    conenforced: true,
    conperiod: false,
    convalidated: true,
    col_li: vec![ColId::new(1)],
    expr_raw: None,
  });
  meta
}

fn scan_node(table_id: TableId) -> PlanNode {
  PlanNode::Scan(Box::new(ScanNode {
    table_id,
    schema_sig: 0,
    scope_id: None,
    col_li: 0..1,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  }))
}

fn plan_with(nodes: Vec<PlanNode>, root: PlanId) -> PlanIr {
  let mut plan = PlanIr::new();
  plan.node_li = nodes;
  plan.col_ref_li = vec![ColId::new(1)];
  plan.expr_node_li = vec![ExprNode::Column(0)];
  plan.expr_ty_li = vec![ExprTy {
    sql_type: SqlType::Int8,
    nullable: false,
  }];
  plan.root = root;
  plan
}

fn pushdown_with(exec_li: Vec<TiKvExec>) -> PushdownPlan {
  PushdownPlan {
    exec_li,
    local_li: Vec::new(),
    read: ReadStrategy::store_batch(),
    range_li: Vec::new(),
    paging_size: 0,
    scope_id: None,
    has_join: false,
    runtime_filter: None,
    output_offset_li: Vec::new(),
    out_field_li: vec![SqlType::Int8],
    primary_col_id_li: vec![ColId::new(1)],
    req_type: REQ_TYPE_DAG,
    scan_route: ScanRoute::HotTiKv,
    scan_plan_id: Some(PlanId(0)),
    scan_table_id: Some(TableId::new(4)),
  }
}

fn desc_table_scan() -> TiKvExec {
  TiKvExec::TableScan {
    desc: true,
    primary_col_id_li: vec![ColId::new(1)],
    scope_id: None,
  }
}

#[test]
fn r9p5b_unrelated_subquery_sort_does_not_rewrite_desc_scan() {
  let mut plan = plan_with(
    vec![
      scan_node(TableId::new(4)),
      PlanNode::Sort {
        input: PlanId(2),
        key_li: 0..0,
      },
      scan_node(TableId::new(4)),
    ],
    PlanId(0),
  );
  plan.slot_li.push(Slot::Subquery(SubqueryRef {
    plan: PlanId(1),
    kind: SubqueryKind::Scalar,
    left_li: 0..0,
    elem_ty: SqlType::Unknown,
  }));
  let plan_rc = Rc::new(plan);
  let result = compile_leaf_scan_dag(
    &plan_rc,
    &pushdown_with(vec![desc_table_scan()]),
    &meta(),
    &[],
  )
  .expect("a descending scan without an own sort must stay local");
  assert!(
    result.is_none(),
    "an unrelated subquery sort must not rewrite the descending scan"
  );
}

#[test]
fn r9p5b_own_sort_allows_desc_rewrite() {
  let plan_rc = Rc::new(plan_with(
    vec![
      scan_node(TableId::new(4)),
      PlanNode::Sort {
        input: PlanId(0),
        key_li: 0..0,
      },
    ],
    PlanId(1),
  ));
  let (_, compiled) = compile_leaf_scan_dag(
    &plan_rc,
    &pushdown_with(vec![desc_table_scan()]),
    &meta(),
    &[],
  )
  .expect("compilation succeeds")
  .expect("the local sort re-establishes the requested order");
  let ExecNode::TableScan { desc, .. } = &compiled.plan.root else {
    panic!("expected a table scan root");
  };
  assert!(
    !desc,
    "the DAG scan is rewritten to ascending below a local sort"
  );
}

#[test]
fn r9p5b_dag_compile_failure_is_reported() {
  let plan_rc = Rc::new(plan_with(vec![scan_node(TableId::new(4))], PlanId(0)));
  let pushdown = pushdown_with(vec![
    TiKvExec::TableScan {
      desc: false,
      primary_col_id_li: vec![ColId::new(1)],
      scope_id: None,
    },
    TiKvExec::Selection {
      pred_li: vec![ExprId(99)],
    },
  ]);
  let err = compile_leaf_scan_dag(&plan_rc, &pushdown, &meta(), &[])
    .expect_err("a DAG compilation failure must surface instead of falling back");
  assert!(!err.message.is_empty());
}
