//! DML, `RETURNING`, `MERGE` and PostgreSQL 19 binder behavior.

use anydb_base::{
  ColId, DatabaseId, LockStrength, LockWait, PrivFlag, RoleId, SQLSTATE_DATATYPE_MISMATCH,
  SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_UNDEFINED_DATABASE, SchemaId, SqlType, TableId,
};
use anydb_catalog::ConstraintKind;
use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_pg_binder::{SchemaSnapshotExt, bind_sql};
use anydb_plan::{
  CatalogView, ConflictAction, Error, MergeActionPlan, PlanId, PlanIr, PlanNode, RoleContext,
  SchemaSnapshot, TableSnapshot,
};

use crate::bind_support::{bind, bind_with, ctx, mode_a_schema, schema};

fn expr_contains(plan: &PlanIr, root: ExprId, mut matches: impl FnMut(&ExprNode) -> bool) -> bool {
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    let Some(node) = plan.expr_node_li.get(id.index()) else {
      continue;
    };
    if matches(node) {
      return true;
    }
    match node {
      ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg) => {
        stack.push(*arg);
      }
      ExprNode::Binary { left, right, .. }
      | ExprNode::And(left, right)
      | ExprNode::Or(left, right)
      | ExprNode::NullIf(left, right)
      | ExprNode::IsDistinct { left, right, .. } => {
        stack.push(*left);
        stack.push(*right);
      }
      ExprNode::Case { when_li, default } => {
        stack.push(*default);
        if let Some(arg_li) = plan
          .expr_arg_li
          .get(when_li.start as usize..when_li.end as usize)
        {
          stack.extend(arg_li.iter().copied());
        }
      }
      ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => {
        if let Some(arg_li) = plan
          .expr_arg_li
          .get(range.start as usize..range.end as usize)
        {
          stack.extend(arg_li.iter().copied());
        }
      }
      _ => {}
    }
  }
  false
}

fn has_binary(plan: &PlanIr, root: ExprId, target: BinaryOp) -> bool {
  expr_contains(
    plan,
    root,
    |node| matches!(node, ExprNode::Binary { op, .. } if *op == target),
  )
}

fn has_column(plan: &PlanIr, root: ExprId, slot: u32) -> bool {
  expr_contains(
    plan,
    root,
    |node| matches!(node, ExprNode::Column(found) if *found == slot),
  )
}

fn find_window(plan: &PlanIr, id: PlanId) -> Option<&anydb_plan::WindowNode> {
  match plan.node(id)? {
    PlanNode::Window(window) => Some(window),
    PlanNode::Project { input, .. }
    | PlanNode::Filter { input, .. }
    | PlanNode::Sort { input, .. }
    | PlanNode::Limit { input, .. }
    | PlanNode::Distinct { input, .. }
    | PlanNode::Lateral { input, .. }
    | PlanNode::CteRef(input) => find_window(plan, *input),
    PlanNode::Aggregate(agg) => find_window(plan, agg.input),
    _ => None,
  }
}

#[test]
fn recursive_cte_and_lateral_bind() -> Result<(), Error> {
  let schema = schema()?;
  let plan = bind(
    &schema,
    "WITH RECURSIVE r (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 3) \
     SELECT n FROM r",
  )?;
  assert_eq!(plan.output_li().len(), 1);

  let plan = bind(
    &schema,
    "SELECT p.id, x.id FROM plain p, LATERAL (SELECT id FROM plain q WHERE q.id = p.id) x",
  )?;
  assert_eq!(plan.output_li().len(), 2);
  Ok(())
}

#[test]
fn window_frames_and_aggregates_bind() -> Result<(), Error> {
  let schema = schema()?;
  let plan = bind(
    &schema,
    "SELECT id, row_number() OVER (PARTITION BY name ORDER BY id \
       ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM plain",
  )?;
  assert_eq!(plan.output_li().len(), 2);
  assert!(find_window(&plan, plan.root()).is_some());
  Ok(())
}

#[test]
fn on_conflict_returning_and_merge_bind() -> Result<(), Error> {
  let schema = schema()?;
  let plan = bind(
    &schema,
    "INSERT INTO plain (id, name) VALUES (1, 'a') \
     ON CONFLICT (id) DO UPDATE SET name = excluded.name RETURNING id",
  )?;
  assert!(matches!(plan.node(plan.root()), Some(PlanNode::Insert(_))));

  let plan = bind(
    &schema,
    "MERGE INTO plain p USING (SELECT 1 AS id) s ON p.id = s.id \
     WHEN MATCHED THEN UPDATE SET name = 'x' \
     WHEN NOT MATCHED THEN INSERT (id, name) VALUES (s.id, 'y')",
  )?;
  assert!(matches!(plan.node(plan.root()), Some(PlanNode::Merge(_))));
  Ok(())
}

#[test]
fn on_conflict_select_pg19_binds() -> Result<(), Error> {
  let schema = schema()?;
  let plan = bind(
    &schema,
    "INSERT INTO plain (id, name) VALUES (1, 'a') \
     ON CONFLICT (id) DO SELECT FOR UPDATE WHERE plain.id > 0 \
     RETURNING WITH (OLD AS old, NEW AS new) old.id, new.name",
  )?;
  let Some(PlanNode::Insert(insert)) = plan.node(plan.root()) else {
    return Err(Error::Unsupported("expected INSERT"));
  };
  let conflict = insert
    .on_conflict
    .as_ref()
    .ok_or(Error::Unsupported("missing conflict"))?;
  assert!(matches!(
    conflict.action,
    ConflictAction::Select {
      lock_mode: Some(LockStrength::Update),
      ..
    }
  ));
  assert!(conflict.required_priv.contains(PrivFlag::UPDATE));
  let old_new = insert
    .returning_old_new
    .as_ref()
    .ok_or(Error::Unsupported("missing RETURNING aliases"))?;
  assert_eq!(old_new.old_alias, "old");
  assert_eq!(old_new.new_alias, "new");
  assert_eq!(plan.output_li().len(), 2);

  let sql = "INSERT INTO plain (id) VALUES (1) \
             ON CONFLICT (id) DO SELECT RETURNING excluded.id";
  let error = bind(&schema, sql).expect_err(sql);
  assert!(matches!(error, Error::ExcludedInReturning));
  let diag = error.to_diag();
  assert_eq!(diag.sqlstate, "42P01");
  assert!(diag.detail.is_some(), "excluded detail must be present");

  let sql = "INSERT INTO plain (id, name) VALUES (1, 'a') \
             ON CONFLICT (name) DO SELECT RETURNING *";
  assert_eq!(bind(&schema, sql).expect_err(sql).sqlstate(), "42P10");

  let sql = "INSERT INTO plain (id, name) VALUES (1, 'a') \
             ON CONFLICT (name) DO NOTHING";
  assert_eq!(bind(&schema, sql).expect_err(sql).sqlstate(), "42P10");

  // Expression arbiters infer expression indexes instead of dropping them.
  let sql = "INSERT INTO plain (id, name) VALUES (1, 'a') \
             ON CONFLICT (lower(name)) DO UPDATE SET name = excluded.name";
  let plan = bind(&schema, sql).unwrap_or_else(|err| panic!("{sql}: {err:?}"));
  let Some(PlanNode::Insert(insert)) = plan.node(plan.root()) else {
    panic!("expected INSERT plan for {sql}");
  };
  let conflict = insert
    .on_conflict
    .as_ref()
    .expect("inferred ON CONFLICT arbiter");
  assert!(matches!(conflict.action, ConflictAction::Update { .. }));

  for sql in [
    "INSERT INTO plain (id) VALUES (1) ON CONFLICT (id) DO SELECT RETURNING excluded.*",
    "INSERT INTO plain (id) VALUES (1) ON CONFLICT (id) DO SELECT RETURNING excluded",
  ] {
    let error = bind(&schema, sql).expect_err(sql);
    assert!(matches!(error, Error::ExcludedInReturning), "{sql}");
  }

  let plan = bind(
    &schema,
    "INSERT INTO idt (v) VALUES (1) ON CONFLICT (v) DO NOTHING",
  )?;
  let Some(PlanNode::Insert(insert)) = plan.node(plan.root()) else {
    return Err(Error::Unsupported("expected INSERT"));
  };
  assert_eq!(insert.deferred_auto_id_li.len(), 1);
  assert_eq!(insert.deferred_auto_id_li[0].col_id, ColId::new(1));
  Ok(())
}

#[test]
fn returning_allows_excluded_column_without_conflict() {
  let schema = schema().expect("schema");
  for sql in [
    "INSERT INTO excl (excluded) VALUES (1) RETURNING excluded",
    "UPDATE excl SET excluded = excluded + 1 RETURNING excluded",
    "DELETE FROM excl WHERE excluded = 1 RETURNING excluded",
  ] {
    let plan = bind(&schema, sql).unwrap_or_else(|err| panic!("{sql}: {err:?}"));
    assert_eq!(plan.output_li().len(), 1, "{sql}");
  }
}

#[test]
fn returning_excluded_relation_with_conflict_binds() -> Result<(), Error> {
  let schema = schema()?;
  let plan = bind(
    &schema,
    "INSERT INTO excluded (key, data) VALUES (1, 1) \
     ON CONFLICT (key) DO UPDATE SET data = 3 RETURNING excluded.*",
  )?;
  assert_eq!(plan.output_li().len(), 2);
  Ok(())
}

#[test]
fn returning_subquery_owns_excluded_namespace() -> Result<(), Error> {
  let schema = schema()?;
  let plan = bind(
    &schema,
    "INSERT INTO plain (id) VALUES (1) ON CONFLICT (id) DO SELECT \
     RETURNING (SELECT excluded.data FROM excluded)",
  )?;
  assert_eq!(plan.output_li().len(), 1);

  let sql = "INSERT INTO plain (id) VALUES (1) ON CONFLICT (id) DO SELECT RETURNING excluded.id";
  let error = bind(&schema, sql).expect_err(sql);
  assert!(matches!(error, Error::ExcludedInReturning), "{sql}");
  assert_eq!(error.to_diag().sqlstate, "42P01");
  Ok(())
}

#[test]
fn default_values_defers_identity_column() -> Result<(), Error> {
  let schema = schema()?;
  let plan = bind(
    &schema,
    "INSERT INTO idt DEFAULT VALUES ON CONFLICT (v) DO NOTHING",
  )?;
  let Some(PlanNode::Insert(insert)) = plan.node(plan.root()) else {
    return Err(Error::Unsupported("expected INSERT"));
  };
  assert_eq!(insert.deferred_auto_id_li.len(), 1);
  assert_eq!(insert.deferred_auto_id_li[0].col_id, ColId::new(1));
  Ok(())
}

#[test]
fn copy_and_ddl_and_explain_bind() -> Result<(), Error> {
  let schema = schema()?;
  let plan = bind(&schema, "COPY plain (id, name) FROM STDIN")?;
  assert!(matches!(plan.node(plan.root()), Some(PlanNode::Copy(_))));
  let plan = bind(&schema, "CREATE ORG acme")?;
  assert!(matches!(plan.node(plan.root()), Some(PlanNode::Ddl(_))));
  let plan = bind(&schema, "CREATE PUBLICATION pub FOR TABLE plain")?;
  assert!(matches!(plan.node(plan.root()), Some(PlanNode::Ddl(_))));
  let plan = bind(
    &schema,
    "CREATE SUBSCRIPTION sub CONNECTION 'host=x' PUBLICATION pub",
  )?;
  assert!(matches!(plan.node(plan.root()), Some(PlanNode::Ddl(_))));
  let plan = bind(&schema, "EXPLAIN (ANALYZE true) SELECT id FROM plain")?;
  assert!(matches!(plan.node(plan.root()), Some(PlanNode::Explain(_))));
  Ok(())
}

#[test]
fn table_function_with_ordinality_binds() -> Result<(), Error> {
  let schema = schema()?;
  let plan = bind(&schema, "SELECT * FROM unnest('a') WITH ORDINALITY")?;
  assert!(plan.output_li().len() >= 2);
  Ok(())
}

#[test]
fn casts_to_regclass_and_vector_operators_bind() -> Result<(), Error> {
  let schema = schema()?;
  let plan = bind(&schema, "SELECT CAST('plain' AS regclass)")?;
  assert_eq!(plan.output_li()[0].sql_type, SqlType::Regclass);
  let plan = bind(&schema, "SELECT id FROM vec ORDER BY emb <-> $1")?;
  assert_eq!(plan.output_li().len(), 1);
  Ok(())
}

#[test]
fn type_mismatch_uses_datatype_sqlstate() -> Result<(), Error> {
  let schema = schema()?;
  let err = bind(&schema, "SELECT id + name FROM plain").err();
  assert_eq!(
    err.map(|error| error.sqlstate()),
    Some(SQLSTATE_DATATYPE_MISMATCH)
  );
  Ok(())
}

#[test]
fn merge_uses_source_alias_and_casts_insert_values() -> Result<(), Error> {
  let schema = SchemaSnapshot::from_ddl("CREATE TABLE m (id int8 PRIMARY KEY, v int8);")?;
  let plan = bind(
    &schema,
    "MERGE INTO m p USING (SELECT 7 AS id) s ON p.id = s.id \
     WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, 3)",
  )?;
  let Some(PlanNode::Merge(merge)) = plan.node(plan.root()) else {
    return Err(Error::Internal("expected MERGE"));
  };
  let when = plan
    .as_ref()
    .merge_when_li
    .first()
    .ok_or(Error::InvalidPlan("missing MERGE clause"))?;
  let MergeActionPlan::Insert { value_li, .. } = &when.action else {
    return Err(Error::InvalidPlan("expected MERGE INSERT"));
  };
  assert_eq!(value_li.end - value_li.start, 2);
  for index in value_li.start..value_li.end {
    let expr = *plan
      .as_ref()
      .expr_ref_li
      .get(index as usize)
      .ok_or(Error::InvalidPlan("missing MERGE value"))?;
    assert_eq!(plan.expr_ty(expr).sql_type, SqlType::Int8);
  }
  assert_eq!(merge.table_id, TableId::new(1));
  Ok(())
}

#[test]
fn table_snapshot_exposes_active_columns() -> Result<(), Error> {
  let snapshot = mode_a_schema()?;
  let table: &TableSnapshot =
    snapshot
      .table_by_name(SchemaId::new(1), "shared")
      .ok_or(Error::UndefinedTable {
        name: String::from("shared").into(),
      })?;
  assert_eq!(table.active_col_li().count(), 2);
  Ok(())
}

#[test]
fn three_part_name_validates_database_before_system_schema() -> Result<(), Error> {
  let schema = schema()?;
  let ctx = ctx().with_cross_db(true);
  let error = bind_with(&schema, ctx, "SELECT * FROM missing.pg_catalog.pg_class")
    .expect_err("unknown database");
  assert_eq!(error.sqlstate(), SQLSTATE_UNDEFINED_DATABASE);

  let error = bind(&schema, "SELECT * FROM missing.pg_catalog.pg_class")
    .expect_err("cross-database read denied");
  assert_eq!(error.sqlstate(), SQLSTATE_FEATURE_NOT_SUPPORTED);
  Ok(())
}

#[test]
fn returning_without_with_does_not_expose_old_or_new() -> Result<(), Error> {
  let schema = schema()?;
  assert!(
    bind(&schema, "UPDATE plain SET name = 'b' RETURNING old.name").is_err(),
    "`old` only exists under RETURNING WITH (OLD AS ...)"
  );
  assert!(
    bind(
      &schema,
      "INSERT INTO plain (id, name) VALUES (1, 'a') RETURNING new.name"
    )
    .is_err(),
    "`new` only exists under RETURNING WITH (NEW AS ...)"
  );
  let plan = bind(
    &schema,
    "UPDATE plain SET name = 'b' RETURNING WITH (OLD AS o, NEW AS n) o.name, n.name",
  )?;
  assert_eq!(plan.output_li().len(), 2);
  Ok(())
}

#[test]
fn merge_applies_row_security_using_and_check() -> Result<(), Error> {
  let schema = SchemaSnapshot::from_ddl(
    "CREATE TABLE secured (id int8, name text);\
     CREATE TABLE plain (id int8, name text);\
     CREATE POLICY secured_rw ON secured USING (id > 0) WITH CHECK (id > 0);\
     ALTER TABLE secured ENABLE ROW LEVEL SECURITY;",
  )?;
  let plan = bind_sql(
    &schema,
    ctx(),
    RoleContext::role(RoleId::new(2)),
    "MERGE INTO secured t USING plain s ON t.id = s.id \
     WHEN MATCHED THEN UPDATE SET name = s.name \
     WHEN NOT MATCHED THEN INSERT (id, name) VALUES (s.id, s.name)",
  )?;
  let Some(PlanNode::Merge(merge)) = plan.node(plan.root()) else {
    return Err(Error::InvalidPlan("expected MERGE"));
  };
  assert!(
    merge.using_filter.is_some(),
    "MERGE must filter target rows through the policy USING predicate"
  );
  let mut check_cnt = 0;
  for index in merge.when_li.start..merge.when_li.end {
    let when = plan
      .as_ref()
      .merge_when_li
      .get(index as usize)
      .ok_or(Error::InvalidPlan("missing MERGE clause"))?;
    if when.check.is_some() {
      check_cnt += 1;
    }
  }
  assert_eq!(check_cnt, 2, "UPDATE and INSERT both carry WITH CHECK");
  Ok(())
}

#[test]
fn dml_rls_barrier_precedes_user_where() -> Result<(), Error> {
  let schema = SchemaSnapshot::from_ddl(
    "CREATE TABLE secrets (id int8, owner text, pin int8);\
     CREATE POLICY secrets_rw ON secrets USING (owner = current_user);\
     ALTER TABLE secrets ENABLE ROW LEVEL SECURITY;",
  )?;
  let probe = "1 / (CASE WHEN pin = 1234 THEN 0 ELSE 1 END) = 0";
  let update_sql = format!("UPDATE secrets SET pin = pin WHERE {probe}");
  let plan = bind_sql(
    &schema,
    ctx(),
    RoleContext::role(RoleId::new(2)),
    &update_sql,
  )?;
  let Some(PlanNode::Update(update)) = plan.node(plan.root()) else {
    return Err(Error::InvalidPlan("expected UPDATE"));
  };
  let filter = update
    .filter
    .ok_or(Error::InvalidPlan("missing UPDATE filter"))?;
  let Some(ExprNode::And(rls, user)) = plan.expr_node_li.get(filter.index()) else {
    return Err(Error::InvalidPlan("expected RLS barrier AND user WHERE"));
  };
  assert!(
    !has_binary(&plan, *rls, BinaryOp::Div),
    "user predicate must stay on the right side of the RLS barrier"
  );
  assert!(
    has_binary(&plan, *user, BinaryOp::Div),
    "user WHERE must be the right operand of the RLS barrier"
  );

  let delete_sql = format!("DELETE FROM secrets WHERE {probe}");
  let plan = bind_sql(
    &schema,
    ctx(),
    RoleContext::role(RoleId::new(2)),
    &delete_sql,
  )?;
  let Some(PlanNode::Delete(delete)) = plan.node(plan.root()) else {
    return Err(Error::InvalidPlan("expected DELETE"));
  };
  let filter = delete
    .filter
    .ok_or(Error::InvalidPlan("missing DELETE filter"))?;
  let Some(ExprNode::And(rls, user)) = plan.expr_node_li.get(filter.index()) else {
    return Err(Error::InvalidPlan("expected RLS barrier AND user WHERE"));
  };
  assert!(
    !has_binary(&plan, *rls, BinaryOp::Div),
    "user predicate must stay on the right side of the RLS barrier"
  );
  assert!(
    has_binary(&plan, *user, BinaryOp::Div),
    "user WHERE must be the right operand of the RLS barrier"
  );
  Ok(())
}

#[test]
fn dml_returning_and_conflict_enforce_select_policy() -> Result<(), Error> {
  let schema = SchemaSnapshot::from_ddl(
    "CREATE TABLE t (id int8 PRIMARY KEY, owner text, secret text DEFAULT 'top_secret');\
     CREATE POLICY t_ins ON t FOR INSERT WITH CHECK (true);\
     CREATE POLICY t_upd ON t FOR UPDATE USING (id > 0) WITH CHECK (id > 0);\
     CREATE POLICY t_sel ON t FOR SELECT USING (owner = current_user);\
     ALTER TABLE t ENABLE ROW LEVEL SECURITY;",
  )?;
  let role = RoleContext::role(RoleId::new(2));
  const OWNER_SLOT: u32 = 1;

  let insert_sql = "INSERT INTO t (id, owner) VALUES (1, 'bob') RETURNING secret";
  let plan = bind_sql(&schema, ctx(), role, insert_sql)?;
  let Some(PlanNode::Insert(insert)) = plan.node(plan.root()) else {
    return Err(Error::InvalidPlan("expected INSERT"));
  };
  let check = insert
    .check
    .ok_or(Error::InvalidPlan("missing INSERT check"))?;
  assert!(
    has_column(&plan, check, OWNER_SLOT),
    "INSERT RETURNING must also enforce the SELECT policy"
  );

  let plan = bind_sql(
    &schema,
    ctx(),
    role,
    "INSERT INTO t (id, owner) VALUES (1, 'bob')",
  )?;
  let Some(PlanNode::Insert(insert)) = plan.node(plan.root()) else {
    return Err(Error::InvalidPlan("expected INSERT"));
  };
  let check = insert
    .check
    .ok_or(Error::InvalidPlan("missing INSERT check"))?;
  assert!(
    !has_column(&plan, check, OWNER_SLOT),
    "plain INSERT must not add the SELECT policy to its check"
  );

  let update_sql = "UPDATE t SET secret = 'x' WHERE id = 1 RETURNING secret";
  let plan = bind_sql(&schema, ctx(), role, update_sql)?;
  let Some(PlanNode::Update(update)) = plan.node(plan.root()) else {
    return Err(Error::InvalidPlan("expected UPDATE"));
  };
  let check = update
    .check
    .ok_or(Error::InvalidPlan("missing UPDATE check"))?;
  assert!(
    has_column(&plan, check, OWNER_SLOT),
    "UPDATE RETURNING must also enforce the SELECT policy"
  );

  let plan = bind_sql(
    &schema,
    ctx(),
    role,
    "UPDATE t SET secret = 'x' WHERE id = 1",
  )?;
  let Some(PlanNode::Update(update)) = plan.node(plan.root()) else {
    return Err(Error::InvalidPlan("expected UPDATE"));
  };
  let check = update
    .check
    .ok_or(Error::InvalidPlan("missing UPDATE check"))?;
  assert!(
    !has_column(&plan, check, OWNER_SLOT),
    "plain UPDATE must not add the SELECT policy to its check"
  );

  let merge_sql = "MERGE INTO t USING (SELECT 1 AS id) s ON t.id = s.id \
                   WHEN MATCHED THEN UPDATE SET secret = 'x' \
                   WHEN NOT MATCHED THEN INSERT (id, owner) VALUES (s.id, 'bob') \
                   RETURNING secret";
  let plan = bind_sql(&schema, ctx(), role, merge_sql)?;
  let Some(PlanNode::Merge(merge)) = plan.node(plan.root()) else {
    return Err(Error::InvalidPlan("expected MERGE"));
  };
  for index in merge.when_li.start..merge.when_li.end {
    let when = plan
      .as_ref()
      .merge_when_li
      .get(index as usize)
      .ok_or(Error::InvalidPlan("missing MERGE clause"))?;
    let check = when
      .check
      .ok_or(Error::InvalidPlan("missing MERGE check"))?;
    assert!(
      has_column(&plan, check, OWNER_SLOT),
      "MERGE RETURNING must also enforce the SELECT policy"
    );
  }

  let conflict_sql = "INSERT INTO t (id, owner) VALUES (1, 'bob') \
                      ON CONFLICT (id) DO UPDATE SET secret = 'x' RETURNING secret";
  let plan = bind_sql(&schema, ctx(), role, conflict_sql)?;
  let Some(PlanNode::Insert(insert)) = plan.node(plan.root()) else {
    return Err(Error::InvalidPlan("expected INSERT"));
  };
  let conflict = insert
    .on_conflict
    .as_ref()
    .ok_or(Error::InvalidPlan("missing ON CONFLICT"))?;
  let using_filter = conflict
    .using_filter
    .ok_or(Error::InvalidPlan("missing conflict USING filter"))?;
  let check = conflict
    .check
    .ok_or(Error::InvalidPlan("missing conflict check"))?;
  assert!(
    has_column(&plan, using_filter, OWNER_SLOT),
    "ON CONFLICT DO UPDATE must filter existing rows through the SELECT policy"
  );
  assert!(
    has_column(&plan, check, OWNER_SLOT),
    "ON CONFLICT DO UPDATE must check replacement rows with the SELECT policy"
  );
  Ok(())
}

#[test]
fn window_over_aggregate_uses_post_aggregate_width() -> Result<(), Error> {
  let schema = schema()?;
  let plan = bind(
    &schema,
    "SELECT id, count(*) OVER () FROM plain GROUP BY id",
  )?;
  let window = find_window(&plan, plan.root()).ok_or(Error::InvalidPlan("missing window"))?;
  assert_eq!(
    window.input_col_len, 1,
    "only the grouping column feeds the window"
  );
  Ok(())
}

#[test]
fn row_locking_clause_is_preserved_for_base_tables() -> Result<(), Error> {
  let schema = schema()?;
  let plan = bind(&schema, "SELECT id FROM plain FOR UPDATE SKIP LOCKED")?;
  let lock = plan
    .as_ref()
    .lock_li
    .first()
    .ok_or(Error::InvalidPlan("missing row lock"))?;
  assert_eq!(lock.strength, LockStrength::Update);
  assert_eq!(lock.wait, LockWait::SkipLocked);
  assert!(matches!(plan.node(lock.plan), Some(PlanNode::Scan(_))));
  Ok(())
}

#[test]
fn not_null_columns_emit_first_class_constraints() -> Result<(), Error> {
  let schema = SchemaSnapshot::from_ddl("CREATE TABLE nn (a int8 NOT NULL, b int8);")?;
  let table = schema
    .table_by_name(SchemaId::new(1), "nn")
    .ok_or(Error::UndefinedTable {
      name: String::from("nn").into(),
    })?;
  let not_null_li: Vec<_> = table
    .meta
    .constraint_li
    .iter()
    .filter(|constraint| constraint.kind == ConstraintKind::NotNull)
    .collect();
  assert_eq!(not_null_li.len(), 1);
  assert_eq!(not_null_li[0].col_li, vec![ColId::new(1)]);
  Ok(())
}

#[test]
fn database_by_id_compares_the_logical_identifier() -> Result<(), Error> {
  let schema = SchemaSnapshot::from_ddl_for_db("CREATE TABLE x (id int8);", DatabaseId::new(7))?;
  assert!(schema.database_by_id(DatabaseId::new(7)).is_some());
  assert!(schema.database_by_id(DatabaseId::new(8)).is_none());
  Ok(())
}
