//! `r4e3c` binder tests for `aclexplode`, composite field splits, and `FROM`/`LATERAL` SRF.

use anydb_base::{DatabaseId, OrgId, RoleId, SqlType};
use anydb_pg_binder::{SchemaSnapshotExt, bind_sql};
use anydb_plan::{
  BindContext, Error, OFFLINE_DB_NAME, PlanIr, PlanNode, RoleContext, SchemaSnapshot,
  ir::RECORD_FIELD_FUNC,
};
use anydb_sql_dialect::PgDialect;

fn bind_plain(sql: &str) -> Result<PlanIr, Error> {
  let snapshot = SchemaSnapshot::from_ddl("CREATE TABLE public.t (id int4 PRIMARY KEY);")?;
  let ctx =
    BindContext::<PgDialect>::new(OrgId::new(1), DatabaseId::new(1), OFFLINE_DB_NAME, "admin");
  let role = RoleContext::role(RoleId::new(10));
  bind_sql(&snapshot, ctx, role, sql)
}

#[test]
fn select_aclexplode_marks_record_and_srf() -> Result<(), Error> {
  let plan = bind_plain("SELECT aclexplode(relacl) FROM pg_catalog.pg_class")?;
  let col = plan.output_li().first().expect("output");
  assert_eq!(col.sql_type, SqlType::Record);
  let Some(PlanNode::Project { item_li, .. }) = plan.node(plan.root) else {
    panic!("expected Project root");
  };
  let item = plan
    .project_item_li
    .get(item_li.start as usize)
    .expect("project item");
  assert!(plan.as_ref().is_set_returning(item.expr));
  Ok(())
}

#[test]
fn select_aclexplode_field_and_star_split_two_projects() -> Result<(), Error> {
  let field_plan = bind_plain("SELECT (aclexplode(relacl)).grantee FROM pg_catalog.pg_class")?;
  assert_eq!(
    field_plan.output_li().first().map(|col| col.sql_type),
    Some(SqlType::Oid)
  );
  let Some(PlanNode::Project {
    input: upper_in,
    item_li: upper_item_li,
  }) = field_plan.node(field_plan.root)
  else {
    panic!("expected upper Project");
  };
  let upper_item = field_plan
    .project_item_li
    .get(upper_item_li.start as usize)
    .expect("upper item");
  assert_eq!(
    field_plan.func_name(upper_item.expr),
    Some(RECORD_FIELD_FUNC)
  );
  assert!(!field_plan.as_ref().is_set_returning(upper_item.expr));

  let Some(PlanNode::Project {
    item_li: lower_item_li,
    ..
  }) = field_plan.node(*upper_in)
  else {
    panic!("expected lower Project");
  };
  let lower_item = field_plan
    .project_item_li
    .get(lower_item_li.start as usize)
    .expect("lower item");
  assert!(field_plan.as_ref().is_set_returning(lower_item.expr));

  let star_plan = bind_plain("SELECT (aclexplode(relacl)).* FROM pg_catalog.pg_class")?;
  let ty_li: Vec<SqlType> = star_plan.output_li().iter().map(|c| c.sql_type).collect();
  assert_eq!(
    ty_li,
    vec![SqlType::Oid, SqlType::Oid, SqlType::Text, SqlType::Bool]
  );
  Ok(())
}

#[test]
fn from_and_lateral_aclexplode_expose_four_columns() -> Result<(), Error> {
  let standalone =
    bind_plain("SELECT grantor, grantee, privilege_type, is_grantable FROM aclexplode(NULL)")?;
  let ty_li: Vec<SqlType> = standalone.output_li().iter().map(|c| c.sql_type).collect();
  assert_eq!(
    ty_li,
    vec![SqlType::Oid, SqlType::Oid, SqlType::Text, SqlType::Bool]
  );

  let lateral = bind_plain(
    "SELECT c.relname, a.grantee, a.is_grantable
     FROM pg_catalog.pg_class c, LATERAL aclexplode(c.relacl) AS a",
  )?;
  let lat_ty_li: Vec<SqlType> = lateral.output_li().iter().map(|c| c.sql_type).collect();
  assert_eq!(lat_ty_li, vec![SqlType::Name, SqlType::Oid, SqlType::Bool]);
  Ok(())
}

#[test]
fn aclexplode_rejects_non_acl_scalar_type() {
  let err = bind_plain("SELECT aclexplode(123)").expect_err("must reject int4");
  assert!(matches!(err, Error::UndefinedFunction(_)));
}
