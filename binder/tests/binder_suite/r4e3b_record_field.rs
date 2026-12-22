//! r4e3b: composite field selection, record star expansion and target SRFs.

use std::borrow::Cow;

use anydb_base::{
  DatabaseId, OwnedDatum, SQLSTATE_UNDEFINED_COLUMN, SQLSTATE_WRONG_OBJECT_TYPE, SchemaId, SqlType,
  TableId,
};
use anydb_catalog::{DatabaseMeta, EnumTypeMeta};
use anydb_engine_spi::{PluginFuncDef, PluginFuncHandler, PluginHost, PluginVolatility};
use anydb_expr::{ExprId, ExprNode, FuncId};
use anydb_pg_binder::{SchemaSnapshotExt, bind_sql};
use anydb_plan::{
  CatalogView, Error, PlanIr, SchemaMeta, SchemaSnapshot, SequenceMeta, TableSnapshot, ViewMeta,
  ir::RECORD_FIELD_FUNC,
};

use crate::support::{ctx, role};

/// Zero-argument set-returning routine with a named composite output.
fn record_srf() -> PluginFuncDef {
  fn empty(
    _arg_li: &[OwnedDatum],
    _host: &mut dyn PluginHost,
  ) -> anydb_engine_spi::Result<Vec<Vec<OwnedDatum>>> {
    Ok(Vec::new())
  }
  PluginFuncDef {
    name: Cow::Borrowed("acl_probe"),
    arg_ty_li: Cow::Borrowed(&[]),
    ret_ty: SqlType::Record,
    out_col_li: Cow::Owned(vec![
      (Cow::Borrowed("grantor"), SqlType::Int4),
      (Cow::Borrowed("grantee"), SqlType::Int4),
      (Cow::Borrowed("privilege_type"), SqlType::Text),
      (Cow::Borrowed("is_grantable"), SqlType::Bool),
    ]),
    variadic: false,
    strict: true,
    volatility: PluginVolatility::Immutable,
    handler: PluginFuncHandler::SetReturningPtr(empty),
  }
}

/// Snapshot catalog that also exposes one composite set-returning routine.
struct SrfCatalog {
  inner: SchemaSnapshot,
}

impl CatalogView for SrfCatalog {
  fn database_by_id(&self, db_id: DatabaseId) -> Option<&DatabaseMeta> {
    CatalogView::database_by_id(&self.inner, db_id)
  }

  fn database_by_name(&self, name: &str) -> Option<&DatabaseMeta> {
    CatalogView::database_by_name(&self.inner, name)
  }

  fn schema_by_name(&self, db_id: DatabaseId, name: &str) -> Option<&SchemaMeta> {
    CatalogView::schema_by_name(&self.inner, db_id, name)
  }

  fn schema_by_id(&self, schema_id: SchemaId) -> Option<&SchemaMeta> {
    CatalogView::schema_by_id(&self.inner, schema_id)
  }

  fn table_by_name(&self, schema_id: SchemaId, name: &str) -> Option<&TableSnapshot> {
    CatalogView::table_by_name(&self.inner, schema_id, name)
  }

  fn table_by_id(&self, table_id: TableId) -> Option<&TableSnapshot> {
    CatalogView::table_by_id(&self.inner, table_id)
  }

  fn view_by_name(&self, schema_id: SchemaId, name: &str) -> Option<&ViewMeta> {
    CatalogView::view_by_name(&self.inner, schema_id, name)
  }

  fn sequence_by_name(&self, schema_id: SchemaId, name: &str) -> Option<&SequenceMeta> {
    CatalogView::sequence_by_name(&self.inner, schema_id, name)
  }

  fn enum_by_name(&self, schema_id: SchemaId, name: &str) -> Option<&EnumTypeMeta> {
    CatalogView::enum_by_name(&self.inner, schema_id, name)
  }

  fn enum_by_oid(&self, oid: u32) -> Option<&EnumTypeMeta> {
    CatalogView::enum_by_oid(&self.inner, oid)
  }

  fn is_role_member(&self, user: &str, target_role: &str) -> bool {
    CatalogView::is_role_member(&self.inner, user, target_role)
  }

  fn resolve_plugin_func(
    &self,
    _schema: Option<&str>,
    name: &str,
    arg_ty_li: &[SqlType],
  ) -> Option<PluginFuncDef> {
    (name == "acl_probe" && arg_ty_li.is_empty()).then(record_srf)
  }

  fn func_arg_name_li(
    &self,
    _schema: Option<&str>,
    _name: &str,
    _arg_cnt: usize,
  ) -> Option<Vec<String>> {
    None
  }

  fn plugin_op(
    &self,
    symbol: &str,
    left_ty: Option<SqlType>,
    right_ty: SqlType,
  ) -> Option<anydb_engine_spi::PluginOpDef> {
    CatalogView::plugin_op(&self.inner, symbol, left_ty, right_ty)
  }

  fn plugin_type(&self, name: &str) -> Option<anydb_engine_spi::PluginTypeDef> {
    CatalogView::plugin_type(&self.inner, name)
  }
}

fn bind(catalog: &SrfCatalog, sql: &str) -> Result<PlanIr, Error> {
  bind_sql(catalog, ctx(), role(), sql)
}

fn bind_plain(sql: &str) -> Result<PlanIr, Error> {
  let inner = SchemaSnapshot::from_ddl("").expect("schema");
  bind(&SrfCatalog { inner }, sql)
}

fn srf_catalog() -> SrfCatalog {
  SrfCatalog {
    inner: SchemaSnapshot::from_ddl("").expect("schema"),
  }
}

/// First bound field-selection call in the expression pool.
fn field_call(plan: &PlanIr) -> ExprId {
  (0..plan.expr_node_li.len())
    .map(|index| ExprId(u32::try_from(index).expect("index")))
    .find(|id| plan.func_name(*id) == Some(RECORD_FIELD_FUNC))
    .expect("record field call")
}

/// First bound call carrying the canonical function name `name`.
fn call_named(plan: &PlanIr, name: &str) -> ExprId {
  (0..plan.expr_node_li.len())
    .map(|index| ExprId(u32::try_from(index).expect("index")))
    .find(|id| plan.func_name(*id) == Some(name))
    .expect("named call")
}

#[test]
fn row_constructor_field_resolves_by_position_name() -> Result<(), Error> {
  let plan = bind_plain("SELECT (ROW(1, 'ok')).f2")?;
  assert_eq!(
    plan.output_li().first().map(|col| col.sql_type),
    Some(SqlType::Text)
  );
  let expr = field_call(&plan);
  let Some(ExprNode::FuncCall { id, arg_li }) = plan.expr_node_li.get(expr.index()) else {
    panic!("field selection is not a call");
  };
  assert_eq!(*id, FuncId::ExtFunc);
  let index = plan
    .expr_arg_li
    .get(usize::try_from(arg_li.start).expect("start") + 1)
    .copied()
    .expect("index argument");
  assert_eq!(
    plan.expr_node_li.get(index.index()),
    Some(&ExprNode::Int4(1))
  );
  Ok(())
}

#[test]
fn derived_table_record_fields_propagate_to_the_outer_query() -> Result<(), Error> {
  let plan = bind_plain("SELECT (d).f2 FROM (SELECT ROW(7, 'ok') AS d) a")?;
  assert_eq!(
    plan.output_li().first().map(|col| col.sql_type),
    Some(SqlType::Text)
  );
  let plan = bind_plain("SELECT (d).f1 FROM (SELECT ROW(7, 'ok') AS d) a")?;
  assert_eq!(
    plan.output_li().first().map(|col| col.sql_type),
    Some(SqlType::Int4)
  );
  Ok(())
}

#[test]
fn target_record_star_expands_every_field() -> Result<(), Error> {
  let plan = bind_plain("SELECT (d).* FROM (SELECT ROW(1, 'ok') AS d) a")?;
  let ty_li: Vec<SqlType> = plan.output_li().iter().map(|col| col.sql_type).collect();
  assert_eq!(ty_li, vec![SqlType::Int4, SqlType::Text]);
  Ok(())
}

#[test]
fn unknown_field_reports_undefined_column() {
  let result = bind_plain("SELECT (ROW(1, 'ok')).f3");
  match result {
    Err(error) => assert_eq!(error.sqlstate(), SQLSTATE_UNDEFINED_COLUMN),
    Ok(_) => panic!("unknown field bound"),
  }
}

#[test]
fn field_on_non_composite_reports_wrong_object_type() {
  let result = bind_plain("SELECT (1).f1");
  match result {
    Err(error) => assert_eq!(error.sqlstate(), SQLSTATE_WRONG_OBJECT_TYPE),
    Ok(_) => panic!("scalar field bound"),
  }
}

#[test]
fn target_srf_keeps_record_fields_and_set_flag() -> Result<(), Error> {
  let catalog = srf_catalog();
  let plan = bind(
    &catalog,
    "SELECT (d).privilege_type FROM (SELECT acl_probe() AS d) a",
  )?;
  assert_eq!(
    plan.output_li().first().map(|col| col.sql_type),
    Some(SqlType::Text)
  );

  let plan = bind(&catalog, "SELECT acl_probe()")?;
  assert_eq!(
    plan.output_li().first().map(|col| col.sql_type),
    Some(SqlType::Record)
  );
  let expr = call_named(&plan, "acl_probe");
  assert!(plan.as_ref().is_set_returning(expr));
  Ok(())
}

#[test]
fn outer_record_field_binds_through_a_parameter() -> Result<(), Error> {
  let plan =
    bind_plain("SELECT (o).f1 FROM (SELECT 1 AS id) s, LATERAL (SELECT ROW(s.id, 'x') AS o) t")?;
  assert_eq!(
    plan.output_li().first().map(|col| col.sql_type),
    Some(SqlType::Int4)
  );
  let expr = field_call(&plan);
  let Some(ExprNode::FuncCall { arg_li, .. }) = plan.expr_node_li.get(expr.index()) else {
    panic!("field selection is not a call");
  };
  let record = plan
    .expr_arg_li
    .get(usize::try_from(arg_li.start).expect("start"))
    .copied()
    .expect("record argument");
  assert_eq!(plan.expr_ty(record).sql_type, SqlType::Record);
  Ok(())
}

#[test]
fn non_target_star_expression_stays_unsupported() {
  let result = bind_plain("SELECT ((ROW(1, 'ok')).*).f1");
  assert!(result.is_err());
}

#[test]
fn plain_catalog_does_not_expose_the_probe_routine() {
  let inner = SchemaSnapshot::from_ddl("").expect("schema");
  let catalog = SrfCatalog { inner };
  match bind(&catalog, "SELECT missing_probe()") {
    Err(error) => assert_eq!(error.sqlstate(), anydb_base::SQLSTATE_UNDEFINED_FUNCTION),
    Ok(_) => panic!("missing routine bound"),
  }
}
