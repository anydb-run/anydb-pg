//! Four-level namespace, Mode A injection, system columns and DDL binding.

use anydb_base::{
  RoleId, SQLSTATE_AMBIGUOUS_COLUMN, SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_UNDEFINED_COLUMN,
  SQLSTATE_UNDEFINED_DATABASE, SQLSTATE_UNDEFINED_FUNCTION, SQLSTATE_UNDEFINED_TABLE, ScopeId,
  SqlType, TableId,
};
use anydb_expr::{ExprNode, FuncId};
use anydb_pg_binder::{SchemaSnapshotExt, bind_sql};
use anydb_pg_sysview::virtual_relation;
use anydb_plan::{
  CatalogView, Error, PlanId, PlanIr, PlanNode, RoleContext, SchemaSnapshot, ir::SystemColumn,
};

use crate::bind_support::{bind, bind_with, ctx, mode_a_schema, schema};

fn table_id(schema: &SchemaSnapshot, schema_name: &str, name: &str) -> Option<TableId> {
  schema
    .schema_li()
    .iter()
    .find(|item| item.name.as_str() == schema_name)
    .and_then(|item| schema.table_by_name(item.schema_id, name))
    .map(|table| table.meta.table_id)
}

fn find_scan(plan: &PlanIr, id: PlanId) -> Option<&anydb_plan::ScanNode> {
  match plan.node(id)? {
    PlanNode::Scan(scan) => Some(scan),
    PlanNode::Project { input, .. }
    | PlanNode::Filter { input, .. }
    | PlanNode::Sort { input, .. }
    | PlanNode::Limit { input, .. }
    | PlanNode::Distinct { input, .. }
    | PlanNode::Lateral { input, .. }
    | PlanNode::CteRef(input) => find_scan(plan, *input),
    PlanNode::Aggregate(agg) => find_scan(plan, agg.input),
    PlanNode::Window(window) => find_scan(plan, window.input),
    _ => None,
  }
}

#[test]
fn search_path_picks_the_requested_schema() -> Result<(), Error> {
  let schema = schema()?;
  let plan = bind_with(
    &schema,
    ctx().with_search_path(&["s2", "public"]),
    "SELECT id FROM t",
  )?;
  let scan = find_scan(&plan, plan.root()).ok_or(Error::UndefinedTable {
    name: String::from("scan").into(),
  })?;
  assert_eq!(
    scan.table_id,
    table_id(&schema, "s2", "t").unwrap_or_default()
  );

  let plan = bind_with(
    &schema,
    ctx().with_search_path(&["s1", "public"]),
    "SELECT id FROM t",
  )?;
  let scan = find_scan(&plan, plan.root()).ok_or(Error::UndefinedTable {
    name: String::from("scan").into(),
  })?;
  assert_eq!(
    scan.table_id,
    table_id(&schema, "s1", "t").unwrap_or_default()
  );
  Ok(())
}

#[test]
fn user_placeholder_expands_to_the_user_schema() -> Result<(), Error> {
  let schema = schema()?;
  let plan = bind_with(
    &schema,
    ctx().with_search_path(&["$user", "public"]),
    "SELECT id FROM u",
  )?;
  let scan = find_scan(&plan, plan.root()).ok_or(Error::UndefinedTable {
    name: String::from("scan").into(),
  })?;
  assert_eq!(
    scan.table_id,
    table_id(&schema, "alice", "u").unwrap_or_default()
  );
  Ok(())
}

#[test]
fn two_part_names_and_system_catalogs_resolve() -> Result<(), Error> {
  let schema = schema()?;
  assert!(bind(&schema, "SELECT id FROM public.t").is_ok());
  assert!(bind(&schema, "SELECT relname FROM pg_catalog.pg_class").is_ok());
  assert!(bind(&schema, "SELECT table_name FROM information_schema.tables").is_ok());
  Ok(())
}

#[test]
fn role_setting_and_database_limit_columns_bind() -> Result<(), Error> {
  let schema = schema()?;
  bind(
    &schema,
    "SELECT setdatabase, setrole, setconfig FROM pg_db_role_setting",
  )?;
  bind(&schema, "SELECT datconnlimit FROM pg_database")?;

  // The executor addresses virtual-catalog columns by slot, so the virtual
  // definitions must keep the exact `relation.rs` order and types.
  let database =
    virtual_relation("pg_catalog", "pg_database").ok_or(Error::InvalidParameter("pg_database"))?;
  let database_col_li: Vec<_> = database.active_col_li().collect();
  assert_eq!(
    database_col_li.get(8).map(|col| col.name.as_str()),
    Some("datconnlimit")
  );

  let setting = virtual_relation("pg_catalog", "pg_db_role_setting")
    .ok_or(Error::InvalidParameter("pg_db_role_setting"))?;
  let setting_col_li: Vec<_> = setting.active_col_li().collect();
  let name_li: Vec<_> = setting_col_li.iter().map(|col| col.name.as_str()).collect();
  assert_eq!(name_li, ["setdatabase", "setrole", "setconfig"]);
  assert_eq!(
    setting_col_li.last().map(|col| col.pg_type),
    Some(SqlType::TextArray),
    "pg_db_role_setting.setconfig is a text[] configuration list"
  );
  Ok(())
}

#[test]
fn same_database_qualification_is_allowed() -> Result<(), Error> {
  let schema = schema()?;
  let plan = bind(&schema, "SELECT id FROM anydb.public.t")?;
  assert!(find_scan(&plan, plan.root()).is_some());
  Ok(())
}

#[test]
fn cross_database_reads_require_opt_in() -> Result<(), Error> {
  let schema = schema()?;
  let err = bind(&schema, "SELECT id FROM other.public.t").err();
  let err = err.ok_or(Error::InvalidParameter("expected 0A000"))?;
  assert_eq!(err.sqlstate(), SQLSTATE_FEATURE_NOT_SUPPORTED);

  let err = bind_with(
    &schema,
    ctx().with_cross_db(true),
    "SELECT id FROM other.public.t",
  )
  .err()
  .ok_or(Error::InvalidParameter("expected 3D000"))?;
  assert_eq!(err.sqlstate(), SQLSTATE_UNDEFINED_DATABASE);
  Ok(())
}

#[test]
fn implicit_system_columns_are_exposed() -> Result<(), Error> {
  let schema = schema()?;
  let plan = bind(&schema, "SELECT tableoid, xmin, ctid FROM plain")?;
  assert_eq!(plan.output_li().len(), 3);
  assert_eq!(plan.output_li()[0].sql_type, SqlType::Oid);
  assert_eq!(plan.output_li()[1].sql_type, SqlType::Xid);
  assert_eq!(plan.output_li()[2].sql_type, SqlType::Tid);
  let scan = find_scan(&plan, plan.root()).ok_or(Error::UndefinedTable {
    name: String::from("scan").into(),
  })?;
  assert_eq!(
    scan.sys_col_li,
    [
      SystemColumn::TableOid,
      SystemColumn::Xmin,
      SystemColumn::Xmax,
      SystemColumn::Cmin,
      SystemColumn::Cmax,
      SystemColumn::Ctid
    ]
  );
  Ok(())
}

#[test]
fn key_slot_tracks_primary_key_presence() -> Result<(), Error> {
  let schema = SchemaSnapshot::from_ddl(
    "CREATE TABLE with_pk (id int8 PRIMARY KEY, v int8);     CREATE TABLE no_pk (a int8, b int8);",
  )?;
  let plan = bind(&schema, "SELECT id FROM with_pk")?;
  let scan = find_scan(&plan, plan.root()).ok_or(Error::UndefinedTable {
    name: String::from("scan").into(),
  })?;
  assert_eq!(scan.key_slot, Some(0));

  let plan = bind(&schema, "SELECT a FROM no_pk")?;
  let scan = find_scan(&plan, plan.root()).ok_or(Error::UndefinedTable {
    name: String::from("scan").into(),
  })?;
  assert_eq!(scan.key_slot, None);
  Ok(())
}

#[test]
fn parameter_numbers_obey_protocol_limits() -> Result<(), Error> {
  let schema = schema()?;
  for sql in ["SELECT $0", "SELECT $65536"] {
    let err = bind(&schema, sql)
      .err()
      .ok_or(Error::InvalidParameter(sql))?;
    assert_eq!(err.sqlstate(), "22023", "{sql}");
  }
  bind(&schema, "SELECT $65535")?;
  Ok(())
}

#[test]
fn mode_a_scope_is_bound_on_reads_and_writes() -> Result<(), Error> {
  let schema = mode_a_schema()?;

  let plan = bind(&schema, "SELECT id FROM shared")?;
  let scan = find_scan(&plan, plan.root()).ok_or(Error::UndefinedTable {
    name: String::from("scan").into(),
  })?;
  assert_eq!(scan.scope_id, Some(ScopeId::new(7)));
  assert_eq!(plan.source_li()[0].scope_id, Some(ScopeId::new(7)));

  let plan = bind(&schema, "INSERT INTO child (id, sid) VALUES (1, 2)")?;
  let Some(PlanNode::Insert(insert)) = plan.node(plan.root()) else {
    return Err(Error::Internal("expected INSERT"));
  };
  assert_eq!(insert.scope_id, Some(ScopeId::new(8)));
  let fk = plan
    .as_ref()
    .fk_scan_li
    .first()
    .ok_or(Error::InvalidPlan("missing FK scan"))?;
  assert_eq!(fk.scope_id, Some(ScopeId::new(7)));
  assert_eq!(fk.table_id, TableId::new(100));

  let plan = bind(&schema, "UPDATE child SET sid = 3 WHERE id = 1")?;
  let Some(PlanNode::Update(update)) = plan.node(plan.root()) else {
    return Err(Error::Internal("expected UPDATE"));
  };
  assert_eq!(update.scope_id, Some(ScopeId::new(8)));
  assert!(update.fk_li.end > update.fk_li.start);

  let plan = bind(&schema, "DELETE FROM child WHERE id = 1")?;
  let Some(PlanNode::Delete(delete)) = plan.node(plan.root()) else {
    return Err(Error::Internal("expected DELETE"));
  };
  assert_eq!(delete.scope_id, Some(ScopeId::new(8)));
  assert!(delete.fk_li.end > delete.fk_li.start);
  Ok(())
}

#[test]
fn mode_b_tables_leave_scope_empty() -> Result<(), Error> {
  let schema = schema()?;
  let plan = bind(&schema, "SELECT id FROM plain")?;
  let scan = find_scan(&plan, plan.root()).ok_or(Error::UndefinedTable {
    name: String::from("scan").into(),
  })?;
  assert_eq!(scan.scope_id, None);
  Ok(())
}

#[test]
fn sqlstates_are_reported() -> Result<(), Error> {
  let schema = schema()?;
  let err = bind(&schema, "SELECT missing FROM plain").err();
  assert_eq!(
    err.map(|error| error.sqlstate()),
    Some(SQLSTATE_UNDEFINED_COLUMN)
  );
  let err = bind(&schema, "SELECT id FROM absent").err();
  assert_eq!(
    err.map(|error| error.sqlstate()),
    Some(SQLSTATE_UNDEFINED_TABLE)
  );
  let err = bind(&schema, "SELECT id FROM plain, plain").err();
  assert_eq!(
    err.map(|error| error.sqlstate()),
    Some(SQLSTATE_AMBIGUOUS_COLUMN)
  );
  let err = bind(&schema, "SELECT no_such_func(id) FROM plain").err();
  assert_eq!(
    err.map(|error| error.sqlstate()),
    Some(SQLSTATE_UNDEFINED_FUNCTION)
  );
  Ok(())
}

#[test]
fn row_security_is_applied_unless_bypassed() -> Result<(), Error> {
  let schema = SchemaSnapshot::from_ddl(
    "CREATE TABLE docs (id int8 NOT NULL, org text NOT NULL);\
     CREATE POLICY docs_read ON docs USING (id > 0);\
     ALTER TABLE docs ENABLE ROW LEVEL SECURITY;",
  )?;
  // Non-owner role is subject to RLS when ENABLE ROW LEVEL SECURITY is set.
  let plan = bind_sql(
    &schema,
    ctx(),
    RoleContext::role(RoleId::new(2)),
    "SELECT id FROM docs",
  )?;
  let scan = find_scan(&plan, plan.root()).ok_or(Error::UndefinedTable {
    name: String::from("scan").into(),
  })?;
  assert!(scan.filter.is_some());

  // Table owner bypasses RLS unless FORCE ROW LEVEL SECURITY is enabled.
  let owner_plan = bind(&schema, "SELECT id FROM docs")?;
  let owner_scan = find_scan(&owner_plan, owner_plan.root()).ok_or(Error::UndefinedTable {
    name: String::from("scan").into(),
  })?;
  assert!(owner_scan.filter.is_none());

  let forced = SchemaSnapshot::from_ddl(
    "CREATE TABLE docs (id int8 NOT NULL, org text NOT NULL);\
     CREATE POLICY docs_read ON docs USING (id > 0);\
     ALTER TABLE docs ENABLE ROW LEVEL SECURITY;\
     ALTER TABLE docs FORCE ROW LEVEL SECURITY;",
  )?;
  let forced_plan = bind(&forced, "SELECT id FROM docs")?;
  let forced_scan = find_scan(&forced_plan, forced_plan.root()).ok_or(Error::UndefinedTable {
    name: String::from("scan").into(),
  })?;
  assert!(forced_scan.filter.is_some());

  let mut bypass = RoleContext::role(RoleId::new(2));
  bypass.bypass_rls = true;
  let bypass_plan = bind_sql(&forced, ctx(), bypass, "SELECT id FROM docs")?;
  let bypass_scan = find_scan(&bypass_plan, bypass_plan.root()).ok_or(Error::UndefinedTable {
    name: String::from("scan").into(),
  })?;
  assert!(bypass_scan.filter.is_none());

  let plan = bind_sql(
    &schema,
    ctx(),
    RoleContext::superuser(RoleId::new(1)),
    "SELECT id FROM docs",
  )?;
  let scan = find_scan(&plan, plan.root()).ok_or(Error::UndefinedTable {
    name: String::from("scan").into(),
  })?;
  assert!(scan.filter.is_none());
  Ok(())
}

#[test]
fn ordered_window_aggregate_is_rejected() -> Result<(), Error> {
  let schema = schema()?;
  let err = bind_with(
    &schema,
    ctx(),
    "SELECT array_agg(id ORDER BY id) OVER () FROM t",
  )
  .expect_err("ordered window aggregate is unsupported");
  assert_eq!(err.sqlstate(), SQLSTATE_FEATURE_NOT_SUPPORTED);
  Ok(())
}

#[test]
fn array_subscript_accepts_int8_index_and_bounds() -> Result<(), Error> {
  let schema = schema()?;
  bind(
    &schema,
    "SELECT (ARRAY['IN', 'OUT'])[a.ordinal_position], (ARRAY['a', 'b', 'c'])[1::int8 : 2::int8] \
     FROM unnest(ARRAY['x', 'y']) WITH ORDINALITY AS a(val, ordinal_position)",
  )?;
  bind(
    &schema,
    "SELECT array_to_string(pg_catalog.pg_blocking_pids(pid), ', ') FROM pg_stat_activity",
  )?;
  bind(
    &schema,
    "SELECT pg_catalog.pg_is_in_recovery(), pg_is_wal_replay_paused()",
  )?;
  bind(
    &schema,
    "SELECT e.name, e.default_version, e.comment FROM pg_catalog.pg_available_extensions() e",
  )?;
  let regex_plan = bind(
    &schema,
    "SELECT substring(pg_catalog.array_to_string(rel.reloptions, ',') FROM 'fillfactor=([0-9]*)') FROM pg_catalog.pg_class rel",
  )?;
  assert!(regex_plan.expr_ir().node_li().iter().any(|node| matches!(
    node,
    ExprNode::FuncCall {
      id: FuncId::PgSubstringRegex,
      ..
    }
  )));
  let pos_plan = bind(&schema, "SELECT substring('abcdef' FROM 2)")?;
  assert!(pos_plan.expr_ir().node_li().iter().any(|node| matches!(
    node,
    ExprNode::FuncCall {
      id: FuncId::Substring,
      ..
    }
  )));
  Ok(())
}
