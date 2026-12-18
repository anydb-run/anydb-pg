//! Schema-cache catalog coverage: time zones, row types, rules and arguments.

use anydb_base::{DatabaseId, OrgId, OwnedDatum, RoleId, SqlType};
use anydb_pg_binder::SchemaSnapshotExt;
use anydb_pg_err::OidMap;
use anydb_pg_sysview::{
  Lookup, MetaSource, SessionAuth, SnapshotSource, SysContext, SysFuncEval, VirtualSysTableScan,
  relation_in,
};
use anydb_plan::SchemaSnapshot;

const DDL: &str = "
  CREATE TABLE public.orders (id bigint NOT NULL, name text);
  CREATE VIEW public.order_names AS SELECT id, name FROM public.orders;
";

trait DatumExt {
  fn as_text(&self) -> Option<&str>;
}

impl DatumExt for OwnedDatum {
  fn as_text(&self) -> Option<&str> {
    match self {
      OwnedDatum::Text(value) => Some(value.as_str()),
      _ => None,
    }
  }
}

fn setup() -> (SnapshotSource, SysContext) {
  let snapshot = SchemaSnapshot::from_ddl(DDL).expect("snapshot");
  let mut source = SnapshotSource::from_snapshot(&snapshot);
  // A real catalog always records the defining SQL of a view; the offline
  // snapshot builder does not, so attach it for updatability and `ev_action`.
  if let Some(view) = source.view_at(OrgId::new(1), DatabaseId::new(1), 0) {
    source = source.with_view_definition(view.view_id, "SELECT id, name FROM public.orders");
  }
  let session = SessionAuth::database_scoped(
    OrgId::new(1),
    DatabaseId::new(1),
    RoleId::new(10),
    "anydb",
    "org_a",
    "alice",
  );
  (source, SysContext::new(session, 1_700_000_000, 4242))
}

fn row_li_for(
  schema: &str,
  name: &str,
  source: &SnapshotSource,
  ctx: &SysContext,
) -> Vec<Vec<OwnedDatum>> {
  let spec = relation_in(schema, name).expect("relation");
  VirtualSysTableScan::new(spec, source, ctx, Lookup::none()).collect()
}

fn column(name: &str, column: &str) -> usize {
  relation_in("pg_catalog", name)
    .expect("relation")
    .column_index(column)
    .expect("column")
}

#[test]
fn timezone_names_expose_the_iana_database() {
  let (source, ctx) = setup();
  let row_li = row_li_for("pg_catalog", "pg_timezone_names", &source, &ctx);
  assert!(row_li.len() > 100);
  let name = column("pg_timezone_names", "name");
  let abbrev = column("pg_timezone_names", "abbrev");
  let offset = column("pg_timezone_names", "utc_offset");
  let is_dst = column("pg_timezone_names", "is_dst");
  let utc = row_li
    .iter()
    .find(|row| row[name].as_text() == Some("UTC"))
    .expect("UTC row");
  assert_eq!(utc[abbrev].as_text(), Some("UTC"));
  assert!(matches!(
    utc[offset],
    OwnedDatum::Interval(value) if value.micro == 0
  ));
  assert_eq!(utc[is_dst], OwnedDatum::Bool(false));
  assert!(
    row_li
      .iter()
      .any(|row| row[name].as_text() == Some("Europe/Berlin"))
  );
}

#[test]
fn table_reltype_is_a_composite_pg_type_row() {
  let (source, ctx) = setup();
  let class_li = row_li_for("pg_catalog", "pg_class", &source, &ctx);
  let relname = column("pg_class", "relname");
  let reltype = column("pg_class", "reltype");
  let orders = class_li
    .iter()
    .find(|row| row[relname].as_text() == Some("orders"))
    .expect("orders row");
  let type_oid = match orders[reltype] {
    OwnedDatum::Oid(oid) => oid,
    _ => panic!("reltype is not an OID"),
  };
  assert_ne!(type_oid, 0);

  let type_li = row_li_for("pg_catalog", "pg_type", &source, &ctx);
  let oid = column("pg_type", "oid");
  let typtype = column("pg_type", "typtype");
  let typrelid = column("pg_type", "typrelid");
  let type_row = type_li
    .iter()
    .find(|row| row[oid] == OwnedDatum::Oid(type_oid))
    .expect("composite row");
  assert_eq!(type_row[typtype].as_text(), Some("c"));
  assert!(matches!(type_row[typrelid], OwnedDatum::Oid(value) if value != 0));
}

#[test]
fn views_expose_a_return_rule_with_a_target_list() {
  let (source, ctx) = setup();
  let row_li = row_li_for("pg_catalog", "pg_rewrite", &source, &ctx);
  assert_eq!(row_li.len(), 1);
  let rulename = column("pg_rewrite", "rulename");
  let is_instead = column("pg_rewrite", "is_instead");
  let action = column("pg_rewrite", "ev_action");
  assert_eq!(row_li[0][rulename].as_text(), Some("_RETURN"));
  assert_eq!(row_li[0][is_instead], OwnedDatum::Bool(true));
  let action = row_li[0][action].as_text().expect("ev_action");
  assert!(action.contains(":targetList"));
  assert!(action.contains(" :resno 1 "));
  assert!(action.contains(" :resno 2 "));
}

#[test]
fn proc_argtypes_use_the_real_oidvector_type() {
  let (source, ctx) = setup();
  let spec = relation_in("pg_catalog", "pg_proc").expect("pg_proc");
  let declared = spec.column("proargtypes").expect("proargtypes column");
  assert_eq!(declared.sql_type, SqlType::OidVector);
  assert_eq!(OidMap::oid(SqlType::OidVector).0, 30);

  let row_li = row_li_for("pg_catalog", "pg_proc", &source, &ctx);
  let proname = column("pg_proc", "proname");
  let proargtypes = column("pg_proc", "proargtypes");
  let current_setting = row_li
    .iter()
    .find(|row| row[proname].as_text() == Some("current_setting"))
    .expect("current_setting row");
  // An `oidvector` prints as space-separated elements with a zero lower bound.
  assert_eq!(current_setting[proargtypes].as_text(), Some("25"));
  let two_arg = row_li
    .iter()
    .find(|row| row[proname].as_text() == Some("has_database_privilege"))
    .expect("has_database_privilege row");
  assert!(
    two_arg[proargtypes]
      .as_text()
      .is_some_and(|text| text.contains(' ')),
    "vector text must separate elements with spaces"
  );
}

#[test]
fn session_functions_answer_schema_cache_questions() {
  let (source, ctx) = setup();
  let mut eval = SysFuncEval::new(&ctx, &source);
  let updatable = eval
    .eval(
      "pg_relation_is_updatable",
      &[
        OwnedDatum::Text("public.orders".into()),
        OwnedDatum::Bool(true),
      ],
    )
    .expect("pg_relation_is_updatable");
  assert_eq!(updatable, OwnedDatum::Int4(28));
  let view = eval
    .eval(
      "pg_relation_is_updatable",
      &[
        OwnedDatum::Text("public.order_names".into()),
        OwnedDatum::Bool(true),
      ],
    )
    .expect("pg_relation_is_updatable");
  assert_eq!(view, OwnedDatum::Int4(28));
  let privilege = eval
    .eval(
      "has_parameter_privilege",
      &[
        OwnedDatum::Text("search_path".into()),
        OwnedDatum::Text("set".into()),
      ],
    )
    .expect("has_parameter_privilege");
  assert_eq!(privilege, OwnedDatum::Bool(true));
}

#[test]
fn reg_type_and_reg_proc_names_round_trip() {
  let (source, ctx) = setup();
  let eval = SysFuncEval::new(&ctx, &source);
  let json_oid = eval
    .resolve_reg_id(SqlType::Regtype, "json")
    .expect("regtype");
  assert_eq!(json_oid, 114);
  assert_eq!(
    eval
      .render_reg_name(SqlType::Regtype, json_oid)
      .expect("name"),
    "json"
  );
  let proc_oid = eval
    .resolve_reg_id(SqlType::Regproc, "current_setting")
    .expect("regproc");
  assert_eq!(
    eval
      .render_reg_name(SqlType::Regproc, proc_oid)
      .expect("proc name"),
    "current_setting"
  );
  let schema_oid = eval
    .resolve_reg_id(SqlType::Regnamespace, "public")
    .expect("regnamespace");
  assert_eq!(
    eval
      .render_reg_name(SqlType::Regnamespace, schema_oid)
      .expect("schema name"),
    "public"
  );
}
