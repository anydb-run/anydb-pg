//! `07h1b` regression coverage for catalog introspection details.

use anydb_base::{DatabaseId, OidMap, OrgId, OwnedDatum, RoleId, SchemaId, SqlType};
use anydb_pg_binder::SchemaSnapshotExt;
use anydb_pg_sysview::{
  AvailableExtensionMeta, Error, ExtensionMeta, Lookup, MetaSource, RoutineMeta, SessionAuth,
  SnapshotSource, SysContext, SysFuncEval, VirtualSysTableScan, relation_in, schema_pg_oid,
};
use anydb_plan::SchemaSnapshot;

const DDL: &str = "
  CREATE TABLE public.orders (id bigint NOT NULL, name text);
  CREATE VIEW public.order_names AS SELECT id, name FROM public.orders;
";

fn setup() -> (SnapshotSource, SysContext) {
  let snapshot = SchemaSnapshot::from_ddl(DDL).expect("snapshot");
  let mut source = SnapshotSource::from_snapshot(&snapshot);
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

fn column(relation: &str, name: &str) -> usize {
  relation_in("pg_catalog", relation)
    .expect("relation")
    .column_index(name)
    .expect("column")
}

fn text_of(value: &OwnedDatum) -> Option<&str> {
  match value {
    OwnedDatum::Text(text) => Some(text.as_str()),
    _ => None,
  }
}

#[test]
fn reg_names_validate_oids_and_handle_quotes() {
  let (source, ctx) = setup();
  let eval = SysFuncEval::new(&ctx, &source);
  let regtype = |text: &str| eval.resolve_reg_id(SqlType::Regtype, text);
  assert_eq!(regtype("integer").expect("alias"), OidMap::INT4);
  assert_eq!(regtype("PG_CATALOG.json").expect("qualified"), OidMap::JSON);
  assert_eq!(
    regtype("int4[]").expect("array"),
    OidMap::array_oid(SqlType::Int4).expect("array oid").0
  );
  assert_eq!(regtype("JSON").expect("unquoted folds"), OidMap::JSON);
  // A quoted identifier keeps its case, so `"JSON"` is not `json`.
  assert!(matches!(regtype("\"JSON\""), Err(Error::NotFound(_))));
  assert!(matches!(regtype("public.json"), Err(Error::NotFound(_))));
  // A bare number is an OID only when the type actually exists.
  assert_eq!(regtype("114").expect("checked oid"), OidMap::JSON);
  assert!(matches!(regtype("999999"), Err(Error::NotFound(_))));

  let regproc = |text: &str| eval.resolve_reg_id(SqlType::Regproc, text);
  let plain = regproc("current_setting").expect("by name");
  assert_eq!(regproc("current_setting(text)").expect("signature"), plain);
  assert_eq!(regproc("CURRENT_SETTING").expect("folds"), plain);
  assert!(matches!(
    regproc("current_setting(int4)"),
    Err(Error::NotFound(_))
  ));
  assert!(matches!(regproc("999999"), Err(Error::NotFound(_))));

  let regnamespace = |text: &str| eval.resolve_reg_id(SqlType::Regnamespace, text);
  assert_eq!(
    regnamespace("public").expect("public"),
    schema_pg_oid(
      source
        .schema_at(OrgId::new(1), DatabaseId::new(1), 0)
        .map_or(SchemaId::new(1), |schema| schema.schema_id)
    )
  );
  assert_eq!(regnamespace("11").expect("pg_catalog"), 11);
  assert!(matches!(regnamespace("999999"), Err(Error::NotFound(_))));

  let regclass = |text: &str| eval.resolve_reg_id(SqlType::Regclass, text);
  assert_eq!(
    regclass("public.orders").expect("orders"),
    regclass("public.\"orders\"").expect("quoted orders")
  );
  assert!(matches!(regclass("999999"), Err(Error::NotFound(_))));
  assert!(matches!(
    regclass("\"Public\".orders"),
    Err(Error::NotFound(_))
  ));
}

#[test]
fn parse_ident_folds_quotes_and_rejects_junk() {
  let (source, ctx) = setup();
  let mut eval = SysFuncEval::new(&ctx, &source);
  let parse = |eval: &mut SysFuncEval<'_, SnapshotSource>, raw: &str, strict: Option<bool>| {
    let arg_li = match strict {
      Some(strict) => vec![OwnedDatum::Text(raw.into()), OwnedDatum::Bool(strict)],
      None => vec![OwnedDatum::Text(raw.into())],
    };
    eval.eval("parse_ident", &arg_li)
  };
  let expect = |value: &OwnedDatum, expected: &[&str]| {
    let OwnedDatum::Array(array) = value else {
      panic!("parse_ident did not return an array");
    };
    let view = array.as_ref();
    assert_eq!(view.len(), expected.len(), "{value:?}");
    for (index, item) in expected.iter().enumerate() {
      assert_eq!(
        view.get_owned(index),
        Some(OwnedDatum::Text((*item).into()))
      );
    }
  };
  expect(
    &parse(&mut eval, "  Foo . Bar ", None).expect("fold"),
    &["foo", "bar"],
  );
  expect(
    &parse(&mut eval, "\"Public\".\"T\"", None).expect("quoted"),
    &["Public", "T"],
  );
  expect(
    &parse(&mut eval, "\"a\"\"b\"", None).expect("escaped"),
    &["a\"b"],
  );
  expect(
    &parse(&mut eval, "a.", Some(false)).expect("trailing dot lenient"),
    &["a", ""],
  );
  assert!(matches!(
    parse(&mut eval, "a.", None),
    Err(Error::InvalidArgument { .. })
  ));
  assert!(matches!(
    parse(&mut eval, "a..b", Some(false)),
    Err(Error::InvalidArgument { .. })
  ));
  assert!(matches!(
    parse(&mut eval, "a b", None),
    Err(Error::InvalidArgument { .. })
  ));
  expect(
    &parse(&mut eval, "a b", Some(false)).expect("trailing junk ignored"),
    &["a"],
  );
  assert!(matches!(
    parse(&mut eval, "  ", None),
    Err(Error::InvalidArgument { .. })
  ));
}

#[test]
fn view_reltype_has_a_composite_type_and_rewrite_origins() {
  let (source, ctx) = setup();
  let class_li = row_li_for("pg_catalog", "pg_class", &source, &ctx);
  let relname = column("pg_class", "relname");
  let reltype = column("pg_class", "reltype");
  let reloid = column("pg_class", "oid");
  let orders = class_li
    .iter()
    .find(|row| text_of(&row[relname]) == Some("orders"))
    .expect("orders");
  let view = class_li
    .iter()
    .find(|row| text_of(&row[relname]) == Some("order_names"))
    .expect("view");
  let view_reltype = match view[reltype] {
    OwnedDatum::Oid(oid) => oid,
    _ => panic!("view reltype is not an oid"),
  };
  assert_ne!(view_reltype, 0);
  let table_reltype = match orders[reltype] {
    OwnedDatum::Oid(oid) => oid,
    _ => panic!("table reltype is not an oid"),
  };
  assert_ne!(view_reltype, table_reltype);

  let type_li = row_li_for("pg_catalog", "pg_type", &source, &ctx);
  let type_oid = column("pg_type", "oid");
  let typrelid = column("pg_type", "typrelid");
  let typtype = column("pg_type", "typtype");
  let view_type = type_li
    .iter()
    .find(|row| row[type_oid] == OwnedDatum::Oid(view_reltype))
    .expect("view composite row");
  assert_eq!(text_of(&view_type[typtype]), Some("c"));
  assert_eq!(view_type[typrelid], view[reloid].clone());

  let rewrite_li = row_li_for("pg_catalog", "pg_rewrite", &source, &ctx);
  let action = column("pg_rewrite", "ev_action");
  let action = rewrite_li
    .first()
    .and_then(|row| text_of(&row[action]))
    .expect("ev_action");
  let orders_oid = match orders[reloid] {
    OwnedDatum::Oid(oid) => oid,
    _ => panic!("orders oid"),
  };
  assert!(
    action.contains(&format!(":resorigtbl {orders_oid}")),
    "{action}"
  );
  assert!(action.contains(":resorigcol 1"), "{action}");
  assert!(!action.contains(":resorigcol 0 :resorigcol 0"), "{action}");
}

fn routine(namespace_oid: u32) -> RoutineMeta {
  RoutineMeta {
    oid: 99_101,
    name: String::from("tagged"),
    namespace_oid,
    arg_ty_li: vec![23],
    all_arg_ty_li: vec![23, 25],
    arg_mode_li: vec!['i', 't'],
    arg_name_li: vec![String::from("value")],
    arg_default_li: vec![String::from("42")],
    narg_defaults: 1,
    config_li: vec![String::from("search_path=public")],
    rettype: 25,
    kind: 'f',
    retset: true,
    volatile: 'i',
    strict: false,
    secdef: true,
    lang: 14,
    src: String::from("SELECT $1::text"),
    execute_grantee_li: Vec::new(),
  }
}

#[test]
fn pg_proc_fields_come_from_routine_metadata() {
  let (source, ctx) = setup();
  let schema_id = source
    .schema_at(OrgId::new(1), DatabaseId::new(1), 0)
    .expect("schema")
    .schema_id;
  let namespace_oid = schema_pg_oid(schema_id);
  let source = source.with_routine_li(vec![routine(namespace_oid)]);
  let row_li = row_li_for("pg_catalog", "pg_proc", &source, &ctx);
  let proname = column("pg_proc", "proname");
  let row = row_li
    .iter()
    .find(|row| text_of(&row[proname]) == Some("tagged"))
    .expect("routine row");

  let field = |name: &str| column("pg_proc", name);
  assert_eq!(row[field("prosecdef")], OwnedDatum::Bool(true));
  assert_eq!(row[field("pronargdefaults")], OwnedDatum::Int2(1));
  assert!(text_of(&row[field("proargdefaults")]).is_some_and(|text| text.contains("42")));
  let config = match &row[field("proconfig")] {
    OwnedDatum::Array(array) => array.as_ref().get_owned(0),
    other => panic!("proconfig is not an array: {other:?}"),
  };
  assert_eq!(config, Some(OwnedDatum::Text("search_path=public".into())));

  let all = match &row[field("proallargtypes")] {
    OwnedDatum::Array(array) => array.as_ref(),
    other => panic!("proallargtypes is not an array: {other:?}"),
  };
  assert_eq!(all.lbound(0), Some(1));
  assert_eq!(all.get_owned(1), Some(OwnedDatum::Oid(25)));
  let modes = match &row[field("proargmodes")] {
    OwnedDatum::Array(array) => array.as_ref().get_owned(1),
    other => panic!("proargmodes is not an array: {other:?}"),
  };
  assert_eq!(modes, Some(OwnedDatum::Text("t".into())));

  // Builtin metadata carries the same fields rather than hardcoded NULLs.
  let acl = row_li
    .iter()
    .find(|row| text_of(&row[proname]) == Some("aclexplode"))
    .expect("aclexplode row");
  assert!(matches!(acl[field("proallargtypes")], OwnedDatum::Array(_)));
  assert!(matches!(acl[field("proargmodes")], OwnedDatum::Array(_)));
}

#[test]
fn privilege_updatable_and_description_functions() {
  let (source, ctx) = setup();
  let mut eval = SysFuncEval::new(&ctx, &source);
  let call = |eval: &mut SysFuncEval<'_, SnapshotSource>, name: &str, arg_li: &[&str]| {
    let arg_li: Vec<OwnedDatum> = arg_li
      .iter()
      .map(|item| OwnedDatum::Text((*item).into()))
      .collect();
    eval.eval(name, &arg_li)
  };
  assert_eq!(
    call(&mut eval, "has_schema_privilege", &["public", "usage"]).expect("usage"),
    OwnedDatum::Bool(true)
  );
  assert_eq!(
    call(&mut eval, "has_schema_privilege", &["public", "create"]).expect("create"),
    OwnedDatum::Bool(false)
  );
  assert!(
    matches!(
      call(&mut eval, "has_schema_privilege", &["public", "bogus"]),
      Err(Error::InvalidArgument { .. })
    ),
    "invalid privilege strings must be rejected"
  );
  assert_eq!(
    call(
      &mut eval,
      "has_function_privilege",
      &["current_setting(text)", "execute"]
    )
    .expect("execute"),
    OwnedDatum::Bool(true)
  );
  // The connect matrix mirrors the login check: the fixture database is owned
  // by role 1, and the database-scoped session role holds neither ownership
  // nor a database boundary grant, so `CONNECT` is denied.
  assert_eq!(
    call(&mut eval, "has_database_privilege", &["anydb", "connect"]).expect("connect"),
    OwnedDatum::Bool(false)
  );
  assert_eq!(
    call(&mut eval, "has_database_privilege", &["anydb", "create"]).expect("db create"),
    OwnedDatum::Bool(false)
  );
  assert_eq!(
    call(
      &mut eval,
      "has_parameter_privilege",
      &["search_path", "set"]
    )
    .expect("set"),
    OwnedDatum::Bool(true)
  );
  assert_eq!(
    call(
      &mut eval,
      "has_parameter_privilege",
      &["search_path", "alter system"]
    )
    .expect("alter system"),
    OwnedDatum::Bool(false)
  );
  assert_eq!(
    call(
      &mut eval,
      "has_parameter_privilege",
      &["no_such_setting", "set"]
    )
    .expect("unknown parameter"),
    OwnedDatum::Bool(false)
  );

  let updatable = eval
    .eval(
      "pg_relation_is_updatable",
      &[
        OwnedDatum::Text("public.order_names".into()),
        OwnedDatum::Bool(false),
      ],
    )
    .expect("updatable");
  assert_eq!(updatable, OwnedDatum::Int4(28));
  let table = eval
    .eval(
      "pg_relation_is_updatable",
      &[
        OwnedDatum::Text("public.orders".into()),
        OwnedDatum::Bool(true),
      ],
    )
    .expect("table updatable");
  assert_eq!(table, OwnedDatum::Int4(28));
  let missing = eval
    .eval(
      "pg_relation_is_updatable",
      &[OwnedDatum::Oid(999_999), OwnedDatum::Bool(true)],
    )
    .expect("missing relation");
  assert_eq!(missing, OwnedDatum::Int4(0));
}

#[test]
fn object_description_reads_extension_metadata() {
  let (source, ctx) = setup();
  let source = source
    .with_extension_li(vec![ExtensionMeta {
      oid: 55_001,
      name: String::from("hstore"),
      owner: 10,
      schema_oid: 2_200,
      relocatable: true,
      version: String::from("1.0"),
    }])
    .with_available_extension_li(vec![AvailableExtensionMeta {
      name: String::from("hstore"),
      default_version: String::from("1.0"),
      installed_version: Some(String::from("1.0")),
      comment: String::from("key-value store"),
    }]);
  let mut eval = SysFuncEval::new(&ctx, &source);
  assert_eq!(
    eval
      .eval("obj_description", &[OwnedDatum::Oid(55_001)])
      .expect("extension comment"),
    OwnedDatum::Text("key-value store".into())
  );
  assert_eq!(
    eval
      .eval("obj_description", &[OwnedDatum::Oid(55_002)])
      .expect("missing comment"),
    OwnedDatum::Null
  );
  assert_eq!(
    eval
      .eval(
        "col_description",
        &[OwnedDatum::Oid(16_384), OwnedDatum::Int4(1)]
      )
      .expect("column comment"),
    OwnedDatum::Null
  );
}
