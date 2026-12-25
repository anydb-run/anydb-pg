//! PostgreSQL 19 system function evaluation.

use anydb_base::{DatabaseId, OidMap, OrgId, OwnedDatum, RoleId, TimeoutCeiling};
use anydb_pg_binder::SchemaSnapshotExt;
use anydb_pg_sysview::{
  AdvisoryLockState, Error, MetaSource, PRIV_SELECT, PgRoleMeta, SessionAuth, SnapshotSource,
  SysContext, SysFuncEval, UsageCounter, UsageSnapshot,
};
use anydb_plan::SchemaSnapshot;
use anydb_spi_tenant::CapMask;

const DDL: &str = "CREATE TABLE public.orders (id bigint NOT NULL, name text);";

fn text(value: &str) -> OwnedDatum {
  OwnedDatum::Text(value.into())
}

fn int(value: i64) -> OwnedDatum {
  OwnedDatum::Int8(value)
}

fn setup() -> (SnapshotSource, SysContext) {
  let snapshot = SchemaSnapshot::from_ddl(DDL).expect("snapshot");
  let source = SnapshotSource::from_snapshot(&snapshot);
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

fn table_oid(source: &SnapshotSource) -> u32 {
  source
    .table_at(OrgId::new(1), DatabaseId::new(1), 0)
    .expect("table")
    .meta
    .pg_oid
}

#[test]
fn version_and_database_identity() {
  let (source, ctx) = setup();
  let mut eval = SysFuncEval::new(&ctx, &source);
  assert_eq!(
    eval.eval("version", &[]).expect("version"),
    text("PostgreSQL 19.0 on anydb 0.1")
  );
  assert_eq!(
    eval.eval("current_database", &[]).expect("database"),
    text("anydb")
  );
  assert_eq!(
    eval.eval("current_schema", &[]).expect("schema"),
    text("public")
  );
  let OwnedDatum::Array(with_implicit) = eval
    .eval("current_schemas", &[OwnedDatum::Bool(true)])
    .expect("schemas")
  else {
    panic!("current_schemas must return an array");
  };
  assert_eq!(with_implicit.to_string(), "{pg_catalog,public}");
  let OwnedDatum::Array(without_implicit) = eval
    .eval("current_schemas", &[OwnedDatum::Bool(false)])
    .expect("schemas without implicit")
  else {
    panic!("current_schemas must return an array");
  };
  assert_eq!(without_implicit.to_string(), "{public}");
  assert_eq!(eval.eval("current_org", &[]).expect("org"), text("org_a"));
  assert_eq!(
    eval.eval("pg_backend_pid", &[]).expect("pid"),
    OwnedDatum::Int4(4242)
  );
  assert_eq!(
    eval.eval("pg_is_in_recovery", &[]).expect("recovery"),
    OwnedDatum::Bool(false)
  );
}

#[test]
fn guc_function_roundtrip_set_config() {
  let (source, ctx) = setup();
  let mut eval = SysFuncEval::new(&ctx, &source);
  assert_eq!(
    eval
      .eval("current_setting", &[text("TimeZone")])
      .expect("setting"),
    text("UTC")
  );
  let changed = eval
    .eval(
      "set_config",
      &[
        text("TimeZone"),
        text("Asia/Shanghai"),
        OwnedDatum::Bool(false),
      ],
    )
    .expect("set_config");
  assert_eq!(changed, text("Asia/Shanghai"));
  assert_eq!(
    eval
      .eval("current_setting", &[text("timezone")])
      .expect("setting after set_config"),
    text("Asia/Shanghai")
  );
  assert_eq!(
    eval
      .eval(
        "current_setting",
        &[text("does_not_exist"), OwnedDatum::Bool(true)],
      )
      .expect("missing_ok"),
    OwnedDatum::Null
  );
}

#[test]
fn set_config_null_resets_and_local_overlay_rolls_back() {
  let (source, ctx) = setup();
  let mut eval = SysFuncEval::new(&ctx, &source);
  eval
    .eval(
      "set_config",
      &[
        text("TimeZone"),
        text("Asia/Shanghai"),
        OwnedDatum::Bool(true),
      ],
    )
    .expect("local set_config");
  assert_eq!(
    eval
      .eval("current_setting", &[text("TimeZone")])
      .expect("local setting"),
    text("Asia/Shanghai")
  );
  eval.rollback_local();
  assert_eq!(
    eval
      .eval("current_setting", &[text("TimeZone")])
      .expect("rolled back"),
    text("UTC")
  );
  assert_eq!(
    eval
      .eval(
        "set_config",
        &[text("TimeZone"), OwnedDatum::Null, OwnedDatum::Bool(false)]
      )
      .expect("reset"),
    OwnedDatum::Null
  );
  assert_eq!(
    eval
      .eval("current_setting", &[text("TimeZone")])
      .expect("reset default"),
    text("UTC")
  );
}

#[test]
fn deparse_and_quoting_function() {
  let (source, ctx) = setup();
  let mut eval = SysFuncEval::new(&ctx, &source);
  assert_eq!(
    eval
      .eval("quote_ident", &[text("Order")])
      .expect("quote_ident"),
    text("\"Order\"")
  );
  assert_eq!(
    eval
      .eval("quote_literal", &[text("it's")])
      .expect("quote_literal"),
    text("'it''s'")
  );
  assert_eq!(
    eval
      .eval(
        "pg_get_expr",
        &[text("a + 1"), int(16_400), OwnedDatum::Bool(false)],
      )
      .expect("pg_get_expr"),
    text("(a + 1)")
  );
  let viewdef = eval
    .eval("pg_get_viewdef", &[text("SELECT a FROM public.t")])
    .expect("pg_get_viewdef");
  assert!(matches!(viewdef, OwnedDatum::Text(ref value) if value.contains("SELECT")));
  assert_eq!(
    eval
      .eval("format_type", &[int(i64::from(OidMap::VARCHAR)), int(14)],)
      .expect("format_type"),
    text("character varying(10)")
  );
}

#[test]
fn size_privilege_and_publication_helper() {
  let (mut source, ctx) = setup();
  let table_id = source
    .table_at(OrgId::new(1), DatabaseId::new(1), 0)
    .expect("table")
    .meta
    .table_id;
  source.push_table_acl(DatabaseId::new(1), table_id, RoleId::new(10), PRIV_SELECT);
  let oid = table_oid(&source);
  let mut eval = SysFuncEval::new(&ctx, &source);
  assert_eq!(
    eval
      .eval("pg_relation_is_publishable", &[int(i64::from(oid))])
      .expect("publishable"),
    OwnedDatum::Bool(true)
  );
  assert_eq!(
    eval
      .eval(
        "has_table_privilege",
        &[int(i64::from(oid)), text("SELECT")],
      )
      .expect("privilege"),
    OwnedDatum::Bool(true)
  );
  assert_eq!(
    eval
      .eval("obj_description", &[int(i64::from(oid))])
      .expect("description"),
    OwnedDatum::Null
  );
  assert_eq!(
    eval.eval("pg_size_pretty", &[int(10_240)]).expect("pretty"),
    text("10 kB")
  );
  assert_eq!(
    eval
      .eval("pg_size_pretty", &[int(10_485_759)])
      .expect("pretty rounded"),
    text("10 MB")
  );
  assert_eq!(
    eval
      .eval("to_regclass", &[text("public.orders")])
      .expect("to_regclass"),
    OwnedDatum::Oid(oid)
  );
  assert_eq!(
    eval
      .eval("to_regclass", &[text("999999")])
      .expect("missing regclass"),
    OwnedDatum::Null
  );
  assert_eq!(
    eval
      .eval("pg_typeof", &[OwnedDatum::Int4(1)])
      .expect("type of"),
    text("integer")
  );
}

#[test]
fn catalog_definition_function_delegate_to_gen() {
  let snapshot = SchemaSnapshot::from_ddl(
    "CREATE TABLE public.orders (id bigint PRIMARY KEY, name text); CREATE INDEX orders_name_idx ON public.orders (name);",
  )
  .expect("snapshot");
  let source = SnapshotSource::from_snapshot(&snapshot);
  let org = OrgId::new(1);
  let db = DatabaseId::new(1);
  let table = source.table_at(org, db, 0).expect("table");
  let index_oid = table.meta.index_li.first().expect("index").pg_oid;
  let session = SessionAuth::database_scoped(org, db, RoleId::new(10), "anydb", "org_a", "alice");
  let ctx = SysContext::new(session, 1_700_000_000, 4242);
  let constraint_oid = table
    .meta
    .constraint_li
    .first()
    .expect("constraint")
    .pg_oid
    .get();
  let mut eval = SysFuncEval::new(&ctx, &source);

  let indexdef = eval
    .eval("pg_get_indexdef", &[int(i64::from(index_oid))])
    .expect("indexdef");
  assert!(matches!(indexdef, OwnedDatum::Text(ref value) if value.contains("CREATE")));

  let constraintdef = eval
    .eval("pg_get_constraintdef", &[int(i64::from(constraint_oid))])
    .expect("constraintdef");
  assert!(matches!(constraintdef, OwnedDatum::Text(ref value) if value.contains("PRIMARY KEY")));

  let functiondef = eval
    .eval("pg_get_functiondef", &[int(11_001)])
    .expect("functiondef");
  assert!(
    matches!(functiondef, OwnedDatum::Text(ref value) if value.contains("CREATE OR REPLACE FUNCTION"))
  );
  let args = eval
    .eval("pg_get_function_arguments", &[int(11_001)])
    .expect("arguments");
  assert_eq!(args, text(""));
  let result = eval
    .eval("pg_get_function_result", &[int(11_001)])
    .expect("result");
  assert_eq!(result, text("text"));
  let err = eval
    .eval("pg_get_partkeydef", &[int(11_001)])
    .expect_err("non-partitioned OID must return NotFound");
  assert!(
    matches!(err, Error::NotFound(_)),
    "expected NotFound, got {err:?}"
  );
}

#[test]
fn unknown_function_is_reported() {
  let (source, ctx) = setup();
  let mut eval = SysFuncEval::new(&ctx, &source);
  let err = eval
    .eval("no_such_function", &[])
    .expect_err("unknown function must return NotFound");
  assert!(
    matches!(err, Error::NotFound(_)),
    "expected NotFound, got {err:?}"
  );
}

#[test]
fn pg_get_viewdef_accepts_an_oid() {
  let (source, ctx) = setup();
  let source = source.with_view_definition(101, "SELECT 1 AS id");
  let mut eval = SysFuncEval::new(&ctx, &source);
  let def = eval
    .eval("pg_get_viewdef", &[int(101)])
    .expect("viewdef by oid");
  assert!(matches!(def, OwnedDatum::Text(ref value) if value.contains("SELECT 1 AS id")));
  let def = eval
    .eval("pg_get_viewdef", &[int(101), OwnedDatum::Bool(true)])
    .expect("pretty viewdef by oid");
  assert!(matches!(def, OwnedDatum::Text(ref value) if value.contains("SELECT")));
  let err = eval
    .eval("pg_get_viewdef", &[int(999)])
    .expect_err("missing view OID must return NotFound");
  assert!(
    matches!(err, Error::NotFound(_)),
    "expected NotFound, got {err:?}"
  );
}

#[test]
fn to_regclass_resolves_virtual_and_search_path_relations() {
  let (source, ctx) = setup();
  let orders = table_oid(&source);
  let mut eval = SysFuncEval::new(&ctx, &source);
  for (name, oid) in [
    ("pg_catalog.pg_class", 1_259_u32),
    ("information_schema.tables", 9_101),
    ("pg_class", 1_259),
    ("public.orders", orders),
  ] {
    assert_eq!(
      eval
        .eval("to_regclass", &[text(name)])
        .expect("to_regclass"),
      OwnedDatum::Oid(oid),
      "{name}"
    );
  }
}

#[test]
fn pg_database_size_searches_visible_databases_and_handles_missing() {
  let (source, mut ctx) = setup();
  ctx.usage = UsageSnapshot {
    current_li: vec![UsageCounter {
      org_id: OrgId::new(1),
      db_id: DatabaseId::new(1),
      storage_byte: 1_000,
      ..UsageCounter::default()
    }],
    ..UsageSnapshot::default()
  };
  let mut eval = SysFuncEval::new(&ctx, &source);
  assert_eq!(
    eval
      .eval("pg_database_size", &[int(1)])
      .expect("database size"),
    OwnedDatum::Int8(1_000)
  );
  assert_eq!(
    eval
      .eval("pg_database_size", &[int(999)])
      .expect("unknown oid"),
    OwnedDatum::Null
  );
  let err = eval
    .eval("pg_database_size", &[text("missing")])
    .expect_err("unknown database name");
  assert_eq!(err.sqlstate(), "3D000");
}

#[test]
fn current_schema_resolves_first_existing_entry_in_search_path() {
  let snapshot =
    SchemaSnapshot::from_ddl("CREATE SCHEMA s1; CREATE TABLE s1.t (id int8);").expect("snapshot");
  let source = SnapshotSource::from_snapshot(&snapshot);
  let session = SessionAuth::database_scoped(
    OrgId::new(1),
    DatabaseId::new(1),
    RoleId::new(10),
    "anydb",
    "org_a",
    "alice",
  );
  let mut ctx = SysContext::new(session, 1_700_000_000, 4242);
  if let Some((_, val)) = ctx
    .setting_li
    .iter_mut()
    .find(|(name, _)| name == "search_path")
  {
    *val = String::from("missing_schema, s1, public");
  }
  let mut eval = SysFuncEval::new(&ctx, &source);
  assert_eq!(
    eval.eval("current_schema", &[]).expect("current_schema"),
    text("s1")
  );
}

#[test]
fn niladic_role_catalog_and_null_strict_inputs() {
  let (source, ctx) = setup();
  let mut eval = SysFuncEval::new(&ctx, &source);
  assert_eq!(
    eval.eval("current_user", &[]).expect("current_user"),
    text("alice")
  );
  assert_eq!(
    eval.eval("session_user", &[]).expect("session_user"),
    text("alice")
  );
  assert_eq!(
    eval.eval("current_catalog", &[]).expect("current_catalog"),
    text("anydb")
  );
  for func in [
    "format_type",
    "pg_get_expr",
    "pg_get_indexdef",
    "pg_get_viewdef",
    "pg_table_size",
    "pg_size_pretty",
    "quote_ident",
  ] {
    assert_eq!(
      eval.eval(func, &[OwnedDatum::Null]).expect(func),
      OwnedDatum::Null,
      "{func}(NULL)"
    );
  }
}

#[test]
fn advisory_null_strict_and_unlock_all_preserves_xact() {
  use std::{cell::RefCell, rc::Rc};

  let (source, mut ctx1) = setup();
  let (_, mut ctx2) = setup();
  ctx2.backend_pid = 4243;
  let shared = Rc::new(RefCell::new(AdvisoryLockState::new()));
  ctx1 = ctx1.with_advisory(Rc::clone(&shared));
  ctx2 = ctx2.with_advisory(Rc::clone(&shared));

  let mut eval1 = SysFuncEval::new(&ctx1, &source);
  for func in [
    "pg_advisory_lock",
    "pg_advisory_xact_lock",
    "pg_try_advisory_lock",
    "pg_try_advisory_xact_lock",
    "pg_advisory_unlock",
  ] {
    assert_eq!(
      eval1.eval(func, &[OwnedDatum::Null]).expect(func),
      OwnedDatum::Null
    );
  }
  assert_eq!(
    eval1
      .eval("pg_try_advisory_lock", &[int(1), OwnedDatum::Null])
      .expect("2-arg null"),
    OwnedDatum::Null
  );

  // Blocking lock returns Null (SQL Void) when acquired.
  assert_eq!(
    eval1
      .eval("pg_advisory_lock", &[int(10)])
      .expect("session lock"),
    OwnedDatum::Null
  );
  assert_eq!(
    eval1
      .eval("pg_advisory_xact_lock", &[int(20)])
      .expect("xact lock"),
    OwnedDatum::Null
  );
  assert_eq!(
    eval1
      .eval("pg_advisory_unlock_all", &[])
      .expect("unlock all"),
    OwnedDatum::Null
  );

  // Session lock 10 is released, xact lock 20 remains held until release_xact.
  let mut eval2 = SysFuncEval::new(&ctx2, &source);
  assert_eq!(
    eval2
      .eval("pg_try_advisory_lock", &[int(10)])
      .expect("try 10"),
    OwnedDatum::Bool(true)
  );
  assert_eq!(
    eval2
      .eval("pg_try_advisory_lock", &[int(20)])
      .expect("try 20"),
    OwnedDatum::Bool(false)
  );

  // Blocking acquire against another session registers advisory_wait and fails with LockNotAvailable.
  let err = eval2
    .eval("pg_advisory_lock", &[int(20)])
    .expect_err("contested advisory lock must defer via LockNotAvailable");
  assert!(
    matches!(err, Error::LockNotAvailable(_)),
    "expected LockNotAvailable, got {err:?}"
  );
  assert!(ctx2.advisory_wait.borrow().is_some());

  shared
    .borrow_mut()
    .release_xact(u64::try_from(ctx1.backend_pid).unwrap_or(0));
  assert_eq!(
    eval2
      .eval("pg_try_advisory_lock", &[int(20)])
      .expect("try 20 after release_xact"),
    OwnedDatum::Bool(true)
  );
}

#[test]
fn pg_proc_and_functiondef_reflect_routine_meta() {
  use anydb_pg_sysview::RoutineMeta;

  let (source, ctx) = setup();
  let source = source.with_routine_li(vec![RoutineMeta {
    oid: 99_001,
    name: String::from("add_nums"),
    namespace_oid: 2200,
    arg_ty_li: vec![23, 23],
    all_arg_ty_li: vec![23, 23, 25],
    arg_mode_li: vec!['i', 'i', 't'],
    arg_name_li: vec![String::from("a"), String::from("b")],
    arg_default_li: Vec::new(),
    narg_defaults: 0,
    config_li: vec![String::from("search_path=public")],
    rettype: 23,
    kind: 'f',
    retset: false,
    volatile: 'i',
    strict: true,
    secdef: false,
    lang: 14,
    src: String::from("SELECT $1 + $2"),
    execute_grantee_li: Vec::new(),
  }]);
  let mut eval = SysFuncEval::new(&ctx, &source);
  let def = eval
    .eval("pg_get_functiondef", &[int(99_001)])
    .expect("functiondef");
  let OwnedDatum::Text(ref def_str) = def else {
    panic!("expected text");
  };
  assert!(def_str.contains("add_nums"));
  // `pg_get_function_arguments` carries every argument; a `RETURNS TABLE`
  // column prints bare while the identity signature keeps only input modes.
  assert_eq!(
    eval
      .eval("pg_get_function_arguments", &[int(99_001)])
      .expect("args"),
    text("a integer, b integer, text")
  );
  assert_eq!(
    eval
      .eval("pg_get_function_identity_arguments", &[int(99_001)])
      .expect("id args"),
    text("a integer, b integer")
  );
  assert_eq!(
    eval
      .eval("pg_get_function_result", &[int(99_001)])
      .expect("result"),
    text("integer")
  );
}

#[test]
fn pg_get_userbyid_resolves_catalog_roles() {
  let (source, ctx) = setup();
  let source = source.with_role_li(vec![PgRoleMeta {
    role_id: RoleId::new(10),
    org_id: OrgId::new(1),
    pg_oid: 1_010,
    name: "alice".into(),
    superuser: false,
    cap_mask: CapMask::EMPTY,
    allowed_db_id: Some(DatabaseId::new(1)),
    can_login: true,
    can_create_db: false,
    can_create_role: false,
    bypass_rls: false,
    can_replicate: false,
    conn_limit: -1,
    valid_until_us: None,
    timeout_ceiling: TimeoutCeiling::default(),
  }]);
  let mut eval = SysFuncEval::new(&ctx, &source);
  assert_eq!(
    eval
      .eval("pg_get_userbyid", &[int(1_010)])
      .expect("userbyid"),
    text("alice")
  );
  assert_eq!(
    eval
      .eval("pg_get_userbyid", &[int(9_999)])
      .expect("unknown userbyid"),
    text("unknown (OID=9999)")
  );
}

#[test]
fn advisory_locks_are_namespaced_by_org_and_database() {
  use std::{cell::RefCell, rc::Rc};

  let (source, mut ctx1) = setup();
  let (_, mut ctx2) = setup();
  let (_, mut ctx3) = setup();
  // Same globally unique session id, isolated by database and org scope.
  ctx2.session = SessionAuth::database_scoped(
    OrgId::new(1),
    DatabaseId::new(2),
    RoleId::new(10),
    "other",
    "org_a",
    "alice",
  );
  ctx3.session = SessionAuth::database_scoped(
    OrgId::new(2),
    DatabaseId::new(1),
    RoleId::new(10),
    "anydb",
    "org_b",
    "bob",
  );
  let shared = Rc::new(RefCell::new(AdvisoryLockState::new()));
  ctx1 = ctx1.with_advisory(Rc::clone(&shared));
  ctx2 = ctx2.with_advisory(Rc::clone(&shared));
  ctx3 = ctx3.with_advisory(Rc::clone(&shared));
  let mut eval1 = SysFuncEval::new(&ctx1, &source);
  let mut eval2 = SysFuncEval::new(&ctx2, &source);
  let mut eval3 = SysFuncEval::new(&ctx3, &source);
  assert_eq!(
    eval1
      .eval("pg_try_advisory_lock", &[int(7)])
      .expect("first lock"),
    OwnedDatum::Bool(true)
  );
  assert_eq!(
    eval2
      .eval("pg_try_advisory_lock", &[int(7)])
      .expect("sibling database"),
    OwnedDatum::Bool(true)
  );
  assert_eq!(
    eval3
      .eval("pg_try_advisory_lock", &[int(7)])
      .expect("sibling org"),
    OwnedDatum::Bool(true)
  );
}

#[test]
fn format_type_rejects_unknown_oids_and_regclass_unquotes_parts() {
  let (source, ctx) = setup();
  let oid = table_oid(&source);
  let mut eval = SysFuncEval::new(&ctx, &source);
  assert_eq!(
    eval
      .eval("format_type", &[int(9_999_999)])
      .expect("unknown type"),
    text("???")
  );
  assert_eq!(
    eval
      .eval("to_regclass", &[text("public.\"orders\"")])
      .expect("quoted regclass"),
    OwnedDatum::Oid(oid)
  );
}
