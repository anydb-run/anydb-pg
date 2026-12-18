//! `r4e1c` regression: object privilege checks report the recorded ACL.
//!
//! `REVOKE ALL ON FUNCTION` leaves an empty grantee list, the database
//! connect matrix mirrors the login boundary, and sequences carry their own
//! ownership chain instead of inheriting table grants.

use anydb_base::{
  AuthCredential, DatabaseId, EngineKind, OrgId, OwnedDatum, RoleId, RoleScope, TimeoutCeiling,
};
use anydb_pg_binder::SchemaSnapshotExt;
use anydb_pg_sysview::{RoutineMeta, SessionAuth, SnapshotSource, SysContext, SysFuncEval};
use anydb_plan::SchemaSnapshot;

const DDL: &str = "
  CREATE TABLE public.orders (id bigint NOT NULL, name text);
  CREATE SEQUENCE public.order_seq;
";

/// Database owner (role 1, schema `public` owner), the session role and a
/// role confined to the database by its boundary grant.
fn role(role_id: u64, name: &str, allowed_db_id: Option<DatabaseId>) -> anydb_org::OrgRole {
  anydb_org::OrgRole {
    user_id: None,
    org_id: OrgId::new(1),
    role_id: RoleId::new(role_id),
    pg_oid: 1_000 + u32::try_from(role_id).unwrap_or(0),
    name: name.into(),
    engine: EngineKind::Pg,
    scope: RoleScope::DatabaseScoped,
    allowed_db_id,
    can_login: true,
    can_create_db: false,
    can_create_role: false,
    bypass_rls: false,
    can_replicate: false,
    conn_limit: -1,
    valid_until_us: None,
    credential: AuthCredential::None,
    timeout_ceiling: TimeoutCeiling::default(),
  }
}

/// Evaluates as the given database role of org 1, database 1.
fn eval_as(role_id: u64, name: &str) -> (SnapshotSource, SysContext) {
  let snapshot = SchemaSnapshot::from_ddl(DDL).expect("snapshot");
  let source = SnapshotSource::from_snapshot(&snapshot).with_role_li(vec![
    role(1, "postgres", None),
    role(10, "alice", None),
    role(20, "bob", Some(DatabaseId::new(1))),
  ]);
  let session = SessionAuth::database_scoped(
    OrgId::new(1),
    DatabaseId::new(1),
    RoleId::new(role_id),
    "anydb",
    "org_a",
    name,
  );
  (source, SysContext::new(session, 1_700_000_000, 4242))
}

fn routine(grantee_li: Vec<RoleId>) -> RoutineMeta {
  RoutineMeta {
    oid: 99_001,
    name: String::from("report"),
    namespace_oid: 2_200,
    arg_ty_li: vec![23],
    all_arg_ty_li: Vec::new(),
    arg_mode_li: Vec::new(),
    arg_name_li: Vec::new(),
    arg_default_li: Vec::new(),
    narg_defaults: 0,
    config_li: Vec::new(),
    rettype: 23,
    kind: 'f',
    retset: false,
    volatile: 'v',
    strict: false,
    secdef: false,
    lang: 14,
    src: String::from("SELECT 1"),
    execute_grantee_li: grantee_li,
  }
}

fn call(
  eval: &mut SysFuncEval<'_, SnapshotSource>,
  function: &str,
  object: &str,
  privilege: &str,
) -> OwnedDatum {
  let arg_li = vec![
    OwnedDatum::Text(object.into()),
    OwnedDatum::Text(privilege.into()),
  ];
  eval.eval(function, &arg_li).expect("privilege lookup")
}

#[test]
fn revoked_function_grants_nobody_and_public_must_be_explicit() {
  let (source, ctx) = eval_as(10, "alice");
  // `REVOKE ALL ON FUNCTION` shape: the ACL carries no grant at all.
  let source = source.with_routine_li(vec![routine(Vec::new())]);
  let mut eval = SysFuncEval::new(&ctx, &source);
  assert_eq!(
    call(&mut eval, "has_function_privilege", "report", "execute"),
    OwnedDatum::Bool(false),
    "an empty grantee list grants nobody, not PUBLIC"
  );

  // `GRANT EXECUTE ON FUNCTION ... TO PUBLIC` shape: PUBLIC is a recorded
  // grantee, so every role holds it.
  let source = source.with_routine_li(vec![routine(vec![RoleId::new(0)])]);
  let mut eval = SysFuncEval::new(&ctx, &source);
  assert_eq!(
    call(&mut eval, "has_function_privilege", "report", "execute"),
    OwnedDatum::Bool(true),
    "an explicit PUBLIC grant covers every role"
  );

  // `GRANT EXECUTE ... TO postgres` shape: only that grantee and its members.
  let source = source.with_routine_li(vec![routine(vec![RoleId::new(1)])]);
  let mut eval = SysFuncEval::new(&ctx, &source);
  assert_eq!(
    call(&mut eval, "has_function_privilege", "report", "execute"),
    OwnedDatum::Bool(false),
    "an unrelated role stays outside a named grant"
  );
}

#[test]
fn database_connect_follows_the_login_boundary() {
  let (source, ctx) = eval_as(10, "alice");
  let mut eval = SysFuncEval::new(&ctx, &source);
  // The session role owns neither database nor boundary grant.
  assert_eq!(
    call(&mut eval, "has_database_privilege", "anydb", "connect"),
    OwnedDatum::Bool(false),
    "connect follows the login boundary, not a blanket default"
  );

  let (source, ctx) = eval_as(1, "postgres");
  let mut eval = SysFuncEval::new(&ctx, &source);
  assert_eq!(
    call(&mut eval, "has_database_privilege", "anydb", "connect"),
    OwnedDatum::Bool(true),
    "the database owner holds CONNECT on a connectable database"
  );
  assert_eq!(
    call(&mut eval, "has_database_privilege", "anydb", "create"),
    OwnedDatum::Bool(true),
    "the database owner holds every owner-side privilege"
  );

  // `GRANT CONNECT ON DATABASE ... TO bob` is the role's boundary grant.
  let (source, ctx) = eval_as(20, "bob");
  let mut eval = SysFuncEval::new(&ctx, &source);
  assert_eq!(
    call(&mut eval, "has_database_privilege", "anydb", "connect"),
    OwnedDatum::Bool(true),
    "a boundary grant reaches CONNECT without ownership"
  );
  assert_eq!(
    call(&mut eval, "has_database_privilege", "anydb", "create"),
    OwnedDatum::Bool(false),
    "the boundary grant does not extend to owner-side privileges"
  );
}

#[test]
fn inherited_owner_reaches_connect_through_the_login_boundary() {
  // `GRANT postgres TO alice` shape: the engine login check admits a login
  // whose inheritance chain reaches the database owner role, so the catalog
  // connect matrix must report the same truth.
  let (source, ctx) = eval_as(10, "alice");
  let source = source.with_role_member_li(vec![(String::from("postgres"), String::from("alice"))]);
  let mut eval = SysFuncEval::new(&ctx, &source);
  assert_eq!(
    call(&mut eval, "has_database_privilege", "anydb", "connect"),
    OwnedDatum::Bool(true),
    "a session role inheriting the database owner holds CONNECT"
  );
  assert_eq!(
    call(&mut eval, "has_database_privilege", "anydb", "create"),
    OwnedDatum::Bool(false),
    "inherited ownership reaches the login boundary, not owner-side privileges"
  );
}

#[test]
fn sequence_privilege_reads_its_own_ownership_chain() {
  // The sequence lives in schema `public`, owned by role 1: that owner holds
  // every sequence privilege, an unrelated role holds none, and no table ACL
  // leaks into the sequence's own ACL domain.
  let (source, ctx) = eval_as(1, "postgres");
  let mut eval = SysFuncEval::new(&ctx, &source);
  assert_eq!(
    call(
      &mut eval,
      "has_sequence_privilege",
      "public.order_seq",
      "usage"
    ),
    OwnedDatum::Bool(true),
    "the sequence owner holds USAGE through its own ownership chain"
  );

  let (source, ctx) = eval_as(10, "alice");
  let mut eval = SysFuncEval::new(&ctx, &source);
  assert_eq!(
    call(
      &mut eval,
      "has_sequence_privilege",
      "public.order_seq",
      "usage"
    ),
    OwnedDatum::Bool(false),
    "a role outside the ownership chain holds no sequence privilege"
  );
  assert_eq!(
    call(&mut eval, "has_sequence_privilege", "no_such_seq", "usage"),
    OwnedDatum::Bool(false),
    "a missing sequence reports false instead of erroring"
  );
}

#[test]
fn connect_role_reaches_excludes_inherited_org_admin_and_honors_db_acl() {
  let snapshot = SchemaSnapshot::from_ddl(DDL).expect("snapshot");
  let mut ta = role(30, "org_adm", None);
  ta.scope = RoleScope::OrgAdmin;
  let member_db_scoped = role(31, "scoped_member", None);
  let other_scoped = role(32, "direct_grantee", None);

  // Direct OrgAdmin holds CONNECT without a boundary or DB ACL row.
  let source = SnapshotSource::from_snapshot(&snapshot).with_role_li(vec![
    role(1, "postgres", None),
    ta.clone(),
    member_db_scoped.clone(),
    other_scoped.clone(),
  ]);
  let ta_session = SessionAuth::database_scoped(
    OrgId::new(1),
    DatabaseId::new(1),
    RoleId::new(30),
    "anydb",
    "org_a",
    "org_adm",
  );
  let ta_ctx = SysContext::new(ta_session, 1_700_000_000, 4242);
  let mut eval = SysFuncEval::new(&ta_ctx, &source);
  assert_eq!(
    call(&mut eval, "has_database_privilege", "anydb", "connect"),
    OwnedDatum::Bool(true),
    "direct OrgAdmin subject reaches CONNECT on databases in its org"
  );

  // Inheriting OrgAdmin must NOT grant CONNECT to a DatabaseScoped member.
  let source = source.with_role_member_li(vec![
    (String::from("org_adm"), String::from("scoped_member")),
    (
      String::from("direct_grantee"),
      String::from("scoped_member"),
    ),
  ]);
  let (_, scoped_ctx) = eval_as(31, "scoped_member");
  let mut eval = SysFuncEval::new(&scoped_ctx, &source);
  assert_eq!(
    call(&mut eval, "has_database_privilege", "anydb", "connect"),
    OwnedDatum::Bool(false),
    "inherited OrgAdmin scope must not bypass database isolation"
  );

  // Explicit OBJ_ACL_DB PRIV_DB_CONNECT grant reaches CONNECT directly and via inheritance.
  let mut source = source;
  source.push_obj_acl_grant(
    DatabaseId::new(1),
    1, // OBJ_ACL_DB
    1,
    (
      RoleId::new(32),
      4, // PRIV_DB_CONNECT
      0,
      RoleId::new(1),
    ),
  );
  let mut eval = SysFuncEval::new(&scoped_ctx, &source);
  assert_eq!(
    call(&mut eval, "has_database_privilege", "anydb", "connect"),
    OwnedDatum::Bool(true),
    "explicit OBJ_ACL_DB CONNECT grant reaches through role inheritance"
  );
}

#[test]
fn snapshot_source_exposes_grant_option_grantor_and_obj_acls() {
  use anydb_base::TableId;
  use anydb_pg_sysview::{MetaSource, PRIV_SELECT};

  let snapshot = SchemaSnapshot::from_ddl(DDL).expect("snapshot");
  let mut source = SnapshotSource::from_snapshot(&snapshot);
  source.push_table_acl_grant(
    DatabaseId::new(1),
    TableId::new(42),
    (RoleId::new(20), PRIV_SELECT, PRIV_SELECT, RoleId::new(10)),
  );
  let grants = source.table_acl_grant_li(OrgId::new(1), DatabaseId::new(1), TableId::new(42));
  assert_eq!(
    grants,
    &[(RoleId::new(20), PRIV_SELECT, PRIV_SELECT, RoleId::new(10))]
  );
  assert_eq!(
    source.table_acl_li(OrgId::new(1), DatabaseId::new(1), TableId::new(42)),
    &[(RoleId::new(20), PRIV_SELECT)]
  );
  source.set_obj_owner(DatabaseId::new(2), 4, 777, RoleId::new(20));
  assert_eq!(
    source.obj_owner_id(OrgId::new(1), DatabaseId::new(1), 4, 777),
    None
  );
  source.set_obj_owner(DatabaseId::new(1), 4, 777, RoleId::new(20));
  assert_eq!(
    source.obj_owner_id(OrgId::new(1), DatabaseId::new(1), 4, 777),
    Some(RoleId::new(20))
  );
}
