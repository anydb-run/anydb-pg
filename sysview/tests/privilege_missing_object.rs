//! `07h1c`: `has_*_privilege` validates object existence for superusers.

use anydb_base::{DatabaseId, OrgId, OwnedDatum, RoleId};
use anydb_pg_binder::SchemaSnapshotExt;
use anydb_pg_sysview::{SessionAuth, SnapshotSource, SysContext, SysFuncEval};
use anydb_plan::SchemaSnapshot;

const DDL: &str = "
  CREATE TABLE public.orders (id bigint NOT NULL, name text);
  CREATE SEQUENCE public.order_seq;
";

fn eval_for(superuser: bool) -> (SnapshotSource, SysContext) {
  let snapshot = SchemaSnapshot::from_ddl(DDL).expect("snapshot");
  let source = SnapshotSource::from_snapshot(&snapshot);
  let mut session = SessionAuth::database_scoped(
    OrgId::new(1),
    DatabaseId::new(1),
    RoleId::new(10),
    "anydb",
    "org_a",
    "alice",
  );
  session.is_superuser = superuser;
  (source, SysContext::new(session, 1_700_000_000, 4242))
}

fn call(function: &str, object: &str, privilege: &str, superuser: bool) -> OwnedDatum {
  let (source, ctx) = eval_for(superuser);
  let mut eval = SysFuncEval::new(&ctx, &source);
  let arg_li = vec![
    OwnedDatum::Text(object.into()),
    OwnedDatum::Text(privilege.into()),
  ];
  eval.eval(function, &arg_li).expect("privilege lookup")
}

#[test]
fn superuser_still_fails_missing_objects() {
  for (function, object, privilege) in [
    ("has_database_privilege", "no_such_db", "connect"),
    ("has_schema_privilege", "no_such_schema", "usage"),
    ("has_function_privilege", "no_such_function", "execute"),
    ("has_sequence_privilege", "no_such_sequence", "usage"),
    ("has_parameter_privilege", "no_such_setting", "set"),
  ] {
    assert_eq!(
      call(function, object, privilege, true),
      OwnedDatum::Bool(false),
      "{function} must not invent a missing object for a superuser"
    );
    assert_eq!(
      call(function, object, privilege, false),
      OwnedDatum::Bool(false),
      "{function} reports the same miss for an ordinary role"
    );
  }
}

#[test]
fn superuser_holds_every_privilege_on_existing_objects() {
  for (function, object, privilege) in [
    ("has_database_privilege", "anydb", "connect"),
    ("has_schema_privilege", "public", "usage"),
    ("has_function_privilege", "current_setting(text)", "execute"),
    ("has_sequence_privilege", "public.order_seq", "usage"),
    ("has_parameter_privilege", "search_path", "set"),
  ] {
    assert_eq!(
      call(function, object, privilege, true),
      OwnedDatum::Bool(true),
      "{function}"
    );
  }
}
