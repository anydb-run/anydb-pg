//! Transaction-local `SET LOCAL` lifetime.

use anydb_base::{DatabaseId, OrgId, OwnedDatum, RoleId};
use anydb_pg_binder::SchemaSnapshotExt;
use anydb_pg_sysview::{SessionAuth, SnapshotSource, SysContext, SysFuncEval};
use anydb_plan::SchemaSnapshot;

fn setup() -> (SnapshotSource, SysContext) {
  let snapshot = SchemaSnapshot::from_ddl("CREATE TABLE public.t (id bigint);").expect("snapshot");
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

fn text(value: &str) -> OwnedDatum {
  OwnedDatum::Text(value.into())
}

fn set_config(eval: &mut SysFuncEval<'_, SnapshotSource>, value: &str, is_local: bool) {
  eval
    .eval(
      "set_config",
      &[text("TimeZone"), text(value), OwnedDatum::Bool(is_local)],
    )
    .expect("set_config");
}

fn time_zone(eval: &mut SysFuncEval<'_, SnapshotSource>) -> String {
  match eval
    .eval("current_setting", &[text("TimeZone")])
    .expect("current_setting")
  {
    OwnedDatum::Text(value) => value.to_string(),
    other => panic!("TimeZone is not text: {other:?}"),
  }
}

#[test]
fn set_local_is_discarded_on_commit() {
  let (source, ctx) = setup();
  let mut eval = SysFuncEval::new(&ctx, &source);
  set_config(&mut eval, "Asia/Shanghai", true);
  assert_eq!(time_zone(&mut eval), "Asia/Shanghai");

  eval.commit_local();
  assert_eq!(
    time_zone(&mut eval),
    "UTC",
    "COMMIT must restore the session value"
  );
}

#[test]
fn set_local_is_discarded_on_rollback() {
  let (source, ctx) = setup();
  let mut eval = SysFuncEval::new(&ctx, &source);
  set_config(&mut eval, "Asia/Tokyo", true);
  assert_eq!(time_zone(&mut eval), "Asia/Tokyo");

  eval.rollback_local();
  assert_eq!(
    time_zone(&mut eval),
    "UTC",
    "ROLLBACK must restore the session value"
  );
}

#[test]
fn local_default_reset_is_also_transaction_local() {
  let (source, ctx) = setup();
  let mut eval = SysFuncEval::new(&ctx, &source);
  set_config(&mut eval, "Europe/Paris", false);
  eval
    .eval(
      "set_config",
      &[text("TimeZone"), OwnedDatum::Null, OwnedDatum::Bool(true)],
    )
    .expect("local default reset");
  assert_eq!(
    time_zone(&mut eval),
    "UTC",
    "SET LOCAL ... DEFAULT shows the default value"
  );

  eval.commit_local();
  assert_eq!(
    time_zone(&mut eval),
    "Europe/Paris",
    "the session value returns after the transaction"
  );
}

#[test]
fn local_default_reset_hides_a_custom_session_value() {
  let (source, ctx) = setup();
  let mut eval = SysFuncEval::new(&ctx, &source);
  eval
    .eval(
      "set_config",
      &[
        text("anydb.custom"),
        text("session-value"),
        OwnedDatum::Bool(false),
      ],
    )
    .expect("session set");
  eval
    .eval(
      "set_config",
      &[
        text("anydb.custom"),
        OwnedDatum::Null,
        OwnedDatum::Bool(true),
      ],
    )
    .expect("local default reset");
  assert!(matches!(
    eval
      .eval(
        "current_setting",
        &[text("anydb.custom"), OwnedDatum::Bool(true)],
      )
      .expect("current_setting"),
    OwnedDatum::Null
  ));

  eval.commit_local();
  match eval
    .eval("current_setting", &[text("anydb.custom")])
    .expect("current_setting")
  {
    OwnedDatum::Text(value) => assert_eq!(value.as_str(), "session-value"),
    other => panic!("custom setting is not text: {other:?}"),
  }
}

fn custom_set_config(
  eval: &mut SysFuncEval<'_, SnapshotSource>,
  name: &str,
  value: &str,
  local: bool,
) {
  eval
    .eval(
      "set_config",
      &[text(name), text(value), OwnedDatum::Bool(local)],
    )
    .expect("set_config");
}

fn custom_value(eval: &mut SysFuncEval<'_, SnapshotSource>, name: &str) -> Option<String> {
  match eval
    .eval("current_setting", &[text(name), OwnedDatum::Bool(true)])
    .expect("current_setting")
  {
    OwnedDatum::Text(value) => Some(value.to_string()),
    OwnedDatum::Null => None,
    other => panic!("custom setting is not text: {other:?}"),
  }
}

#[test]
fn request_and_pgrst_gucs_are_transaction_isolated() {
  let (source, ctx) = setup();
  let mut eval = SysFuncEval::new(&ctx, &source);
  custom_set_config(&mut eval, "request.jwt.claims", r#"{"role":"api"}"#, true);
  custom_set_config(&mut eval, "response.headers", r#"[{"X-Test":"1"}]"#, true);
  custom_set_config(&mut eval, "pgrst.plan", "count=exact", false);
  assert_eq!(
    custom_value(&mut eval, "request.jwt.claims").as_deref(),
    Some(r#"{"role":"api"}"#)
  );
  assert_eq!(
    custom_value(&mut eval, "response.headers").as_deref(),
    Some(r#"[{"X-Test":"1"}]"#)
  );

  eval.commit_local();
  assert_eq!(custom_value(&mut eval, "request.jwt.claims"), None);
  assert_eq!(custom_value(&mut eval, "response.headers"), None);
  assert_eq!(
    custom_value(&mut eval, "pgrst.plan").as_deref(),
    Some("count=exact"),
    "a session-level GUC survives the transaction"
  );

  custom_set_config(&mut eval, "pgrst.plan", "count=planned", true);
  eval.rollback_local();
  assert_eq!(
    custom_value(&mut eval, "pgrst.plan").as_deref(),
    Some("count=exact"),
    "ROLLBACK restores the session value"
  );
}

#[test]
fn session_set_survives_transaction_end_while_local_overlay_does_not() {
  let (source, ctx) = setup();
  let mut eval = SysFuncEval::new(&ctx, &source);
  set_config(&mut eval, "Europe/Paris", false);
  set_config(&mut eval, "Asia/Shanghai", true);
  assert_eq!(time_zone(&mut eval), "Asia/Shanghai");

  eval.commit_local();
  assert_eq!(
    time_zone(&mut eval),
    "Europe/Paris",
    "the session value stays and the local overlay is dropped"
  );
}
