//! Transaction-local `SET LOCAL` lifetime.

use anydb_base::{DatabaseId, OrgId, OwnedDatum, RoleId};
use anydb_pg_binder::SchemaSnapshotExt;
use anydb_pg_sysview::{
  Lookup, SessionAuth, SnapshotSource, SysContext, SysFuncEval, VirtualSysTableScan, relation_in,
};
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

#[test]
fn bulk_2000_set_local_and_reset_keeps_pg_settings_order_and_defaults() {
  let (source, ctx) = setup();
  let mut eval = SysFuncEval::new(&ctx, &source);
  let settings_spec = relation_in("pg_catalog", "pg_settings").expect("pg_settings");

  for i in 0..2000_u32 {
    custom_set_config(
      &mut eval,
      &format!("custom.k_{i:04}"),
      &format!("v_{i}"),
      true,
    );
  }
  // Flip session/local and duplicate updates on custom keys to verify zero duplicate overlay rows.
  custom_set_config(&mut eval, "custom.k_0005", "session-5", false);
  custom_set_config(&mut eval, "custom.k_0005", "local-5", true);
  custom_set_config(&mut eval, "TimeZone", "Asia/Tokyo", true);

  let rows: Vec<Vec<OwnedDatum>> =
    VirtualSysTableScan::new(settings_spec, &source, &ctx, Lookup::none()).collect();
  let mut custom_seen = 0_usize;
  let mut prev_name: Option<String> = None;
  let mut tz_val = None;
  let mut k5_val = None;
  for row in &rows {
    let OwnedDatum::Text(name) = &row[0] else {
      panic!("pg_settings name must be text");
    };
    let OwnedDatum::Text(val) = &row[1] else {
      panic!("pg_settings setting must be text");
    };
    if let Some(prev) = &prev_name {
      assert!(
        prev.as_str() < name.as_str(),
        "pg_settings rows must be strictly ordered and unique: {prev} vs {name}"
      );
    }
    prev_name = Some(name.to_string());
    if name.as_str().starts_with("custom.k_") {
      custom_seen += 1;
      if name.as_str() == "custom.k_0005" {
        k5_val = Some(val.to_string());
      }
    } else if name.as_str() == "timezone" {
      tz_val = Some(val.to_string());
    }
  }
  assert_eq!(custom_seen, 2000);
  assert_eq!(k5_val.as_deref(), Some("local-5"));
  assert_eq!(tz_val.as_deref(), Some("Asia/Tokyo"));

  // Reset all 2000 custom keys and TimeZone via transaction-local default reset (`None`).
  for i in 0..2000_u32 {
    eval
      .eval(
        "set_config",
        &[
          text(&format!("custom.k_{i:04}")),
          OwnedDatum::Null,
          OwnedDatum::Bool(true),
        ],
      )
      .expect("reset custom local");
  }
  eval
    .eval(
      "set_config",
      &[text("TimeZone"), OwnedDatum::Null, OwnedDatum::Bool(true)],
    )
    .expect("reset timezone local");

  assert_eq!(time_zone(&mut eval), "UTC");
  let after_reset: Vec<Vec<OwnedDatum>> =
    VirtualSysTableScan::new(settings_spec, &source, &ctx, Lookup::none()).collect();
  let custom_after_local_reset: Vec<&str> = after_reset
    .iter()
    .filter_map(|row| match &row[0] {
      OwnedDatum::Text(n) if n.as_str().starts_with("custom.k_") => Some(n.as_str()),
      _ => None,
    })
    .collect();
  assert!(
    custom_after_local_reset.is_empty(),
    "SET LOCAL ... DEFAULT must hide all 2000 custom keys including session-backed custom.k_0005"
  );

  eval.commit_local();
  assert_eq!(
    custom_value(&mut eval, "custom.k_0005").as_deref(),
    Some("session-5")
  );
  assert_eq!(custom_value(&mut eval, "custom.k_0001"), None);

  // Also test session-level (`is_local = false`) SET + RESET removal across 2000 custom keys.
  for i in 0..2000_u32 {
    custom_set_config(
      &mut eval,
      &format!("custom.s_{i:04}"),
      &format!("sv_{i}"),
      false,
    );
  }
  for i in (0..2000_u32).step_by(2) {
    eval
      .eval(
        "set_config",
        &[
          text(&format!("custom.s_{i:04}")),
          OwnedDatum::Null,
          OwnedDatum::Bool(false),
        ],
      )
      .expect("reset custom session");
  }
  let after_session_reset: Vec<Vec<OwnedDatum>> =
    VirtualSysTableScan::new(settings_spec, &source, &ctx, Lookup::none()).collect();
  let mut odd_seen = 0_usize;
  for row in &after_session_reset {
    if let (OwnedDatum::Text(n), OwnedDatum::Text(v)) = (&row[0], &row[1])
      && let Some(suffix) = n.as_str().strip_prefix("custom.s_")
    {
      let idx: u32 = suffix.parse().expect("numeric suffix");
      assert_eq!(idx % 2, 1, "even key {n} should have been reset");
      assert_eq!(v.as_str(), format!("sv_{idx}"));
      odd_seen += 1;
    }
  }
  assert_eq!(odd_seen, 1000);
}
