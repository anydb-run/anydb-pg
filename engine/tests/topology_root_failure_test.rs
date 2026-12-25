//! Integration tests for N + 1 topology root-cause failure selection.

use anydb_pg_engine::{CoreBoot, CoreRole, instance::topology::pick_root_failure_for_test};

fn boot(core_idx: usize, role: CoreRole) -> CoreBoot {
  CoreBoot {
    core_idx,
    cpu_id: u16::try_from(core_idx).unwrap_or(0),
    pinned: false,
    role,
  }
}

#[test]
fn infra_root_error_beats_sql_secondary_timeout() {
  let (boots, err) = pick_root_failure_for_test(vec![
    (
      boot(0, CoreRole::Infra),
      Err(String::from("ec drive invalid")),
    ),
    (
      boot(1, CoreRole::Sql),
      Err(String::from(
        "local ec pool readiness probe failed at `127.0.0.1:1`",
      )),
    ),
    (
      boot(2, CoreRole::Sql),
      Err(String::from("Infra core closed the wake channel")),
    ),
  ]);
  assert_eq!(boots.len(), 3);
  assert_eq!(err.as_deref(), Some("ec drive invalid"));
}

#[test]
fn sql_root_error_beats_infra_symptom_and_sibling_closed() {
  let (_, err) = pick_root_failure_for_test(vec![
    (
      boot(0, CoreRole::Infra),
      Err(String::from(
        "SQL worker did not report its core state (1/2)",
      )),
    ),
    (
      boot(1, CoreRole::Sql),
      Err(String::from(
        "Infra core closed the invalidation endpoint: closed",
      )),
    ),
    (
      boot(2, CoreRole::Sql),
      Err(String::from("sql listener bind failed")),
    ),
  ]);
  assert_eq!(err.as_deref(), Some("sql listener bind failed"));
}

#[test]
fn sql_root_error_beats_infra_dropped_endpoint_and_stop_abort() {
  let (_, err) = pick_root_failure_for_test(vec![
    (
      boot(0, CoreRole::Infra),
      Err(String::from("SQL core 1 dropped its invalidation endpoint")),
    ),
    (boot(1, CoreRole::Sql), Err(String::from("worker failed"))),
  ]);
  assert_eq!(err.as_deref(), Some("worker failed"));

  let (_, err) = pick_root_failure_for_test(vec![
    (
      boot(0, CoreRole::Infra),
      Err(String::from("obj pool startup aborted on stop")),
    ),
    (boot(1, CoreRole::Sql), Err(String::from("sql boot failed"))),
  ]);
  assert_eq!(err.as_deref(), Some("sql boot failed"));
}
