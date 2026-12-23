//! Real-cluster keyspace layout alignment with `anydb_runtime`.

use std::error;

use anydb_pg_engine::{AnyDbConfig, EngineCtx};
use anydb_spi_type::{EngineId, KeyspaceLayout};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn invalid_prefix_is_rejected_before_connect() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig {
      keyspace: String::from("bad/prefix"),
      ..AnyDbConfig::default()
    };
    match EngineCtx::new_real_for_core(&cfg, 0).await {
      Ok(_) => Err("an invalid keyspace prefix must be rejected".into()),
      Err(err) => {
        assert!(
          err.to_string().contains("invalid keyspace prefix"),
          "unexpected error: {err}"
        );
        Ok::<(), Box<dyn error::Error>>(())
      }
    }
  })?;
  Ok(())
}

#[test]
fn keyspace_layout_separates_sys_and_engine_names() -> TestResult {
  let cfg = AnyDbConfig {
    keyspace: String::from("anydbf2"),
    ..AnyDbConfig::default()
  };
  let layout = KeyspaceLayout::new(cfg.keyspace_prefix())?;
  assert_ne!(
    layout.sys_name(),
    layout.engine_name(EngineId::PG)
  );
  assert_ne!(
    layout.engine_name(EngineId::VALKEY),
    layout.engine_name(EngineId::PG)
  );
  Ok(())
}
