//! Real-cluster keyspace layout alignment with `CoreClusterRuntime` and `anydb doctor`.

use std::{env, error, io, time::Duration};

use anydb_base::{EngineKind, KeyspaceLayout, KeyspaceSlot};
use anydb_pg_engine::EngineCtx;
use anydb_runtime::{AnyDbConfig, CoreClusterRuntime};
use hio::{MockRuntime, Runtime, time::timeout};

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn invalid_prefix_is_rejected_before_pd_connect() -> TestResult {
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
fn invalid_resource_groups_are_rejected_before_pd_connect() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig {
      pd_endpoint_li: vec![String::from("http://127.0.0.1:1")],
      resource_group_external: String::from("default"),
      ..AnyDbConfig::default()
    };
    match EngineCtx::new_real_for_core(&cfg, 0).await {
      Ok(_) => Err("the reserved default resource group must be rejected".into()),
      Err(err) => {
        assert!(
          err.to_string().contains("resource_group_external"),
          "unexpected error: {err}"
        );
        Ok::<(), Box<dyn error::Error>>(())
      }
    }
  })?;
  Ok(())
}

/// Resolves the control plane and the PostgreSQL data plane on a live cluster.
///
/// The test is declared `#[ignore]` so the default `cargo test` run stays
/// hermetic; an explicit run without `ANYDB_TIKV_PD` fails immediately instead
/// of skipping.
#[test]
#[ignore = "requires a live TiKV 9 + PD 9 cluster via ANYDB_TIKV_PD"]
fn live_cluster_resolves_pg_and_valkey_slot() -> TestResult {
  let pd = env::var("ANYDB_TIKV_PD").map_err(|_| {
    io::Error::new(
      io::ErrorKind::NotFound,
      "ANYDB_TIKV_PD must point at a reachable PD endpoint, for example ANYDB_TIKV_PD=http://127.0.0.1:2379",
    )
  })?;
  let rt = Runtime::new()?;
  rt.block_on(async {
    let prefix = "anydbf2";
    let cfg = AnyDbConfig {
      pd_endpoint_li: vec![pd],
      keyspace: String::from(prefix),
      auto_create_keyspace: true,
      ..AnyDbConfig::default()
    };
    let engine = timeout(
      Duration::from_secs(30),
      EngineCtx::new_real_for_core(&cfg, 0),
    )
    .await
    .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "engine boot exceeded 30s"))??;
    let policy = cfg.resource_group_policy()?;
    assert_eq!(engine.kv_backend().resource_group(), policy.external());
    assert_eq!(engine.sys_kv_backend().resource_group(), policy.internal());
    let probe = engine.probe();
    let copr = probe
      .copr_client
      .as_ref()
      .ok_or("the real coprocessor client is missing")?;
    assert_eq!(copr.backend().resource_group(), policy.external());
    let layout = KeyspaceLayout::new(cfg.keyspace_prefix())?;
    assert_eq!(
      engine.probe().keyspace.name(),
      layout.engine_name(EngineKind::Pg).as_str()
    );
    let transport = engine
      .probe()
      .real_transport
      .as_ref()
      .ok_or("the real transport is missing")?;
    let sys = transport
      .keyspace_for(KeyspaceSlot::Sys)
      .ok_or("the control keyspace is not registered")?;
    let pg = transport
      .keyspace_for(KeyspaceSlot::Engine(EngineKind::Pg))
      .ok_or("the pg keyspace is not registered")?;
    assert_eq!(sys.name(), layout.sys_name().as_str());
    assert_eq!(pg.name(), layout.engine_name(EngineKind::Pg).as_str());
    assert_ne!(sys.id(), pg.id());
    // A sibling Valkey runtime must reuse the same control plane, so the two
    // engines never create divergent `<prefix>_sys` keyspaces.
    let cluster = CoreClusterRuntime::connect_real(&cfg, &[EngineKind::Valkey]).await?;
    let shared_sys = cluster.keyspace().sys_codec();
    assert_eq!(shared_sys.id(), sys.id());
    assert_eq!(shared_sys.name(), layout.sys_name().as_str());
    let valkey = cluster
      .keyspace()
      .engine_codec(EngineKind::Valkey)
      .ok_or("the valkey keyspace is not resolved")?;
    assert_eq!(
      valkey.name(),
      layout.engine_name(EngineKind::Valkey).as_str()
    );
    assert_ne!(valkey.id(), pg.id());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

/// Custom resource group names reach both real clients without falling back.
#[test]
#[ignore = "requires a live TiKV 9 + PD 9 cluster via ANYDB_TIKV_PD"]
fn live_cluster_custom_resource_groups_reach_both_clients() -> TestResult {
  let pd = env::var("ANYDB_TIKV_PD").map_err(|_| {
    io::Error::new(
      io::ErrorKind::NotFound,
      "ANYDB_TIKV_PD must point at a reachable PD endpoint, for example ANYDB_TIKV_PD=http://127.0.0.1:2379",
    )
  })?;
  let rt = Runtime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig {
      pd_endpoint_li: vec![pd],
      keyspace: String::from("anydbf2"),
      auto_create_keyspace: true,
      resource_group_external: String::from("custom_external"),
      resource_group_internal: String::from("custom_internal"),
      ..AnyDbConfig::default()
    };
    let engine = timeout(
      Duration::from_secs(30),
      EngineCtx::new_real_for_core(&cfg, 0),
    )
    .await
    .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "engine boot exceeded 30s"))??;
    assert_eq!(engine.kv_backend().resource_group(), "custom_external");
    assert_eq!(engine.sys_kv_backend().resource_group(), "custom_internal");
    let probe = engine.probe();
    let copr = probe
      .copr_client
      .as_ref()
      .ok_or("the real coprocessor client is missing")?;
    assert_eq!(copr.backend().resource_group(), "custom_external");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
