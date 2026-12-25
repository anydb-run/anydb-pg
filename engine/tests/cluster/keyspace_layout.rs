//! Real-cluster keyspace layout alignment with `anydb_runtime`.

use std::{error, io::ErrorKind, net::UdpSocket, time::Duration};

use anydb_catalog::CatalogInvalidation;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_pg_engine::{
  AnyDbConfig, EngineCtx, Error as EngineError, TopologyRuntime, cdc_feed::BackgroundCdcFeed,
  resolve_topology_plan, run_topology_with_boot,
};
use anydb_plugin_core::PluginSet;
use anydb_spi_type::{EngineId, KeyspaceLayout};
use hio::MockRuntime;
use hio_chan::mpmc;

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn invalid_prefix_is_rejected_before_connect() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig {
      keyspace: String::from("bad/prefix"),
      ..AnyDbConfig::default()
    };
    let cluster = MockKvCluster::new();
    let codec = cluster.register_keyspace("default")?;
    let store = cluster.scoped(codec);
    match EngineCtx::from_backend(store, &cfg) {
      Ok(_) => Err("an invalid keyspace prefix must be rejected".into()),
      Err(err) => {
        assert!(
          err.to_string().contains("invalid keyspace") || err.to_string().contains("keyspace"),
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
  assert_ne!(layout.sys_name(), layout.engine_name(EngineId::PG));
  assert_ne!(
    layout.engine_name(EngineId::VALKEY),
    layout.engine_name(EngineId::PG)
  );
  Ok(())
}

#[test]
fn resolve_topology_plan_rejects_duplicates_and_unavailable_cpus() -> TestResult {
  let dup_cfg = AnyDbConfig {
    worker_core_cnt: 1,
    pin_cpu_li: vec![0, 0],
    ..AnyDbConfig::default()
  };
  let err = resolve_topology_plan(&dup_cfg).expect_err("duplicate pin_cpu_li must be rejected");
  assert!(
    matches!(err, EngineError::Runtime(_)),
    "expected Runtime error for duplicate pin_cpu_li, got {err:?}"
  );

  let bad_cfg = AnyDbConfig {
    worker_core_cnt: 1,
    pin_cpu_li: vec![0, 60_000],
    ..AnyDbConfig::default()
  };
  let err = resolve_topology_plan(&bad_cfg).expect_err("unavailable pin_cpu_li must be rejected");
  assert!(
    matches!(err, EngineError::Runtime(_)),
    "expected Runtime error for unavailable pin_cpu_li, got {err:?}"
  );
  Ok(())
}

#[test]
fn pinned_topology_prevents_worker_callbacks_on_pin_failure() -> TestResult {
  let sink = UdpSocket::bind("127.0.0.1:0")?;
  sink.set_nonblocking(true)?;
  let dst = sink.local_addr()?;

  let cfg = AnyDbConfig {
    worker_core_cnt: 1,
    pin_cpu_li: vec![0, 60_000],
    ..AnyDbConfig::default()
  };
  let (_stop_tx, stop_rx) = mpmc::null_async();
  let (_src_tx, src_rx) = mpmc::bounded_async::<CatalogInvalidation>(4);
  let plugin_set = PluginSet::new();
  let boot_rt = TopologyRuntime {
    plugin_set: &plugin_set,
    boot: |cfg, _core| async move {
      let cluster = MockKvCluster::new();
      let codec = cluster
        .register_keyspace("default")
        .map_err(|err| anydb_pg_engine::Error::Config(Box::new(err.to_string())))?;
      EngineCtx::from_backend(cluster.scoped(codec), &cfg)
    },
  };
  let err = run_topology_with_boot::<ScopedMemKvStore, BackgroundCdcFeed, _, _, _, _>(
    cfg,
    boot_rt,
    &stop_rx,
    &src_rx,
    |core, _engine, _rx| {
      let _ = sink.send_to(&[u8::try_from(core).unwrap_or(0)], dst);
      async { Ok(()) }
    },
  )
  .expect_err("unavailable pin list must fail topology boot");
  assert!(
    matches!(err, EngineError::Runtime(_)),
    "expected Runtime error on pin failure, got {err:?}"
  );

  #[cfg(target_os = "macos")]
  {
    let auto_cfg = AnyDbConfig {
      worker_core_cnt: 1,
      ..AnyDbConfig::default()
    };
    let auto_rt = TopologyRuntime {
      plugin_set: &plugin_set,
      boot: |cfg, _core| async move {
        let cluster = MockKvCluster::new();
        let codec = cluster
          .register_keyspace("default")
          .map_err(|err| anydb_pg_engine::Error::Config(Box::new(err.to_string())))?;
        EngineCtx::from_backend(cluster.scoped(codec), &cfg)
      },
    };
    let auto_err = run_topology_with_boot::<ScopedMemKvStore, BackgroundCdcFeed, _, _, _, _>(
      auto_cfg,
      auto_rt,
      &stop_rx,
      &src_rx,
      |core, _engine, _rx| {
        let _ = sink.send_to(&[u8::try_from(core).unwrap_or(0)], dst);
        async { Ok(()) }
      },
    )
    .expect_err("macOS lacks hard CPU pinning so run_topology_with_boot must refuse readiness");
    assert!(
      matches!(auto_err, EngineError::Runtime(_)),
      "expected Runtime error on macOS readiness check, got {auto_err:?}"
    );
  }

  let mut buf = [0u8; 8];
  let _ = Duration::from_millis(1);
  let recv_err = sink
    .recv_from(&mut buf)
    .expect_err("failed CPU pinning must never invoke SQL worker callbacks");
  assert_eq!(recv_err.kind(), ErrorKind::WouldBlock);
  Ok(())
}
