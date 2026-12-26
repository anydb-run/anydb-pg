//! Two-phase post-flush shutdown and heterogeneous worker exit regression tests (`UR4_41`).

use super::*;

type PostFlushOutcome = (RuntimeResult<()>, [usize; 3], [usize; 3]);

async fn scan_pg_usage_nonempty(client: SharedMockClient) -> Result<bool, String> {
  let abort = AbortSource::new();
  let budget = TimeoutBudget::new(
    Some(Instant::now() + Duration::from_millis(500)),
    None,
    None,
  );
  let store = KvUsageStore::new(client.clone()).with_engine(EngineId::PG, client);
  store
    .scan_range(
      UsageTarget::Engine(EngineId::PG),
      &all_colocated_range(),
      budget,
      &abort.token(),
    )
    .await
    .map(|rows| !rows.is_empty())
    .map_err(|err| err.to_string())
}

fn run_post_flush_case<W, Fut>(
  node_id: u32,
  fail_boot_core: Option<usize>,
  check_usage: bool,
  stop_rx: &MAsyncRx<mpmc::Null>,
  worker: W,
) -> Result<PostFlushOutcome, Box<dyn error::Error>>
where
  W: Fn(usize, Rc<EngineCtx<SharedMockClient>>, InvalidationRx) -> Fut + Sync,
  Fut: Future<Output = Result<(), String>>,
{
  let cfg = AnyDbConfig {
    node_id: Some(node_id),
    worker_core_cnt: 2,
    usage_flush_interval_ms: 60_000,
    ..AnyDbConfig::default()
  };
  let shared = new_shared_client(&cfg)?;
  let plugin_set = PluginSet::new();
  let (_source_tx, source_rx) = mpmc::bounded_async::<CatalogInvalidation>(4);
  let (obs_tx, obs_rx) = mpmc::bounded_async::<(usize, bool)>(16);
  let (boot_shared, hook_shared) = (shared.clone(), shared);
  let res = run_topology_unpinned_with_boot_io_seeded_with_stop::<
    SharedMockClient,
    SharedCdcFeed,
    _,
    _,
    _,
    _,
    _,
    _,
  >(
    cfg,
    (CoreIoCtxCfg::new(), true),
    TopologyRuntime {
      plugin_set: &plugin_set,
      boot: move |cfg, core| {
        let client = boot_shared.clone();
        async move {
          if fail_boot_core == Some(core) {
            return Err(RuntimeError::Config(Box::new(format!(
              "simulated worker {core} boot failure"
            ))));
          }
          EngineCtx::from_backend_with_wake(client, &cfg, node_id, Rc::new(MeshLockWake::new()?))
        }
      },
    },
    stop_rx,
    &source_rx,
    (worker, move |core_idx| {
      let (obs_tx, client) = (obs_tx.clone(), hook_shared.clone());
      async move {
        let saw_usage = check_usage && scan_pg_usage_nonempty(client).await?;
        let _ = obs_tx.try_send((core_idx, saw_usage));
        Ok(())
      }
    }),
  )
  .map(|_| ());
  let mut c_out = [0usize; 3];
  let mut s_out = [0usize; 3];
  while let Ok((core_idx, saw_usage)) = obs_rx.try_recv() {
    if let Some(slot) = c_out.get_mut(core_idx) {
      *slot += 1;
    }
    if saw_usage && let Some(slot) = s_out.get_mut(core_idx) {
      *slot += 1;
    }
  }
  Ok((res, c_out, s_out))
}

#[test]
fn post_flush_stop_runs_after_infra_usage_flush_on_all_cores() -> TestResult {
  let (stop_tx, stop_rx) = mpmc::null_async();
  let (hand_tx, hand_rx) = mpmc::bounded_async(1);
  let (ready_tx, ready_rx) = mpmc::bounded_async::<()>(1);
  hand_tx
    .try_send(stop_tx)
    .map_err(|_| "failed to hand off stop sender")?;
  drop(hand_tx);

  let (res, calls, saw) = run_post_flush_case(84, None, true, &stop_rx, move |core, engine, _| {
    let hand_rx = hand_rx.clone();
    let ready_tx = ready_tx.clone();
    let ready_rx = ready_rx.clone();
    async move {
      if core == 1 {
        let stop_tx = hand_rx
          .recv()
          .await
          .map_err(|_| String::from("stop sender closed"))?;
        let (mut session, _) =
          seed_table(&engine, "r15k1_post", "r15k1_post_db", "r15k1_post_t").await?;
        exec(
          &mut session,
          "INSERT INTO r15k1_post_t VALUES (1), (2), (3)",
        )
        .await?;
        // Ensure worker 2 finished `bootstrap_default_catalog` before shutting down Infra.
        let _ = ready_rx.recv().await;
        drop(stop_tx);
      } else if core == 2 {
        let _ = ready_tx.try_send(());
      }
      Ok(())
    }
  })?;
  res?;
  assert_eq!(calls, [1, 1, 1]);
  assert_eq!(saw, [1, 1, 1]);
  Ok(())
}

#[test]
fn early_worker_boot_failure_releases_infra_flushed_without_hanging() -> TestResult {
  let (_stop_tx, stop_rx) = mpmc::null_async();
  let started = Instant::now();
  let (res, calls, _) = run_post_flush_case(
    85,
    Some(2),
    false,
    &stop_rx,
    |_core, _engine, _| async move { Ok(()) },
  )?;
  let err = match res {
    Ok(()) => return Err(String::from("expected simulated worker 2 boot failure").into()),
    Err(err) => err,
  };
  assert!(err.to_string().contains("simulated worker 2 boot failure"));
  assert!(started.elapsed() < Duration::from_millis(3_000));
  assert_eq!(calls, [1, 1, 1]);
  Ok(())
}

#[test]
fn heterogeneous_worker_exit_waits_for_slow_sibling_beyond_17s_before_post_flush_stop() -> TestResult
{
  let (stop_tx, stop_rx) = mpmc::null_async();
  let (hand_tx, hand_rx) = mpmc::bounded_async(1);
  let (w1_done_tx, w1_done_rx) = mpmc::bounded_async::<()>(1);
  let (stop_at_tx, stop_at_rx) = mpmc::bounded_async::<Instant>(1);
  hand_tx
    .try_send(stop_tx)
    .map_err(|_| "failed to hand off stop sender")?;
  drop(hand_tx);

  let cfg = AnyDbConfig {
    node_id: Some(86),
    worker_core_cnt: 2,
    usage_flush_interval_ms: 60_000,
    ..AnyDbConfig::default()
  };
  let shared = new_shared_client(&cfg)?;
  let plugin_set = PluginSet::new();
  let (_source_tx, source_rx) = mpmc::bounded_async::<CatalogInvalidation>(4);
  let (obs_tx, obs_rx) = mpmc::bounded_async::<(usize, Instant, bool)>(16);
  let (boot_shared, hook_shared) = (shared.clone(), shared);
  let started = Instant::now();

  run_topology_unpinned_with_boot_io_seeded_with_stop::<
    SharedMockClient,
    SharedCdcFeed,
    _,
    _,
    _,
    _,
    _,
    _,
  >(
    cfg,
    (CoreIoCtxCfg::new(), true),
    TopologyRuntime {
      plugin_set: &plugin_set,
      boot: move |cfg, _core| {
        let client = boot_shared.clone();
        async move { EngineCtx::from_backend_with_wake(client, &cfg, 86, Rc::new(MeshLockWake::new()?)) }
      },
    },
    &stop_rx,
    &source_rx,
    (
      move |core, engine, _| {
        let hand_rx = hand_rx.clone();
        let w1_done_tx = w1_done_tx.clone();
        let w1_done_rx = w1_done_rx.clone();
        let stop_at_tx = stop_at_tx.clone();
        async move {
          if core == 1 {
            let (mut session, _) =
              seed_table(&engine, "r15k1_het", "r15k1_het_db", "r15k1_het_t").await?;
            exec(&mut session, "INSERT INTO r15k1_het_t VALUES (1), (2)").await?;
            let _ = w1_done_tx.try_send(());
          } else if core == 2 {
            let stop_tx = hand_rx
              .recv()
              .await
              .map_err(|_| String::from("stop sender closed"))?;
            let _ = w1_done_rx.recv().await;
            // Drain strictly past the former 17s wall-clock limit while `stop` stays open.
            sleep(Duration::from_secs(18)).await;
            let _ = stop_at_tx.try_send(Instant::now());
            drop(stop_tx);
          }
          Ok(())
        }
      },
      move |core_idx| {
        let (obs_tx, client) = (obs_tx.clone(), hook_shared.clone());
        async move {
          let saw_usage = scan_pg_usage_nonempty(client).await?;
          let _ = obs_tx.try_send((core_idx, Instant::now(), saw_usage));
          Ok(())
        }
      },
    ),
  )?;

  let stop_dropped_at = stop_at_rx
    .try_recv()
    .map_err(|_| "worker 2 did not record stop timestamp")?;
  assert!(stop_dropped_at.duration_since(started) >= Duration::from_secs(18));

  let mut calls = [0usize; 3];
  let mut saw = [0usize; 3];
  let mut post_at: [Option<Instant>; 3] = [None, None, None];
  while let Ok((core_idx, at, saw_usage)) = obs_rx.try_recv() {
    if let Some(slot) = calls.get_mut(core_idx) {
      *slot += 1;
    }
    if saw_usage && let Some(slot) = saw.get_mut(core_idx) {
      *slot += 1;
    }
    if let Some(slot) = post_at.get_mut(core_idx) {
      *slot = Some(at);
    }
  }
  assert_eq!(calls, [1, 1, 1]);
  assert_eq!(saw, [1, 1, 1]);
  let core1_post = post_at[1].ok_or("missing core 1 post_flush_stop timestamp")?;
  assert!(
    core1_post >= stop_dropped_at,
    "core 1 post_flush_stop fired before sibling drained and stop closed"
  );
  Ok(())
}

#[test]
fn post_stop_abnormally_stalled_infra_still_hits_bounded_fallback() -> TestResult {
  let (stop_tx, stop_rx) = mpmc::null_async();
  drop(stop_tx);

  let cfg = AnyDbConfig {
    node_id: Some(87),
    worker_core_cnt: 2,
    usage_flush_interval_ms: 60_000,
    ..AnyDbConfig::default()
  };
  let shared = new_shared_client(&cfg)?;
  let plugin_set = PluginSet::new();
  let (_source_tx, source_rx) = mpmc::bounded_async::<CatalogInvalidation>(4);
  let (release_core0_tx, release_core0_rx) = mpmc::bounded_async::<()>(1);
  let (obs_tx, obs_rx) = mpmc::bounded_async::<(usize, Instant)>(16);
  let started = Instant::now();

  let res = run_topology_unpinned_with_boot_io_seeded_with_stop::<
    SharedMockClient,
    SharedCdcFeed,
    _,
    _,
    _,
    _,
    _,
    _,
  >(
    cfg,
    (CoreIoCtxCfg::new(), true),
    TopologyRuntime {
      plugin_set: &plugin_set,
      boot: move |cfg, core| {
        let client = shared.clone();
        let release_core0_rx = release_core0_rx.clone();
        async move {
          if core == 0 {
            let _ = release_core0_rx.recv().await;
            return Err(RuntimeError::Config(Box::new(String::from(
              "simulated stalled infra boot exit",
            ))));
          }
          let _ = (client, cfg);
          Err(RuntimeError::Config(Box::new(String::from(
            "fast worker boot exit",
          ))))
        }
      },
    },
    &stop_rx,
    &source_rx,
    (
      |_core, _engine, _| async move { Ok(()) },
      move |core_idx| {
        let obs_tx = obs_tx.clone();
        let release_core0_tx = release_core0_tx.clone();
        async move {
          let _ = obs_tx.try_send((core_idx, Instant::now()));
          if core_idx == 1 {
            let _ = release_core0_tx.try_send(());
          }
          Ok(())
        }
      },
    ),
  );
  assert!(res.is_err());

  let mut calls = [0usize; 3];
  let mut post_at: [Option<Instant>; 3] = [None, None, None];
  while let Ok((core_idx, at)) = obs_rx.try_recv() {
    if let Some(slot) = calls.get_mut(core_idx) {
      *slot += 1;
    }
    if let Some(slot) = post_at.get_mut(core_idx) {
      *slot = Some(at);
    }
  }
  assert_eq!(calls, [1, 1, 1]);
  let core1_elapsed = post_at[1]
    .ok_or("missing core 1 post_flush_stop timestamp")?
    .duration_since(started);
  assert!(
    core1_elapsed >= Duration::from_secs(16) && core1_elapsed < Duration::from_secs(21),
    "expected bounded post-stop fallback around 17s, got {core1_elapsed:?}"
  );
  Ok(())
}
