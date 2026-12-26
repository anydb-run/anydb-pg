//! Regression tests for `UR3_11`: `replay_failed` in-flight exclusivity,
//! `retry_ts` watermark preservation, and cancellation safety via `ReplayGuard`.

use anydb_cdc::tso_to_hlc;
use anydb_spi_kv::{CdcEvent, CdcOp};
use hio::{Either, select, spawn_local};

use super::*;

type OverlapObs = Rc<Cell<Option<(usize, bool)>>>;
type RetrySnapObs = Rc<Cell<Option<(usize, usize, u64, bool)>>>;

#[test]
fn ur3_11_replay_failed_sets_in_flight_and_blocks_newer_pending_overtake() -> TestResult {
  BATCH_QUEUE.with(|q| q.borrow_mut().clear());
  Runtime::new()?.block_on(async {
    let (mut instance, ctrl, raw) = ctrl_instance(AnyDbConfig::default()).await?;
    let engine = instance.engine_handle();
    let (org_a, _db_a, _role_a) = engine
      .seed(
        "ur3_11_a",
        "ur3_11_db_a",
        "admin",
        TimeoutCeiling::default(),
      )
      .await?;
    let (org_b, _db_b, _role_b) = engine
      .seed(
        "ur3_11_b",
        "ur3_11_db_b",
        "admin",
        TimeoutCeiling::default(),
      )
      .await?;
    let tid_a = TenantId::new(org_a.tenant_id).ok_or("zero tenant a")?;
    let tid_b = TenantId::new(org_b.tenant_id).ok_or("zero tenant b")?;
    engine.tenant_plane().load_gate(tid_a).await?;
    engine.tenant_plane().load_gate(tid_b).await?;
    let val_a = raw
      .get(&tenant_row_key(tid_a.get()), None, None)
      .await?
      .ok_or("seeded tenant a row")?;
    let admin_plane = TenantPlane::new(raw)?;

    // Park the worker on `tid_a@100` so `tid_b@200` queues into `st.pending`.
    ctrl.pause_next.set(true);
    push_batch(tenant_batch([tid_a.get()], &val_a, Tso::new(100)));
    instance.infra_tick().await?;
    ctrl.hit_notify.notified().await;

    push_batch(tenant_batch([tid_b.get()], &val_a, Tso::new(200)));
    instance.infra_tick().await?;

    // Inject failure on `tid_a@100` while `tid_b@200` stays queued in `pending`.
    ctrl.fail_next.set(true);
    ctrl.resume_notify.notify_one();
    for _ in 0..128 {
      if instance.tenant_cdc_retry_len() == (1, 1) {
        break;
      }
      yield_now().await;
    }
    assert_eq!(instance.tenant_cdc_retry_len(), (1, 1));

    // Consume `gap_ts` via `CatalogFeed::next` recovery while keeping `[tid_a@100]`.
    ctrl.fail_next.set(false);
    assert!(matches!(tick_err(&mut instance).await?, AnydbError::Cdc(_)));
    assert_eq!(instance.tenant_cdc_retry_len(), (1, 1));

    // Mutate `tid_b` in KV so completing `tid_b@200` is externally observable.
    admin_plane
      .set_suspended(TenantId::ROOT, tid_b, true)
      .await?;
    ctrl.read_seq.borrow_mut().clear();

    // Suspend `replay_failed(&[tid_a@100])` mid-apply; `worker` must not overtake `tid_b@200`.
    ctrl.pause_next.set(true);
    push_batch(empty_batch(Tso::new(150)));
    let obs = instance.tenant_cdc_retry_observer();
    let seen_overlap: OverlapObs = Rc::new(Cell::new(None));
    let seen_clone = Rc::clone(&seen_overlap);
    let ctrl_obs = ctrl.clone();
    spawn_local(async move {
      ctrl_obs.hit_notify.notified().await;
      for _ in 0..64 {
        yield_now().await;
      }
      let (_, _, _, in_flight) = obs();
      let reads = ctrl_obs.read_seq.borrow().len();
      seen_clone.set(Some((reads, in_flight)));
      ctrl_obs.resume_notify.notify_one();
    });
    instance.infra_tick().await?;

    assert_eq!(
      seen_overlap.get(),
      Some((1, true)),
      "worker must not execute pending ts=200 while replay_failed holds in_flight=true"
    );
    for _ in 0..256 {
      if engine.tenant_plane().cached_gate(tid_b).suspended {
        break;
      }
      yield_now().await;
    }
    assert!(engine.tenant_plane().cached_gate(tid_b).suspended);
    assert!(ctrl.read_seq.borrow().len() >= 2);
    assert!(!instance.tenant_cdc_retry_observer()().3);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn ur3_11_replay_success_preserves_new_retry_ts_and_events_queued_mid_await() -> TestResult {
  BATCH_QUEUE.with(|q| q.borrow_mut().clear());
  Runtime::new()?.block_on(async {
    let (mut instance, ctrl, raw) = ctrl_instance(AnyDbConfig::default()).await?;
    let engine = instance.engine_handle();
    let (org_a, _db_a, _role_a) = engine
      .seed(
        "ur3_11_wm_a",
        "ur3_11_wm_db_a",
        "admin",
        TimeoutCeiling::default(),
      )
      .await?;
    let (org_b, _db_b, _role_b) = engine
      .seed(
        "ur3_11_wm_b",
        "ur3_11_wm_db_b",
        "admin",
        TimeoutCeiling::default(),
      )
      .await?;
    let tid_a = TenantId::new(org_a.tenant_id).ok_or("zero tenant a")?;
    let tid_b = TenantId::new(org_b.tenant_id).ok_or("zero tenant b")?;
    engine.tenant_plane().load_gate(tid_a).await?;
    engine.tenant_plane().load_gate(tid_b).await?;
    let val_a = raw
      .get(&tenant_row_key(tid_a.get()), None, None)
      .await?
      .ok_or("seeded tenant a row")?;
    let admin_plane = TenantPlane::new(raw)?;

    // Fail `tid_a@100`, then clear `gap_ts` via feed recovery while retaining `[tid_a@100]`.
    ctrl.fail_next.set(true);
    push_batch(tenant_batch([tid_a.get()], &val_a, Tso::new(100)));
    instance.infra_tick().await?;
    for _ in 0..128 {
      if instance.tenant_cdc_retry_len() == (1, 1) {
        break;
      }
      yield_now().await;
    }
    assert_eq!(instance.tenant_cdc_retry_len(), (1, 1));
    ctrl.fail_next.set(false);
    assert!(matches!(tick_err(&mut instance).await?, AnydbError::Cdc(_)));

    // Mutate `tid_b` in KV so replaying `ev_b@200` on the subsequent tick is observable.
    admin_plane
      .set_suspended(TenantId::ROOT, tid_b, true)
      .await?;
    let ev_b = CdcEvent {
      commit_ts: tso_to_hlc(Tso::new(200)),
      seq: 0,
      txn_source: 0,
      op: CdcOp::Put,
      key: tenant_row_key(tid_b.get()),
      val: None,
    };

    // Pause `replay_failed(ts=100)`, push a new saturation retry at `ts=200`, then let `ts=100` succeed.
    ctrl.pause_next.set(true);
    push_batch(empty_batch(Tso::new(150)));
    let obs = instance.tenant_cdc_retry_observer();
    let obs_after = instance.tenant_cdc_retry_observer();
    let inject = instance.tenant_cdc_retry_injector();
    let ctrl_obs = ctrl.clone();
    let mid_state: RetrySnapObs = Rc::new(Cell::new(None));
    let mid_clone = Rc::clone(&mid_state);
    spawn_local(async move {
      ctrl_obs.hit_notify.notified().await;
      let _ = inject(200, vec![ev_b], true);
      mid_clone.set(Some(obs()));
      ctrl_obs.resume_notify.notify_one();
    });
    instance.infra_tick().await?;

    assert_eq!(mid_state.get(), Some((1, 1, 200, true)));
    assert_eq!(
      obs_after(),
      (1, 1, 200, false),
      "old ts=100 Ok(()) must not clear retry_ts=200 or lose events added mid-replay"
    );
    // `gap_ts = Some(200)` must also remain intact until the next replay consumes it.
    assert!(matches!(tick_err(&mut instance).await?, AnydbError::Cdc(_)));
    push_batch(empty_batch(Tso::new(250)));
    instance.infra_tick().await?;
    assert_eq!(obs_after(), (0, 0, 0, false));
    assert!(engine.tenant_plane().cached_gate(tid_b).suspended);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn ur3_11_dropping_replay_failed_resets_in_flight_and_restores_events() -> TestResult {
  BATCH_QUEUE.with(|q| q.borrow_mut().clear());
  Runtime::new()?.block_on(async {
    let (mut instance, ctrl, raw) = ctrl_instance(AnyDbConfig::default()).await?;
    let engine = instance.engine_handle();
    let (org_a, _db_a, _role_a) = engine
      .seed(
        "ur3_11_drop_a",
        "ur3_11_drop_db_a",
        "admin",
        TimeoutCeiling::default(),
      )
      .await?;
    let (org_b, _db_b, _role_b) = engine
      .seed(
        "ur3_11_drop_b",
        "ur3_11_drop_db_b",
        "admin",
        TimeoutCeiling::default(),
      )
      .await?;
    let tid_a = TenantId::new(org_a.tenant_id).ok_or("zero tenant a")?;
    let tid_b = TenantId::new(org_b.tenant_id).ok_or("zero tenant b")?;
    engine.tenant_plane().load_gate(tid_a).await?;
    engine.tenant_plane().load_gate(tid_b).await?;
    let val_a = raw
      .get(&tenant_row_key(tid_a.get()), None, None)
      .await?
      .ok_or("seeded tenant a row")?;
    let admin_plane = TenantPlane::new(raw)?;

    // Park worker on `tid_a@100`, enqueue `tid_b@200`, and fail `tid_a@100`.
    ctrl.pause_next.set(true);
    push_batch(tenant_batch([tid_a.get()], &val_a, Tso::new(100)));
    instance.infra_tick().await?;
    ctrl.hit_notify.notified().await;

    push_batch(tenant_batch([tid_b.get()], &val_a, Tso::new(200)));
    instance.infra_tick().await?;

    ctrl.fail_next.set(true);
    ctrl.resume_notify.notify_one();
    for _ in 0..128 {
      if instance.tenant_cdc_retry_len() == (1, 1) {
        break;
      }
      yield_now().await;
    }
    assert_eq!(instance.tenant_cdc_retry_len(), (1, 1));
    ctrl.fail_next.set(false);
    assert!(matches!(tick_err(&mut instance).await?, AnydbError::Cdc(_)));

    admin_plane
      .set_suspended(TenantId::ROOT, tid_b, true)
      .await?;

    // Drop `infra_tick` while `replay_failed(&[tid_a@100])` is suspended inside `apply_cdc`.
    ctrl.pause_next.set(true);
    push_batch(empty_batch(Tso::new(150)));
    let obs = instance.tenant_cdc_retry_observer();
    let cancelled = matches!(
      select(instance.infra_tick(), ctrl.hit_notify.notified()).await,
      Either::Right(())
    );
    assert!(cancelled, "select must drop infra_tick mid-replay");

    // `ReplayGuard` must clear `in_flight` and restore `[tid_a@100]` at `ts=100`.
    assert_eq!(obs(), (1, 1, 100, false));

    // Even when woken, worker must keep `tid_b@200` behind restored `retry_li`.
    ctrl.resume_notify.notify_one();
    for _ in 0..64 {
      yield_now().await;
    }
    assert!(!engine.tenant_plane().cached_gate(tid_b).suspended);

    // Subsequent `infra_tick` completes without deadlocking on `in_flight`, then drains `tid_b@200`.
    push_batch(empty_batch(Tso::new(151)));
    instance.infra_tick().await?;
    assert_eq!(obs(), (0, 0, 0, false));
    for _ in 0..256 {
      if engine.tenant_plane().cached_gate(tid_b).suspended {
        break;
      }
      yield_now().await;
    }
    assert!(engine.tenant_plane().cached_gate(tid_b).suspended);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
