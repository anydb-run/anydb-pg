//! Regression tests for `UR3_11`: `replay_failed` in-flight exclusivity,
//! ordered retry-fence drain, and cancellation safety via `ReplayGuard`.
//!
//! Every assertion reads state that is observable from outside the tenant CDC
//! coordinator (`tenant_cdc_retry_len`, tenant row read ordering and the cached
//! tenant gate), so no test-only seam is needed on the production surface.

use hio::{Either, select, spawn_local};

use super::*;

/// Tenant row read count plus the `tid_b` gate state sampled while a replay is parked.
type OverlapObs = Rc<Cell<Option<(usize, bool)>>>;

/// Seeds tenants `a` and `b`, warms both gate slots, and returns their ids plus
/// the encoded tenant row of `a`.
async fn seed_tenant_pair(
  engine: &Rc<EngineCtx<CtrlKvStore>>,
  raw: &ScopedMemKvStore,
  tag: &str,
) -> Result<(TenantId, TenantId, Vec<u8>), Box<dyn error::Error>> {
  let (org_a, _db_a, _role_a) = engine
    .seed(
      &format!("{tag}_a"),
      &format!("{tag}_db_a"),
      "admin",
      TimeoutCeiling::default(),
    )
    .await?;
  let (org_b, _db_b, _role_b) = engine
    .seed(
      &format!("{tag}_b"),
      &format!("{tag}_db_b"),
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
  Ok((tid_a, tid_b, val_a))
}

/// Drives the instance into the `UR3_11` replay state: the worker is parked on
/// `tid_a@100` while `tid_b@200` stays pending in the FIFO queue, `tid_a@100`
/// fails into `retry_li`, and the resulting feed gap is consumed once so the next
/// feed batch reaches `replay_failed`.
async fn park_failed_tenant_a(
  instance: &mut CtrlInstance,
  ctrl: &TenantReadCtrl,
  tid_a: TenantId,
  tid_b: TenantId,
  val_a: &[u8],
) -> TestResult {
  ctrl.pause_next.set(true);
  push_batch(tenant_batch([tid_a.get()], val_a, Tso::new(100)));
  instance.infra_tick().await?;
  ctrl.hit_notify.notified().await;

  push_batch(tenant_batch([tid_b.get()], val_a, Tso::new(200)));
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
  // `CatalogFeed::next` consumes `gap_ts` and raises the gap, keeping `[tid_a@100]`.
  assert!(matches!(tick_err(instance).await?, AnydbError::Cdc(_)));
  assert_eq!(instance.tenant_cdc_retry_len(), (1, 1));
  Ok(())
}

#[test]
fn ur3_11_replay_failed_sets_in_flight_and_blocks_newer_pending_overtake() -> TestResult {
  BATCH_QUEUE.with(|q| q.borrow_mut().clear());
  Runtime::new()?.block_on(async {
    let (mut instance, ctrl, raw) = ctrl_instance(AnyDbConfig::default()).await?;
    let engine = instance.engine_handle();
    let (tid_a, tid_b, val_a) = seed_tenant_pair(&engine, &raw, "ur3_11").await?;
    let admin_plane = TenantPlane::new(raw)?;
    park_failed_tenant_a(&mut instance, &ctrl, tid_a, tid_b, &val_a).await?;

    // Mutate `tid_b` in KV so completing `tid_b@200` is externally observable.
    admin_plane
      .set_suspended(TenantId::ROOT, tid_b, true)
      .await?;

    // Fail one replay synchronously: `ReplayGuard::drop` re-queues `[tid_a@100]` and
    // fires `wake.notify_one()`, so the parked worker is runnable ahead of the next
    // tick and gets scheduled at that tick's first suspension point, the replay await.
    ctrl.fail_next.set(true);
    push_batch(empty_batch(Tso::new(140)));
    assert!(matches!(tick_err(&mut instance).await?, AnydbError::Cdc(_)));
    assert_eq!(instance.tenant_cdc_retry_len(), (1, 1));

    ctrl.read_seq.borrow_mut().clear();
    ctrl.fail_next.set(false);
    // Suspend `replay_failed(&[tid_a@100])` mid-apply; the woken worker must not
    // overtake the newer `tid_b@200` task.
    ctrl.pause_next.set(true);
    push_batch(empty_batch(Tso::new(150)));
    let seen_overlap: OverlapObs = Rc::new(Cell::new(None));
    let seen_clone = Rc::clone(&seen_overlap);
    let ctrl_obs = ctrl.clone();
    let engine_obs = Rc::clone(&engine);
    spawn_local(async move {
      ctrl_obs.hit_notify.notified().await;
      for _ in 0..64 {
        yield_now().await;
      }
      let reads = ctrl_obs.read_seq.borrow().len();
      let overtaken = engine_obs.tenant_plane().cached_gate(tid_b).suspended;
      seen_clone.set(Some((reads, overtaken)));
      ctrl_obs.resume_notify.notify_one();
    });
    instance.infra_tick().await?;

    assert_eq!(
      seen_overlap.get(),
      Some((1, false)),
      "a woken worker must not run pending ts=200 while replay_failed holds in_flight=true"
    );
    for _ in 0..256 {
      if engine.tenant_plane().cached_gate(tid_b).suspended {
        break;
      }
      yield_now().await;
    }
    assert!(engine.tenant_plane().cached_gate(tid_b).suspended);
    // `tid_a@100` replay reads 1..=2 first; only then may `tid_b@200` read 3..=4.
    assert_eq!(ctrl.read_seq.borrow().as_slice(), &[1, 2, 3, 4]);
    assert_eq!(instance.tenant_cdc_retry_len(), (0, 0));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn ur3_11_replay_drains_retry_fence_and_readmits_failed_tenant() -> TestResult {
  BATCH_QUEUE.with(|q| q.borrow_mut().clear());
  Runtime::new()?.block_on(async {
    let (mut instance, ctrl, raw) = ctrl_instance(AnyDbConfig::default()).await?;
    let engine = instance.engine_handle();
    let (tid_a, tid_b, val_a) = seed_tenant_pair(&engine, &raw, "ur3_11_wm").await?;
    let admin_plane = TenantPlane::new(raw)?;

    // Fail `tid_a@100`, then consume `gap_ts` via feed recovery while retaining it.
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

    // A second failing replay must keep exactly the same single fenced event.
    ctrl.fail_next.set(true);
    push_batch(empty_batch(Tso::new(120)));
    assert!(matches!(tick_err(&mut instance).await?, AnydbError::Cdc(_)));
    assert_eq!(instance.tenant_cdc_retry_len(), (1, 1));

    // Mutate `tid_b` in KV so the newer batch is observable once the fence drains.
    ctrl.fail_next.set(false);
    admin_plane
      .set_suspended(TenantId::ROOT, tid_b, true)
      .await?;
    ctrl.read_seq.borrow_mut().clear();

    // A successful replay empties the fence, then the newer `tid_b@200` batch applies.
    push_batch(tenant_batch([tid_b.get()], &val_a, Tso::new(200)));
    instance.infra_tick().await?;
    assert_eq!(instance.tenant_cdc_retry_len(), (0, 0));
    // The drained watermark must leave no stale gap behind on the following tick.
    push_batch(empty_batch(Tso::new(250)));
    instance.infra_tick().await?;
    assert_eq!(instance.tenant_cdc_retry_len(), (0, 0));
    for _ in 0..256 {
      if engine.tenant_plane().cached_gate(tid_b).suspended {
        break;
      }
      yield_now().await;
    }
    assert!(engine.tenant_plane().cached_gate(tid_b).suspended);
    // Replay of `tid_a@100` reads 1..=2 before the newer batch reads 3..=4.
    assert_eq!(ctrl.read_seq.borrow().as_slice(), &[1, 2, 3, 4]);

    // The drained fence must re-admit a later failure of the very same tenant.
    ctrl.fail_next.set(true);
    push_batch(tenant_batch([tid_a.get()], &val_a, Tso::new(300)));
    instance.infra_tick().await?;
    for _ in 0..128 {
      if instance.tenant_cdc_retry_len() == (1, 1) {
        break;
      }
      yield_now().await;
    }
    assert_eq!(instance.tenant_cdc_retry_len(), (1, 1));
    assert!(matches!(tick_err(&mut instance).await?, AnydbError::Cdc(_)));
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
    let (tid_a, tid_b, val_a) = seed_tenant_pair(&engine, &raw, "ur3_11_drop").await?;
    let admin_plane = TenantPlane::new(raw)?;
    park_failed_tenant_a(&mut instance, &ctrl, tid_a, tid_b, &val_a).await?;

    admin_plane
      .set_suspended(TenantId::ROOT, tid_b, true)
      .await?;

    // Drop `infra_tick` while `replay_failed(&[tid_a@100])` is suspended inside `apply_cdc`.
    ctrl.pause_next.set(true);
    push_batch(empty_batch(Tso::new(150)));
    let cancelled = matches!(
      select(instance.infra_tick(), ctrl.hit_notify.notified()).await,
      Either::Right(())
    );
    assert!(cancelled, "select must drop infra_tick mid-replay");

    // `ReplayGuard::drop` must restore `[tid_a@100]` at `ts=100` and wake the worker.
    assert_eq!(instance.tenant_cdc_retry_len(), (1, 1));
    for _ in 0..64 {
      yield_now().await;
    }
    assert_eq!(
      instance.tenant_cdc_retry_len(),
      (1, 1),
      "woken worker must keep `tid_b@200` behind the restored retry event"
    );
    assert!(
      !engine.tenant_plane().cached_gate(tid_b).suspended,
      "`tid_b@200` must not overtake the restored retry event"
    );

    // The next tick replays the restored event instead of stalling on a stale `in_flight`,
    // then the worker drains the pending `tid_b@200` task.
    push_batch(empty_batch(Tso::new(151)));
    let settled = select(instance.infra_tick(), async {
      for _ in 0..256 {
        yield_now().await;
      }
    })
    .await;
    assert!(
      matches!(settled, Either::Left(Ok(_))),
      "a dropped replay must release `in_flight` so the next tick replays it"
    );
    assert_eq!(instance.tenant_cdc_retry_len(), (0, 0));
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
