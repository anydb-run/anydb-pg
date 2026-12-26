//! Ordered FIFO coordinator and retry fence for per-instance tenant CDC apply.

use core::{cell::RefCell, mem::take, result::Result as CoreResult};
use std::{
  collections::VecDeque,
  rc::{Rc, Weak},
};

use anydb_base::Tso;
use anydb_spi_kv::{CdcEvent, KvStore};
use hio::{Either, select, try_spawn_local};
use hio_sync::{AbortSource, AbortToken, Notify};
use ihash::HashSet;

use crate::engine::{EngineCtx, RuntimeInvalidation};

const TENANT_CDC_QUEUE_CAP: usize = 64;
const TENANT_CDC_TASK_TENANT_CAP: usize = 64;
/// Hard cap of the tenant CDC retry buffer, in events and distinct tenants.
pub(super) const TENANT_CDC_RETRY_CAP: usize = TENANT_CDC_QUEUE_CAP * TENANT_CDC_TASK_TENANT_CAP;

struct TenantCdcTask {
  max_ts: Tso,
  tenant_set: HashSet<u64>,
  event_li: Vec<CdcEvent>,
}

#[derive(Default)]
pub(super) struct TenantCdcQueue {
  pending: VecDeque<TenantCdcTask>,
  pub(super) in_flight: bool,
  pub(super) retry_set: HashSet<u64>,
  pub(super) retry_li: Vec<CdcEvent>,
  pub(super) retry_ts: Tso,
  pub(super) gap_ts: Option<Tso>,
}

impl TenantCdcQueue {
  /// Appends retry events inside [`TENANT_CDC_RETRY_CAP`], dropping the rest
  /// and reporting saturation so the caller recovers from the CDC checkpoint.
  pub(super) fn push_retry(&mut self, ts: Tso, event_li: Vec<CdcEvent>, set_gap: bool) -> bool {
    let mut saturated = false;
    for ev in event_li {
      let Some((org_id, ..)) = RuntimeInvalidation::parse_colocated_row_key(ev.key.as_slice())
      else {
        continue;
      };
      if self.retry_li.len() >= TENANT_CDC_RETRY_CAP && !self.retry_set.contains(&org_id.get()) {
        saturated = true;
        break;
      }
      if self.retry_set.insert(org_id.get()) {
        self.retry_li.push(ev);
      }
    }
    self.retry_ts = self.retry_ts.max(ts);
    if saturated {
      log::warn!(
        "anydb: tenant CDC retry buffer fenced at {} events, ts {}",
        TENANT_CDC_RETRY_CAP,
        ts.get()
      );
    }
    if saturated || set_gap {
      self.gap_ts = Some(self.gap_ts.map_or(ts, |cur| cur.max(ts)));
    }
    saturated
  }
}

/// Re-queues `(tenant, event)` pairs rejected by the FIFO queue or its worker.
fn retry_pending_events(st: &mut TenantCdcQueue, max_ts: Tso, events: Vec<(u64, CdcEvent)>) {
  let ev_li: Vec<CdcEvent> = events.into_iter().map(|(_, ev)| ev).collect();
  st.push_retry(max_ts, ev_li, false);
}

/// Releases `in_flight` and restores uncompleted replay events if the future is dropped.
struct ReplayGuard<'a> {
  state: &'a TenantCdcState,
  retry_ts: Tso,
  ev_li: Vec<CdcEvent>,
}

impl Drop for ReplayGuard<'_> {
  fn drop(&mut self) {
    let ev_li = take(&mut self.ev_li);
    let mut st = self.state.queue.borrow_mut();
    st.in_flight = false;
    if !ev_li.is_empty() {
      st.push_retry(self.retry_ts, ev_li, false);
    }
    drop(st);
    self.state.idle_notify.notify_waiter_li();
    self.state.wake.notify_one();
  }
}

/// Instance-owned bounded FIFO coordinator for ordered `TenantPlane::apply_cdc`.
pub(crate) struct TenantCdcState {
  pub(super) queue: Rc<RefCell<TenantCdcQueue>>,
  wake: Rc<Notify>,
  idle_notify: Rc<Notify>,
  feed_wake: Rc<Notify>,
  worker_abort: AbortSource,
  worker_started: bool,
}

impl Drop for TenantCdcState {
  fn drop(&mut self) {
    self.shutdown();
  }
}

impl TenantCdcState {
  pub(super) fn new(feed_wake: Rc<Notify>) -> Self {
    Self {
      queue: Rc::new(RefCell::new(TenantCdcQueue::default())),
      wake: Rc::new(Notify::new()),
      idle_notify: Rc::new(Notify::new()),
      feed_wake,
      worker_abort: AbortSource::new(),
      worker_started: false,
    }
  }

  pub(super) fn shutdown(&mut self) {
    self.worker_abort.abort();
    self.wake.notify_waiter_li();
    self.idle_notify.notify_waiter_li();
  }

  pub(super) async fn replay_failed<B: KvStore + Clone + 'static>(
    &self,
    engine: &Rc<EngineCtx<B>>,
  ) -> CoreResult<(), Tso> {
    let stop = self.worker_abort.token();
    if self.queue.borrow().retry_li.is_empty() {
      return Ok(());
    }
    while self.queue.borrow().in_flight && !stop.is_aborted() {
      self.idle_notify.notified().await;
    }
    if stop.is_aborted() {
      return Err(self.queue.borrow().retry_ts);
    }
    let (ev_li, retry_ts) = {
      let mut st = self.queue.borrow_mut();
      if st.retry_li.is_empty() {
        return Ok(());
      }
      st.in_flight = true;
      st.retry_set.clear();
      (take(&mut st.retry_li), st.retry_ts)
    };
    let mut guard = ReplayGuard {
      state: self,
      retry_ts,
      ev_li,
    };
    let res = engine.tenant_plane().apply_cdc(&guard.ev_li).await;
    match res {
      Err(err) => {
        log::warn!(
          "anydb: tenant CDC replay failed at ts {}: {err}",
          retry_ts.get()
        );
        // Keep `ev_li` so `ReplayGuard::drop` is the single backfill path for
        // both a failed and a cancelled replay.
        Err(retry_ts)
      }
      Ok(_) => {
        {
          let mut st = self.queue.borrow_mut();
          if st.retry_li.is_empty() {
            st.retry_ts = Tso::ZERO;
            if st.gap_ts.is_some_and(|gap_ts| gap_ts <= retry_ts) {
              st.gap_ts = None;
            }
          } else if st.retry_ts > retry_ts && st.gap_ts.is_some_and(|gap_ts| gap_ts <= retry_ts) {
            st.gap_ts = None;
          }
        }
        // Applied events must not be re-queued when the guard drops.
        let _ = take(&mut guard.ev_li);
        drop(guard);
        Ok(())
      }
    }
  }

  pub(super) fn enqueue<B: KvStore + Clone + 'static>(
    &mut self,
    engine: &Rc<EngineCtx<B>>,
    max_ts: Tso,
    events: Vec<(u64, CdcEvent)>,
  ) -> CoreResult<(), Tso> {
    if !self.worker_started {
      let token = self.worker_abort.token();
      if token.is_aborted()
        || try_spawn_local(run_tenant_cdc_worker(
          Rc::downgrade(engine),
          Rc::downgrade(&self.queue),
          Rc::clone(&self.wake),
          Rc::clone(&self.idle_notify),
          Rc::clone(&self.feed_wake),
          token,
        ))
        .is_err()
      {
        log::error!(
          "anydb: tenant CDC worker unavailable, fencing ts {}",
          max_ts.get()
        );
        retry_pending_events(&mut self.queue.borrow_mut(), max_ts, events);
        return Err(max_ts);
      }
      self.worker_started = true;
    }

    let mut st = self.queue.borrow_mut();
    if let Some(existing) = st.pending.back_mut()
      && existing.tenant_set.len() < TENANT_CDC_TASK_TENANT_CAP
    {
      existing.max_ts = existing.max_ts.max(max_ts);
      for (tid, ev) in events {
        if existing.tenant_set.insert(tid) {
          existing.event_li.push(ev);
        }
      }
      self.wake.notify_one();
      return Ok(());
    }

    if st.pending.len() >= TENANT_CDC_QUEUE_CAP {
      log::error!(
        "anydb: tenant CDC FIFO queue saturated at {} tasks, fencing ts {}",
        st.pending.len(),
        max_ts.get()
      );
      retry_pending_events(&mut st, max_ts, events);
      return Err(max_ts);
    }

    let mut tenant_set = HashSet::default();
    let mut event_li = Vec::with_capacity(events.len());
    for (tid, ev) in events {
      if tenant_set.insert(tid) {
        event_li.push(ev);
      }
    }
    st.pending.push_back(TenantCdcTask {
      max_ts,
      tenant_set,
      event_li,
    });
    self.wake.notify_one();
    Ok(())
  }
}

async fn run_tenant_cdc_worker<B: KvStore + Clone + 'static>(
  engine: Weak<EngineCtx<B>>,
  queue: Weak<RefCell<TenantCdcQueue>>,
  wake: Rc<Notify>,
  idle_notify: Rc<Notify>,
  feed_wake: Rc<Notify>,
  stop: AbortToken,
) {
  while !stop.is_aborted() {
    let next = {
      let Some(queue_rc) = queue.upgrade() else {
        break;
      };
      let mut st = queue_rc.borrow_mut();
      if st.in_flight || st.gap_ts.is_some() || !st.retry_li.is_empty() {
        None
      } else if let Some(task) = st.pending.pop_front() {
        st.in_flight = true;
        Some(task)
      } else {
        None
      }
    };
    let Some(task) = next else {
      match select(wake.notified(), stop.aborted()).await {
        Either::Left(()) => continue,
        Either::Right(()) => break,
      }
    };
    let apply_res = match engine.upgrade() {
      Some(engine_rc) => {
        let plane = engine_rc.tenant_plane();
        match select(plane.apply_cdc(&task.event_li), stop.aborted()).await {
          Either::Left(res) => Some(res),
          Either::Right(()) => None,
        }
      }
      None => {
        if let Some(queue_rc) = queue.upgrade() {
          queue_rc.borrow_mut().in_flight = false;
          idle_notify.notify_waiter_li();
        }
        break;
      }
    };
    let Some(queue_rc) = queue.upgrade() else {
      break;
    };
    let mut st = queue_rc.borrow_mut();
    st.in_flight = false;
    match apply_res {
      None => {
        idle_notify.notify_waiter_li();
        break;
      }
      Some(Ok(_)) => {
        idle_notify.notify_waiter_li();
      }
      Some(Err(err)) => {
        log::error!(
          "anydb: ordered tenant CDC apply failed at ts {}: {err}",
          task.max_ts.get()
        );
        st.push_retry(task.max_ts, task.event_li, true);
        feed_wake.notify_one();
        idle_notify.notify_waiter_li();
      }
    }
  }
}
