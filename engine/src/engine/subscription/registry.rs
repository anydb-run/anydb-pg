//! Per-core subscription run registry and worker coordination helpers.

use core::{any::Any, cell::Cell, time::Duration};
use std::{
  rc::{Rc, Weak},
  time::Instant,
};

use anydb_base::DatabaseId;
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::SessionIdentity;
use hio_exec::timeout;
use hio_sync::{Notified, Notify};
use hipstr::LocalHipStr;

use super::*;

/// Maximum time a stale or dropped subscription worker may take to unwind
/// when no tighter caller deadline is supplied.
const DEFAULT_STOP_WAIT: Duration = Duration::from_secs(5);

pub(super) struct EngineRegistration {
  pub(super) weak: Weak<dyn Any>,
  pub(super) auth_li: HashMap<(OrgId, DatabaseId), SessionIdentity>,
}

/// Single-core completion signal that wakes every waiter immediately on worker exit.
pub(crate) struct DoneSignal {
  done: Cell<bool>,
  wake: Notify,
}

impl DoneSignal {
  fn new() -> Self {
    Self {
      done: Cell::new(false),
      wake: Notify::new(),
    }
  }

  /// Marks the worker finished and wakes all waiters in the same turn.
  pub(super) fn mark_done(&self) {
    self.done.set(true);
    self.wake.notify_waiter_li();
  }

  fn is_done(&self) -> bool {
    self.done.get()
  }

  fn notified(&self) -> Notified<'_> {
    self.wake.notified()
  }
}

pub(crate) type DoneFlag = Rc<DoneSignal>;
type RunDoneMap = HashMap<u64, DoneFlag>;
type AbortMapRegistry = Vec<(usize, Weak<RefCell<SubAbortMap>>)>;
pub(super) type EngineLookup<B> = (Option<Rc<EngineCtx<B>>>, Option<SessionIdentity>);
pub(super) type StoppedRuns = (Vec<u32>, Vec<DoneFlag>);
pub(super) type LaunchTarget<'a> = (OrgId, DatabaseId, &'a SubscriptionEntry);
pub(super) type WorkerRun = (u64, AbortToken, DoneFlag);

thread_local! {
  static NEXT_SUB_RUN_SEQ: Cell<u32> = const { Cell::new(0) };
  pub(super) static SUB_RUN_DONE: RefCell<RunDoneMap> =
    RefCell::new(HashMap::default());
  pub(super) static SUB_ENGINE_REG: RefCell<HashMap<usize, EngineRegistration>> =
    RefCell::new(HashMap::default());
  static SUB_ABORT_MAPS: RefCell<AbortMapRegistry> =
    const { RefCell::new(Vec::new()) };
}

pub(super) fn register_engine_rc<B: KvStore + Clone + 'static>(
  engine_rc: &Rc<EngineCtx<B>>,
  auth: &SessionIdentity,
) {
  let key = engine_key_of(engine_rc.as_ref());
  let erased: Rc<dyn Any> = engine_rc.clone();
  let weak = Rc::downgrade(&erased);
  SUB_ENGINE_REG.with(|reg| {
    let mut reg = reg.borrow_mut();
    reg.retain(|_, entry| entry.weak.strong_count() > 0);
    let entry = reg.entry(key).or_insert_with(|| EngineRegistration {
      weak: weak.clone(),
      auth_li: HashMap::default(),
    });
    entry.weak = weak;
    let auth_key = (
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
    );
    entry.auth_li.insert(auth_key, auth.clone());
  });
}

pub(super) fn lookup_engine_rc<B: KvStore + Clone + 'static>(
  engine_key: usize,
  org_id: OrgId,
  db_id: DatabaseId,
) -> EngineLookup<B> {
  SUB_ENGINE_REG.with(|reg| {
    let mut reg = reg.borrow_mut();
    let Some(entry) = reg.get(&engine_key) else {
      return (None, None);
    };
    let Some(any) = entry.weak.upgrade() else {
      reg.remove(&engine_key);
      return (None, None);
    };
    let Ok(engine_rc) = any.downcast::<EngineCtx<B>>() else {
      return (None, None);
    };
    let auth = entry.auth_li.get(&(org_id, db_id)).cloned();
    (Some(engine_rc), auth)
  })
}

pub(super) fn register_abort_map<B: KvStore + Clone + 'static>(engine: &EngineCtx<B>) {
  let engine_key = engine_key_of(engine);
  let map = Rc::clone(&engine.cluster.sub_abort);
  SUB_ABORT_MAPS.with(|reg| {
    let mut reg = reg.borrow_mut();
    reg.retain(|(_, existing)| existing.strong_count() > 0);
    if reg.iter().any(|(key, existing)| {
      *key == engine_key && existing.upgrade().is_some_and(|m| Rc::ptr_eq(&m, &map))
    }) {
      return;
    }
    reg.push((engine_key, Rc::downgrade(&map)));
  });
}

pub(super) fn stop_registered_workers<F>(mut matches: F) -> Vec<DoneFlag>
where
  F: FnMut(OrgId, DatabaseId, &str, u32) -> bool,
{
  let mut map_li = Vec::new();
  SUB_ABORT_MAPS.with(|reg| {
    reg.borrow_mut().retain(|(_, weak)| {
      let Some(map) = weak.upgrade() else {
        return false;
      };
      map_li.push(map);
      true
    });
  });
  let mut done_li = Vec::new();
  for map in map_li {
    let removed: Vec<(u64, AbortSource)> = {
      let mut map = map.borrow_mut();
      let keys: Vec<_> = map
        .iter()
        .filter(|(key, (run_id, _))| {
          matches(key.0, key.1, key.2.as_str(), subscription_run_oid(*run_id))
        })
        .map(|(key, _)| key.clone())
        .collect();
      keys
        .into_iter()
        .filter_map(|key| map.remove(&key))
        .collect()
    };
    for (run_id, source) in removed {
      source.abort();
      if let Some(done) = SUB_RUN_DONE.with(|done_map| done_map.borrow().get(&run_id).cloned()) {
        done_li.push(done);
      }
    }
  }
  done_li
}

pub(super) fn cleanup_engine_registries(engine_key: usize) {
  SUB_ENGINE_REG.with(|reg| reg.borrow_mut().remove(&engine_key));
  SUB_ABORT_MAPS.with(|reg| {
    let mut reg = reg.borrow_mut();
    reg.retain(|(key, weak)| *key != engine_key && weak.strong_count() > 0);
  });
}

/// Packs one subscription generation and run sequence into a registration id.
fn next_sub_run_id(pg_oid: u32) -> u64 {
  let seq = NEXT_SUB_RUN_SEQ.with(|cell| {
    let next = cell.get().wrapping_add(1).max(1);
    cell.set(next);
    next
  });
  (u64::from(pg_oid) << 32) | u64::from(seq)
}

/// Generation stored in the high half of a worker registration id.
pub(super) fn subscription_run_oid(run_id: u64) -> u32 {
  (run_id >> 32) as u32
}

/// Per-core lease owner base derived from node and worker core ids.
pub(super) fn subscription_owner_raw(
  engine: &EngineCtx<impl KvStore + Clone + 'static>,
) -> [u8; 16] {
  let mut raw = engine.node_owner_raw();
  let core_id = u32::try_from(engine.cluster.core_id.get()).unwrap_or(u32::MAX);
  raw[4..8].copy_from_slice(&core_id.to_be_bytes());
  raw
}

/// Registers one worker generation in the local abort map.
pub(super) fn register_in_map(
  map: &Rc<RefCell<SubAbortMap>>,
  org_id: OrgId,
  db_id: DatabaseId,
  pg_oid: u32,
  name: &str,
) -> (u64, AbortToken, DoneFlag) {
  let key = (org_id, db_id, LocalHipStr::from(name));
  let mut map = map.borrow_mut();
  if let Some((_, prev)) = map.remove(&key) {
    prev.abort();
  }
  let run_id = next_sub_run_id(pg_oid);
  let source = AbortSource::new();
  let token = source.token();
  let done = Rc::new(DoneSignal::new());
  SUB_RUN_DONE.with(|done_map| {
    done_map.borrow_mut().insert(run_id, Rc::clone(&done));
  });
  map.insert(key, (run_id, source));
  (run_id, token, done)
}

/// Waits until one aborted local subscription worker has observed its stop and
/// left its transaction/cleanup paths.
pub(super) async fn wait_worker_done(done: &DoneFlag, budget: TimeoutBudget) -> Result<()> {
  let start = Instant::now();
  let max_wait = budget
    .remaining_dur(start)
    .map_or(DEFAULT_STOP_WAIT, |rem| rem.min(DEFAULT_STOP_WAIT));
  loop {
    if done.is_done() {
      return Ok(());
    }
    let mut notified = core::pin::pin!(done.notified());
    let _ = notified.as_mut().enable();
    if done.is_done() {
      return Ok(());
    }
    let now = Instant::now();
    let elapsed = now.saturating_duration_since(start);
    if budget.expired_kind(now).is_some() || elapsed >= max_wait {
      return Err(Error::Config(Box::new(String::from(
        "timed out waiting for subscription worker to stop",
      ))));
    }
    let rem = max_wait.saturating_sub(elapsed);
    let _ = timeout(rem, notified).await;
  }
}
