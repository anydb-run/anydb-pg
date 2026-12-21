//! Distributed inbound subscription ownership and lifecycle coordination.

use core::{cell::Cell, time::Duration};
use std::{rc::Rc, time::Instant};

use anydb_autoid::{SysIdAllocator, TiKvAutoIdStore};
use anydb_base::{KeyRange, LeaseOwnerId};
use anydb_catalog::Catalog;
use anydb_engine_spi::SessionIdentity;
use anydb_exec::AutoIdCache;
use anydb_kv::KvClient;
use hio::spawn_local;
use hipstr::LocalHipStr;

use super::*;
use crate::{catalog_store::load_schema_point, sql::pinned, tier2::Tier2State};

/// Marker suffix of one subscription's durable undetermined-commit record.
///
/// Mirrors the sink key layout so dropping a subscription removes the whole
/// state family even when the original worker is already gone.
const PENDING_COMMIT_SUFFIX: &[u8] = b"pend";
/// Marker suffix prefix of one subscription's initial-copy cursor rows.
const COPY_CURSOR_SUFFIX: &[u8] = b"copy";
/// Maximum number of rows deleted by one subscription-state cleanup batch.
const CLEANUP_SCAN_LIMIT: u32 = 1_024;

thread_local! {
  /// Monotonic run sequence packed into every worker registration id.
  static NEXT_SUB_RUN_SEQ: Cell<u32> = const { Cell::new(0) };
  /// Completion flags of live local subscription workers keyed by run id.
  static SUB_RUN_DONE: RefCell<HashMap<u64, Rc<Cell<bool>>>> =
    RefCell::new(HashMap::default());
  /// Latest storage-reconciliation generation per engine scope and database.
  static SUB_RECONCILE_GEN: RefCell<HashMap<([u8; 16], OrgId, DatabaseId), u64>> =
    RefCell::new(HashMap::default());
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
fn subscription_run_oid(run_id: u64) -> u32 {
  (run_id >> 32) as u32
}

/// Per-core lease owner base derived from node and worker core ids.
fn subscription_owner_raw(engine: &EngineCtx<impl KvClient>) -> [u8; 16] {
  let mut raw = engine.node_owner_raw();
  let core_id = u32::try_from(engine.cluster.core_id.get()).unwrap_or(u32::MAX);
  raw[4..8].copy_from_slice(&core_id.to_be_bytes());
  raw
}

/// Registers one worker generation in the local abort map.
fn register_in_map(
  map: &Rc<RefCell<SubAbortMap>>,
  org_id: OrgId,
  db_id: DatabaseId,
  pg_oid: u32,
  name: &str,
) -> (u64, AbortToken, Rc<Cell<bool>>) {
  let key = (org_id, db_id, LocalHipStr::from(name));
  let mut map = map.borrow_mut();
  if let Some((_, prev)) = map.remove(&key) {
    prev.abort();
  }
  let run_id = next_sub_run_id(pg_oid);
  let source = AbortSource::new();
  let token = source.token();
  let done = Rc::new(Cell::new(false));
  SUB_RUN_DONE.with(|done_map| {
    done_map.borrow_mut().insert(run_id, Rc::clone(&done));
  });
  map.insert(key, (run_id, source));
  (run_id, token, done)
}

/// Waits until one aborted local subscription worker has observed its stop and
/// left its transaction/cleanup paths.
async fn wait_worker_done(done: &Rc<Cell<bool>>, budget: TimeoutBudget) -> Result<()> {
  for _ in 0..5_000 {
    if done.get() {
      return Ok(());
    }
    if budget.expired_kind(Instant::now()).is_some() {
      return Err(Error::Config(Box::new(String::from(
        "timed out waiting for subscription worker to stop",
      ))));
    }
    hio::yield_now().await;
    hio::time::sleep(Duration::from_millis(1)).await;
  }
  if done.get() {
    Ok(())
  } else {
    Err(Error::Config(Box::new(String::from(
      "timed out waiting for subscription worker to stop",
    ))))
  }
}

/// Owned handles needed to launch and reconcile inbound subscription workers.
///
/// The handles let CDC invalidation tasks coordinate workers asynchronously
/// without keeping a strong `EngineCtx` or creating a second engine.
struct SubscriptionHandles<B: KvClient> {
  backend: B,
  catalog: Rc<Catalog<B>>,
  dir: Rc<RefCell<OrgCatalog>>,
  auto_id: Rc<AutoIdCache<B>>,
  sys_id: Rc<SysIdAllocator<TiKvAutoIdStore<B>>>,
  tier2: Tier2State<B>,
  sub_abort: Rc<RefCell<SubAbortMap>>,
  owner_base: [u8; 16],
}

impl<B: KvClient> SubscriptionHandles<B> {
  fn from_engine(engine: &EngineCtx<B>) -> Self {
    Self {
      backend: engine.backend.clone(),
      catalog: Rc::clone(&engine.catalog.kv),
      dir: Rc::clone(&engine.catalog.dir),
      auto_id: Rc::clone(&engine.catalog.auto_id),
      sys_id: Rc::clone(&engine.catalog.sys_id),
      tier2: engine.tier2.clone_repl_handle(),
      sub_abort: Rc::clone(&engine.cluster.sub_abort),
      owner_base: subscription_owner_raw(engine),
    }
  }

  /// Builds a distinct KV lease owner for one worker run.
  ///
  /// The low core/node identity keeps reaper attribution, while the random
  /// high word makes every run a new lease generation so an old worker can
  /// never renew or release a successor's lease.
  fn owner_for_run(&self, run_id: u64) -> LeaseOwnerId {
    let mut raw = self.owner_base;
    let high = anydb_pg_proto::random_nonce().map_or_else(
      |_| run_id.to_be_bytes(),
      |nonce| {
        let mut bytes = [0_u8; 8];
        bytes.copy_from_slice(&nonce[..8]);
        bytes
      },
    );
    raw[8..16].copy_from_slice(&high);
    LeaseOwnerId::new(raw)
  }

  fn next_reconcile_gen(&self, org_id: OrgId, db_id: DatabaseId) -> u64 {
    let key = (self.owner_base, org_id, db_id);
    SUB_RECONCILE_GEN.with(|map| {
      let mut map = map.borrow_mut();
      let next = map.get(&key).copied().unwrap_or(0).saturating_add(1);
      map.insert(key, next);
      next
    })
  }

  fn is_reconcile_current(&self, org_id: OrgId, db_id: DatabaseId, generation: u64) -> bool {
    let key = (self.owner_base, org_id, db_id);
    SUB_RECONCILE_GEN.with(|map| map.borrow().get(&key).copied() == Some(generation))
  }

  fn is_running(&self, org_id: OrgId, db_id: DatabaseId, entry: &SubscriptionEntry) -> bool {
    let key = (org_id, db_id, LocalHipStr::from(entry.name.as_str()));
    self
      .sub_abort
      .borrow()
      .get(&key)
      .is_some_and(|(id, _)| subscription_run_oid(*id) == entry.pg_oid)
  }

  fn launch_registered(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    entry: &SubscriptionEntry,
    run_id: u64,
    abort: AbortToken,
    done: Rc<Cell<bool>>,
    engine_rc: Option<Rc<EngineCtx<B>>>,
    auth: Option<SessionIdentity>,
  ) {
    let weak_sub = Rc::downgrade(&self.sub_abort);
    let owner_id = self.owner_for_run(run_id);
    let on_exit: Rc<dyn Fn(u64)> = Rc::new(move |run_id| {
      done.set(true);
      SUB_RUN_DONE.with(|done_map| {
        done_map.borrow_mut().remove(&run_id);
      });
      if let Some(map) = weak_sub.upgrade() {
        let mut map = map.borrow_mut();
        let stale_li: Vec<_> = map
          .iter()
          .filter_map(|(key, (id, _))| (*id == run_id).then_some(key.clone()))
          .collect();
        for key in stale_li {
          map.remove(&key);
        }
      }
    });
    crate::repl_sub::spawn_subscription(
      self.backend.clone(),
      Rc::clone(&self.catalog),
      Rc::clone(&self.dir),
      Rc::clone(&self.auto_id),
      Rc::clone(&self.sys_id),
      self.tier2.clone_repl_handle(),
      owner_id,
      org_id,
      db_id,
      entry.clone(),
      run_id,
      abort,
      on_exit,
      engine_rc,
      auth,
    );
  }

  fn launch(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    entry: &SubscriptionEntry,
    engine_rc: Option<Rc<EngineCtx<B>>>,
    auth: Option<SessionIdentity>,
  ) {
    let (run_id, abort, done) =
      register_in_map(&self.sub_abort, org_id, db_id, entry.pg_oid, &entry.name);
    self.launch_registered(org_id, db_id, entry, run_id, abort, done, engine_rc, auth);
  }

  /// Stops workers of one database whose generation disappeared or disabled,
  /// returning the dropped generations whose durable state must be removed.
  fn stop_stale_runs(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    entries: &[SubscriptionEntry],
  ) -> (Vec<u32>, Vec<Rc<Cell<bool>>>) {
    let candidates: Vec<_> = {
      let map = self.sub_abort.borrow();
      map
        .iter()
        .filter_map(|((org, db, name), (id, _))| {
          if *org != org_id || *db != db_id {
            return None;
          }
          let pg_oid = subscription_run_oid(*id);
          let enabled = entries.iter().any(|entry| {
            entry.enabled && entry.pg_oid == pg_oid && entry.name.as_str() == name.as_str()
          });
          (!enabled).then(|| (org_id, db_id, name.clone(), *id, pg_oid))
        })
        .collect()
    };
    let mut dropped_li = Vec::new();
    let mut done_li = Vec::new();
    if candidates.is_empty() {
      return (dropped_li, done_li);
    }
    let mut map = self.sub_abort.borrow_mut();
    for (org_id, db_id, name, id, pg_oid) in candidates {
      let key = (org_id, db_id, name.clone());
      if map.get(&key).is_some_and(|(current, _)| *current == id)
        && let Some((_, source)) = map.remove(&key)
      {
        if let Some(done) = SUB_RUN_DONE.with(|done_map| done_map.borrow().get(&id).cloned()) {
          done_li.push(done);
        }
        source.abort();
        let still_exist = entries.iter().any(|entry| entry.pg_oid == pg_oid);
        if !still_exist && !dropped_li.contains(&pg_oid) {
          dropped_li.push(pg_oid);
        }
      }
    }
    (dropped_li, done_li)
  }

  fn launch_enabled(&self, org_id: OrgId, db_id: DatabaseId, entries: &[SubscriptionEntry]) {
    for entry in entries {
      if !entry.enabled || entry.conninfo.trim().is_empty() || self.is_running(org_id, db_id, entry)
      {
        continue;
      }
      self.launch(org_id, db_id, entry, None, None);
    }
  }

  fn reconcile_entries_sync(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    entries: &[SubscriptionEntry],
  ) {
    let _ = self.stop_stale_runs(org_id, db_id, entries);
    self.launch_enabled(org_id, db_id, entries);
  }

  async fn reconcile_entries_async(
    self: &Rc<Self>,
    org_id: OrgId,
    db_id: DatabaseId,
    entries: &[SubscriptionEntry],
    old_dir_li: &[SubscriptionEntry],
  ) {
    let (mut dropped_li, done_li) = self.stop_stale_runs(org_id, db_id, entries);
    for done in &done_li {
      let _ = wait_worker_done(done, TimeoutBudget::empty()).await;
    }
    for old in old_dir_li {
      if !entries.iter().any(|entry| entry.pg_oid == old.pg_oid)
        && !dropped_li.contains(&old.pg_oid)
      {
        dropped_li.push(old.pg_oid);
      }
    }
    self.launch_enabled(org_id, db_id, entries);
    if dropped_li.is_empty() {
      return;
    }
    hio::yield_now().await;
    for pg_oid in dropped_li {
      if let Err(err) = cleanup_subscription_state_in_catalog(
        &self.catalog,
        org_id,
        db_id,
        pg_oid,
        TimeoutBudget::empty(),
      )
      .await
      {
        log::warn!(
          "subscription state cleanup failed for oid={pg_oid} org={} db={}: {err}",
          org_id.get(),
          db_id.get()
        );
      }
    }
  }

  async fn reconcile_db_from_storage(
    self: &Rc<Self>,
    org_id: OrgId,
    db_id: DatabaseId,
    generation: u64,
  ) -> Result<()> {
    let old_dir_li: Vec<SubscriptionEntry> = self
      .dir
      .borrow()
      .subscription_li(org_id, db_id)
      .cloned()
      .collect();
    let loaded = load_schema_point(
      &self.catalog,
      org_id,
      db_id,
      DEFAULT_SCHEMA_ID,
      TimeoutBudget::empty(),
    )
    .await?;
    let entry_li = loaded.sub_li;
    if !self.is_reconcile_current(org_id, db_id, generation) {
      return Ok(());
    }
    if !self
      .dir
      .borrow_mut()
      .replace_subscriptions(org_id, db_id, &entry_li)
    {
      return Ok(());
    }
    self
      .reconcile_entries_async(org_id, db_id, &entry_li, &old_dir_li)
      .await;
    Ok(())
  }
}

/// Deletes every durable state row owned by one dropped subscription.
async fn cleanup_subscription_state_in_catalog<B: KvClient>(
  catalog: &Catalog<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  pg_oid: u32,
  budget: TimeoutBudget,
) -> Result<()> {
  let sync_key = subscription_state_key(org_id, db_id, pg_oid);
  let mut pending_key = sync_key.clone();
  pending_key.extend_from_slice(PENDING_COMMIT_SUFFIX);
  let mut copy_prefix = sync_key.clone();
  copy_prefix.extend_from_slice(COPY_CURSOR_SUFFIX);
  let mut key_li = vec![sync_key, pending_key];
  let range = KeyRange::prefix_range(&copy_prefix);
  let (begin, end) = range.to_kv_bounds();
  let mut cursor = begin;
  let ts = catalog.backend().tso().await.map_err(CatalogError::Kv)?;
  loop {
    let (pair_li, next) = catalog
      .scan_page_at(cursor, end.clone(), ts, CLEANUP_SCAN_LIMIT, budget)
      .await?;
    if pair_li.is_empty() {
      break;
    }
    key_li.extend(pair_li.into_iter().map(|(key, _)| key));
    let Some(next) = next else {
      break;
    };
    if next >= end {
      break;
    }
    cursor = next;
  }
  catalog.delete_raw_li(&key_li, budget).await?;
  Ok(())
}

impl<B: KvClient> EngineCtx<B> {
  /// Stops and removes any active inbound subscription task matching `name`.
  pub(crate) fn stop_subscription(&self, org_id: OrgId, db_id: DatabaseId, name: &str) {
    if let Some((_, source)) =
      self
        .cluster
        .sub_abort
        .borrow_mut()
        .remove(&(org_id, db_id, LocalHipStr::from(name)))
    {
      source.abort();
    }
  }

  /// Stops every active inbound subscription task of one database.
  pub(crate) fn stop_db_subscriptions(&self, org_id: OrgId, db_id: DatabaseId) {
    let removed_li: Vec<_> = {
      let mut map = self.cluster.sub_abort.borrow_mut();
      let key_li: Vec<_> = map
        .keys()
        .filter(|(org, db, _)| *org == org_id && *db == db_id)
        .cloned()
        .collect();
      key_li
        .into_iter()
        .filter_map(|key| map.remove(&key).map(|(_, source)| source))
        .collect()
    };
    for source in removed_li {
      source.abort();
    }
  }

  /// Registers a fresh abort handle for a subscription, aborting any previous run.
  pub(crate) fn register_subscription_abort(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    pg_oid: u32,
    name: &str,
  ) -> (u64, AbortToken, Rc<Cell<bool>>) {
    register_in_map(&self.cluster.sub_abort, org_id, db_id, pg_oid, name)
  }

  /// Aborts one local subscription worker and waits for it to leave its apply
  /// paths before DROP removes durable state.
  pub(crate) async fn stop_subscription_and_wait(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    name: &str,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let target = {
      let mut map = self.cluster.sub_abort.borrow_mut();
      map.remove(&(org_id, db_id, LocalHipStr::from(name))).map(
        |(run_id, source)| {
          let done = SUB_RUN_DONE.with(|done_map| done_map.borrow().get(&run_id).cloned());
          source.abort();
          done
        },
      )
    };
    if let Some(Some(done)) = target {
      wait_worker_done(&done, budget).await?;
    } else if target.is_some() {
      hio::yield_now().await;
    }
    Ok(())
  }

  /// Moves the abort registration when a subscription is renamed.
  pub(crate) fn rename_subscription_abort(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    old_name: &str,
    new_name: &str,
  ) {
    let mut map = self.cluster.sub_abort.borrow_mut();
    if let Some(entry) = map.remove(&(org_id, db_id, LocalHipStr::from(old_name))) {
      map.insert((org_id, db_id, LocalHipStr::from(new_name)), entry);
    }
  }

  /// Starts one subscription worker with an authenticated session context.
  pub(crate) fn launch_subscription(
    &self,
    engine_rc: Option<Rc<EngineCtx<B>>>,
    auth: &SessionIdentity,
    entry: &SubscriptionEntry,
  ) {
    if !entry.enabled || entry.conninfo.trim().is_empty() {
      return;
    }
    let handles = SubscriptionHandles::from_engine(self);
    let (run_id, abort, done) =
      self.register_subscription_abort(auth.org_id, auth.db_id, entry.pg_oid, &entry.name);
    handles.launch_registered(
      auth.org_id,
      auth.db_id,
      entry,
      run_id,
      abort,
      done,
      engine_rc,
      Some(auth.clone()),
    );
  }

  /// Reconciles workers against freshly loaded directory subscription rows.
  pub(crate) fn reconcile_loaded_subscriptions(&self, org_id: OrgId, db_id: DatabaseId) {
    let entries: Vec<SubscriptionEntry> = self
      .catalog
      .dir
      .borrow()
      .subscription_li(org_id, db_id)
      .cloned()
      .collect();
    let handles = SubscriptionHandles::from_engine(self);
    let _ = handles.next_reconcile_gen(org_id, db_id);
    handles.reconcile_entries_sync(org_id, db_id, &entries);
  }

  /// Schedules one asynchronous storage-backed subscription reconciliation.
  pub(crate) fn schedule_subscription_reconcile(&self, org_id: OrgId, db_id: DatabaseId) {
    let handles = Rc::new(SubscriptionHandles::from_engine(self));
    let generation = handles.next_reconcile_gen(org_id, db_id);
    spawn_local(pinned(|| async move {
      if let Err(err) = handles
        .reconcile_db_from_storage(org_id, db_id, generation)
        .await
      {
        log::warn!(
          "subscription reconciliation failed for org={} db={}: {err}",
          org_id.get(),
          db_id.get()
        );
      }
    }));
  }

  /// Deletes durable sync, pending-commit and initial-copy keys of one sub.
  pub(crate) async fn cleanup_subscription_state(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    pg_oid: u32,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let done_li: Vec<_> = SUB_RUN_DONE.with(|done_map| {
      done_map
        .borrow()
        .iter()
        .filter_map(|(run_id, done)| {
          (subscription_run_oid(*run_id) == pg_oid).then(|| Rc::clone(done))
        })
        .collect()
    });
    for done in &done_li {
      wait_worker_done(done, budget).await?;
    }
    hio::yield_now().await;
    // Clear durable state before releasing the lease so a successor cannot
    // acquire and write between key deletion and lease release.
    cleanup_subscription_state_in_catalog(&self.catalog.kv, org_id, db_id, pg_oid, budget).await?;
    let slot_id = u64::from(pg_oid);
    for _ in 0..3 {
      match self
        .catalog
        .kv
        .get_sub_lease(org_id.get(), db_id.get(), slot_id, budget)
        .await
      {
        Ok(Some(lease)) => {
          match self
            .catalog
            .kv
            .release_sub_lease(org_id.get(), db_id.get(), slot_id, lease.owner_id, budget)
            .await
          {
            Ok(true) => break,
            Ok(false) => continue,
            Err(err) => {
              log::debug!("subscription lease release failed during drop: {err}");
              break;
            }
          }
        }
        Ok(None) => break,
        Err(err) => {
          log::debug!("subscription lease read failed during drop: {err}");
          break;
        }
      }
    }
    Ok(())
  }

  /// Aborts every running background inbound subscription of one org.
  pub(crate) fn stop_org_subscription(&self, org_id: OrgId) {
    let mut map = self.cluster.sub_abort.borrow_mut();
    let key_li: Vec<_> = map
      .keys()
      .filter(|(org, ..)| *org == org_id)
      .cloned()
      .collect();
    for key in key_li {
      if let Some((_, source)) = map.remove(&key) {
        source.abort();
      }
    }
  }

  /// Aborts every running background inbound subscription on this engine.
  pub fn stop_all_subscription(&self) {
    for (_, (_, source)) in self.cluster.sub_abort.borrow_mut().drain() {
      source.abort();
    }
  }
}

impl<B: KvClient> Drop for EngineCtx<B> {
  fn drop(&mut self) {
    self.stop_all_subscription();
  }
}
