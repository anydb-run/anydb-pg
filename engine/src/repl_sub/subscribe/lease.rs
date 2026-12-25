//! Subscription owner lease guard, lease renewal task, and lease-gated sink wrapper.

use core::{
  cell::Cell,
  ops::{Deref, DerefMut},
};
use std::time::Instant;

use anydb_base::LeaseOwnerId;
use anydb_catalog::{Catalog, SubLease};
use hio_sync::AbortSource;
use log::warn;

use super::*;

/// Lifetime of one distributed subscription owner lease, in milliseconds.
pub(super) const SUB_LEASE_TTL_MS: u64 = 30_000;
/// Renewal cadence of a live subscription owner lease.
const SUB_LEASE_RENEW_MS: u64 = SUB_LEASE_TTL_MS / 3;
/// Delay between attempts to acquire an owned subscription lease.
pub(super) const SUB_LEASE_WAIT_MS: u64 = 200;

/// Why one lease-bound subscriber session ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SessionEnd {
  /// The subscription was stopped, disabled, removed, or its engine dropped.
  Stop,
  /// The distributed owner lease was lost and must be reacquired.
  LeaseLost,
}

/// Identity fields of one lease-bound subscription worker.
pub(super) struct LeaseScope {
  pub(super) org_id: OrgId,
  pub(super) db_id: DatabaseId,
  pub(super) pg_oid: u32,
  pub(super) owner_id: LeaseOwnerId,
}

/// Durable target and lease template of one subscription renewal loop.
pub(super) struct RenewReq<B: KvStore + Clone + 'static> {
  pub(super) catalog: Rc<Catalog<B>>,
  pub(super) org_id: OrgId,
  pub(super) db_id: DatabaseId,
  pub(super) template: SubLease,
}

/// Local lease and directory gate bound to one subscription worker.
pub(super) struct SubscriptionLeaseGuard {
  origin: Instant,
  expire_ms: Cell<u64>,
  valid: Cell<bool>,
  abort: AbortToken,
  lease_stop: AbortToken,
  dir: Rc<RefCell<OrgCatalog>>,
  org_id: OrgId,
  db_id: DatabaseId,
  pg_oid: u32,
  owner_id: LeaseOwnerId,
}

impl SubscriptionLeaseGuard {
  pub(super) fn new(
    abort: AbortToken,
    lease_stop: AbortToken,
    dir: Rc<RefCell<OrgCatalog>>,
    scope: LeaseScope,
    ttl_ms: u64,
  ) -> Self {
    let LeaseScope {
      org_id,
      db_id,
      pg_oid,
      owner_id,
    } = scope;
    Self {
      origin: Instant::now(),
      expire_ms: Cell::new(ttl_ms),
      valid: Cell::new(true),
      abort,
      lease_stop,
      dir,
      org_id,
      db_id,
      pg_oid,
      owner_id,
    }
  }

  fn elapsed_ms(&self) -> u64 {
    u64::try_from(self.origin.elapsed().as_millis()).unwrap_or(u64::MAX)
  }

  pub(super) fn renew(&self, ttl_ms: u64) {
    if self.valid.get() {
      self.expire_ms.set(self.elapsed_ms().saturating_add(ttl_ms));
    }
  }

  pub(super) fn invalidate(&self) {
    self.valid.set(false);
  }

  pub(super) fn is_live(&self) -> bool {
    self.valid.get() && self.elapsed_ms() < self.expire_ms.get()
  }

  pub(super) fn check(&self) -> ReplResult<()> {
    if self.abort.is_aborted() {
      return Err(ReplError::Hook(String::from(
        "subscription worker was stopped",
      )));
    }
    if self.lease_stop.is_aborted() || !self.is_live() {
      self.valid.set(false);
      return Err(ReplError::Hook(String::from(
        "subscription owner lease was lost",
      )));
    }
    if !self
      .dir
      .borrow()
      .subscription_enabled_by_oid(self.org_id, self.db_id, self.pg_oid)
    {
      return Err(ReplError::Hook(String::from(
        "subscription is no longer enabled in the local directory",
      )));
    }
    Ok(())
  }
}

/// Sink wrapper that fences every replicated write on live lease ownership.
pub(super) struct LeaseGatedSink<'a, B: KvStore + Clone + 'static> {
  pub(super) inner: &'a mut EmbedInboundSink<B>,
  pub(super) guard: Rc<SubscriptionLeaseGuard>,
}

impl<'a, B: KvStore + Clone + 'static> Deref for LeaseGatedSink<'a, B> {
  type Target = EmbedInboundSink<B>;

  fn deref(&self) -> &Self::Target {
    self.inner
  }
}

impl<'a, B: KvStore + Clone + 'static> LeaseGatedSink<'a, B> {
  #[inline(never)]
  pub(super) async fn reset_initial_copy(&mut self) -> ReplResult<()> {
    let fence = Some((u64::from(self.guard.pg_oid), self.guard.owner_id));
    let guard = &self.guard;
    pinned(|| {
      self
        .inner
        .reset_initial_copy_with_fence(fence, || guard.check())
    })
    .await
  }
}

impl<'a, B: KvStore + Clone + 'static> DerefMut for LeaseGatedSink<'a, B> {
  fn deref_mut(&mut self) -> &mut Self::Target {
    self.inner
  }
}

impl<'a, B: KvStore + Clone + 'static> InboundSink for LeaseGatedSink<'a, B> {
  #[inline(never)]
  async fn begin(&mut self, txn_source: u64) -> ReplResult<()> {
    self.guard.check()?;
    pinned(|| self.inner.begin(txn_source)).await
  }

  #[inline(never)]
  async fn commit(&mut self, end_lsn: u64) -> ReplResult<()> {
    self.guard.check()?;
    pinned(|| {
      self
        .inner
        .fence_subscription_commit(u64::from(self.guard.pg_oid), self.guard.owner_id)
    })
    .await?;
    pinned(|| self.inner.commit(end_lsn)).await
  }

  #[inline(never)]
  async fn abort(&mut self) -> ReplResult<()> {
    pinned(|| self.inner.abort()).await
  }

  async fn relation(&mut self, relation: &InboundRelation) -> ReplResult<()> {
    self.inner.relation(relation).await
  }

  #[inline(never)]
  async fn insert(&mut self, relation: &InboundRelation, row: &InboundRow) -> ReplResult<()> {
    self.guard.check()?;
    pinned(|| self.inner.insert(relation, row)).await
  }

  #[inline(never)]
  async fn update(
    &mut self,
    relation: &InboundRelation,
    old: Option<&InboundRow>,
    row: &InboundRow,
  ) -> ReplResult<()> {
    self.guard.check()?;
    pinned(|| self.inner.update(relation, old, row)).await
  }

  #[inline(never)]
  async fn delete(&mut self, relation: &InboundRelation, key: &InboundRow) -> ReplResult<()> {
    self.guard.check()?;
    pinned(|| self.inner.delete(relation, key)).await
  }

  #[inline(never)]
  async fn truncate(&mut self, rel_id_li: &[u32], option: u8) -> ReplResult<()> {
    self.guard.check()?;
    pinned(|| self.inner.truncate(rel_id_li, option)).await
  }

  #[inline(never)]
  async fn read_row(
    &mut self,
    relation: &InboundRelation,
    key: &InboundRow,
  ) -> ReplResult<Option<InboundRow>> {
    self.guard.check()?;
    pinned(|| self.inner.read_row(relation, key)).await
  }

  #[inline(never)]
  async fn set_session_replication_role(&mut self, replica: bool) -> ReplResult<()> {
    pinned(|| self.inner.set_session_replication_role(replica)).await
  }
}

/// Acquires or waits for the distributed owner lease of one subscription.
pub(super) async fn acquire_subscription_lease<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  owner_id: LeaseOwnerId,
  slot_id: u64,
  abort: &AbortToken,
) -> Option<SubLease> {
  let template = SubLease {
    owner_id,
    expire_ts_ms: 0,
    slot_id,
  };
  loop {
    if abort.is_aborted() {
      return None;
    }
    match catalog
      .acquire_sub_lease(
        org_id.get(),
        db_id.get(),
        template,
        SUB_LEASE_TTL_MS,
        TimeoutBudget::empty(),
      )
      .await
    {
      Ok(Some(lease)) => return Some(lease),
      Ok(None) => {
        if wait_or_abort(abort, Duration::from_millis(SUB_LEASE_WAIT_MS)).await {
          return None;
        }
      }
      Err(err) => {
        warn!(
          "subscription lease acquire failed for org={} db={} oid={slot_id}: {err}",
          org_id.get(),
          db_id.get()
        );
        if wait_or_abort(abort, Duration::from_millis(SUB_LEASE_WAIT_MS)).await {
          return None;
        }
      }
    }
  }
}

/// Renews the owner lease until stopped, losing ownership, or expiry.
pub(super) async fn renew_subscription_lease<B: KvStore + Clone + 'static>(
  req: RenewReq<B>,
  abort: AbortToken,
  lease_stop: Rc<AbortSource>,
  guard: Rc<SubscriptionLeaseGuard>,
) {
  let RenewReq {
    catalog,
    org_id,
    db_id,
    template,
  } = req;
  let catalog = catalog.as_ref();
  let lease_token = lease_stop.token();
  let interval = Duration::from_millis(SUB_LEASE_RENEW_MS.max(1));
  loop {
    if abort.is_aborted() || lease_stop.is_aborted() {
      return;
    }
    let slept = select(
      abort.aborted(),
      select(lease_stop.aborted(), sleep(interval)),
    )
    .await;
    if !matches!(slept, Either::Right(Either::Right(()))) {
      return;
    }
    match catalog
      .renew_sub_lease(
        org_id.get(),
        db_id.get(),
        template,
        SUB_LEASE_TTL_MS,
        TimeoutBudget::empty(),
      )
      .await
    {
      Ok(Some(_lease)) => guard.renew(SUB_LEASE_TTL_MS),
      Ok(None) => {
        warn!(
          "subscription `{}` lost its distributed lease during renewal",
          template.slot_id
        );
        guard.invalidate();
        lease_stop.abort();
        return;
      }
      Err(err) => {
        warn!(
          "subscription lease renew failed for org={} db={} oid={}: {err}",
          org_id.get(),
          db_id.get(),
          template.slot_id
        );
        if !guard.is_live() || lease_token.is_aborted() {
          guard.invalidate();
          lease_stop.abort();
          return;
        }
      }
    }
  }
}

pub(super) async fn wait_or_abort(abort: &AbortToken, dur: Duration) -> bool {
  if abort.is_aborted() {
    return true;
  }
  matches!(select(abort.aborted(), sleep(dur)).await, Either::Left(()))
}

pub(super) async fn wait_lease_or_abort(
  abort: &AbortToken,
  lease: &AbortToken,
  dur: Duration,
) -> bool {
  if abort.is_aborted() || lease.is_aborted() {
    return true;
  }
  matches!(
    select(abort.aborted(), select(lease.aborted(), sleep(dur))).await,
    Either::Left(()) | Either::Right(Either::Left(()))
  )
}
