//! Constant-memory per-core HeavyKeeper tracker for hot-tenant telemetry.

use core::cell::RefCell;
use std::rc::Rc;

use heavy_keeper::HeavyKeeper;
use ihash::hash64;

/// Default top-K capacity tracked per server core.
pub const DEFAULT_HOT_TENANT_K: usize = 32;

/// Per-core top-K hot-tenant frequency tracker backed by [`HeavyKeeper`].
///
/// Cold tenants touch only the fixed-size bucket arrays via `record_with_hash`
/// and perform zero heap allocations unless they enter the bounded top-K heap.
#[derive(Clone, Debug)]
pub struct HotTenantTracker {
  keeper: Rc<RefCell<HeavyKeeper>>,
}

impl Default for HotTenantTracker {
  #[inline]
  fn default() -> Self {
    Self::new(DEFAULT_HOT_TENANT_K)
  }
}

impl HotTenantTracker {
  /// Creates a per-core tracker keeping at most `top_k` hot tenants.
  #[must_use]
  pub fn new(top_k: usize) -> Self {
    Self {
      keeper: Rc::new(RefCell::new(HeavyKeeper::with_k(top_k))),
    }
  }

  /// Records one query or session operation for `tenant_id` without allocating on cold keys.
  #[inline]
  pub fn record_tenant(&self, tenant_id: u64, tenant_name: &str) -> u32 {
    let hash = hash64(&tenant_id.to_le_bytes());
    self
      .keeper
      .borrow_mut()
      .record_with_hash(hash, tenant_name.as_bytes())
  }

  /// Updates only bucket frequencies for `tenant_id` with strictly zero allocations.
  #[inline]
  pub fn record_tenant_hash(&self, tenant_id: u64) -> u32 {
    let hash = hash64(&tenant_id.to_le_bytes());
    self.keeper.borrow_mut().record_hash(hash)
  }

  /// Returns the current HeavyKeeper frequency estimate for `tenant_id`.
  #[inline]
  pub fn estimate_tenant(&self, tenant_id: u64) -> u32 {
    let hash = hash64(&tenant_id.to_le_bytes());
    self.keeper.borrow().estimate_hash(hash)
  }

  /// Returns tracked hot tenants sorted descending by estimated count.
  #[must_use]
  pub fn top_tenants(&self) -> Vec<(String, u32)> {
    self
      .keeper
      .borrow()
      .top_li()
      .into_iter()
      .map(|(name, cnt)| (String::from_utf8_lossy(name).into_owned(), cnt))
      .collect()
  }

  /// Halves all bucket and top-K counters using portable SIMD.
  #[inline]
  pub fn decay(&self) {
    self.keeper.borrow_mut().decay_all();
  }

  /// Returns the fixed byte capacity of the bucket table and top-K slot storage.
  #[inline]
  #[must_use]
  pub fn memory_bytes(&self) -> usize {
    self.keeper.borrow().memory_bytes()
  }
}
