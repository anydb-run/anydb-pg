//! Per-provider `(scope, name, arity)` cache of static/tagged/dynamic scalar plugin targets
//! and scope/epoch-invalidated `pg_trgm` threshold values.

#[cfg(feature = "pg_trgm")]
use core::cell::Cell;
use core::{
  cell::RefCell,
  hash::{Hash, Hasher},
};
use std::rc::Rc;

#[cfg(feature = "pg_trgm")]
use anydb_plugin::PgTrgmPlugin;
use anydb_plugin_core::{PluginFuncHandler, PluginRegistry, ScalarPluginFn};
use anydb_spi_plugin::{PluginScope, ScalarPluginFnPtr, ScalarTaggedFnPtr};
use wsieve::WSieve;

/// Maximum number of per-(scope, name, arity) scalar targets cached on one provider.
const MAX_SCALAR_TARGET_CACHE: usize = 32;
/// Inline argument buffer width on the scalar plugin fast path before falling back to a `Vec`.
pub(super) const INLINE_SCALAR_ARG_CAP: usize = 8;
/// Span triple `(offset, len, original_arg_idx)` into `numeric_scratch` for one `Numeric` arg.
pub(super) type NumericSpan = (usize, usize, usize);

#[derive(Clone)]
pub(super) enum CachedScalarDispatch {
  Ptr(ScalarPluginFnPtr),
  #[cfg(feature = "pg_trgm")]
  TrgmThresh {
    op_kind: u8,
    slot: usize,
  },
  Tagged(ScalarTaggedFnPtr, u64),
  Dynamic(ScalarPluginFn),
}

impl CachedScalarDispatch {
  pub(super) fn from_handler(handler: &PluginFuncHandler) -> Option<Self> {
    match handler {
      PluginFuncHandler::ScalarPtr(ptr) => {
        #[cfg(feature = "pg_trgm")]
        if let Some((op_kind, slot)) = PgTrgmPlugin::match_thresh_scalar(*ptr) {
          return Some(Self::TrgmThresh { op_kind, slot });
        }
        Some(Self::Ptr(*ptr))
      }
      PluginFuncHandler::ScalarTagged(ptr, tag) => Some(Self::Tagged(*ptr, *tag)),
      PluginFuncHandler::Scalar(func) => Some(Self::Dynamic(Rc::clone(func))),
      PluginFuncHandler::SetReturning(_) | PluginFuncHandler::SetReturningPtr(_) => None,
    }
  }
}

trait ScalarKey {
  fn scope(&self) -> PluginScope;
  fn name(&self) -> &str;
  fn arg_cnt(&self) -> usize;
}

impl PartialEq for dyn ScalarKey + '_ {
  fn eq(&self, other: &Self) -> bool {
    self.scope() == other.scope()
      && self.arg_cnt() == other.arg_cnt()
      && self.name().eq_ignore_ascii_case(other.name())
  }
}

impl Eq for dyn ScalarKey + '_ {}

impl Hash for dyn ScalarKey + '_ {
  fn hash<H: Hasher>(&self, state: &mut H) {
    self.scope().hash(state);
    self.arg_cnt().hash(state);
    for &byte in self.name().as_bytes() {
      byte.to_ascii_lowercase().hash(state);
    }
  }
}

struct BorrowedScalarKey<'a> {
  scope: PluginScope,
  name: &'a str,
  arg_cnt: usize,
}

impl ScalarKey for BorrowedScalarKey<'_> {
  #[inline]
  fn scope(&self) -> PluginScope {
    self.scope
  }

  #[inline]
  fn name(&self) -> &str {
    self.name
  }

  #[inline]
  fn arg_cnt(&self) -> usize {
    self.arg_cnt
  }
}

#[derive(Clone)]
struct OwnedScalarKey {
  scope: PluginScope,
  name: Box<str>,
  arg_cnt: usize,
}

impl ScalarKey for OwnedScalarKey {
  #[inline]
  fn scope(&self) -> PluginScope {
    self.scope
  }

  #[inline]
  fn name(&self) -> &str {
    &self.name
  }

  #[inline]
  fn arg_cnt(&self) -> usize {
    self.arg_cnt
  }
}

impl PartialEq for OwnedScalarKey {
  fn eq(&self, other: &Self) -> bool {
    (self as &dyn ScalarKey).eq(other as &dyn ScalarKey)
  }
}

impl Eq for OwnedScalarKey {}

impl Hash for OwnedScalarKey {
  fn hash<H: Hasher>(&self, state: &mut H) {
    (self as &dyn ScalarKey).hash(state);
  }
}

mod key_borrow {
  use core::borrow::Borrow;

  use super::{OwnedScalarKey, ScalarKey};

  impl<'a> Borrow<dyn ScalarKey + 'a> for OwnedScalarKey {
    fn borrow(&self) -> &(dyn ScalarKey + 'a) {
      self
    }
  }
}

#[cfg(feature = "pg_trgm")]
#[derive(Clone, Default)]
struct TrgmThreshCache {
  scope: Option<PluginScope>,
  guc_epoch: u64,
  staged_len: usize,
  val_li: [Option<f32>; 3],
}

#[derive(Default)]
pub(super) struct ScalarTargetCache {
  entry_cache: Option<WSieve<OwnedScalarKey, Option<CachedScalarDispatch>>>,
  #[cfg(feature = "pg_trgm")]
  trgm_thresh: TrgmThreshCache,
}

impl Clone for ScalarTargetCache {
  fn clone(&self) -> Self {
    let mut cloned = Self {
      entry_cache: None,
      #[cfg(feature = "pg_trgm")]
      trgm_thresh: self.trgm_thresh.clone(),
    };
    if let Some(src) = &self.entry_cache
      && let Ok(mut dst) = WSieve::try_new(src.max_entry(), src.max_weight())
    {
      for (key, value, weight) in src.iter() {
        if dst
          .insert_on_evict(key.clone(), value.clone(), weight, |_, _, _| {})
          .is_err()
        {
          break;
        }
      }
      cloned.entry_cache = Some(dst);
    }
    cloned
  }
}

impl ScalarTargetCache {
  pub(super) fn get(
    &mut self,
    scope: PluginScope,
    name: &str,
    arg_cnt: usize,
  ) -> Option<Option<CachedScalarDispatch>> {
    let lookup: &dyn ScalarKey = &BorrowedScalarKey {
      scope,
      name,
      arg_cnt,
    };
    self.entry_cache.as_mut()?.get(lookup).cloned()
  }

  pub(super) fn insert(
    &mut self,
    scope: PluginScope,
    name: &str,
    arg_cnt: usize,
    target: Option<CachedScalarDispatch>,
  ) {
    let cache = match &mut self.entry_cache {
      Some(cache) => cache,
      None => {
        let Ok(created) = WSieve::try_new(MAX_SCALAR_TARGET_CACHE, MAX_SCALAR_TARGET_CACHE) else {
          return;
        };
        self.entry_cache.insert(created)
      }
    };
    if let Err(err) = cache.insert_on_evict(
      OwnedScalarKey {
        scope,
        name: Box::from(name),
        arg_cnt,
      },
      target,
      1,
      |_, _, _| {},
    ) {
      log::debug!("scalar target cache insert skipped: {err:?}");
    }
  }

  #[cfg(feature = "pg_trgm")]
  pub(super) fn trgm_thresh(
    &self,
    scope: PluginScope,
    guc_epoch: u64,
    staged_len: usize,
    slot: usize,
  ) -> Option<f32> {
    if self.trgm_thresh.scope == Some(scope)
      && self.trgm_thresh.guc_epoch == guc_epoch
      && self.trgm_thresh.staged_len == staged_len
    {
      self.trgm_thresh.val_li.get(slot).copied().flatten()
    } else {
      None
    }
  }

  #[cfg(feature = "pg_trgm")]
  pub(super) fn store_trgm_thresh(
    &mut self,
    scope: PluginScope,
    guc_epoch: u64,
    staged_len: usize,
    slot: usize,
    val: f32,
  ) {
    if self.trgm_thresh.scope != Some(scope)
      || self.trgm_thresh.guc_epoch != guc_epoch
      || self.trgm_thresh.staged_len != staged_len
    {
      self.trgm_thresh.scope = Some(scope);
      self.trgm_thresh.guc_epoch = guc_epoch;
      self.trgm_thresh.staged_len = staged_len;
      self.trgm_thresh.val_li = [None; 3];
    }
    if let Some(target) = self.trgm_thresh.val_li.get_mut(slot) {
      *target = Some(val);
    }
  }

  pub(super) fn clear(&mut self) {
    if let Some(cache) = &mut self.entry_cache {
      cache.clear();
    }
    #[cfg(feature = "pg_trgm")]
    {
      self.trgm_thresh = TrgmThreshCache::default();
    }
  }
}

#[cfg(feature = "pg_trgm")]
pub(super) struct TrgmCacheCtx<'a> {
  pub(super) cache: &'a RefCell<ScalarTargetCache>,
  pub(super) guc_update_li: Option<&'a super::GucUpdateLi>,
  pub(super) plugin_reg: Option<&'a Rc<RefCell<PluginRegistry>>>,
  pub(super) guc_epoch: u64,
  pub(super) scope: PluginScope,
}

#[cfg(feature = "pg_trgm")]
pub(super) fn prewarm_trgm_thresh_slot(
  ctx: TrgmCacheCtx<'_>,
  name: &str,
  arg_cnt: usize,
  seen_mask: &mut u8,
  read_setting: impl FnOnce(&str) -> Option<String>,
) {
  let target = resolve_or_cache_scalar(ctx.cache, ctx.plugin_reg, ctx.scope, name, arg_cnt);
  if let Some(CachedScalarDispatch::TrgmThresh { slot, .. }) = target {
    let bit = 1_u8 << slot;
    if *seen_mask & bit == 0 {
      *seen_mask |= bit;
      // Ignore parse failures during preparation so STRICT NULL / empty inputs
      // still follow lazy per-row evaluation semantics.
      let _ = resolve_trgm_thresh_cached(ctx, slot, read_setting);
    }
  }
}

pub(super) fn resolve_or_cache_scalar(
  cache: &RefCell<ScalarTargetCache>,
  plugin_reg: Option<&Rc<RefCell<PluginRegistry>>>,
  scope: PluginScope,
  name: &str,
  arg_cnt: usize,
) -> Option<CachedScalarDispatch> {
  if let Some(hit) = cache.borrow_mut().get(scope, name, arg_cnt) {
    return hit;
  }
  let resolved = plugin_reg.and_then(|reg| {
    reg
      .borrow()
      .resolve_func_in(scope, name, arg_cnt)
      .and_then(|def| CachedScalarDispatch::from_handler(&def.handler))
  });
  cache
    .borrow_mut()
    .insert(scope, name, arg_cnt, resolved.clone());
  resolved
}

#[cfg(feature = "pg_trgm")]
pub(super) fn resolve_trgm_thresh_cached(
  ctx: TrgmCacheCtx<'_>,
  slot: usize,
  read_setting: impl FnOnce(&str) -> Option<String>,
) -> anydb_spi_plugin::PluginResult<f32> {
  let staged_len = ctx.guc_update_li.map_or(0, |li| li.borrow().len());
  if let Some(val) = ctx
    .cache
    .borrow()
    .trgm_thresh(ctx.scope, ctx.guc_epoch, staged_len, slot)
  {
    return Ok(val);
  }
  let val = load_trgm_thresh(
    ctx.guc_update_li,
    ctx.plugin_reg,
    ctx.scope,
    slot,
    read_setting,
  )?;
  ctx
    .cache
    .borrow_mut()
    .store_trgm_thresh(ctx.scope, ctx.guc_epoch, staged_len, slot, val);
  Ok(val)
}

#[cfg(feature = "pg_trgm")]
#[inline]
fn parse_trgm_threshold(
  key: &str,
  raw: Option<&str>,
  default: f32,
) -> anydb_spi_plugin::PluginResult<f32> {
  TRGM_PARSE_CNT.with(|c| c.set(c.get() + 1));
  PgTrgmPlugin::parse_threshold(key, raw, default)
}

#[cfg(feature = "pg_trgm")]
fn load_trgm_thresh(
  guc_update_li: Option<&super::GucUpdateLi>,
  plugin_reg: Option<&Rc<RefCell<PluginRegistry>>>,
  scope: PluginScope,
  slot: usize,
  read_setting: impl FnOnce(&str) -> Option<String>,
) -> anydb_spi_plugin::PluginResult<f32> {
  let (key, default) = PgTrgmPlugin::thresh_guc(slot);
  note_trgm_guc_read();
  if let Some(staged) = guc_update_li {
    for write in staged.borrow().iter().rev() {
      if write.key.eq_ignore_ascii_case(key) {
        return parse_trgm_threshold(key, write.value.as_deref(), default);
      }
    }
  }
  if let Some(val) = read_setting(key) {
    note_trgm_str_clone();
    return parse_trgm_threshold(key, Some(val.as_str()), default);
  }
  if let Some(reg) = plugin_reg {
    let reg = reg.borrow();
    return parse_trgm_threshold(key, reg.get_guc_in(scope, key), default);
  }
  Ok(default)
}

#[cfg(feature = "pg_trgm")]
thread_local! {
  static TRGM_GUC_READ_CNT: Cell<u64> = const { Cell::new(0) };
  static TRGM_PARSE_CNT: Cell<u64> = const { Cell::new(0) };
  static TRGM_STR_CLONE_CNT: Cell<u64> = const { Cell::new(0) };
  static TRGM_DYN_HOST_GUC_CNT: Cell<u64> = const { Cell::new(0) };
}

#[cfg(feature = "pg_trgm")]
#[inline]
pub(super) fn note_trgm_guc_read() {
  TRGM_GUC_READ_CNT.with(|c| c.set(c.get() + 1));
}

#[cfg(not(feature = "pg_trgm"))]
#[inline]
pub(super) fn note_trgm_guc_read() {}

#[cfg(feature = "pg_trgm")]
#[inline]
pub(super) fn note_trgm_str_clone() {
  TRGM_STR_CLONE_CNT.with(|c| c.set(c.get() + 1));
}

#[cfg(not(feature = "pg_trgm"))]
#[inline]
pub(super) fn note_trgm_str_clone() {}

#[cfg(feature = "pg_trgm")]
#[inline]
pub(super) fn note_trgm_dyn_guc() {
  TRGM_DYN_HOST_GUC_CNT.with(|c| c.set(c.get() + 1));
}

#[cfg(not(feature = "pg_trgm"))]
#[inline]
pub(super) fn note_trgm_dyn_guc() {}

/// Quantitative `pg_trgm` GUC resolution counters exposed for IF80/IF188 tests.
#[cfg(feature = "pg_trgm")]
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct TrgmGucProbeStat {
  pub guc_read_cnt: u64,
  pub parse_cnt: u64,
  pub str_clone_cnt: u64,
  pub dyn_host_guc_cnt: u64,
}

/// Returns current `pg_trgm` GUC read, parse, string-clone, and dynamic-host GUC call counts.
#[cfg(feature = "pg_trgm")]
#[doc(hidden)]
#[must_use]
pub fn trgm_guc_probe_stat() -> TrgmGucProbeStat {
  TrgmGucProbeStat {
    guc_read_cnt: TRGM_GUC_READ_CNT.with(Cell::get),
    parse_cnt: TRGM_PARSE_CNT.with(Cell::get),
    str_clone_cnt: TRGM_STR_CLONE_CNT.with(Cell::get),
    dyn_host_guc_cnt: TRGM_DYN_HOST_GUC_CNT.with(Cell::get),
  }
}

/// Resets `pg_trgm` GUC probe counters to zero.
#[cfg(feature = "pg_trgm")]
#[doc(hidden)]
pub fn reset_trgm_guc_probe_stat() {
  TRGM_GUC_READ_CNT.with(|c| c.set(0));
  TRGM_PARSE_CNT.with(|c| c.set(0));
  TRGM_STR_CLONE_CNT.with(|c| c.set(0));
  TRGM_DYN_HOST_GUC_CNT.with(|c| c.set(0));
}
