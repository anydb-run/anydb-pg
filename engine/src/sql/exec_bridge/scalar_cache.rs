//! Per-provider `(scope, name, arity)` cache of static/tagged/dynamic scalar plugin targets
//! and scope/epoch-invalidated `pg_trgm` threshold values.

use core::{cell::RefCell, mem::take, str::from_utf8};
use std::rc::Rc;

use anydb_base::OwnedDatum;
#[cfg(feature = "pg_trgm")]
use anydb_plugin::PgTrgmPlugin;
use anydb_plugin_core::{PluginFuncHandler, PluginRegistry, ScalarPluginFn};
use anydb_spi_plugin::{PluginScope, PluginSetBuf, ScalarPluginFnPtr, ScalarTaggedFnPtr};
use anydb_spi_type::Datum as SpiDatum;
use hipstr::LocalHipStr;
use wsieve::WSieve;

use crate::static_rel::{encode_base_numerics, fill_borrowed_spi_args, spi_to_base_datum};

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

/// Concrete cache key storing pre-lowercased ASCII function names inline when short.
#[derive(Clone, PartialEq, Eq, Hash)]
struct ScalarCacheKey {
  scope: PluginScope,
  arg_cnt: usize,
  name: LocalHipStr<'static>,
}

impl ScalarCacheKey {
  fn new(scope: PluginScope, name: &str, arg_cnt: usize) -> Self {
    Self {
      scope,
      arg_cnt,
      name: normalize_scalar_name(name),
    }
  }
}

fn normalize_scalar_name(name: &str) -> LocalHipStr<'static> {
  if !name.bytes().any(|byte| byte.is_ascii_uppercase()) {
    return LocalHipStr::from(name);
  }
  let raw = name.as_bytes();
  if raw.len() <= 64 {
    let mut buf = [0_u8; 64];
    for (dst, &src) in buf[..raw.len()].iter_mut().zip(raw) {
      *dst = src.to_ascii_lowercase();
    }
    if let Ok(lower) = from_utf8(&buf[..raw.len()]) {
      return LocalHipStr::from(lower);
    }
  }
  LocalHipStr::from(name.to_ascii_lowercase())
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
  entry_cache: Option<WSieve<ScalarCacheKey, Option<CachedScalarDispatch>>>,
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
  fn get_key(&mut self, key: &ScalarCacheKey) -> Option<Option<CachedScalarDispatch>> {
    self.entry_cache.as_mut()?.get(key).cloned()
  }

  fn insert_key(&mut self, key: ScalarCacheKey, target: Option<CachedScalarDispatch>) {
    let cache = match &mut self.entry_cache {
      Some(cache) => cache,
      None => {
        let Ok(created) = WSieve::try_new(MAX_SCALAR_TARGET_CACHE, MAX_SCALAR_TARGET_CACHE) else {
          return;
        };
        self.entry_cache.insert(created)
      }
    };
    if let Err(err) = cache.insert_on_evict(key, target, 1, |_, _, _| {}) {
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
  let key = ScalarCacheKey::new(scope, name, arg_cnt);
  if let Some(hit) = cache.borrow_mut().get_key(&key) {
    return hit;
  }
  let resolved = plugin_reg.and_then(|reg| {
    reg
      .borrow()
      .resolve_func_in(scope, name, arg_cnt)
      .and_then(|def| CachedScalarDispatch::from_handler(&def.handler))
  });
  cache.borrow_mut().insert_key(key, resolved.clone());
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
fn load_trgm_thresh(
  guc_update_li: Option<&super::GucUpdateLi>,
  plugin_reg: Option<&Rc<RefCell<PluginRegistry>>>,
  scope: PluginScope,
  slot: usize,
  read_setting: impl FnOnce(&str) -> Option<String>,
) -> anydb_spi_plugin::PluginResult<f32> {
  let (key, default) = PgTrgmPlugin::thresh_guc(slot);
  if let Some(staged) = guc_update_li {
    for write in staged.borrow().iter().rev() {
      if write.key.eq_ignore_ascii_case(key) {
        return PgTrgmPlugin::parse_threshold(key, write.value.as_deref(), default);
      }
    }
  }
  if let Some(val) = read_setting(key) {
    return PgTrgmPlugin::parse_threshold(key, Some(val.as_str()), default);
  }
  if let Some(reg) = plugin_reg {
    let reg = reg.borrow();
    return PgTrgmPlugin::parse_threshold(key, reg.get_guc_in(scope, key), default);
  }
  Ok(default)
}

/// Borrows `arg_li` as SPI datums onto stack or scratch storage before running `f`.
pub(super) fn with_borrowed_spi_args<R>(
  numeric_scratch: &RefCell<Vec<u8>>,
  numeric_span_scratch: &RefCell<Vec<NumericSpan>>,
  arg_li: &[OwnedDatum],
  f: impl FnOnce(&[SpiDatum<'_>]) -> R,
) -> R {
  let has_numeric = arg_li
    .iter()
    .any(|datum| matches!(datum, OwnedDatum::Numeric(_)));
  let mut num_buf = if has_numeric {
    let mut buf = take(&mut *numeric_scratch.borrow_mut());
    let mut spans = take(&mut *numeric_span_scratch.borrow_mut());
    encode_base_numerics(arg_li, &mut buf, &mut spans);
    Some((buf, spans))
  } else {
    None
  };
  let (numeric_slice, span_slice): (&[u8], &[NumericSpan]) = match num_buf.as_ref() {
    Some((buf, spans)) => (buf.as_slice(), spans.as_slice()),
    None => (&[], &[]),
  };

  let outcome = if arg_li.len() <= INLINE_SCALAR_ARG_CAP {
    let mut stack_args = [SpiDatum::Null; INLINE_SCALAR_ARG_CAP];
    let borrowed = &mut stack_args[..arg_li.len()];
    fill_borrowed_spi_args(arg_li, borrowed, numeric_slice, span_slice);
    f(borrowed)
  } else {
    let mut heap_args = vec![SpiDatum::Null; arg_li.len()];
    fill_borrowed_spi_args(arg_li, &mut heap_args, numeric_slice, span_slice);
    f(&heap_args)
  };

  if let Some((mut buf, mut spans)) = num_buf.take() {
    buf.clear();
    spans.clear();
    let mut buf_slot = numeric_scratch.borrow_mut();
    if buf.capacity() > buf_slot.capacity() {
      *buf_slot = buf;
    }
    let mut span_slot = numeric_span_scratch.borrow_mut();
    if spans.capacity() > span_slot.capacity() {
      *span_slot = spans;
    }
  }

  outcome
}

/// Converts a populated [`PluginSetBuf`] into engine-owned rows while keeping capacity reusable.
pub(super) fn drain_set_buf_rows(set_buf: &mut PluginSetBuf) -> Vec<Vec<OwnedDatum>> {
  let row_cnt = set_buf.row_cnt();
  let col_cnt = set_buf.col_cnt();
  let mut rows = Vec::with_capacity(row_cnt);
  if row_cnt > 0 && col_cnt > 0 {
    let mut cells = set_buf.cell_li.drain(..);
    for _ in 0..row_cnt {
      let mut row = Vec::with_capacity(col_cnt);
      for _ in 0..col_cnt {
        if let Some(cell) = cells.next() {
          row.push(spi_to_base_datum(cell));
        }
      }
      rows.push(row);
    }
  }
  set_buf.clear();
  rows
}
