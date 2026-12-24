//! Per-provider `(scope, name, arity)` cache of static/tagged/dynamic scalar plugin targets.

use std::rc::Rc;

use anydb_plugin_core::{
  PluginFuncHandler, PluginScope, ScalarPluginFn, ScalarPluginFnPtr, ScalarTaggedFnPtr,
};

/// Maximum number of per-(scope, name, arity) scalar targets cached on one provider.
const MAX_SCALAR_TARGET_CACHE: usize = 32;
/// Inline argument buffer width on the scalar plugin fast path before falling back to a `Vec`.
pub(super) const INLINE_SCALAR_ARG_CAP: usize = 8;
/// Span triple `(offset, len, original_arg_idx)` into `numeric_scratch` for one `Numeric` arg.
pub(super) type NumericSpan = (usize, usize, usize);

#[derive(Clone)]
pub(super) enum CachedScalarDispatch {
  Ptr(ScalarPluginFnPtr),
  Tagged(ScalarTaggedFnPtr, u64),
  Dynamic(ScalarPluginFn),
}

impl CachedScalarDispatch {
  pub(super) fn from_handler(handler: &PluginFuncHandler) -> Option<Self> {
    match handler {
      PluginFuncHandler::ScalarPtr(ptr) => Some(Self::Ptr(*ptr)),
      PluginFuncHandler::ScalarTagged(ptr, tag) => Some(Self::Tagged(*ptr, *tag)),
      PluginFuncHandler::Scalar(func) => Some(Self::Dynamic(Rc::clone(func))),
      PluginFuncHandler::SetReturning(_) | PluginFuncHandler::SetReturningPtr(_) => None,
    }
  }
}

#[derive(Clone)]
struct CachedScalarTarget {
  scope: PluginScope,
  name: Box<str>,
  arg_cnt: usize,
  target: Option<CachedScalarDispatch>,
}

#[derive(Clone, Default)]
pub(super) struct ScalarTargetCache {
  entry_li: Vec<CachedScalarTarget>,
}

impl ScalarTargetCache {
  pub(super) fn get(
    &self,
    scope: PluginScope,
    name: &str,
    arg_cnt: usize,
  ) -> Option<Option<CachedScalarDispatch>> {
    self
      .entry_li
      .iter()
      .find(|entry| {
        entry.scope == scope
          && entry.arg_cnt == arg_cnt
          && (entry.name.as_ref() == name || entry.name.eq_ignore_ascii_case(name))
      })
      .map(|entry| entry.target.clone())
  }

  pub(super) fn insert(
    &mut self,
    scope: PluginScope,
    name: &str,
    arg_cnt: usize,
    target: Option<CachedScalarDispatch>,
  ) {
    if self.entry_li.len() >= MAX_SCALAR_TARGET_CACHE {
      self.entry_li.remove(0);
    }
    self.entry_li.push(CachedScalarTarget {
      scope,
      name: Box::from(name),
      arg_cnt,
      target,
    });
  }

  pub(super) fn clear(&mut self) {
    self.entry_li.clear();
  }
}
