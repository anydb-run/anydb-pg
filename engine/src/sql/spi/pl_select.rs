//! Prepared-slot staging for `SELECT pl_fn(...)` calls.

use super::*;

impl<B: KvStore + Clone + 'static> EmbedSqlSession<B> {
  /// Stores a prepared slot for a top-level `SELECT pl_fn(...)` call.
  pub(super) fn store_pl_select_prepared(
    &mut self,
    name: &str,
    text: &str,
    needs_cluster_view: bool,
    param_oid_li: &[u32],
    desc: PlSelectDesc,
  ) {
    let (inferred_param_li, col_name_li, col_ty_li) = desc;
    let col_tymod_li = Rc::new(vec![-1; col_ty_li.len()]);
    let slot = Prepared {
      trimmed_sql: Rc::from(text),
      can_fast_exec: false,
      from_sql: false,
      needs_cluster_view,
      param_oid_li: merge_param_oid_li(param_oid_li, &inferred_param_li),
      cache_param_type_li: Vec::new(),
      col_name_li,
      col_ty_li,
      col_tymod_li,
      cached_plan: None,
    };
    if let Some(existing) = self.plan.prepared.get_mut(name) {
      *existing = slot;
    } else {
      self.plan.prepared.insert(name.to_owned(), slot);
    }
  }
}
