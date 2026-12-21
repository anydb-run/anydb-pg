//! Closure-backed leaf builder adapter.

use anydb_exec::ExistsPartialAggLeaf;
use anydb_plan::opt::ExistsPartialAggSpec;

use super::*;

/// Closure-backed builder that forwards the correlated outer stack.
pub(super) struct LeafFn<F, G, H> {
  // Fields are shared with the parent leaf module constructor.
  pub(super) f: F,
  pub(super) pk_f: G,
  pub(super) exists_agg_f: H,
  pub(super) plan: Rc<RefCell<Rc<PlanIr>>>,
  pub(super) partial_agg_map: HashMap<PlanId, PartialAggLayout>,
}

impl<F, G, H, B: KvClient> LeafBuilder<B> for LeafFn<F, G, H>
where
  F: FnMut(&PlanRef<'_>, PlanId, LeafOuter<'_>, &Rc<PlanIr>) -> ExecResult<Option<Box<PhysExec<B>>>>
    + 'static,
  G: FnMut(&PlanRef<'_>, PlanId) -> ExecResult<Option<PkScanPart<B>>> + 'static,
  H: FnMut(
      &PlanRef<'_>,
      PlanId,
      &ExistsPartialAggSpec,
    ) -> ExecResult<Option<ExistsPartialAggLeaf<B>>>
    + 'static,
{
  fn build_leaf(&mut self, plan: &PlanRef<'_>, id: PlanId) -> ExecResult<Option<Box<PhysExec<B>>>> {
    let current = Rc::clone(&self.plan.borrow());
    (self.f)(plan, id, None, &current)
  }

  fn build_leaf_with_outer(
    &mut self,
    plan: &PlanRef<'_>,
    id: PlanId,
    outer: LeafOuter<'_>,
  ) -> ExecResult<Option<Box<PhysExec<B>>>> {
    let current = Rc::clone(&self.plan.borrow());
    (self.f)(plan, id, outer, &current)
  }

  fn build_pk_scan_part(
    &mut self,
    plan: &PlanRef<'_>,
    id: PlanId,
  ) -> ExecResult<Option<PkScanPart<B>>> {
    (self.pk_f)(plan, id)
  }

  fn sync_plan(&mut self, plan: &Rc<PlanIr>) {
    *self.plan.borrow_mut() = Rc::clone(plan);
  }

  fn partial_agg_layout(&self, scan_id: PlanId) -> Option<PartialAggLayout> {
    self.partial_agg_map.get(&scan_id).cloned()
  }

  fn build_exists_partial_agg_leaf(
    &mut self,
    plan: &PlanRef<'_>,
    scan_id: PlanId,
    spec: &ExistsPartialAggSpec,
  ) -> ExecResult<Option<ExistsPartialAggLeaf<B>>> {
    (self.exists_agg_f)(plan, scan_id, spec)
  }
}
