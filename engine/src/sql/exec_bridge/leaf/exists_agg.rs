//! `EXISTS` subquery partial-aggregation leaf hook.

use anydb_exec::{ExistsPartialAggLeaf, Result as ExecResult};
use anydb_spi_kv::KvStore;
use anydb_plan::opt::ExistsPartialAggSpec;

use super::*;

/// Optional `EXISTS` partial-aggregation leaf returned for one subquery scan.
type ExistsAggOut<B> = ExecResult<Option<ExistsPartialAggLeaf<B>>>;

/// Returns the `EXISTS` partial-aggregation leaf builder (local execution handles the fallback).
pub(super) fn make_exists_partial_agg_fn<B: KvStore + Clone + 'static>(
) -> impl FnMut(&PlanRef<'_>, PlanId, &ExistsPartialAggSpec) -> ExistsAggOut<B> {
  |_plan, _scan_id, _spec| Ok(None)
}
