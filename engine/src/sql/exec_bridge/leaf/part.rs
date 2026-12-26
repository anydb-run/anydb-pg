//! Partition child resolution and primary-key scan probe helpers.

use anydb_base::DatabaseId;
use anydb_exec::{Error as ExecError, PkScanPart, Predicate, Result as ExecResult, ScalarExpr};
use anydb_partition::PartitionDirectory;
use anydb_spi_kv::KvStore;
use anydb_spi_type::TableId as SpiTableId;

use super::*;

/// Partition child descriptors and directories keyed by logical parent table ID.
pub(in crate::sql::exec_bridge) type PartitionMaps = (
  HashMap<TableId, Vec<TableMeta>>,
  HashMap<TableId, PartitionDirectory>,
);

/// Collects leaf partition descriptors for every partitioned scan in `plan`.
pub(in crate::sql::exec_bridge) fn collect_part_child_map<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  plan: &PlanRef<'_>,
  table_map: &HashMap<TableId, TableMeta>,
) -> PartitionMaps {
  let org_id = OrgId::new(auth.tenant_id.get());
  let db_id = DatabaseId::new(auth.db_id.get());
  let dir = engine.catalog.dir.borrow();
  let mut part_child_map: HashMap<TableId, Vec<TableMeta>> = HashMap::default();
  let mut part_dir_map: HashMap<TableId, PartitionDirectory> = HashMap::default();
  for node in plan.node_li.iter() {
    if let PlanNode::Scan(scan) = node
      && let Some(meta) = table_map.get(&scan.table_id)
      && engine
        .tier2
        .is_partitioned(meta.org_id, meta.db_id, meta.table_id)
    {
      let mut stack = engine
        .tier2
        .partition_child_li(meta.org_id, meta.db_id, meta.table_id);
      let mut child_li = Vec::new();
      while let Some(route) = stack.pop() {
        let child_id = TableId::new(route.table_id);
        if engine
          .tier2
          .is_partitioned(meta.org_id, meta.db_id, child_id)
        {
          stack.extend(
            engine
              .tier2
              .partition_child_li(meta.org_id, meta.db_id, child_id),
          );
          continue;
        }
        if let Some(child) = dir.table_by_id(org_id, db_id, child_id) {
          child_li.push(child.meta.clone());
        }
      }
      part_child_map.insert(meta.table_id, child_li);
      if let Some(part_dir) =
        engine
          .tier2
          .partition_directory(meta.org_id, meta.db_id, meta.table_id)
      {
        part_dir_map.insert(meta.table_id, part_dir);
      }
    }
  }
  (part_child_map, part_dir_map)
}

/// Inputs to check primary-key scan probe eligibility for one scan leaf.
pub(in crate::sql::exec_bridge) struct PkScanPartReq<'a, B: KvStore + Clone + 'static> {
  pub(in crate::sql::exec_bridge) plan: &'a PlanRef<'a>,
  pub(in crate::sql::exec_bridge) id: PlanId,
  pub(in crate::sql::exec_bridge) plan_owner: &'a Rc<PlanIr>,
  pub(in crate::sql::exec_bridge) txn: &'a Rc<Mutex<SqlTxn<B>>>,
  pub(in crate::sql::exec_bridge) param_owned: &'a [OwnedDatum],
  pub(in crate::sql::exec_bridge) table_map: &'a HashMap<TableId, TableMeta>,
  pub(in crate::sql::exec_bridge) transition_table_map: Option<&'a TransitionTableMap>,
  pub(in crate::sql::exec_bridge) part_child_map: &'a HashMap<TableId, Vec<TableMeta>>,
}

/// Shared primary-key scan probe eligibility check used by `Compiler` lowering.
pub(in crate::sql::exec_bridge) fn build_pk_scan_part_opt<B: KvStore + Clone + 'static>(
  req: PkScanPartReq<'_, B>,
) -> ExecResult<Option<PkScanPart<B>>> {
  let PkScanPartReq {
    plan,
    id,
    plan_owner,
    txn,
    param_owned,
    table_map,
    transition_table_map,
    part_child_map,
  } = req;
  let Some(PlanNode::Scan(scan)) = plan.node(id) else {
    return Ok(None);
  };
  let in_transition = transition_table_map.is_some_and(|map| map.contains_key(&scan.table_id));
  let is_partitioned = part_child_map.contains_key(&scan.table_id);
  let has_lock = scan_lock_of(plan, id).is_some();
  if scan.table_id.get() <= SpiTableId::STATIC_MAX || in_transition || is_partitioned || has_lock {
    return Ok(None);
  }
  let Some(meta) = table_map.get(&scan.table_id).cloned() else {
    return Err(ExecError::Invalid("scanned relation is not in catalog"));
  };
  let handle = handle_col(&meta);
  let store = TableStore::new(meta, handle).map_err(ExecError::from)?;
  let projection = extract_col_ref_li(plan, scan.col_li.clone())?;
  let residual = scan.filter.map(|expr| {
    Predicate::Bound(ScalarExpr::Bound(Box::new(anydb_exec::BoundScalar {
      plan: Rc::clone(plan_owner),
      expr,
      slot: Rc::new(SlotValue {
        param_li: param_owned.to_vec(),
        ..SlotValue::default()
      }),
    })))
  });
  Ok(Some(PkScanPart {
    store,
    txn: Rc::clone(txn),
    projection,
    residual,
  }))
}
