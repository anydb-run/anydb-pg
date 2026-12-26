//! Sub-plan leaf builder and system-view scan execution.

use std::rc::Rc;

use anydb_expr::ParamValue;
use anydb_pg_sysview::{CatalogKind, RelSource, RelationSpec};
use anydb_plan::opt::keyrange::prune_scan_with_params;
use anydb_spi_kv::KvStore;
use anydb_spi_type::TableId as SpiTableId;

use super::{prelude::*, *};
use crate::static_rel::{StaticRowChunkSource, StaticScanMap};

pub(super) struct SubLeafCfg<'a, B: KvStore + Clone + 'static> {
  pub(super) plan_rc: &'a Rc<PlanIr>,
  pub(super) table_map: &'a HashMap<TableId, TableMeta>,
  pub(super) txn: Rc<Mutex<SqlTxn<B>>>,
  pub(super) param_owned: &'a [OwnedDatum],
  pub(super) sys_host: Option<Rc<PgQueryHost<B>>>,
  pub(super) engine_rc: Rc<EngineCtx<B>>,
  pub(super) static_scans: Option<Rc<StaticScanMap>>,
}

pub(super) fn build_sub_leaf<B: KvStore + Clone + 'static>(
  cfg: SubLeafCfg<'_, B>,
) -> Rc<RefCell<impl LeafBuilder<B> + 'static>> {
  let table_map = cfg.table_map.clone();
  let txn = cfg.txn;
  let param_owned = cfg.param_owned.to_vec();
  let plan_for_leaf = Rc::clone(cfg.plan_rc);
  let sys_host = cfg.sys_host;
  let engine_rc = cfg.engine_rc;
  let static_scans = cfg.static_scans;
  Rc::new(RefCell::new(move |plan: &PlanRef<'_>, id: PlanId| {
    let Some(node) = plan.node(id) else {
      return Ok(None);
    };
    match node {
      PlanNode::Scan(scan) => {
        let Some(meta) = table_map.get(&scan.table_id).cloned() else {
          return Err(ExecError::Invalid("scanned relation is not in catalog"));
        };
        let projection = extract_col_ref_li(plan, scan.col_li.clone())?;
        let mut out_ty: Vec<SqlType> = projection
          .iter()
          .map(|cid| {
            meta
              .column(*cid)
              .map_or(SqlType::Unknown, |col| col.pg_type)
          })
          .collect();
        for sys in &scan.sys_col_li {
          out_ty.push(sys.sql_type());
        }
        if scan.table_id.get() <= SpiTableId::STATIC_MAX
          && let Some(schema) = engine_rc.static_schema(scan.table_id)
        {
          let rows = static_scans
            .as_ref()
            .and_then(|map| map.rows(scan.table_id))
            .map(<[_]>::to_vec)
            .unwrap_or_default();
          let mut exec = PhysExec::Scan(Box::new(ScanExec::Chunk(ChunkRowsExec::new(
            out_ty.clone(),
            Box::new(StaticRowChunkSource::new(
              rows,
              projection,
              scan.sys_col_li.clone(),
              schema,
            )),
          ))));
          if let Some(expr) = scan.filter {
            let pred = Predicate::Bound(ScalarExpr::Bound(Box::new(anydb_exec::BoundScalar {
              plan: Rc::clone(&plan_for_leaf),
              expr,
              slot: Rc::new(SlotValue {
                param_li: param_owned.clone(),
                ..SlotValue::default()
              }),
            })));
            let exec_schema = exec.schema().to_vec();
            exec = PhysExec::Filter(FilterExec::new(Box::new(exec), pred, exec_schema));
          }
          return Ok(Some(Box::new(exec)));
        }
        let handle = handle_col(&meta);
        let store = TableStore::new(meta.clone(), handle).map_err(ExecError::from)?;
        let mut table_scan = TableScanExec::new(store, Rc::clone(&txn), projection.clone(), out_ty)
          .with_sys_col_li(scan.sys_col_li.clone());
        if let Some(key_slot) = scan.key_slot {
          let param_val_li: Vec<Option<ParamValue<'_>>> =
            param_owned.iter().map(owned_datum_to_param).collect();
          if let Ok(pruned) = prune_scan_with_params(plan, scan.filter, key_slot, &param_val_li)
            && let Some(range_li) = handle_range_li(&meta, &pruned.range_li)
          {
            table_scan = table_scan.with_range_li(range_li);
          }
        }
        if let Some(used_slot_li) = compute_scan_used_slot_li(
          plan,
          id,
          projection.len().saturating_add(scan.sys_col_li.len()),
        ) && used_slot_li.len() < projection.len().saturating_add(scan.sys_col_li.len())
        {
          table_scan = table_scan.with_decode_slot_li(used_slot_li);
        }
        if let Some(expr) = scan.filter {
          table_scan = table_scan.with_residual(Predicate::Bound(ScalarExpr::Bound(Box::new(
            anydb_exec::BoundScalar {
              plan: Rc::clone(&plan_for_leaf),
              expr,
              slot: Rc::new(SlotValue {
                param_li: param_owned.clone(),
                ..SlotValue::default()
              }),
            },
          ))));
        }
        Ok(Some(Box::new(PhysExec::Scan(Box::new(ScanExec::Table(
          table_scan,
        ))))))
      }
      PlanNode::SysViewScan(scan) => build_sys_scan_exec(SysScanCfg {
        scan_id: id,
        scan,
        effect: None,
        plan_rc: &plan_for_leaf,
        param_owned: &param_owned,
        sys_host: sys_host.clone(),
        now_micro: 0,
      })
      .map(|exec| Some(Box::new(exec))),
      _ => Ok(None),
    }
  }))
}

/// Half-open base-table handle boundaries passed to `TableScanExec::with_range_li`.
type HandleRangeLi = Vec<(Option<Vec<u8>>, Option<Vec<u8>>)>;

/// Converts one bound statement parameter datum for `prune_scan_with_params`.
fn owned_datum_to_param(datum: &OwnedDatum) -> Option<ParamValue<'_>> {
  match datum {
    OwnedDatum::Bool(v) => Some(ParamValue::Bool(*v)),
    OwnedDatum::Int1(v) => Some(ParamValue::Int(i64::from(*v))),
    OwnedDatum::Int2(v) => Some(ParamValue::Int(i64::from(*v))),
    OwnedDatum::Int4(v) => Some(ParamValue::Int(i64::from(*v))),
    OwnedDatum::Int8(v) => Some(ParamValue::Int(*v)),
    OwnedDatum::Uint1(v) => Some(ParamValue::Uint(u64::from(*v))),
    OwnedDatum::Uint2(v) => Some(ParamValue::Uint(u64::from(*v))),
    OwnedDatum::Uint4(v) => Some(ParamValue::Uint(u64::from(*v))),
    OwnedDatum::Uint8(v) => Some(ParamValue::Uint(*v)),
    OwnedDatum::Oid(v) => Some(ParamValue::Uint(u64::from(*v))),
    OwnedDatum::Float4(v) => Some(ParamValue::Float(f64::from(*v).to_bits())),
    OwnedDatum::Float8(v) => Some(ParamValue::Float(v.to_bits())),
    OwnedDatum::Text(s) => Some(ParamValue::Text(s.as_str())),
    OwnedDatum::Bytea(b) => Some(ParamValue::Bytea(b.as_slice())),
    _ => None,
  }
}

/// Converts pruned key ranges into base-table handle spans accepted by
/// `TableScanExec::with_range_li`.
fn handle_range_li(meta: &TableMeta, range_li: &[KeyRange]) -> Option<HandleRangeLi> {
  if range_li.is_empty() {
    return None;
  }
  let int_handle = ctx_key::table_has_int_handle(meta);
  let mut out = Vec::with_capacity(range_li.len());
  for range in range_li {
    if matches!(range.begin, KeyBound::Unbounded) && matches!(range.end, KeyBound::Unbounded) {
      return None;
    }
    let begin = match &range.begin {
      KeyBound::Unbounded => None,
      KeyBound::Included(key) | KeyBound::Excluded(key) => {
        Some(ctx_key::range_key_suffix(int_handle, key)?.to_vec())
      }
    };
    let end = match &range.end {
      KeyBound::Unbounded => None,
      KeyBound::Excluded(key) => Some(ctx_key::range_key_suffix(int_handle, key)?.to_vec()),
      KeyBound::Included(key) => {
        let suffix = ctx_key::range_key_suffix(int_handle, key)?;
        prefix_end(suffix)
      }
    };
    out.push((begin, end));
  }
  Some(out)
}

pub(super) struct SysScanCfg<'a, B: KvStore + Clone + 'static> {
  pub(super) scan_id: PlanId,
  pub(super) scan: &'a SysViewScanNode,
  /// Session effect collector carrying the statement time zone.
  pub(super) effect: Option<&'a RefCell<EvalEffect>>,
  pub(super) plan_rc: &'a Rc<PlanIr>,
  pub(super) param_owned: &'a [OwnedDatum],
  pub(super) sys_host: Option<Rc<PgQueryHost<B>>>,
  /// Statement timestamp shared by the system-view filter.
  pub(super) now_micro: i64,
}

/// Whether `id` may be folded into a scan bound at statement start.
///
/// A bound literal or query parameter is a statement constant. A subquery,
/// outer reference, aggregate or window slot is produced by the executor, so
/// folding it here would read the unevaluated `NULL` placeholder and turn a
/// satisfiable `OR` branch into a false one.
pub(super) fn expr_is_const(plan: &PlanRef<'_>, id: ExprId) -> bool {
  let Some(node) = plan.expr.node(id) else {
    return false;
  };
  match node {
    ExprNode::Column(_) => false,
    ExprNode::Param(slot) => matches!(
      plan.slot_li.get(*slot as usize),
      Some(Slot::Literal(_) | Slot::Param(_))
    ),
    ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg) => {
      expr_is_const(plan, *arg)
    }
    ExprNode::Binary { left, right, .. }
    | ExprNode::And(left, right)
    | ExprNode::Or(left, right)
    | ExprNode::IsDistinct { left, right, .. }
    | ExprNode::NullIf(left, right) => expr_is_const(plan, *left) && expr_is_const(plan, *right),
    ExprNode::Case { when_li, default } => {
      plan
        .expr
        .arg_slice(when_li.clone())
        .is_some_and(|arg_li| arg_li.iter().all(|child| expr_is_const(plan, *child)))
        && expr_is_const(plan, *default)
    }
    ExprNode::Coalesce(range) => plan
      .expr
      .arg_slice(range.clone())
      .is_some_and(|arg_li| arg_li.iter().all(|child| expr_is_const(plan, *child))),
    // A system or volatile function reads session state or the clock, so its
    // value is not a statement constant even when every argument is.
    ExprNode::FuncCall { id, arg_li } => {
      !id.is_sys_func()
        && !id.is_volatile()
        && plan
          .expr
          .arg_slice(arg_li.clone())
          .is_some_and(|arg_li| arg_li.iter().all(|child| expr_is_const(plan, *child)))
    }
    _ => true,
  }
}

pub(super) fn is_sys_key_col(ir: &ExprIr<'_>, mut expr_id: ExprId, key_slot: u32) -> bool {
  while let Some(node) = ir.node(expr_id) {
    match node {
      ExprNode::Column(slot) => return *slot == key_slot,
      ExprNode::Cast {
        arg,
        to:
          SqlType::Oid
          | SqlType::Regclass
          | SqlType::Int4
          | SqlType::Int8
          | SqlType::Uint4
          | SqlType::Uint8,
        ..
      } => expr_id = *arg,
      _ => return false,
    }
  }
  false
}

/// Returns the column slot supporting equality point lookup for a virtual
/// relation, driven by [`RelationSpec`] metadata instead of hardcoded OIDs.
fn sys_view_point_key_slot(spec: &RelationSpec) -> Option<u32> {
  match spec.source {
    RelSource::Catalog(CatalogKind::Attribute) => {
      u32::try_from(spec.column_index("attrelid")?).ok()
    }
    _ => None,
  }
}

pub(super) fn collect_scan_pred_li(
  plan: &PlanRef<'_>,
  scan_id: PlanId,
  scan_filter: Option<ExprId>,
) -> Vec<ExprId> {
  let mut pred_li = Vec::new();
  if let Some(filter) = scan_filter {
    pred_li.push(filter);
  }
  for node in plan.node_li {
    if let PlanNode::Filter { input, pred } = node
      && *input == scan_id
    {
      pred_li.push(*pred);
    }
  }
  pred_li
}

/// Collects a scan's predicates paired with the node that owns each of them.
pub(super) fn collect_scan_pred_owner_li(
  plan: &PlanRef<'_>,
  scan_id: PlanId,
  scan_filter: Option<ExprId>,
) -> Vec<(PlanId, ExprId)> {
  let mut pred_li = Vec::new();
  if let Some(filter) = scan_filter {
    pred_li.push((scan_id, filter));
  }
  for (idx, node) in plan.node_li.iter().enumerate() {
    if let PlanNode::Filter { input, pred } = node
      && *input == scan_id
    {
      let owner = PlanId(u32::try_from(idx).unwrap_or(u32::MAX));
      pred_li.push((owner, *pred));
    }
  }
  pred_li
}

pub(super) fn collect_conjunct_li(ir: &ExprIr<'_>, pred_li: &[ExprId]) -> Vec<ExprId> {
  let mut out = Vec::new();
  let mut stack: Vec<ExprId> = pred_li.iter().copied().rev().collect();
  while let Some(id) = stack.pop() {
    match ir.node(id) {
      Some(ExprNode::And(left, right)) => {
        stack.push(*right);
        stack.push(*left);
      }
      Some(_) => out.push(id),
      None => {}
    }
  }
  out
}

/// Extracts an equality point lookup on the metadata-declared key column slot.
pub(super) fn extract_sys_key_u32<B: KvStore + Clone + 'static>(
  plan: &PlanRef<'_>,
  scan_id: PlanId,
  scan_filter: Option<ExprId>,
  key_slot: u32,
  slot: &SlotValue,
  env: EvalEnv<'_, PgQueryProvider<B>>,
) -> Option<u32> {
  let pred_li = collect_scan_pred_li(plan, scan_id, scan_filter);
  for expr_id in collect_conjunct_li(&plan.expr, &pred_li) {
    let Some(ExprNode::Binary {
      op: BinaryOp::Eq,
      left,
      right,
    }) = plan.expr.node(expr_id)
    else {
      continue;
    };
    let val_expr = if is_sys_key_col(&plan.expr, *left, key_slot) {
      *right
    } else if is_sys_key_col(&plan.expr, *right, key_slot) {
      *left
    } else {
      continue;
    };
    if !expr_is_const(plan, val_expr) {
      continue;
    }
    let Ok(datum) = eval_expr_env(plan, val_expr, &[], slot, env) else {
      continue;
    };
    match datum {
      OwnedDatum::Oid(oid) => return Some(oid),
      OwnedDatum::Int4(v) if v >= 0 => return u32::try_from(v).ok(),
      OwnedDatum::Int8(v) if v >= 0 => return u32::try_from(v).ok(),
      _ => {}
    }
  }
  None
}

pub(super) fn build_sys_scan_exec<B: KvStore + Clone + 'static>(
  cfg: SysScanCfg<'_, B>,
) -> Result<PhysExec<B>, ExecError> {
  let Some(spec) = relation_by_oid(cfg.scan.view_id) else {
    return Err(ExecError::Invalid("virtual relation is not registered"));
  };
  let attrelid = if let Some(key_slot) = sys_view_point_key_slot(spec) {
    let plan_ref = PlanIr::as_ref(cfg.plan_rc);
    let eval_slot = SlotValue {
      param_li: cfg.param_owned.to_vec(),
      ..SlotValue::default()
    };
    let env = EvalEnv {
      host: cfg.sys_host.as_deref(),
      policy: dialect_policy::<PgDialect>(),
      now_micro: Some(cfg.now_micro),
      effect: cfg
        .effect
        .or_else(|| cfg.sys_host.as_ref().and_then(|host| host.effect())),
    };
    extract_sys_key_u32(
      &plan_ref,
      cfg.scan_id,
      cfg.scan.filter,
      key_slot,
      &eval_slot,
      env,
    )
  } else {
    None
  };
  let out_ty: Vec<SqlType> = spec.col_li.iter().map(|col| col.sql_type).collect();
  // The execution context carries the linked provider; the operator opens a
  // streaming scan handle on its first pull.
  let mut scan_exec = SysScanExec::new(cfg.scan.view_id, out_ty.clone())?;
  if let Some(attrelid) = attrelid {
    scan_exec = scan_exec.with_attrelid(attrelid);
  }
  let mut exec = PhysExec::Scan(Box::new(ScanExec::Virtual(scan_exec)));
  if let Some(filter) = cfg.scan.filter {
    let pred = Predicate::Bound(ScalarExpr::Bound(Box::new(anydb_exec::BoundScalar {
      plan: Rc::clone(cfg.plan_rc),
      expr: filter,
      slot: Rc::new(SlotValue {
        param_li: cfg.param_owned.to_vec(),
        ..SlotValue::default()
      }),
    })));
    exec = PhysExec::Filter(FilterExec::new(Box::new(exec), pred, out_ty));
  }
  Ok(exec)
}
