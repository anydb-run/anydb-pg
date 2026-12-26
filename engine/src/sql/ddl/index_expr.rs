//! Compiles one index key expression or partial predicate into the binary
//! expression payload shared by DML maintenance and partition remapping.

use core::ops::Range;

use anydb_base::{ColId, DatabaseId, OwnedDatum};
use anydb_expr::{ExprId, ExprNode, FuncId};
use anydb_index::{compile_expr, encode_expr_with_params, remap_expr_slots};
use anydb_plan::{BoundValue, PlanNode, Slot};
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::CapMask;
use anydb_sql_dialect::PgDialect;
use hipstr::{LocalHipByt, LocalHipStr};

use super::prelude::*;
use crate::engine::OrgId;

/// Compiles one index expression or predicate into its binary payload.
///
/// Propagates binder diagnostics directly, reports unsupported constructs
/// (such as volatile/system functions or non-boolean predicates) as `0A000`,
/// and surfaces encoding or kernel compilation failures as `XX000`.
pub(super) fn compile_index_expr_bytes<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  catalog: &EmbedCatalog,
  table: &TableMeta,
  expr_sql: &str,
  require_bool: bool,
) -> PgResult<Vec<u8>> {
  let schema_name = engine
    .catalog
    .dir
    .borrow()
    .schema_by_id(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      table.schema_id,
    )
    .map_or_else(|| String::from("public"), |schema| schema.name.to_string());
  let sql = format!(
    "SELECT ({expr_sql}) FROM {}.{}",
    anydb_gen::quote_ident::<PgDialect>(&schema_name),
    anydb_gen::quote_ident::<PgDialect>(table.name.as_str())
  );
  let bind_ctx = BindContext::new(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    auth.db_name.as_ref(),
    auth.principal_name.as_ref(),
  );
  let role = RoleContext {
    role_id: RoleId::new(auth.principal_id.get()),
    is_superuser: true,
    bypass_rls: true,
    cap_mask: CapMask::ALL,
  };
  let plan = bind_sql(catalog, bind_ctx, role, &sql)
    .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
  let Some(PlanNode::Project { input, item_li }) = plan.node(plan.root()) else {
    return Err(pg_error(
      SQLSTATE_FEATURE_NOT_SUPPORTED,
      "index expression must compile to a single projection",
    ));
  };
  if item_li.end.saturating_sub(item_li.start) != 1 {
    return Err(pg_error(
      SQLSTATE_FEATURE_NOT_SUPPORTED,
      "index expression must reference one scalar expression",
    ));
  }
  let item = plan
    .project_item_li
    .get(item_li.start as usize)
    .ok_or_else(|| internal("bound index expression item is missing"))?;
  let root_expr = item.expr;
  let Some(PlanNode::Scan(scan)) = plan.node(*input) else {
    return Err(pg_error(
      SQLSTATE_FEATURE_NOT_SUPPORTED,
      "index expression must read directly from the target table",
    ));
  };
  if scan.table_id != table.table_id {
    return Err(pg_error(
      SQLSTATE_FEATURE_NOT_SUPPORTED,
      "index expression cannot reference another table",
    ));
  }
  if require_bool
    && plan
      .expr_ty_li
      .get(root_expr.index())
      .is_none_or(|ty| ty.sql_type != SqlType::Bool)
  {
    return Err(pg_error(
      SQLSTATE_FEATURE_NOT_SUPPORTED,
      "index predicate must evaluate to boolean",
    ));
  }
  let table_col_id_li: Vec<ColId> = table
    .column_li
    .iter()
    .filter(|col| !col.dropped)
    .map(|col| col.col_id)
    .collect();
  let scan_col_li = plan
    .col_ref_li
    .get(scan.col_li.start as usize..scan.col_li.end as usize)
    .ok_or_else(|| internal("bound index scan column slice is out of bounds"))?;
  let mut cloner = ExprCloner {
    node_li: &plan.expr_node_li,
    arg_li: &plan.expr_arg_li,
    slot_li: &plan.slot_li,
    scan_col_li,
    table_col_id_li: &table_col_id_li,
    param_li: Vec::new(),
    out_node_li: Vec::new(),
    out_arg_li: Vec::new(),
    memo: vec![None; plan.expr_node_li.len()],
  };
  let root = cloner.map_node(root_expr)?;
  let raw = encode_expr_with_params(
    &cloner.out_node_li,
    &cloner.out_arg_li,
    root,
    &cloner.param_li,
  )
  .map_err(|err| {
    pg_error(
      SQLSTATE_INTERNAL_ERROR,
      format!("index expression encode failed for `{expr_sql}`: {err:?}"),
    )
  })?;
  compile_expr(&raw, table_col_id_li).map_err(|err| {
    pg_error(
      SQLSTATE_INTERNAL_ERROR,
      format!("index expression compile failed for `{expr_sql}`: {err:?}"),
    )
  })?;
  Ok(raw)
}

/// Whether stored index bytes use the binary expression layout.
pub(super) fn is_binary_expr(raw: &[u8]) -> bool {
  anydb_index::is_binary_expr(raw)
}

/// Remaps one binary expression payload from a parent layout to a child one.
pub(super) fn remap_expr_raw(
  parent: &TableMeta,
  child: &TableMeta,
  raw: &[u8],
) -> PgResult<Vec<u8>> {
  if !is_binary_expr(raw) {
    return Err(pg_error(
      SQLSTATE_INTERNAL_ERROR,
      format!(
        "invalid binary index expression payload on child \"{}\"",
        child.name
      ),
    ));
  }
  let parent_col_li = active_col_li(parent);
  let child_col_li = active_col_li(child);
  let src_to_dst: Vec<(ColId, ColId)> = parent
    .column_li
    .iter()
    .filter(|col| !col.dropped)
    .filter_map(|pcol| {
      child
        .column_li
        .iter()
        .find(|ccol| !ccol.dropped && ccol.name.as_str().eq_ignore_ascii_case(pcol.name.as_str()))
        .map(|ccol| (pcol.col_id, ccol.col_id))
    })
    .collect();
  remap_expr_slots(raw, &parent_col_li, &src_to_dst, &child_col_li).map_err(|err| {
    pg_error(
      SQLSTATE_INTERNAL_ERROR,
      format!(
        "index expression slot remap failed on child \"{}\": {err:?}",
        child.name
      ),
    )
  })
}

/// Active column identifiers in catalog order.
fn active_col_li(table: &TableMeta) -> Vec<ColId> {
  table
    .column_li
    .iter()
    .filter(|col| !col.dropped)
    .map(|col| col.col_id)
    .collect()
}

/// Whether a built-in function is volatile and cannot key an index.
const fn is_volatile_func(id: FuncId) -> bool {
  matches!(
    id,
    FuncId::Now
      | FuncId::TransactionTimestamp
      | FuncId::StatementTimestamp
      | FuncId::ClockTimestamp
      | FuncId::CurrentTimestamp
      | FuncId::CurrentDate
      | FuncId::CurrentTime
      | FuncId::LocalTime
      | FuncId::LocalTimestamp
      | FuncId::UuidV4
      | FuncId::UuidV7
      | FuncId::GenRandomUuid
      | FuncId::Random
      | FuncId::Sleep
      | FuncId::Notify
  )
}

/// Copies the reachable subgraph of one bound expression into a flat form.
struct ExprCloner<'a> {
  node_li: &'a [ExprNode],
  arg_li: &'a [ExprId],
  slot_li: &'a [Slot],
  scan_col_li: &'a [ColId],
  table_col_id_li: &'a [ColId],
  param_li: Vec<OwnedDatum>,
  out_node_li: Vec<ExprNode>,
  out_arg_li: Vec<ExprId>,
  memo: Vec<Option<u32>>,
}

impl ExprCloner<'_> {
  /// Copies one expression node, returning its output identifier.
  fn map_node(&mut self, id: ExprId) -> PgResult<ExprId> {
    let pos = id.index();
    if let Some(mapped) = self.memo.get(pos).copied().flatten() {
      return Ok(ExprId(mapped));
    }
    let node = self
      .node_li
      .get(pos)
      .ok_or_else(|| internal("expression node index out of bounds"))?
      .clone();
    let mapped = self.map_one(node)?;
    let out_index =
      u32::try_from(self.out_node_li.len()).map_err(|_| internal("expression node overflow"))?;
    self.out_node_li.push(mapped);
    if self.memo.len() <= pos {
      self.memo.resize(pos + 1, None);
    }
    self.memo[pos] = Some(out_index);
    Ok(ExprId(out_index))
  }

  /// Rewrites one node and its children into the output layout.
  fn map_one(&mut self, node: ExprNode) -> PgResult<ExprNode> {
    Ok(match node {
      ExprNode::Column(slot) => {
        let col_id = *self
          .scan_col_li
          .get(slot as usize)
          .ok_or_else(|| internal("expression column slot out of bounds"))?;
        if !self.table_col_id_li.contains(&col_id) {
          return Err(pg_error(
            SQLSTATE_INTERNAL_ERROR,
            "expression column not present in table",
          ));
        }
        ExprNode::Column(col_id.get())
      }
      ExprNode::Param(slot) => {
        let value = self.param_value(slot)?;
        let out_slot = u32::try_from(self.param_li.len())
          .map_err(|_| internal("expression parameter overflow"))?;
        self.param_li.push(value);
        ExprNode::Param(out_slot)
      }
      ExprNode::Unary { op, arg } => ExprNode::Unary {
        op,
        arg: self.map_node(arg)?,
      },
      ExprNode::Binary { op, left, right } => ExprNode::Binary {
        op,
        left: self.map_node(left)?,
        right: self.map_node(right)?,
      },
      ExprNode::And(left, right) => ExprNode::And(self.map_node(left)?, self.map_node(right)?),
      ExprNode::Or(left, right) => ExprNode::Or(self.map_node(left)?, self.map_node(right)?),
      ExprNode::Not(arg) => ExprNode::Not(self.map_node(arg)?),
      ExprNode::IsDistinct {
        left,
        right,
        negated,
      } => ExprNode::IsDistinct {
        left: self.map_node(left)?,
        right: self.map_node(right)?,
        negated,
      },
      ExprNode::Case { when_li, default } => ExprNode::Case {
        when_li: self.map_arg_range(when_li)?,
        default: self.map_node(default)?,
      },
      ExprNode::Coalesce(range) => ExprNode::Coalesce(self.map_arg_range(range)?),
      ExprNode::NullIf(left, right) => {
        ExprNode::NullIf(self.map_node(left)?, self.map_node(right)?)
      }
      ExprNode::Cast { arg, to, type_mod } => ExprNode::Cast {
        arg: self.map_node(arg)?,
        to,
        type_mod,
      },
      ExprNode::FuncCall { id, arg_li } => {
        if id.is_sys_func() || is_volatile_func(id) {
          return Err(pg_error(
            SQLSTATE_FEATURE_NOT_SUPPORTED,
            "functions in index expression must be marked IMMUTABLE",
          ));
        }
        ExprNode::FuncCall {
          id,
          arg_li: self.map_arg_range(arg_li)?,
        }
      }
      leaf => leaf,
    })
  }

  /// Copies one argument range into the output argument slice.
  fn map_arg_range(&mut self, range: Range<u32>) -> PgResult<Range<u32>> {
    let mut mapped = Vec::with_capacity(range.end.saturating_sub(range.start) as usize);
    for pos in range.start as usize..range.end as usize {
      let arg_id = *self
        .arg_li
        .get(pos)
        .ok_or_else(|| internal("expression argument index out of bounds"))?;
      mapped.push(self.map_node(arg_id)?);
    }
    let start = u32::try_from(self.out_arg_li.len())
      .map_err(|_| internal("expression arg start overflow"))?;
    self.out_arg_li.extend(mapped);
    let end =
      u32::try_from(self.out_arg_li.len()).map_err(|_| internal("expression arg end overflow"))?;
    Ok(start..end)
  }

  /// Lowers a `Text` or `Bytea` literal slot into an owned parameter.
  fn param_value(&self, slot: u32) -> PgResult<OwnedDatum> {
    match self
      .slot_li
      .get(slot as usize)
      .ok_or_else(|| internal("expression literal slot out of bounds"))?
    {
      Slot::Literal(BoundValue::Text(text)) => {
        Ok(OwnedDatum::Text(LocalHipStr::from(text.as_str())))
      }
      Slot::Literal(BoundValue::Bytea(raw)) => {
        Ok(OwnedDatum::Bytea(LocalHipByt::from(raw.as_slice())))
      }
      _ => Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "unsupported literal parameter in index expression",
      )),
    }
  }
}
