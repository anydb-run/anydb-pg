//! Synchronous C-ABI `SPI_execute` over a lazily loaded table cache.
//!
//! The native ABI callback cannot await the executor, so the first call only
//! binds the statement and records the relations it needs. The async layer
//! loads exactly those relations from the live transaction and replays the
//! statement; later calls evaluate pure queries against the warm cache.

use std::rc::Rc;

use anydb_base::{ColId, OwnedDatum, SqlType, TableId};
use anydb_catalog::{ColumnMeta, TableMeta};
use anydb_engine_spi::SessionIdentity;
use anydb_exec::{
  DataRow, EvalEnv, SlotValue, SyncCheckpoint, dialect_policy, predicate_holds_env,
};
use anydb_expr::{ExprId, ExprNode, FuncId as ExprFuncId};
use anydb_kv::{KvClient, TiKvClient};
use anydb_pg_binder::bind_sql;
use anydb_pg_err::{SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_READ_ONLY_SQL_TRANSACTION};
use anydb_pg_sysview::PgSysViewProvider;
use anydb_plan::{
  AggFunc, BindContext, CatalogView, PlanId, PlanIr, PlanNode, PlanRef, RoleContext,
  SequenceCallKind, StmtKind,
};
use anydb_plugin_spi::{PluginSqlResult, PluginSqlRow, Result as PluginResult, plugin_err};
use anydb_sql_dialect::PgDialect;
use anydb_store::TableStore;
use ihash::HashMap;

use super::{
  plan_eval::{self, exec_plugin_err},
  util::tick,
};
use crate::{
  engine::{EmbedCatalog, EngineCtx},
  sql::{
    dml_host::scan::scan_table_all,
    exec_bridge::{check_plan_table_priv, exec_diag, handle_col, internal, store_diag},
    util::effective_search_path,
  },
};

/// One result of a synchronous `SPI_execute` call.
pub(crate) type SpiOutcome = PluginSqlResult;

type SpiRowPair = (Vec<u8>, Vec<(ColId, OwnedDatum)>);

/// Rows of one relation loaded on demand for the C ABI SPI path.
struct CachedTable {
  meta: TableMeta,
  row_li: Vec<DataRow>,
}

/// Catalog snapshot plus the checkpoint active when the relation was requested.
///
/// Cold loading runs after the executor context is dropped, so the snapshot
/// carries the captured abort token and deadline budget to the conversion loop.
pub(crate) struct SpiCatalog {
  catalog: Rc<EmbedCatalog>,
  checkpoint: SyncCheckpoint,
}

/// Session-scoped cache backing synchronous `SPI_execute`.
pub(crate) struct SpiCache<B: KvClient = TiKvClient> {
  engine: Rc<EngineCtx<B>>,
  auth: SessionIdentity,
  bypass_rls: bool,
  catalog: Rc<EmbedCatalog>,
  guc: HashMap<String, String>,
  now_micro: i64,
  table_map: HashMap<TableId, CachedTable>,
  missing: Vec<TableId>,
  checkpoint: SyncCheckpoint,
}

impl<B: KvClient> SpiCache<B> {
  /// Builds one cache bound to the session identity and catalog.
  pub(crate) fn new(
    engine: Rc<EngineCtx<B>>,
    auth: SessionIdentity,
    bypass_rls: bool,
    catalog: Rc<EmbedCatalog>,
    guc: HashMap<String, String>,
    now_micro: i64,
  ) -> Self {
    Self {
      engine,
      auth,
      bypass_rls,
      catalog,
      guc,
      now_micro,
      table_map: HashMap::default(),
      missing: Vec::new(),
      checkpoint: SyncCheckpoint::none(),
    }
  }

  /// Relations whose rows the next async replay must load.
  pub(crate) fn missing_table_li(&self) -> Vec<TableId> {
    self.missing.clone()
  }

  /// Whether `table_id` is already cached.
  pub(crate) fn has_table(&self, table_id: TableId) -> bool {
    self.table_map.contains_key(&table_id)
  }

  /// Catalog snapshot and checkpoint shared by this cache.
  pub(crate) fn catalog(&self) -> SpiCatalog {
    SpiCatalog {
      catalog: Rc::clone(&self.catalog),
      checkpoint: self.checkpoint.clone(),
    }
  }

  /// Whether any call recorded a relation that still needs loading.
  pub(crate) fn needs_reload(&self) -> bool {
    !self.missing.is_empty()
  }

  /// Forgets the reload request after a successful replay.
  pub(crate) fn clear_missing(&mut self) {
    self.missing.clear();
  }

  /// Fetches one relation from the live transaction without holding any cache borrow.
  pub(crate) async fn fetch_table(
    catalog: &SpiCatalog,
    txn: &mut anydb_store::SqlTxn<B>,
    table_id: TableId,
  ) -> anydb_pg_proto::PgResult<(TableMeta, Vec<DataRow>)> {
    let Some(meta) = catalog
      .catalog
      .table_by_id(table_id)
      .map(|snap| snap.meta.clone())
    else {
      return Err(internal("SPI relation is not in the catalog"));
    };
    let store = TableStore::new(meta.clone(), handle_col(&meta)).map_err(store_diag)?;
    let full_proj = store.full_projection();
    let pair_li = scan_table_all(txn, &store, &full_proj).await?;
    let row_li = convert_spi_row_li(&meta.column_li, pair_li, &catalog.checkpoint)?;
    Ok((meta, row_li))
  }

  /// Inserts one fetched relation into this cache.
  pub(crate) fn insert_table(&mut self, table_id: TableId, meta: TableMeta, row_li: Vec<DataRow>) {
    self
      .table_map
      .insert(table_id, CachedTable { meta, row_li });
  }

  /// Executes one `SPI_execute` query against the warm cache.
  ///
  /// The cache evaluates pure reads only: a mutating statement is rejected
  /// with the read-only diagnostic when the caller declared `read_only`, and
  /// with the feature diagnostic otherwise, so no synchronous call can ever
  /// stage a write outside the statement's own transaction bookkeeping.
  pub(crate) fn exec(
    &mut self,
    sql: &str,
    read_only: bool,
    max_row: u64,
  ) -> PluginResult<SpiOutcome> {
    if let Some(active) = SyncCheckpoint::current() {
      self.checkpoint = active;
    } else {
      self.checkpoint = SyncCheckpoint::none();
    }
    let plan = bind_sql(
      self.catalog.as_ref(),
      bind_context(&self.auth, &self.guc),
      role_context(&self.auth, self.bypass_rls),
      sql,
    )
    .map_err(|err| plugin_err(err.sqlstate(), err.to_string()))?;
    check_plan_table_priv(&self.engine, &self.auth, Some(&self.catalog), &plan)
      .map_err(|diag| plugin_err(diag.sqlstate, diag.message))?;
    if read_only && let Some(name) = plan_mutating_sequence_fn(&plan) {
      return Err(plugin_err(
        SQLSTATE_READ_ONLY_SQL_TRANSACTION,
        format!("cannot execute {name}() in a read-only transaction"),
      ));
    }
    if plan_writes(&plan) {
      return Err(if read_only {
        plugin_err(
          SQLSTATE_READ_ONLY_SQL_TRANSACTION,
          format!(
            "cannot execute {} in a read-only call",
            stmt_word(plan.stmt_kind())
          ),
        )
      } else {
        plugin_err(
          SQLSTATE_FEATURE_NOT_SUPPORTED,
          "synchronous SPI cannot execute data-modifying statements".to_owned(),
        )
      });
    }
    let plan_ref = PlanIr::as_ref(&plan);
    let mut missing = Vec::new();
    for node in plan_ref.node_li {
      if let PlanNode::Scan(scan) = node
        && !self.table_map.contains_key(&scan.table_id)
        && !missing.contains(&scan.table_id)
      {
        missing.push(scan.table_id);
      }
    }
    let output_li = plan.output_li();
    let col_name_li: Vec<String> = output_li
      .iter()
      .map(|out| {
        plan
          .name_li()
          .get(out.name_id as usize)
          .map_or_else(String::new, |name| name.as_str().to_owned())
      })
      .collect();
    let col_ty_li: Vec<SqlType> = output_li.iter().map(|out| out.sql_type).collect();
    if !missing.is_empty() {
      for table_id in missing {
        if !self.missing.contains(&table_id) {
          self.missing.push(table_id);
        }
      }
      return Ok(PluginSqlResult {
        col_name_li,
        col_ty_li,
        row_li: Vec::new(),
        affected_row_cnt: 0,
      });
    }
    let mut row_li = self.eval_node(&plan_ref, plan.root(), &SlotValue::default())?;
    if max_row != 0 {
      row_li.truncate(usize::try_from(max_row).unwrap_or(usize::MAX));
    }
    let affected_row_cnt = u64::try_from(row_li.len()).unwrap_or(u64::MAX);
    let mut plugin_row_li = Vec::with_capacity(row_li.len());
    for (row_idx, value_li) in row_li.into_iter().enumerate() {
      tick(&self.checkpoint, row_idx)?;
      plugin_row_li.push(PluginSqlRow { value_li });
    }
    Ok(PluginSqlResult {
      col_name_li,
      col_ty_li,
      row_li: plugin_row_li,
      affected_row_cnt,
    })
  }

  fn eval_node(
    &self,
    plan: &PlanRef<'_>,
    id: PlanId,
    slot: &SlotValue,
  ) -> PluginResult<Vec<DataRow>> {
    let env = self.env();
    let eval = plan_eval::PlanEval {
      slot,
      env,
      checkpoint: &self.checkpoint,
    };
    let Some(node) = plan.node(id) else {
      return Err(spi_error("plan node is missing"));
    };
    match node {
      PlanNode::SingleRow => Ok(vec![Vec::new()]),
      PlanNode::Values(values) => {
        let start = values.item_li.start as usize;
        let end = values.item_li.end as usize;
        let width = values.col_len.max(1) as usize;
        let expr_li = plan.expr_ref_li.get(start..end).unwrap_or_default();
        plan_eval::values_rows(plan, expr_li, width, &eval)
      }
      PlanNode::Scan(scan) => {
        let table = self
          .table_map
          .get(&scan.table_id)
          .ok_or_else(|| spi_error("SPI relation is not loaded"))?;
        let col_ref_li = plan
          .col_ref_li
          .get(scan.col_li.start as usize..scan.col_li.end as usize)
          .unwrap_or_default();
        let idx_li: Vec<usize> = col_ref_li
          .iter()
          .map(|col_id| {
            table
              .meta
              .column_li
              .iter()
              .position(|col| !col.dropped && col.col_id == *col_id)
              .unwrap_or(usize::MAX)
          })
          .collect();
        let mut out = Vec::with_capacity(table.row_li.len());
        for (row_idx, raw) in table.row_li.iter().enumerate() {
          tick(&self.checkpoint, row_idx)?;
          let projected: DataRow = idx_li
            .iter()
            .map(|idx| raw.get(*idx).cloned().unwrap_or(OwnedDatum::Null))
            .collect();
          if let Some(filter) = scan.filter
            && !predicate_holds_env(plan, filter, &projected, slot, env).map_err(exec_plugin_err)?
          {
            continue;
          }
          out.push(projected);
        }
        Ok(out)
      }
      PlanNode::Filter { input, pred } => {
        let row_li = self.eval_node(plan, *input, slot)?;
        plan_eval::filter_rows(plan, row_li, *pred, &eval)
      }
      PlanNode::Project { input, item_li } => {
        let row_li = self.eval_node(plan, *input, slot)?;
        let agg_lane = match plan.node(*input) {
          Some(PlanNode::Aggregate(agg)) => Some(
            plan
              .agg_ref_li
              .get(agg.agg_li.start as usize..agg.agg_li.end as usize)
              .map(<[_]>::to_vec)
              .unwrap_or_default(),
          ),
          _ => None,
        };
        let item_li = plan
          .project_item_li
          .get(item_li.start as usize..item_li.end as usize)
          .unwrap_or_default();
        plan_eval::project_rows(plan, row_li, item_li, agg_lane.as_deref(), &eval)
      }
      PlanNode::Limit {
        input,
        limit,
        offset,
        ties,
      } => {
        if ties.is_some() {
          return Err(spi_error(
            "FETCH FIRST ... WITH TIES is not supported in SPI plan evaluation",
          ));
        }
        let row_li = self.eval_node(plan, *input, slot)?;
        plan_eval::limit_rows(plan, row_li, *limit, *offset, &eval)
      }
      PlanNode::Aggregate(agg) => {
        let row_li = self.eval_node(plan, agg.input, slot)?;
        let group_expr_li = plan
          .expr_ref_li
          .get(agg.group_li.start as usize..agg.group_li.end as usize)
          .unwrap_or_default();
        let ref_slice = plan
          .agg_ref_li
          .get(agg.agg_li.start as usize..agg.agg_li.end as usize)
          .unwrap_or_default();
        if !group_expr_li.is_empty() {
          return Err(spi_error("grouped SPI aggregate is not supported"));
        }
        let mut out_row = Vec::with_capacity(ref_slice.len());
        for &agg_idx in ref_slice {
          let item = plan
            .agg_item_li
            .get(agg_idx as usize)
            .ok_or_else(|| spi_error("aggregate item is invalid"))?;
          let value = match item.func {
            AggFunc::Count => {
              let cnt = plan_eval::count_non_null(plan, &row_li, item.arg, &eval)?;
              OwnedDatum::Int8(cnt)
            }
            _ => return Err(spi_error("SPI aggregate is not supported")),
          };
          out_row.push(value);
        }
        Ok(vec![out_row])
      }
      _ => Err(spi_error("SPI statement uses an unsupported operator")),
    }
  }

  fn env(&self) -> EvalEnv<'_, PgSysViewProvider> {
    // Fixture SPI statements are pure scans/aggregates; the system host is not
    // needed and a borrowed one cannot outlive this call.
    EvalEnv::<PgSysViewProvider> {
      host: None,
      policy: dialect_policy::<PgDialect>(),
      now_micro: Some(self.now_micro),
      effect: None,
    }
  }
}

/// Converts fetched rows into the cache's dense column layout with ticks.
fn convert_spi_row_li(
  column_li: &[ColumnMeta],
  pair_li: Vec<SpiRowPair>,
  checkpoint: &SyncCheckpoint,
) -> anydb_pg_proto::PgResult<Vec<DataRow>> {
  let mut row_li = Vec::with_capacity(pair_li.len());
  let mut step = 0usize;
  for (_, value_li) in pair_li {
    checkpoint.tick(step).map_err(exec_diag)?;
    step = step.saturating_add(1);
    let mut row = Vec::with_capacity(column_li.len());
    for col in column_li {
      checkpoint.tick(step).map_err(exec_diag)?;
      step = step.saturating_add(1);
      let value = value_li
        .iter()
        .find(|(id, _)| *id == col.col_id)
        .map_or(OwnedDatum::Null, |(_, value)| value.clone());
      row.push(value);
    }
    row_li.push(row);
  }
  Ok(row_li)
}

fn bind_context(auth: &SessionIdentity, guc: &HashMap<String, String>) -> BindContext<PgDialect> {
  let search_li = effective_search_path(Some(guc));
  let path_ref_li: Vec<&str> = search_li.iter().map(String::as_str).collect();
  let tz = guc.get("timezone").map_or("UTC", String::as_str);
  BindContext::new(
    auth.org_id,
    auth.db_id,
    auth.db_name.as_str(),
    auth.role_name.as_str(),
  )
  .with_search_path(&path_ref_li)
  .with_time_zone(tz)
}

fn role_context(auth: &SessionIdentity, bypass_rls: bool) -> RoleContext {
  RoleContext {
    role_id: auth.role_id,
    is_superuser: auth.is_superuser,
    bypass_rls,
    scope: auth.scope,
  }
}

fn spi_error(message: &str) -> anydb_plugin_spi::PluginErr {
  plugin_err("XX000", message.to_owned())
}

/// Whether one bound plan mutates tables or runs a data-modifying CTE.
///
/// `EXPLAIN ANALYZE` executes its inner statement, so an explained DML node is
/// a write for the read-only SPI contract even though the outer kind is
/// `Explain`.
fn plan_writes(plan: &PlanIr) -> bool {
  if !plan.dml_cte_li.is_empty() {
    return true;
  }
  match plan.stmt_kind() {
    StmtKind::Select => false,
    StmtKind::Explain => plan.node_li.iter().any(|node| {
      matches!(
        node,
        PlanNode::Insert(_) | PlanNode::Update(_) | PlanNode::Delete(_) | PlanNode::Merge(_)
      )
    }),
    _ => true,
  }
}

/// Name of the sequence-mutating function a plan calls, when it calls one.
///
/// `nextval` and `setval` bind as system calls that only expose their SQL name
/// on the plan, so the read-only SPI gate cannot see them through a built-in
/// `FuncId`. Oracle-style sequence projections are checked through the sequence
/// plan, which appends one `NEXTVAL` per row.
fn plan_mutating_sequence_fn(plan: &PlanIr) -> Option<&'static str> {
  for (index, node) in plan.expr_node_li.iter().enumerate() {
    let ExprNode::FuncCall {
      id: ExprFuncId::ExtFunc,
      ..
    } = node
    else {
      continue;
    };
    let Ok(index) = u32::try_from(index) else {
      continue;
    };
    match plan.func_name(ExprId(index)) {
      Some("nextval") => return Some("nextval"),
      Some("setval") => return Some("setval"),
      _ => {}
    }
  }
  let oracle_nextval = plan.sequence_li.iter().any(|(_, sequence)| {
    sequence
      .call_li
      .iter()
      .any(|call| call.kind == SequenceCallKind::NextVal)
  }) || plan.dml_sequence_li.iter().any(|(_, sequence)| {
    sequence
      .call_li
      .iter()
      .any(|call| call.kind == SequenceCallKind::NextVal)
  });
  oracle_nextval.then_some("nextval")
}

/// Command word of one statement kind, as PG diagnostics spell it.
const fn stmt_word(kind: StmtKind) -> &'static str {
  match kind {
    StmtKind::Insert => "INSERT",
    StmtKind::Update => "UPDATE",
    StmtKind::Delete => "DELETE",
    StmtKind::Merge => "MERGE",
    StmtKind::Copy => "COPY",
    StmtKind::Ddl => "utility commands",
    StmtKind::Select | StmtKind::Explain => "this statement",
  }
}

#[cfg(test)]
mod tests {
  use core::cell::Cell;
  use std::{error::Error as StdError, num::NonZeroU32};

  use anydb_base::{
    TimeoutBudget,
    cpu::{CpuClock, CpuMeter},
  };
  use hio::MockRuntime;
  use hio_sync::AbortSource;

  use super::*;

  thread_local! {
    static CLOCK_NS: Cell<u64> = const { Cell::new(0) };
  }

  struct StepClock;

  impl CpuClock for StepClock {
    fn thread_ns() -> anydb_base::Result<u64> {
      CLOCK_NS.with(|now| {
        let next = now.get().saturating_add(1_000_000);
        now.set(next);
        Ok(next)
      })
    }
  }

  fn test_row_li() -> Vec<SpiRowPair> {
    (0..600i64)
      .map(|value| (Vec::new(), vec![(ColId::new(1), OwnedDatum::Int8(value))]))
      .collect()
  }

  fn test_column_li() -> Vec<ColumnMeta> {
    vec![ColumnMeta::new(ColId::new(1), "i", SqlType::Int8)]
  }

  #[test]
  fn convert_spi_row_observes_abort() -> Result<(), Box<dyn StdError>> {
    let source = AbortSource::new();
    source.abort();
    let checkpoint = SyncCheckpoint::new(TimeoutBudget::empty(), Some(source.token()));
    let outcome = convert_spi_row_li(&test_column_li(), test_row_li(), &checkpoint);
    match outcome {
      Err(diag) if diag.sqlstate == "57014" => Ok(()),
      Err(diag) => Err(format!("unexpected SPI abort diagnostic: {diag:?}").into()),
      Ok(rows) => Err(format!("spi conversion ignored abort: {rows:?}").into()),
    }
  }

  #[test]
  fn convert_spi_row_observes_cpu_limit() -> Result<(), Box<dyn StdError>> {
    CLOCK_NS.with(|cell| cell.set(0));
    let limit = NonZeroU32::new(1).ok_or("one millisecond limit")?;
    let mut meter = CpuMeter::with_clock::<StepClock>(Some(limit));
    let rt = MockRuntime::new()?;
    let checkpoint = SyncCheckpoint::none();
    let outcome = rt.block_on(Box::pin(async move {
      meter
        .track(async {
          convert_spi_row_li(&test_column_li(), test_row_li(), &checkpoint).map(|_| ())
        })
        .await
    }));
    match outcome {
      Ok(Err(diag)) => {
        assert_eq!(diag.sqlstate, "57014", "{diag:?}");
        assert!(diag.message.contains("CPU"), "{diag:?}");
      }
      Err(err) => return Err(format!("spi conversion sampled CPU limit early: {err:?}").into()),
      Ok(Ok(())) => return Err("spi conversion ignored the CPU limit".into()),
    }
    Ok(())
  }
}
