//! Native WritePolicy enforcement (`ReadOnly`, `ControlledDirect`, `ControlPlaneOnly`)
//! and transactional R03 validation for `anydb.*` static control-plane tables.

use anydb_base::{ColId, OwnedDatum, SqlType as AnydbBaseSqlType};
#[cfg(feature = "cron")]
use anydb_cron_sched::validate_cron_job_row;
use anydb_exec::{EvalEnv, EvalScratch, dialect_policy, eval_expr_with_env};
use anydb_expr::ExprId;
use anydb_pg_err::{
  SQLSTATE_CHECK_VIOLATION, SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_INSUFFICIENT_PRIVILEGE,
  SQLSTATE_INTERNAL_ERROR, SQLSTATE_INVALID_PARAMETER_VALUE,
};
use anydb_pg_proto::{PgResult, pg_error};
use anydb_plan::{DeleteNode, InsertNode, PlanNode, UpdateNode};
use anydb_rel_sys::{
  CronJobRow, GrantRow, PrincipalMemberRow, PrincipalRow, ResourceRow, TriggerRuleRecord,
};
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{
  Handle, KeyBuilder, PutMode, RelRow, RelScan, RelTxn, RowBatch, RowBytes, RowRange, ShardKey,
  SpiRowCodec, StaticHandleLayout, TableSchema, decode_spi_row, encode_spi_row,
};
use anydb_spi_tenant::{SessionIdentity, sys_table_id};
use anydb_spi_type::{
  ColId as SpiColId, DatabaseId, Datum, KeyBuf, OwnedDatum as SpiOwnedDatum, RowCodec, RowRef,
  RowScratch, SchemaId, SqlType, TableId as SpiTableId,
};
use anydb_sql_dialect::PgDialect;
use anydb_store::KvRelTxn;
use anydb_tenant::{
  validate_grant_row, validate_principal_member_row, validate_principal_row, validate_resource_row,
  validate_trigger_rule_row,
};

use super::{
  base_to_spi_datum, check_static_table_access, is_root_admin, spi_to_base_datum,
  spi_to_base_sql_type,
};
use crate::sql::{
  dml_host::{DmlExecCtx, DmlOut},
  exec_bridge::{assignment_li, col_ref_li, execute_query_plan_with_cte, expr_ref_li},
};

/// Executes DML (`INSERT`, `UPDATE`, `DELETE`, `MERGE`, `COPY`) against a static
/// `anydb.*` table (`table_id <= TableId::STATIC_MAX`) under `TableSchema.write_policy`.
///
/// Returns `Ok(None)` when `node` targets a regular non-static table.
pub(crate) async fn try_run_static_dml<B: KvStore + Clone + 'static>(
  ctx: &DmlExecCtx<'_, B>,
  node: &PlanNode,
) -> PgResult<Option<DmlOut<B>>> {
  let Some(table_id) = target_table_id(node) else {
    return Ok(None);
  };
  if table_id.get() > SpiTableId::STATIC_MAX {
    return Ok(None);
  }
  let Some(schema) = ctx.bridge.engine.static_schema(table_id) else {
    return Ok(None);
  };
  // `COPY ... TO STDOUT` is a read operation.
  let is_write = !matches!(node, PlanNode::Copy(copy) if !copy.from_stdin);
  check_static_table_access(schema, ctx.bridge.auth, is_write)?;
  if !is_write {
    return Ok(None);
  }

  let out = match node {
    PlanNode::Insert(insert) => run_static_insert(ctx, schema, insert).await?,
    PlanNode::Update(update) => run_static_update(ctx, schema, update).await?,
    PlanNode::Delete(delete) => run_static_delete(ctx, schema, delete).await?,
    _ => {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        format!(
          "operation is not supported on static control-plane table \"anydb.{}\"",
          schema.name
        ),
      ));
    }
  };
  Ok(Some(out))
}

fn target_table_id(node: &PlanNode) -> Option<anydb_base::TableId> {
  match node {
    PlanNode::Insert(item) => Some(item.table_id),
    PlanNode::Update(item) => Some(item.table_id),
    PlanNode::Delete(item) => Some(item.table_id),
    PlanNode::Merge(item) => Some(item.table_id),
    PlanNode::Copy(item) => item.table_id,
    _ => None,
  }
}

enum StaticTxnSlot<'a, B: KvStore> {
  Shared(hio_sync::MutexGuard<'a, Option<KvRelTxn<B>>>),
  Local(Option<KvRelTxn<B>>),
}

impl<'a, B: KvStore + Clone + 'static> StaticTxnSlot<'a, B> {
  async fn open(ctx: &DmlExecCtx<'a, B>, table_id: SpiTableId) -> PgResult<Self> {
    if ctx.bridge.explicit_txn
      && let Some(shared) = &ctx.bridge.static_rel_txn
    {
      let mut guard = shared.lock().await;
      if guard.is_none() {
        let txn = ctx
          .bridge
          .engine
          .rel_catalog()
          .begin(
            ctx.bridge.auth.tenant_id,
            DatabaseId::new(0),
            SchemaId::new(0),
            table_id,
          )
          .await
          .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
        *guard = Some(txn);
      }
      return Ok(Self::Shared(guard));
    }
    let txn = ctx
      .bridge
      .engine
      .rel_catalog()
      .begin(
        ctx.bridge.auth.tenant_id,
        DatabaseId::new(0),
        SchemaId::new(0),
        table_id,
      )
      .await
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
    Ok(Self::Local(Some(txn)))
  }

  fn get_mut(&mut self) -> PgResult<&mut KvRelTxn<B>> {
    let opt = match self {
      Self::Shared(guard) => guard.as_mut(),
      Self::Local(local) => local.as_mut(),
    };
    opt.ok_or_else(|| pg_error(SQLSTATE_INTERNAL_ERROR, "missing active static rel txn"))
  }

  async fn finish<T>(self, res: PgResult<T>) -> PgResult<T> {
    match self {
      Self::Shared(_) => res,
      Self::Local(Some(txn)) => match res {
        Ok(val) => {
          txn
            .commit()
            .await
            .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
          Ok(val)
        }
        Err(err) => {
          let _ = txn.rollback().await;
          Err(err)
        }
      },
      Self::Local(None) => res,
    }
  }
}

async fn run_static_insert<B: KvStore + Clone + 'static>(
  ctx: &DmlExecCtx<'_, B>,
  schema: &'static TableSchema,
  insert: &InsertNode,
) -> PgResult<DmlOut<B>> {
  let input_rows = eval_insert_source(ctx, insert).await?;
  let target_cols = col_ref_li(ctx.plan_ref, insert.col_li.clone())?;
  let ret_exprs = expr_ref_li(ctx.plan_ref, insert.returning_li.clone())?;
  let mut slot = StaticTxnSlot::open(ctx, schema.table_id).await?;
  let res = async {
    let txn = slot.get_mut()?;
    let mut returning_rows = Vec::new();
    let mut count = 0usize;
    for source_row in input_rows {
      let mut pairs: Vec<(SpiColId, SpiOwnedDatum)> = Vec::with_capacity(schema.col_li.len());
      for (idx, col) in schema.col_li.iter().enumerate() {
        let base_cid = ColId::new(col.col_id.get());
        let mut val = if let Some(pos) = target_cols.iter().position(|cid| *cid == base_cid) {
          source_row.get(pos).cloned().unwrap_or(OwnedDatum::Null)
        } else if target_cols.is_empty() {
          source_row.get(idx).cloned().unwrap_or(OwnedDatum::Null)
        } else {
          default_col_value(col.name, col.ty, !col.not_null, ctx.bridge.auth)
        };
        if col.name == "tenant_id" && matches!(val, OwnedDatum::Null) {
          val = OwnedDatum::Uint8(ctx.bridge.auth.tenant_id.get());
        }
        val = coerce_datum(val, spi_to_base_sql_type(col.ty))?;
        pairs.push((col.col_id, base_to_spi_datum(val)));
      }

      let tenant_id = extract_tenant_id(schema, &pairs, ctx.bridge.auth)?;
      check_row_tenant_scope(tenant_id, ctx.bridge.auth)?;
      let encoded = encode_spi_row(&pairs)
        .map_err(|err| pg_error(SQLSTATE_CHECK_VIOLATION, err.to_string()))?;
      let handle = validate_controlled_row(schema, &encoded)?;
      let shard = if schema.shard_by.is_empty() {
        ShardKey::empty()
      } else {
        ShardKey::from_u64(tenant_id)
      };
      txn
        .put(
          schema.table_id,
          &shard,
          RowBytes::new(&handle, &encoded),
          PutMode::Insert,
        )
        .await
        .map_err(|err| pg_error(SQLSTATE_CHECK_VIOLATION, err.to_string()))?;
      count = count.saturating_add(1);

      if !ret_exprs.is_empty() {
        let mut ret = Vec::with_capacity(ret_exprs.len());
        let mut scratch = EvalScratch::default();
        let env = EvalEnv {
          host: ctx.sys_host.as_deref(),
          policy: dialect_policy::<PgDialect>(),
          now_micro: Some(ctx.bridge.stmt_now_micro),
          effect: Some(&ctx.bridge.effect),
        };
        let full_row = schema_ordered_row(schema, &pairs);
        for expr in &ret_exprs {
          let v = eval_expr_with_env(ctx.plan_ref, *expr, &full_row, ctx.slot, &mut scratch, env)
            .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
          ret.push(v);
        }
        returning_rows.push(ret);
      }
    }
    Ok(DmlOut {
      row_li: returning_rows,
      affected_cnt: count,
      tag: format!("INSERT 0 {count}"),
      auto_id_fetch_cnt: 0,
      copy_out: None,
      copy_in: None,
    })
  }
  .await;
  slot.finish(res).await
}

async fn run_static_update<B: KvStore + Clone + 'static>(
  ctx: &DmlExecCtx<'_, B>,
  schema: &'static TableSchema,
  update: &UpdateNode,
) -> PgResult<DmlOut<B>> {
  let assign_li = assignment_li(ctx.plan_ref, update.assignment_li.clone())?;
  let ret_exprs = expr_ref_li(ctx.plan_ref, update.returning_li.clone())?;
  let mut slot = StaticTxnSlot::open(ctx, schema.table_id).await?;
  let res = async {
    let txn = slot.get_mut()?;
    let scan_rows = scan_mutable_rows(ctx, txn, schema, update.filter).await?;
    let mut returning_rows = Vec::new();
    let mut count = 0usize;
    let mut scratch = EvalScratch::default();
    let env = EvalEnv {
      host: ctx.sys_host.as_deref(),
      policy: dialect_policy::<PgDialect>(),
      now_micro: Some(ctx.bridge.stmt_now_micro),
      effect: Some(&ctx.bridge.effect),
    };

    for (shard, handle, existing_pairs) in scan_rows {
      let mut updated_pairs = existing_pairs.clone();
      let ordered_existing = schema_ordered_row(schema, &existing_pairs);
      for assign in &assign_li {
        let new_val = eval_expr_with_env(
          ctx.plan_ref,
          assign.value,
          &ordered_existing,
          ctx.slot,
          &mut scratch,
          env,
        )
        .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
        let target_cid = SpiColId::new(assign.col_id.get());
        let col = schema
          .col_li
          .iter()
          .find(|c| c.col_id == target_cid)
          .ok_or_else(|| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, "unknown target column"))?;
        let coerced = coerce_datum(new_val, spi_to_base_sql_type(col.ty))?;
        let spi_val = base_to_spi_datum(coerced);
        if let Some((_, slot)) = updated_pairs.iter_mut().find(|(id, _)| *id == target_cid) {
          *slot = spi_val;
        } else {
          updated_pairs.push((target_cid, spi_val));
        }
      }
      let tenant_id = extract_tenant_id(schema, &updated_pairs, ctx.bridge.auth)?;
      check_row_tenant_scope(tenant_id, ctx.bridge.auth)?;
      let encoded = encode_spi_row(&updated_pairs)
        .map_err(|err| pg_error(SQLSTATE_CHECK_VIOLATION, err.to_string()))?;
      let _ = validate_controlled_row(schema, &encoded)?;
      txn
        .put(
          schema.table_id,
          &shard,
          RowBytes::new(&handle, &encoded),
          PutMode::Update,
        )
        .await
        .map_err(|err| pg_error(SQLSTATE_CHECK_VIOLATION, err.to_string()))?;
      count = count.saturating_add(1);

      if !ret_exprs.is_empty() {
        let full_row = schema_ordered_row(schema, &updated_pairs);
        let mut ret = Vec::with_capacity(ret_exprs.len());
        for expr in &ret_exprs {
          let v = eval_expr_with_env(ctx.plan_ref, *expr, &full_row, ctx.slot, &mut scratch, env)
            .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
          ret.push(v);
        }
        returning_rows.push(ret);
      }
    }

    Ok(DmlOut {
      row_li: returning_rows,
      affected_cnt: count,
      tag: format!("UPDATE {count}"),
      auto_id_fetch_cnt: 0,
      copy_out: None,
      copy_in: None,
    })
  }
  .await;
  slot.finish(res).await
}

async fn run_static_delete<B: KvStore + Clone + 'static>(
  ctx: &DmlExecCtx<'_, B>,
  schema: &'static TableSchema,
  delete: &DeleteNode,
) -> PgResult<DmlOut<B>> {
  let ret_exprs = expr_ref_li(ctx.plan_ref, delete.returning_li.clone())?;
  let mut slot = StaticTxnSlot::open(ctx, schema.table_id).await?;
  let res = async {
    let txn = slot.get_mut()?;
    let scan_rows = scan_mutable_rows(ctx, txn, schema, delete.filter).await?;
    let mut returning_rows = Vec::new();
    let mut count = 0usize;
    let mut scratch = EvalScratch::default();
    let env = EvalEnv {
      host: ctx.sys_host.as_deref(),
      policy: dialect_policy::<PgDialect>(),
      now_micro: Some(ctx.bridge.stmt_now_micro),
      effect: Some(&ctx.bridge.effect),
    };
    for (shard, handle, existing_pairs) in scan_rows {
      let tenant_id = extract_tenant_id(schema, &existing_pairs, ctx.bridge.auth)?;
      check_row_tenant_scope(tenant_id, ctx.bridge.auth)?;
      txn
        .delete(schema.table_id, &shard, &Handle::new(handle))
        .await
        .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
      count = count.saturating_add(1);

      if !ret_exprs.is_empty() {
        let full_row = schema_ordered_row(schema, &existing_pairs);
        let mut ret = Vec::with_capacity(ret_exprs.len());
        for expr in &ret_exprs {
          let v = eval_expr_with_env(ctx.plan_ref, *expr, &full_row, ctx.slot, &mut scratch, env)
            .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
          ret.push(v);
        }
        returning_rows.push(ret);
      }
    }

    Ok(DmlOut {
      row_li: returning_rows,
      affected_cnt: count,
      tag: format!("DELETE {count}"),
      auto_id_fetch_cnt: 0,
      copy_out: None,
      copy_in: None,
    })
  }
  .await;
  slot.finish(res).await
}

async fn eval_insert_source<B: KvStore + Clone + 'static>(
  ctx: &DmlExecCtx<'_, B>,
  insert: &InsertNode,
) -> PgResult<Vec<Vec<OwnedDatum>>> {
  if let Some(source_plan) = insert.source_plan {
    return execute_query_plan_with_cte(
      ctx.bridge,
      ctx.plan,
      ctx.param_li.to_vec(),
      Some(source_plan),
      None,
      Some(ctx.cte_state),
    )
    .await;
  }
  let expr_li = expr_ref_li(ctx.plan_ref, insert.source_li.clone())?;
  if expr_li.is_empty() {
    return Ok(Vec::new());
  }
  let row_len = (insert.row_len as usize).max(1);
  let mut scratch = EvalScratch::default();
  let env = EvalEnv {
    host: ctx.sys_host.as_deref(),
    policy: dialect_policy::<PgDialect>(),
    now_micro: Some(ctx.bridge.stmt_now_micro),
    effect: Some(&ctx.bridge.effect),
  };
  let mut out = Vec::with_capacity(expr_li.len() / row_len);
  for expr_row in expr_li.chunks(row_len) {
    let mut row = Vec::with_capacity(expr_row.len());
    for expr in expr_row {
      let v = eval_expr_with_env(ctx.plan_ref, *expr, &[], ctx.slot, &mut scratch, env)
        .map_err(|err| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, err.to_string()))?;
      row.push(v);
    }
    out.push(row);
  }
  Ok(out)
}

async fn scan_mutable_rows<B: KvStore + Clone + 'static>(
  ctx: &DmlExecCtx<'_, B>,
  txn: &KvRelTxn<B>,
  schema: &'static TableSchema,
  filter: Option<ExprId>,
) -> PgResult<Vec<(ShardKey, Vec<u8>, Vec<(SpiColId, SpiOwnedDatum)>)>> {
  let shard = if schema.shard_by.is_empty() {
    ShardKey::empty()
  } else {
    ShardKey::from_u64(ctx.bridge.auth.tenant_id.get())
  };
  let mut cursor = txn
    .scan(
      schema.table_id,
      &RowRange::all_in_shard(shard.clone(), usize::MAX),
    )
    .await
    .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
  let mut batch = RowBatch::new();
  let mut matched = Vec::new();
  let mut scratch = EvalScratch::default();
  let env = EvalEnv {
    host: ctx.sys_host.as_deref(),
    policy: dialect_policy::<PgDialect>(),
    now_micro: Some(ctx.bridge.stmt_now_micro),
    effect: Some(&ctx.bridge.effect),
  };

  loop {
    let n = cursor
      .next_batch(&mut batch, 1024)
      .await
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
    if n == 0 {
      break;
    }
    for raw in batch.iter() {
      let pairs = decode_spi_row(raw.val)
        .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
      if let Some(filter_expr) = filter {
        let scan_row = schema_ordered_row(schema, &pairs);
        let cond = eval_expr_with_env(
          ctx.plan_ref,
          filter_expr,
          &scan_row,
          ctx.slot,
          &mut scratch,
          env,
        )
        .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
        if !matches!(cond, OwnedDatum::Bool(true)) {
          continue;
        }
      }
      matched.push((shard.clone(), raw.handle.to_vec(), pairs));
    }
  }
  Ok(matched)
}

fn schema_ordered_row(
  schema: &TableSchema,
  pairs: &[(SpiColId, SpiOwnedDatum)],
) -> Vec<OwnedDatum> {
  schema
    .col_li
    .iter()
    .filter(|col| !schema.is_hidden(col.col_id))
    .map(|col| {
      pairs
        .iter()
        .find(|(cid, _)| *cid == col.col_id)
        .map(|(_, d)| spi_to_base_datum(d.clone()))
        .unwrap_or(OwnedDatum::Null)
    })
    .collect()
}

fn default_col_value(
  name: &str,
  ty: SqlType,
  nullable: bool,
  auth: &SessionIdentity,
) -> OwnedDatum {
  if nullable {
    return OwnedDatum::Null;
  }
  if name == "tenant_id" {
    return OwnedDatum::Uint8(auth.tenant_id.get());
  }
  match spi_to_base_sql_type(ty) {
    AnydbBaseSqlType::Bool => OwnedDatum::Bool(false),
    AnydbBaseSqlType::Int1 => OwnedDatum::Int1(0),
    AnydbBaseSqlType::Uint1 => OwnedDatum::Uint1(0),
    AnydbBaseSqlType::Int2 => OwnedDatum::Int2(0),
    AnydbBaseSqlType::Uint2 => OwnedDatum::Uint2(0),
    AnydbBaseSqlType::Int4 => OwnedDatum::Int4(0),
    AnydbBaseSqlType::Uint4 => OwnedDatum::Uint4(0),
    AnydbBaseSqlType::Int8 => OwnedDatum::Int8(0),
    AnydbBaseSqlType::Uint8 => OwnedDatum::Uint8(0),
    AnydbBaseSqlType::Text => OwnedDatum::Text(String::new().into()),
    AnydbBaseSqlType::Bytea => OwnedDatum::Bytea(Vec::new().into()),
    _ => OwnedDatum::Null,
  }
}

fn coerce_datum(val: OwnedDatum, target: anydb_base::SqlType) -> PgResult<OwnedDatum> {
  use anydb_base::SqlType as B;
  if matches!(val, OwnedDatum::Null) {
    return Ok(OwnedDatum::Null);
  }
  match (target, val) {
    (B::Uint8, OwnedDatum::Int8(v)) => u64::try_from(v)
      .map(OwnedDatum::Uint8)
      .map_err(|_| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, "u64 out of range")),
    (B::Uint8, OwnedDatum::Int4(v)) => u64::try_from(v)
      .map(OwnedDatum::Uint8)
      .map_err(|_| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, "u64 out of range")),
    (B::Uint4, OwnedDatum::Int8(v)) => u32::try_from(v)
      .map(OwnedDatum::Uint4)
      .map_err(|_| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, "u32 out of range")),
    (B::Uint4, OwnedDatum::Int4(v)) => u32::try_from(v)
      .map(OwnedDatum::Uint4)
      .map_err(|_| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, "u32 out of range")),
    (B::Uint2, OwnedDatum::Int8(v)) => u16::try_from(v)
      .map(OwnedDatum::Uint2)
      .map_err(|_| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, "u16 out of range")),
    (B::Uint2, OwnedDatum::Int4(v)) => u16::try_from(v)
      .map(OwnedDatum::Uint2)
      .map_err(|_| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, "u16 out of range")),
    (B::Uint1, OwnedDatum::Int8(v)) => u8::try_from(v)
      .map(OwnedDatum::Uint1)
      .map_err(|_| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, "u8 out of range")),
    (B::Uint1, OwnedDatum::Int4(v)) => u8::try_from(v)
      .map(OwnedDatum::Uint1)
      .map_err(|_| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, "u8 out of range")),
    (B::Int4, OwnedDatum::Int8(v)) => i32::try_from(v)
      .map(OwnedDatum::Int4)
      .map_err(|_| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, "i32 out of range")),
    (B::Int8, OwnedDatum::Int4(v)) => Ok(OwnedDatum::Int8(i64::from(v))),
    (_, other) => Ok(other),
  }
}

fn extract_tenant_id(
  schema: &TableSchema,
  pairs: &[(SpiColId, SpiOwnedDatum)],
  auth: &SessionIdentity,
) -> PgResult<u64> {
  let Some(col) = schema
    .col_li
    .iter()
    .find(|c| c.name == "tenant_id" || c.name == "parent_id" || c.name == "root_id")
  else {
    return Ok(auth.tenant_id.get());
  };
  let Some((_, datum)) = pairs.iter().find(|(cid, _)| *cid == col.col_id) else {
    return Ok(auth.tenant_id.get());
  };
  match datum {
    SpiOwnedDatum::Uint8(v) => Ok(*v),
    SpiOwnedDatum::Int8(v) if *v >= 0 => Ok(*v as u64),
    _ => Ok(auth.tenant_id.get()),
  }
}

fn check_row_tenant_scope(tenant_id: u64, auth: &SessionIdentity) -> PgResult<()> {
  if !is_root_admin(auth) && tenant_id != auth.tenant_id.get() {
    return Err(pg_error(
      SQLSTATE_INSUFFICIENT_PRIVILEGE,
      "cross-tenant DML on static control-plane tables is forbidden",
    ));
  }
  Ok(())
}

/// Decodes and validates a [`WritePolicy::ControlledDirect`] row inside the active
/// transaction using the authoritative domain validators, returning its encoded handle.
fn validate_controlled_row(schema: &TableSchema, encoded: &[u8]) -> PgResult<Vec<u8>> {
  let mut scratch = RowScratch::new();
  let decoded = SpiRowCodec
    .decode_row(schema.col_li, encoded, &[], &mut scratch)
    .map_err(|err| pg_error(SQLSTATE_CHECK_VIOLATION, err.to_string()))?;
  let handle = match schema.table_id {
    id if id == sys_table_id::PRINCIPAL => {
      let row = PrincipalRow::decode(&decoded)
        .map_err(|err| pg_error(SQLSTATE_CHECK_VIOLATION, err.to_string()))?;
      validate_principal_row(&row)
        .map_err(|err| pg_error(SQLSTATE_CHECK_VIOLATION, err.to_string()))?;
      use anydb_spi_rel::RelKey;
      row.key().to_handle().into_vec()
    }
    id if id == sys_table_id::PRINCIPAL_MEMBER => {
      let row = PrincipalMemberRow::decode(&decoded)
        .map_err(|err| pg_error(SQLSTATE_CHECK_VIOLATION, err.to_string()))?;
      validate_principal_member_row(&row)
        .map_err(|err| pg_error(SQLSTATE_CHECK_VIOLATION, err.to_string()))?;
      use anydb_spi_rel::RelKey;
      row.key().to_handle().into_vec()
    }
    id if id == sys_table_id::GRANT => {
      let row = GrantRow::decode(&decoded)
        .map_err(|err| pg_error(SQLSTATE_CHECK_VIOLATION, err.to_string()))?;
      validate_grant_row(&row)
        .map_err(|err| pg_error(SQLSTATE_CHECK_VIOLATION, err.to_string()))?;
      use anydb_spi_rel::RelKey;
      row.key().to_handle().into_vec()
    }
    id if id == sys_table_id::RESOURCE => {
      let row = ResourceRow::decode(&decoded)
        .map_err(|err| pg_error(SQLSTATE_CHECK_VIOLATION, err.to_string()))?;
      validate_resource_row(&row)
        .map_err(|err| pg_error(SQLSTATE_CHECK_VIOLATION, err.to_string()))?;
      use anydb_spi_rel::RelKey;
      row.key().to_handle().into_vec()
    }
    id if id == sys_table_id::TRIGGER_RULE => {
      let row = TriggerRuleRecord::decode(&decoded)
        .map_err(|err| pg_error(SQLSTATE_CHECK_VIOLATION, err.to_string()))?;
      validate_trigger_rule_row(&row)
        .map_err(|err| pg_error(SQLSTATE_CHECK_VIOLATION, err.to_string()))?;
      use anydb_spi_rel::RelKey;
      row.key().to_handle().into_vec()
    }
    #[cfg(feature = "cron")]
    id if id == sys_table_id::CRON_JOB => {
      let row = CronJobRow::decode(&decoded)
        .map_err(|err| pg_error(SQLSTATE_CHECK_VIOLATION, err.to_string()))?;
      validate_cron_job_row(&row)
        .map_err(|err| pg_error(SQLSTATE_CHECK_VIOLATION, err.to_string()))?;
      use anydb_spi_rel::RelKey;
      row.key().to_handle().into_vec()
    }
    #[cfg(not(feature = "cron"))]
    id if id == sys_table_id::CRON_JOB => {
      let _ = CronJobRow::decode(&decoded)
        .map_err(|err| pg_error(SQLSTATE_CHECK_VIOLATION, err.to_string()))?;
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "pg_cron requires the cron feature",
      ));
    }
    _ => {
      let mut col_ids = Vec::with_capacity(decoded.len());
      let mut datums = Vec::with_capacity(decoded.len());
      for (cid, datum) in decoded.iter() {
        col_ids.push(cid);
        datums.push(datum);
      }
      let row_ref = RowRef::new(&col_ids, &datums);
      derive_static_handle(schema, &row_ref)?
    }
  };
  Ok(handle)
}

fn derive_static_handle(schema: &TableSchema, row: &RowRef<'_>) -> PgResult<Vec<u8>> {
  let mut buf = KeyBuf::new();
  match schema.handle {
    StaticHandleLayout::RowId => {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        format!(
          "direct DML requires primary key handle for static table \"anydb.{}\"",
          schema.name
        ),
      ));
    }
    StaticHandleLayout::IntPk(cid) => {
      let datum = row.get(cid).ok_or_else(|| {
        pg_error(
          SQLSTATE_CHECK_VIOLATION,
          format!(
            "missing primary key column {} in \"anydb.{}\"",
            cid.get(),
            schema.name
          ),
        )
      })?;
      let as_i64 = match datum {
        Datum::Int1(v) => i64::from(v),
        Datum::Uint1(v) => i64::from(v),
        Datum::Int2(v) => i64::from(v),
        Datum::Uint2(v) => i64::from(v),
        Datum::Int4(v) => i64::from(v),
        Datum::Uint4(v) => i64::from(v),
        Datum::Int8(v) => v,
        Datum::Uint8(v) => v as i64,
        Datum::Oid(v) => i64::from(v),
        _ => {
          return Err(pg_error(
            SQLSTATE_CHECK_VIOLATION,
            format!(
              "unsupported integer primary key in \"anydb.{}\"",
              schema.name
            ),
          ));
        }
      };
      KeyBuilder::new(&mut buf).push_i64_be(as_i64);
    }
    StaticHandleLayout::CommonPk(cids) => {
      let raw = buf.as_mut_vec();
      for &cid in cids {
        let datum = row.get(cid).ok_or_else(|| {
          pg_error(
            SQLSTATE_CHECK_VIOLATION,
            format!(
              "missing primary key column {} in \"anydb.{}\"",
              cid.get(),
              schema.name
            ),
          )
        })?;
        match datum {
          Datum::Bool(v) => raw.push(u8::from(v)),
          Datum::Int1(v) => raw.extend_from_slice(&ordkey::encode_i8_arr(v)),
          Datum::Uint1(v) => raw.extend_from_slice(&ordkey::encode_u8_arr(v)),
          Datum::Int2(v) => raw.extend_from_slice(&ordkey::encode_i16_arr(v)),
          Datum::Uint2(v) => raw.extend_from_slice(&ordkey::encode_u16_arr(v)),
          Datum::Int4(v) => raw.extend_from_slice(&ordkey::encode_i32_arr(v)),
          Datum::Uint4(v) | Datum::Oid(v) => raw.extend_from_slice(&ordkey::encode_u32_arr(v)),
          Datum::Int8(v) => raw.extend_from_slice(&ordkey::encode_i64_arr(v)),
          Datum::Uint8(v) => raw.extend_from_slice(&ordkey::encode_u64_arr(v)),
          Datum::Text(v) => ordkey::encode_bytes(v.as_bytes(), raw),
          Datum::Bytea(v) => ordkey::encode_bytes(v, raw),
          _ => {
            return Err(pg_error(
              SQLSTATE_CHECK_VIOLATION,
              format!(
                "unsupported primary key column type in \"anydb.{}\"",
                schema.name
              ),
            ));
          }
        }
      }
    }
  }
  Ok(buf.into_vec())
}
