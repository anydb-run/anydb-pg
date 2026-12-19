//! `COPY TO STDOUT` / `COPY FROM STDIN` framing.

use core::{
  future::Future,
  mem::{size_of_val, take},
  pin::Pin,
  task::{Context, Poll},
};

use anydb_base::tso_physical_ms;
use anydb_catalog::SchemaFence;
use anydb_exec::{
  BeforeOutcome, ConflictSpec, CopyCfg, CopyFormat, CopyFromExec, CopyToExec, DeferredAutoId,
  DmlHostSpi, IndexHandle, PartitionTarget, PhysExec, Result as ExecResult, ScanExec,
  TableScanExec, ValuesExec,
};
use anydb_fts::{GinStore, KvPair, Result as FtsResult, TiKvGinStore};
use anydb_kv::KvClient;
use anydb_kv_proto::kvrpcpb::Assertion;
use anydb_pg_err::SQLSTATE_QUERY_CANCELED;
use anydb_plan::ir::CopyConfig;
use hio::{Either, select};

use super::{
  host::{EmbedDmlHost, HostCfg, HostKind},
  *,
};
use crate::{
  sql::{
    copy_stream::{
      CopyInCpu, CopyInMailbox, CopyInOutcome, CopyInRequest, CopyInSpec, CopyOutStream,
      decoded_row_byte, recv_copy_in_request,
    },
    diag::cpu_diag,
  },
  tier2::{GinDocAllocator, GinOp, GinWriteCtx},
};

mod in_host;

use in_host::CopyInBatchHost;

pub(super) async fn run_copy<B: KvClient>(
  ctx: &DmlExecCtx<'_, B>,
  copy: &CopyNode,
) -> PgResult<DmlOut<B>> {
  let DmlExecCtx {
    bridge,
    plan,
    plan_ref,
    param_li,
    cte_state,
    ..
  } = *ctx;
  let format = copy.config.format;
  if copy.from_stdin {
    let Some(table_id) = copy.table_id else {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "COPY (query) FROM STDIN is not supported",
      ));
    };
    let table = bridge.table_meta(table_id)?;
    let projection = col_ref_li(plan_ref, copy.col_li.clone())?;
    if projection.is_empty() {
      return Err(pg_error(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        "COPY FROM STDIN requires at least one column",
      ));
    }
    let col_ty_li = projection
      .iter()
      .map(|col| {
        table
          .column(*col)
          .map_or(SqlType::Unknown, |column| column.pg_type)
      })
      .collect();
    return Ok(DmlOut {
      copy_in: Some(CopyInPayload {
        table_id,
        col_li: projection.clone(),
        col_ty_li: CopyInSpec {
          col_ty_li,
          config: copy.config.clone(),
        },
        fence: SchemaFence::from_meta(&table),
        col_cnt: projection.len(),
      }),
      ..DmlOut::default()
    });
  }

  // Both source shapes stay streaming: a `COPY (query)` compiles the query
  // subtree into the same pull pipeline the table scan uses, so no statement
  // materializes its rows before the first `CopyData` frame reaches the wire.
  let (col_cnt, input) = if let Some(query) = copy.query {
    let input = compile_dml_input(
      bridge,
      plan,
      query,
      param_li,
      cte_state,
      ctx.sys_host.clone(),
    )
    .await?;
    let col_cnt = input.schema().len().max(1);
    (col_cnt, input)
  } else if let Some(table_id) = copy.table_id {
    let table = bridge.table_meta(table_id)?;
    let projection = col_ref_li(plan_ref, copy.col_li.clone())?;
    let col_cnt = projection.len().max(1);
    (
      col_cnt,
      Box::new(table_scan_exec(bridge, &table, &projection)?),
    )
  } else {
    (
      1,
      Box::new(PhysExec::Values(ValuesExec::new(Vec::new(), Vec::new()))),
    )
  };
  // The scan streams one chunk per pull; only the wire header is built here.
  let exec: PhysExec<B> = if format == CopyFormat::Binary {
    *input
  } else {
    PhysExec::CopyTo(Box::new(
      CopyToExec::new(input, format)
        .with_config(copy.config.clone())
        .with_header_name_li(
          copy
            .header_name_li
            .iter()
            .map(|name| name.to_string())
            .collect(),
        ),
    ))
  };
  let col_format_li = match format {
    CopyFormat::Binary => vec![FormatCode::Binary; col_cnt],
    CopyFormat::Text | CopyFormat::Csv => vec![FormatCode::Text; col_cnt],
  };
  Ok(DmlOut {
    affected_cnt: 0,
    row_li: Vec::new(),
    tag: String::new(),
    auto_id_fetch_cnt: 0,
    copy_in: None,
    copy_out: Some(CopyOutPlan {
      payload: CopyOutPayload {
        binary: format == CopyFormat::Binary,
        col_format_li,
      },
      stream: CopyOutStream::new(
        exec,
        copy.config.clone(),
        !bridge.explicit_txn,
        Rc::clone(&bridge.effect),
      ),
    }),
  })
}

fn table_scan_exec<B: KvClient>(
  bridge: &BridgeCtx<'_, B>,
  table: &TableMeta,
  projection: &[ColId],
) -> PgResult<PhysExec<B>> {
  let handle = handle_col(table);
  let store_li = super::partition::collect_target_store_li(bridge, table, handle)?;
  let out_ty: Vec<SqlType> = projection
    .iter()
    .map(|col| {
      table
        .column(*col)
        .map_or(SqlType::Unknown, |column| column.pg_type)
    })
    .collect();
  let initial = TableStore::new(table.clone(), handle).map_err(store_error_diag)?;
  let mut scan = TableScanExec::new(initial, Rc::clone(&bridge.txn), projection.to_vec(), out_ty)
    .with_parent_meta(table.clone());
  let store_li: Vec<TableStore> = store_li.into_iter().map(|(_, _, store)| store).collect();
  // A partitioned table without leaves keeps the parent store, whose scan
  // emits no row, instead of an empty leaf list the scan cannot index.
  if !store_li.is_empty() {
    scan = scan.with_store_li(store_li);
  }
  Ok(PhysExec::Scan(Box::new(ScanExec::Table(scan))))
}

/// Splits one `COPY TO` payload into one frame per record.
pub(crate) fn split_record_li(
  payload: &[u8],
  format: CopyFormat,
  config: &CopyConfig,
) -> Vec<Vec<u8>> {
  let mut out = Vec::new();
  let mut start = 0_usize;
  let mut quoted = false;
  let quote = config.quote;
  let escape = config.escape;
  let mut idx = 0_usize;
  while let Some(&byte) = payload.get(idx) {
    if format == CopyFormat::Csv {
      if quoted {
        if byte == escape && escape != quote {
          if let Some(&next) = payload.get(idx + 1)
            && (next == quote || next == escape)
          {
            idx += 2;
            continue;
          }
        } else if byte == quote {
          if escape == quote
            && let Some(&next) = payload.get(idx + 1)
            && next == quote
          {
            idx += 2;
            continue;
          }
          quoted = false;
        }
      } else if byte == quote {
        quoted = true;
      } else if byte == b'\n' {
        let end = idx.saturating_add(1);
        out.push(payload[start..end].to_vec());
        start = end;
      }
    } else if byte == b'\n' {
      let end = idx.saturating_add(1);
      out.push(payload[start..end].to_vec());
      start = end;
    }
    idx += 1;
  }
  if start < payload.len() {
    out.push(payload[start..].to_vec());
  }
  out
}

/// Streaming `COPY FROM STDIN` insert runner shared by every batch.
struct CopyInRunner<'a, B: KvClient> {
  bridge: &'a BridgeCtx<'a, B>,
  table: TableMeta,
  full: Vec<ColId>,
  pk_col_li: Vec<ColId>,
  host: CopyInBatchHost<'a, B>,
  exec: CopyFromExec<B>,
  inserted_any: bool,
  gin_flushed: bool,
  staged_byte: usize,
  staged_limit: usize,
}

impl<'a, B: KvClient> CopyInRunner<'a, B> {
  async fn new(bridge: &'a BridgeCtx<'a, B>, payload: &CopyInPayload) -> PgResult<Self> {
    let table = bridge.table_meta(payload.table_id)?;
    // A concurrent descriptor change between the COPY statement and its data
    // stream must reject the commit instead of writing under a stale schema.
    bridge.txn.lock().await.set_schema_fence(payload.fence);
    let target_col_li = payload.col_li.clone();
    super::default::reject_generated_insert(&table, &target_col_li)?;
    let handle = handle_col(&table);
    let store = TableStore::new(table.clone(), handle).map_err(store_error_diag)?;
    let full = store.full_projection();
    let pk_col_li = target_pk_col_li(&table)?.map_or_else(Vec::new, <[ColId]>::to_vec);
    let exec_store = TableStore::new(table.clone(), handle).map_err(store_error_diag)?;
    let copy_cfg = CopyCfg {
      col_ty: input_type_li(&table, &target_col_li),
      col_li: target_col_li.clone(),
      table_col_li: full.clone(),
      pk_col_li: pk_col_li.clone(),
      where_pred: None,
    };
    let config = payload.col_ty_li.config.clone();
    // An explicit transaction stages its COPY rows in the transaction overlay
    // so savepoints, earlier statements and prewrite assertions stay intact.
    let exec = CopyFromExec::new(exec_store, Rc::clone(&bridge.txn), copy_cfg, config.format)
      .with_config(config)
      .with_flush(!bridge.explicit_txn);
    let inner = EmbedDmlHost::new(
      bridge,
      HostCfg {
        table: table.clone(),
        store,
        kind: HostKind::Insert,
        target_col_li: target_col_li.clone(),
        conflict_update_col_li: Vec::new(),
        row_id_li: Vec::new(),
        defer_autoid: false,
      },
    );
    let mut host = CopyInBatchHost {
      inner,
      defer_after: true,
      before_done: false,
    };
    pinned(|| host.fire_before_stmt()).await?;
    Ok(Self {
      bridge,
      table,
      full,
      pk_col_li,
      host,
      exec,
      inserted_any: false,
      gin_flushed: false,
      staged_byte: 0,
      staged_limit: bridge.engine.runtime.work_mem.max(1),
    })
  }

  async fn push_batch(&mut self, row_li: Vec<DataRow>, intermediate: bool) -> PgResult<()> {
    if row_li.is_empty() {
      return Ok(());
    }
    let batch_byte = row_li.iter().fold(0_usize, |acc, row| {
      acc.saturating_add(decoded_row_byte(row))
    });
    // A single-row batch still needs the remote probe when another batch can
    // follow, when earlier rows were staged, or inside an explicit transaction.
    let force_probe =
      row_li.len() == 1 && (intermediate || self.inserted_any || self.bridge.explicit_txn);
    let can_pipeline = {
      let txn = self.bridge.txn.lock().await;
      self.exec.pipeline_batch(&txn, row_li.len(), force_probe)
    };
    if !can_pipeline && self.staged_byte.saturating_add(batch_byte) > self.staged_limit {
      return Err(staging_diag());
    }
    if self.pk_col_li.is_empty() {
      let row_id_li = pinned(|| reserve_row_id_li(self.bridge, &self.table, row_li.len())).await?;
      self.host.set_row_id_li(row_id_li);
    }
    let auto_id = super::run::deferred_identity(self.bridge, &self.table, &self.full, false)?;
    let hnsw_before = self.bridge.hnsw_pending.borrow().len();
    if self.bridge.explicit_txn {
      // Keep the newest batch staged so the transaction commit applies it and
      // advances the GIN watermark, while every earlier batch was bounded.
      if pinned(|| flush_gin_pending(self.bridge)).await? {
        self.gin_flushed = true;
      }
    }
    let mut exec_ctx = exec_context(self.bridge, None);
    let pipelined = pinned(|| {
      self
        .exec
        .run_batch(row_li, auto_id, force_probe, &mut exec_ctx, &mut self.host)
    })
    .await
    .map_err(exec_diag)?;
    if self.bridge.engine.tier2.has_hnsw(self.table.table_id.get()) {
      pinned(|| self.stage_hnsw_intent(hnsw_before)).await?;
    }
    if pipelined {
      self.staged_byte = 0;
    } else {
      self.staged_byte = self.staged_byte.saturating_add(batch_byte);
      // A trigger may acquire a pessimistic lock inside the batch and turn the
      // pre-batch pipeline prediction false; enforce the staging bound again
      // once the batch actually stayed in the overlay.
      if self.staged_byte > self.staged_limit {
        return Err(staging_diag());
      }
    }
    if !self.bridge.explicit_txn && pinned(|| flush_gin_pending(self.bridge)).await? {
      self.gin_flushed = true;
    }
    check_side_effect_limit(self.bridge)?;
    self.inserted_any = true;
    Ok(())
  }

  async fn finish(mut self) -> PgResult<CopyInOutcome> {
    pinned(|| self.host.finish_after())
      .await
      .map_err(exec_diag)?;
    if self.gin_flushed && self.bridge.gin_pending.borrow().is_empty() {
      // Earlier batches already wrote GIN rows, so an unreachable sentinel
      // keeps the commit path's watermark advance without touching a document.
      let sentinel = Handle::Common(Vec::new());
      let table_id = self.table.table_id.get();
      let pending = Rc::clone(&self.bridge.gin_pending);
      pending
        .borrow_mut()
        .stage_delete(&self.bridge.engine.tier2, table_id, &sentinel);
    }
    let row_cnt = self.host.affected_cnt();
    let (notify_li, sleep_sec) = {
      let mut effect = self.bridge.effect.borrow_mut();
      (take(&mut effect.notify_li), effect.sleep_sec)
    };
    let guc_write_li = take(&mut *self.bridge.guc_update_li.borrow_mut());
    Ok(CopyInOutcome {
      row_cnt: row_cnt as u64,
      gin_flushed: self.gin_flushed,
      notify_li,
      sleep_sec,
      guc_write_li,
    })
  }

  async fn stage_hnsw_intent(&self, before: usize) -> PgResult<()> {
    if self.bridge.hnsw_pending.borrow().len() <= before {
      return Ok(());
    }
    let mut txn = self.bridge.txn.lock().await;
    let start_ts = txn.start_ts();
    let mut pending = self.bridge.hnsw_pending.borrow_mut();
    pending
      .stage_tail_intent_li(
        before,
        &mut txn,
        self.bridge.auth.org_id,
        self.bridge.auth.db_id,
        start_ts,
      )
      .map_err(store_error_diag)?;
    Ok(())
  }
}

async fn flush_gin_pending<B: KvClient>(bridge: &BridgeCtx<'_, B>) -> PgResult<bool> {
  let op_li = bridge.gin_pending.borrow_mut().take();
  if op_li.is_empty() {
    return Ok(false);
  }
  let ts = bridge
    .engine
    .store
    .tso
    .tso()
    .await
    .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
  let ctx = GinWriteCtx {
    org_id: bridge.auth.org_id,
    db_id: bridge.auth.db_id,
    tso_ms: tso_physical_ms(ts),
    budget: bridge.budget,
  };
  let alloc = GinDocAllocator::new(&bridge.engine.catalog.auto_id);
  let mut txn = bridge.txn.lock().await;
  let mut table_id_li = Vec::new();
  for op in &op_li {
    let table_id = match op {
      GinOp::Upsert { table_id, .. } | GinOp::Delete { table_id, .. } => *table_id,
    };
    if !table_id_li.contains(&table_id) {
      table_id_li.push(table_id);
    }
  }
  for table_id in table_id_li {
    bridge.engine.track_gin_sidecars(&mut txn, table_id);
  }
  let mut store = CopyGinStore {
    inner: TiKvGinStore::new(&mut *txn),
  };
  bridge
    .engine
    .tier2
    .gin_apply_op_li(&mut store, &alloc, ctx, op_li)
    .await
    .map_err(|message| pg_error(SQLSTATE_INTERNAL_ERROR, message))?;
  Ok(true)
}

/// GIN store used while one COPY batch is flushed.
struct CopyGinStore<'a, B: KvClient> {
  inner: TiKvGinStore<'a, B>,
}

impl<B: KvClient> GinStore for CopyGinStore<'_, B> {
  async fn get(&mut self, key: &[u8], budget: TimeoutBudget) -> FtsResult<Option<Vec<u8>>> {
    self.inner.get(key, budget).await
  }

  async fn batch_get(
    &mut self,
    key_li: &[Vec<u8>],
    budget: TimeoutBudget,
  ) -> FtsResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, budget).await
  }

  async fn put(&mut self, key: &[u8], value: &[u8], budget: TimeoutBudget) -> FtsResult<()> {
    self.inner.put(key, value, budget).await
  }

  async fn put_with_assertion(
    &mut self,
    key: &[u8],
    value: &[u8],
    assertion: Assertion,
    budget: TimeoutBudget,
  ) -> FtsResult<()> {
    self
      .inner
      .put_with_assertion(key, value, assertion, budget)
      .await
  }

  async fn delete(&mut self, key: &[u8], budget: TimeoutBudget) -> FtsResult<()> {
    self.inner.delete(key, budget).await
  }

  async fn delete_with_assertion(
    &mut self,
    key: &[u8],
    assertion: Assertion,
    budget: TimeoutBudget,
  ) -> FtsResult<()> {
    self
      .inner
      .delete_with_assertion(key, assertion, budget)
      .await
  }

  async fn scan(
    &mut self,
    begin: &[u8],
    end: Option<&[u8]>,
    limit: u32,
    budget: TimeoutBudget,
  ) -> FtsResult<Vec<KvPair>> {
    self.inner.scan(begin, end, limit, budget).await
  }
}

fn check_side_effect_limit<B: KvClient>(bridge: &BridgeCtx<'_, B>) -> PgResult<()> {
  let limit = bridge.engine.runtime.work_mem.max(1);
  let notify_byte = bridge
    .effect
    .borrow()
    .notify_li
    .iter()
    .fold(0_usize, |acc, item| {
      acc
        .saturating_add(size_of_val(item))
        .saturating_add(item.0.len())
        .saturating_add(item.1.len())
    });
  let guc_byte = bridge
    .guc_update_li
    .borrow()
    .iter()
    .fold(0_usize, |acc, write| {
      acc
        .saturating_add(size_of_val(write))
        .saturating_add(write.key.len())
        .saturating_add(write.value.as_ref().map_or(0, String::len))
    });
  if notify_byte > limit || guc_byte > limit {
    return Err(pg_error(
      "54000",
      "COPY side effect buffer exceeds work_mem",
    ));
  }
  Ok(())
}

fn staging_diag() -> Box<PgDiag> {
  pg_error("54000", "COPY transaction staging exceeds work_mem")
}

/// Consumes decoded batches of one `COPY FROM STDIN` stream until `Finish`.
pub(crate) async fn run_copy_from<'a, B: KvClient>(
  bridge: &'a BridgeCtx<'a, B>,
  payload: &CopyInPayload,
  mailbox: Rc<CopyInMailbox>,
  mut cpu: CopyInCpu,
) -> PgResult<()> {
  let first = recv_copy_in_request(Rc::clone(&mailbox)).await;
  let mut runner =
    match pinned(|| race_worker(bridge, &mut cpu, CopyInRunner::new(bridge, payload))).await {
      Ok(runner) => runner,
      Err(diag) => {
        let err_copy = diag.clone();
        match &first {
          CopyInRequest::Batch { .. } => mailbox.set_ack(Err(err_copy)),
          CopyInRequest::Finish => mailbox.set_finish(Err(err_copy)),
        }
        return Err(diag);
      }
    };
  let mut pending = Some(first);
  loop {
    let request = match pending.take() {
      Some(request) => request,
      None => match select(
        recv_copy_in_request(Rc::clone(&mailbox)),
        bridge.abort.aborted(),
      )
      .await
      {
        Either::Left(request) => request,
        Either::Right(()) => return Err(copy_cancel_diag()),
      },
    };
    match request {
      CopyInRequest::Batch {
        row_li,
        intermediate,
      } => match pinned(|| race_worker(bridge, &mut cpu, runner.push_batch(row_li, intermediate)))
        .await
      {
        Ok(()) => mailbox.set_ack(Ok(())),
        Err(diag) => {
          let err_copy = diag.clone();
          mailbox.set_ack(Err(err_copy));
          return Err(diag);
        }
      },
      CopyInRequest::Finish => {
        let outcome = pinned(|| race_worker(bridge, &mut cpu, runner.finish())).await;
        mailbox.set_finish(outcome);
        return Ok(());
      }
    }
  }
}

struct RaceWorkerFut<F, A> {
  tracked: F,
  abort: A,
}

impl<T, F, A> Future for RaceWorkerFut<F, A>
where
  F: Future<Output = anydb_base::Result<PgResult<T>>>,
  A: Future<Output = ()>,
{
  type Output = PgResult<T>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    // SAFETY: Structural pin projection; neither `tracked` nor `abort` is moved after pinning.
    let this = unsafe { self.get_unchecked_mut() };
    // SAFETY: `tracked` stays pinned for the lifetime of `self`.
    if let Poll::Ready(outcome) = unsafe { Pin::new_unchecked(&mut this.tracked) }.poll(cx) {
      return Poll::Ready(outcome.map_err(cpu_diag)?);
    }
    // SAFETY: `abort` stays pinned for the lifetime of `self`.
    if unsafe { Pin::new_unchecked(&mut this.abort) }
      .poll(cx)
      .is_ready()
    {
      return Poll::Ready(Err(copy_cancel_diag()));
    }
    Poll::Pending
  }
}

async fn race_worker<B: KvClient, T, F>(
  bridge: &BridgeCtx<'_, B>,
  cpu: &mut CopyInCpu,
  future: F,
) -> PgResult<T>
where
  F: Future<Output = PgResult<T>>,
{
  if bridge.abort.is_aborted() {
    return Err(copy_cancel_diag());
  }
  let outcome = RaceWorkerFut {
    tracked: cpu.track_raw(future),
    abort: bridge.abort.aborted(),
  }
  .await;
  cpu.check()?;
  outcome
}

fn copy_cancel_diag() -> Box<PgDiag> {
  pg_error(SQLSTATE_QUERY_CANCELED, "canceling COPY stream")
}
