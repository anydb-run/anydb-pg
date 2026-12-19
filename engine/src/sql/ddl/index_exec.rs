//! Online index build through `engine/ddl::DdlExecutor`.
//!
//! The executor owns the five-state descriptor lifecycle, the durable job
//! cursor and family-specific paging. This module only binds the embed
//! context, the GIN host and the parent/child descriptor fan-out.

use anydb_base::UserId;
use anydb_ddl::{DdlExecutor, SafePointReq};
use anydb_kv::{
  GcBarrier, GcPd, GcState, KvClient, KvError, KvResult, PdClient, TxnSafePointAdvance,
};

use super::{
  alter_col::flush_alter_table_ext,
  alter_object::remap_index_for_child,
  gin_host::{EmbedGinCfg, EmbedGinHost},
  index_build::register_gin_index,
  prelude::*,
};
use crate::engine::{IndexUsageSyncReq, SidecarKind, SidecarReconcileReq};

/// PD control plane of one online index build.
///
/// A real node installs PD during boot; an injected static engine owns its GC
/// control plane and leaves the handle unset, so barrier calls stay inert
/// instead of failing every local build.
pub(super) struct EnginePd<'a> {
  pd: Option<&'a PdClient>,
}

impl<B: KvClient> EngineCtx<B> {
  /// PD handle protecting history while this core backfills an index.
  pub(super) fn index_pd(&self) -> EnginePd<'_> {
    EnginePd {
      pd: self.runtime.gc.as_deref(),
    }
  }
}

impl GcPd for EnginePd<'_> {
  async fn get_gc_state(&self, keyspace_id: u32) -> KvResult<GcState> {
    match self.pd {
      Some(pd) => pd.get_gc_state(keyspace_id).await,
      None => Ok(GcState::default()),
    }
  }

  async fn advance_txn_safe_point(
    &self,
    keyspace_id: u32,
    target: u64,
  ) -> KvResult<TxnSafePointAdvance> {
    match self.pd {
      Some(pd) => pd.advance_txn_safe_point(keyspace_id, target).await,
      None => Err(KvError::RegionError(
        "injected engine has no PD GC control plane",
      )),
    }
  }

  async fn set_gc_barrier(
    &self,
    keyspace_id: u32,
    barrier_id: &str,
    barrier_ts: u64,
    ttl_second: i64,
  ) -> KvResult<GcBarrier> {
    match self.pd {
      Some(pd) => {
        pd
          .set_gc_barrier(keyspace_id, barrier_id, barrier_ts, ttl_second)
          .await
      }
      None => Ok(GcBarrier {
        barrier_id: barrier_id.to_owned(),
        barrier_ts,
        ttl_second,
      }),
    }
  }

  async fn delete_gc_barrier(&self, keyspace_id: u32, barrier_id: &str) -> KvResult<()> {
    match self.pd {
      Some(pd) => pd.delete_gc_barrier(keyspace_id, barrier_id).await,
      None => Ok(()),
    }
  }
}

/// Inputs of one `CREATE INDEX` executor run.
pub(super) struct IndexExecReq<'a, B: KvClient> {
  pub(super) engine: &'a EngineCtx<B>,
  pub(super) auth: &'a SessionIdentity,
  pub(super) budget: TimeoutBudget,
  pub(super) table_meta: &'a TableMeta,
  pub(super) target_meta_li: &'a [TableMeta],
  pub(super) new_index: &'a IndexMeta,
  pub(super) index_name: &'a str,
  pub(super) gin_cfg: TsConfig,
  pub(super) gin_expression: bool,
  pub(super) gin_registrable: bool,
  pub(super) is_gin: bool,
  pub(super) is_hnsw: bool,
  pub(super) hnsw_metric: VectorMetric,
  pub(super) is_partitioned: bool,
}

/// Builds one index through the online DDL executor and publishes its
/// family-specific Tier-2 state.
pub(super) async fn run_index_exec<B: KvClient>(req: IndexExecReq<'_, B>) -> PgResult<()> {
  let IndexExecReq {
    engine,
    auth,
    budget,
    table_meta,
    target_meta_li,
    new_index,
    index_name,
    gin_cfg,
    gin_expression,
    gin_registrable,
    is_gin,
    is_hnsw,
    hnsw_metric,
    is_partitioned,
  } = req;
  let executor = engine
    .ddl_executor()
    .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
  let abort_source = AbortSource::new();
  let abort = abort_source.token();
  let call = DdlCall {
    budget,
    abort: &abort,
  };
  let gin_alloc = is_gin.then(|| GinDocAllocator::new(engine.catalog.auto_id.as_ref()));
  let gin_now_ms = if is_gin && gin_registrable {
    tso_physical_ms(engine.store.tso.tso().await.map_err(store_diag)?)
  } else {
    0
  };
  if is_partitioned {
    let mut gin_commit_ts = None;
    for target_meta in target_meta_li {
      if target_meta.table_id == table_meta.table_id {
        continue;
      }
      let target_idx = remap_index_for_child(table_meta, target_meta, new_index, None)?;
      let gin_col_id = if is_gin {
        Some(target_idx.key_col_li.first().copied().ok_or_else(|| {
          pg_error(
            SQLSTATE_INVALID_OBJECT_DEFINITION,
            "GIN index requires at least one key column",
          )
        })?)
      } else {
        None
      };
      let report = build_one(BuildReq {
        engine,
        auth,
        executor: executor.as_ref(),
        gin_alloc: gin_alloc.as_ref(),
        call,
        meta: target_meta,
        index: target_idx,
        // Postings and graph rows of a partitioned family are rooted at the
        // parent physical table, so every leaf build shares that key space.
        hnsw_target: is_hnsw.then_some(HnswBuildTarget {
          phys_table_id: table_meta.phys_table_id,
          scope_id: table_meta.scope_id,
        }),
        gin_cfg: EmbedGinCfg {
          phys_table_id: table_meta.phys_table_id,
          index_id: new_index.index_id.get(),
          tokenizer: (is_gin && gin_registrable).then_some(gin_cfg),
          expression: gin_expression,
          org_id: auth.org_id.get(),
          db_id: auth.db_id.get(),
          scope_id: table_meta.scope_id,
          registrable: is_gin && gin_registrable,
          col_id: gin_col_id,
          now_ms: gin_now_ms,
          owner: auth.user_id.map(UserId::get),
        },
        is_gin,
      })
      .await?;
      if let Some(index_meta) = report.meta.index(new_index.index_id).cloned() {
        engine
          .adjust_table_index_storage_usage(IndexUsageSyncReq {
            meta: &report.meta,
            index: &index_meta,
            auth,
            commit_ts: report.commit_ts,
            budget,
            adding: true,
          })
          .await
          .map_err(store_diag)?;
      }
      if is_gin && gin_registrable {
        gin_commit_ts = Some(report.commit_ts);
      }
      if is_hnsw {
        let prefix = anydb_index::index_prefix(
          table_meta.phys_table_id,
          new_index.index_id,
          table_meta.scope_id,
        )
        .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
        engine
          .reconcile_sidecar_usage(SidecarReconcileReq {
            kind: SidecarKind::Hnsw,
            prefix: &prefix,
            owner: auth.user_id.map(UserId::get),
            org_id: auth.org_id,
            db_id: auth.db_id,
            commit_ts: report.commit_ts,
            budget,
          })
          .await
          .map_err(store_diag)?;
      }
      if let Some(embed) = engine.catalog.dir.borrow_mut().table_mut_in(
        auth.org_id,
        auth.db_id,
        report.meta.schema_id,
        report.meta.name.as_str(),
      ) {
        embed.meta = report.meta.clone();
      }
      engine.evict_table_store(&report.meta);
    }
    if gin_commit_ts.is_some() {
      let prefix = anydb_index::index_prefix(
        table_meta.phys_table_id,
        new_index.index_id,
        table_meta.scope_id,
      )
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
      engine
        .mark_sidecar_prefix_li(&[prefix], budget)
        .await
        .map_err(store_diag)?;
    }
    // The parent holds the registrable descriptor; children hold non-registrable
    // copies written by the executor above.
    let mut parent_meta = engine
      .catalog
      .dir
      .borrow()
      .table_in(
        auth.org_id,
        auth.db_id,
        table_meta.schema_id,
        table_meta.name.as_str(),
      )
      .map(|embed| embed.meta.clone())
      .ok_or_else(|| {
        pg_error(
          SQLSTATE_UNDEFINED_TABLE,
          format!("relation \"{}\" does not exist", table_meta.name),
        )
      })?;
    if !parent_meta
      .index_li
      .iter()
      .any(|existing| existing.index_id == new_index.index_id)
    {
      parent_meta.index_li.push(new_index.clone());
    }
    let Some(mut parent_embed) = engine
      .catalog
      .dir
      .borrow()
      .table_in(
        auth.org_id,
        auth.db_id,
        parent_meta.schema_id,
        parent_meta.name.as_str(),
      )
      .cloned()
    else {
      return Err(pg_error(
        SQLSTATE_UNDEFINED_TABLE,
        format!("relation \"{}\" does not exist", table_meta.name),
      ));
    };
    parent_embed.meta = parent_meta;
    flush_alter_table_ext(engine, auth, &mut parent_embed, budget).await?;
    if let Some(embed) = engine.catalog.dir.borrow_mut().table_mut_in(
      auth.org_id,
      auth.db_id,
      parent_embed.meta.schema_id,
      parent_embed.meta.name.as_str(),
    ) {
      embed.meta = parent_embed.meta.clone();
    }
    engine.evict_table_store(&parent_embed.meta);
    if is_gin && gin_registrable {
      register_gin_index(
        engine,
        &parent_embed.meta,
        new_index,
        index_name,
        gin_cfg,
        gin_expression,
      )?;
    } else if is_hnsw {
      let col_id = new_index.key_col_li.first().copied().ok_or_else(|| {
        pg_error(
          SQLSTATE_INVALID_OBJECT_DEFINITION,
          "HNSW index requires a key column",
        )
      })?;
      let kv_spec = KvHnsw {
        phys_table_id: parent_embed.meta.phys_table_id,
        index_id: new_index.index_id,
        scope_id: parent_embed.meta.scope_id,
      };
      let hnsw = KvHnswIndex::new(
        HnswUsageKv::new(engine.kv_backend()),
        kv_spec,
        hnsw_metric,
        4096,
      )
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
      engine.tier2.register_hnsw_built(HnswBuiltReq {
        table_id: parent_embed.meta.table_id.get(),
        index_id: new_index.index_id.get(),
        col_id,
        metric: hnsw_metric,
        index_name: index_name.to_owned(),
        index: hnsw,
      });
    }
    return Ok(());
  }

  let report = build_one(BuildReq {
    engine,
    auth,
    executor: executor.as_ref(),
    gin_alloc: gin_alloc.as_ref(),
    call,
    meta: table_meta,
    index: new_index.clone(),
    hnsw_target: None,
    gin_cfg: EmbedGinCfg {
      phys_table_id: table_meta.phys_table_id,
      index_id: new_index.index_id.get(),
      tokenizer: (is_gin && gin_registrable).then_some(gin_cfg),
      expression: gin_expression,
      org_id: auth.org_id.get(),
      db_id: auth.db_id.get(),
      scope_id: table_meta.scope_id,
      registrable: is_gin && gin_registrable,
      col_id: if is_gin {
        Some(new_index.key_col_li.first().copied().ok_or_else(|| {
          pg_error(
            SQLSTATE_INVALID_OBJECT_DEFINITION,
            "GIN index requires at least one key column",
          )
        })?)
      } else {
        None
      },
      now_ms: gin_now_ms,
      owner: auth.user_id.map(UserId::get),
    },
    is_gin,
  })
  .await?;
  if let Some(index_meta) = report.meta.index(new_index.index_id).cloned() {
    engine
      .adjust_table_index_storage_usage(IndexUsageSyncReq {
        meta: &report.meta,
        index: &index_meta,
        auth,
        commit_ts: report.commit_ts,
        budget,
        adding: true,
      })
      .await
      .map_err(store_diag)?;
  }
  if is_hnsw {
    let prefix = anydb_index::index_prefix(
      report.meta.phys_table_id,
      new_index.index_id,
      report.meta.scope_id,
    )
    .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
    engine
      .reconcile_sidecar_usage(SidecarReconcileReq {
        kind: SidecarKind::Hnsw,
        prefix: &prefix,
        owner: auth.user_id.map(UserId::get),
        org_id: auth.org_id,
        db_id: auth.db_id,
        commit_ts: report.commit_ts,
        budget,
      })
      .await
      .map_err(store_diag)?;
  }
  if is_gin && gin_registrable {
    let prefix = anydb_index::index_prefix(
      report.meta.phys_table_id,
      new_index.index_id,
      report.meta.scope_id,
    )
    .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
    engine
      .mark_sidecar_prefix_li(&[prefix], budget)
      .await
      .map_err(store_diag)?;
  }
  if let Some(embed) = engine.catalog.dir.borrow_mut().table_mut_in(
    auth.org_id,
    auth.db_id,
    report.meta.schema_id,
    report.meta.name.as_str(),
  ) {
    embed.meta = report.meta.clone();
  }
  engine.evict_table_store(&report.meta);
  if is_gin && gin_registrable {
    register_gin_index(
      engine,
      &report.meta,
      new_index,
      index_name,
      gin_cfg,
      gin_expression,
    )?;
  } else if is_hnsw {
    let col_id = new_index.key_col_li.first().copied().ok_or_else(|| {
      pg_error(
        SQLSTATE_INVALID_OBJECT_DEFINITION,
        "HNSW index requires a key column",
      )
    })?;
    let kv_spec = KvHnsw {
      phys_table_id: report.meta.phys_table_id,
      index_id: new_index.index_id,
      scope_id: report.meta.scope_id,
    };
    let hnsw = KvHnswIndex::new(
      HnswUsageKv::new(engine.kv_backend()),
      kv_spec,
      hnsw_metric,
      4096,
    )
    .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
    engine.tier2.register_hnsw_built(HnswBuiltReq {
      table_id: report.meta.table_id.get(),
      index_id: new_index.index_id.get(),
      col_id,
      metric: hnsw_metric,
      index_name: index_name.to_owned(),
      index: hnsw,
    });
  }
  Ok(())
}

/// One executor build bound to a target descriptor.
struct BuildReq<'a, B: KvClient> {
  engine: &'a EngineCtx<B>,
  auth: &'a SessionIdentity,
  executor: &'a DdlExecutor<B>,
  gin_alloc: Option<&'a GinDocAllocator<'a, B>>,
  call: DdlCall<'a>,
  meta: &'a TableMeta,
  index: IndexMeta,
  gin_cfg: EmbedGinCfg,
  hnsw_target: Option<HnswBuildTarget>,
  is_gin: bool,
}

/// Builds one index on one target descriptor.
async fn build_one<B: KvClient>(req: BuildReq<'_, B>) -> PgResult<anydb_ddl::CreateIndexReport> {
  let BuildReq {
    engine,
    auth,
    executor,
    gin_alloc,
    call,
    meta,
    index,
    gin_cfg,
    hnsw_target,
    is_gin,
  } = req;
  let pd = engine.index_pd();
  let build = if is_gin {
    let alloc = gin_alloc.ok_or_else(|| {
      pg_error(
        SQLSTATE_INTERNAL_ERROR,
        "GIN backfill requires a document allocator",
      )
    })?;
    let mut host = EmbedGinHost::new(engine, gin_cfg, alloc)
      .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
    executor
      .create_index_with_gin(
        meta,
        index,
        handle_col(meta),
        1_024,
        SafePointReq {
          pd: &pd,
          req: IndexBuildReq {
            call,
            gin: &mut host,
          },
        },
      )
      .await
  } else if let Some(target) = hnsw_target {
    executor
      .create_index_hnsw(
        meta,
        index,
        handle_col(meta),
        1_024,
        SafePointReq {
          pd: &pd,
          req: HnswBuildCall { call, target },
        },
      )
      .await
  } else {
    executor
      .create_index(
        meta,
        index,
        handle_col(meta),
        1_024,
        SafePointReq { pd: &pd, req: call },
      )
      .await
  };
  let report = match build {
    Ok(report) => report,
    Err(err) => {
      // A failed online build may have persisted an intermediate state and
      // bumped the descriptor version before rolling back. Mark the scope
      // stale so the next entry point installs one fresh snapshot and a retry
      // does not run against a stale version.
      engine.mark_db_stale(auth.org_id, auth.db_id, 0, None);
      let _ = engine
        .ensure_db_loaded(auth.org_id, auth.db_id, call.budget)
        .await;
      return Err(pg_error(err.sqlstate(), err.to_string()));
    }
  };
  Ok(report)
}
