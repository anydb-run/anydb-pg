//! Online index build through `engine/ddl::DdlExecutor`.
//!
//! The executor owns the five-state descriptor lifecycle, the durable job
//! cursor and family-specific paging. This module only binds the embed
//! context, the GIN host and the parent/child descriptor fan-out.

use anydb_base::{DatabaseId, RawUsageDelta, cold_pin};
use anydb_cdc::SafePointRegistration;
use anydb_ddl::{DdlExecutor, LocalWatermarkSource, SafePointReq};
use anydb_spi_kv::KvStore;
use anydb_spi_type::KeyspaceSlot;

use super::{
  alter_col::flush_alter_table_ext,
  alter_object::remap_index_for_child,
  gin_host::{EmbedGinCfg, EmbedGinHost},
  index_build::build_gin_spec,
  prelude::*,
};
use crate::{engine::OrgId, tier2::HnswGraphConn};

/// Evicts uncommitted online GIN/HNSW backfill registrations on failure.
struct FamilyRegistrationGuard<'a, B: KvStore + Clone + 'static> {
  engine: &'a EngineCtx<B>,
  index_id: u64,
  is_gin: bool,
  is_hnsw: bool,
  armed: bool,
}

impl<B: KvStore + Clone + 'static> Drop for FamilyRegistrationGuard<'_, B> {
  fn drop(&mut self) {
    if !self.armed {
      return;
    }
    if self.is_gin {
      let _removed = self.engine.tier2.drop_gin_by_id(self.index_id);
    } else if self.is_hnsw {
      let _removed = self.engine.tier2.drop_hnsw_by_id(self.index_id);
    }
  }
}

/// Inputs of one `CREATE INDEX` executor run.
pub(super) struct IndexExecReq<'a, B: KvStore + Clone + 'static> {
  pub(super) engine: &'a EngineCtx<B>,
  pub(super) auth: &'a SessionIdentity,
  pub(super) budget: TimeoutBudget,
  pub(super) abort: hio_sync::AbortToken,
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
pub(super) async fn run_index_exec<B: KvStore + Clone + 'static>(
  req: IndexExecReq<'_, B>,
) -> PgResult<()> {
  let IndexExecReq {
    engine,
    auth,
    budget,
    abort,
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
  let call = DdlCall {
    budget,
    abort: &abort,
  };
  let index_id = new_index.index_id.get();
  // Stage write-only runtime handles before advancing the online build so
  // concurrent DML maintains the new family without exposing unfinished
  // handles to queries, snapshots or background compaction.
  let mut registration = FamilyRegistrationGuard {
    engine,
    index_id,
    is_gin,
    is_hnsw,
    armed: false,
  };
  if is_gin && gin_registrable {
    let parent_spec = build_gin_spec(table_meta, new_index, index_name, gin_cfg, gin_expression)?;
    engine
      .tier2
      .register_gin_backfill(parent_spec)
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err))?;
    registration.armed = true;
    if is_partitioned {
      for target_meta in target_meta_li {
        if target_meta.table_id == table_meta.table_id {
          continue;
        }
        let target_idx = remap_index_for_child(table_meta, target_meta, new_index, None)?;
        let mut child_spec = build_gin_spec(
          target_meta,
          &target_idx,
          index_name,
          gin_cfg,
          gin_expression,
        )?;
        // Partitioned postings live under the parent physical table prefix.
        child_spec.phys_table_id = table_meta.phys_table_id;
        engine
          .tier2
          .register_gin_backfill(child_spec)
          .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err))?;
      }
    }
  } else if is_hnsw {
    let col_id = new_index.key_col_li.first().copied().ok_or_else(|| {
      pg_error(
        SQLSTATE_INVALID_OBJECT_DEFINITION,
        "HNSW index requires a key column",
      )
    })?;
    let kv_spec = KvHnsw {
      phys_table_id: table_meta.phys_table_id,
      index_id: new_index.index_id,
    };
    let hnsw = KvHnswIndex::new(
      HnswGraphConn::new(engine.kv_backend()),
      kv_spec,
      hnsw_metric,
      4096,
    )
    .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
    engine.tier2.register_hnsw_backfill(HnswBuiltReq {
      org_id: OrgId::new(auth.tenant_id.get()),
      db_id: DatabaseId::new(auth.db_id.get()),
      table_id: table_meta.table_id.get(),
      index_id,
      col_id,
      metric: hnsw_metric,
      index_name: index_name.to_owned(),
      index: hnsw,
    });
    registration.armed = true;
  }
  let gin_alloc = is_gin.then(|| GinDocAllocator::new(engine.catalog.auto_id.as_ref()));
  let gin_now_ms = if is_gin && gin_registrable {
    tso_physical_ms(engine.store.tso.tso().await.map_err(store_diag)?)
  } else {
    0
  };
  let org_id = OrgId::new(auth.tenant_id.get());
  let db_id = DatabaseId::new(auth.db_id.get());
  if is_partitioned {
    let mut built_children: Vec<TableMeta> = Vec::new();
    let part_res: PgResult<EmbedTable> = async {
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
        let report = cold_pin(|| {
          build_one(BuildReq {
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
            }),
            gin_cfg: EmbedGinCfg {
              phys_table_id: table_meta.phys_table_id,
              index_id,
              tokenizer: (is_gin && gin_registrable).then_some(gin_cfg),
              expression: gin_expression,
              org_id: auth.tenant_id.get(),
              db_id: auth.db_id.get(),
              registrable: is_gin && gin_registrable,
              col_id: gin_col_id,
              now_ms: gin_now_ms,
              owner: Some(auth.principal_id.get()),
            },
            is_gin,
          })
        })
        .await?;
        engine.record_index_backfill_storage_usage(auth, report.commit_ts, report.backfilled_byte);
        built_children.push(report.meta);
      }
      // The parent holds the registrable descriptor; children hold
      // non-registrable copies committed above. Keep both in memory until the
      // parent update succeeds so any mid-build failure rolls back cleanly.
      let Some(mut parent_embed) = engine
        .catalog
        .dir
        .borrow()
        .table_in(
          org_id,
          db_id,
          table_meta.schema_id,
          table_meta.name.as_str(),
        )
        .cloned()
      else {
        return Err(pg_error(
          SQLSTATE_UNDEFINED_TABLE,
          format!("relation \"{}\" does not exist", table_meta.name),
        ));
      };
      if !parent_embed
        .meta
        .index_li
        .iter()
        .any(|existing| existing.index_id == new_index.index_id)
      {
        parent_embed.meta.index_li.push(new_index.clone());
      }
      flush_alter_table_ext(engine, auth, &mut parent_embed, budget).await?;
      Ok(parent_embed)
    }
    .await;

    let parent_embed = match part_res {
      Ok(parent_embed) => parent_embed,
      Err(err) => {
        rollback_partition_children(
          engine,
          executor.as_ref(),
          (org_id, db_id),
          &built_children,
          new_index.index_id,
          budget,
        )
        .await;
        return Err(err);
      }
    };

    for child_meta in built_children {
      if let Some(embed) = engine.catalog.dir.borrow_mut().table_mut_in(
        org_id,
        db_id,
        child_meta.schema_id,
        child_meta.name.as_str(),
      ) {
        embed.meta = child_meta.clone();
      }
      engine.evict_table_store(&child_meta);
    }
    if let Some(embed) = engine.catalog.dir.borrow_mut().table_mut_in(
      org_id,
      db_id,
      parent_embed.meta.schema_id,
      parent_embed.meta.name.as_str(),
    ) {
      embed.meta = parent_embed.meta.clone();
    }
    engine.evict_table_store(&parent_embed.meta);
    if is_gin && gin_registrable {
      engine.tier2.publish_gin_by_id(index_id);
    } else if is_hnsw {
      engine.tier2.publish_hnsw_by_id(index_id);
    }
    registration.armed = false;
    return Ok(());
  }

  let gin_col_id = if is_gin {
    Some(new_index.key_col_li.first().copied().ok_or_else(|| {
      pg_error(
        SQLSTATE_INVALID_OBJECT_DEFINITION,
        "GIN index requires at least one key column",
      )
    })?)
  } else {
    None
  };
  let report = cold_pin(|| {
    build_one(BuildReq {
      engine,
      auth,
      executor: executor.as_ref(),
      gin_alloc: gin_alloc.as_ref(),
      call,
      meta: table_meta,
      index: new_index.clone(),
      hnsw_target: is_hnsw.then_some(HnswBuildTarget {
        phys_table_id: table_meta.phys_table_id,
      }),
      gin_cfg: EmbedGinCfg {
        phys_table_id: table_meta.phys_table_id,
        index_id,
        tokenizer: (is_gin && gin_registrable).then_some(gin_cfg),
        expression: gin_expression,
        org_id: auth.tenant_id.get(),
        db_id: auth.db_id.get(),
        registrable: is_gin && gin_registrable,
        col_id: gin_col_id,
        now_ms: gin_now_ms,
        owner: Some(auth.principal_id.get()),
      },
      is_gin,
    })
  })
  .await?;
  engine.record_index_backfill_storage_usage(auth, report.commit_ts, report.backfilled_byte);
  if let Some(embed) = engine.catalog.dir.borrow_mut().table_mut_in(
    org_id,
    db_id,
    report.meta.schema_id,
    report.meta.name.as_str(),
  ) {
    embed.meta = report.meta.clone();
  }
  engine.evict_table_store(&report.meta);
  if is_gin && gin_registrable {
    engine.tier2.publish_gin_by_id(index_id);
  } else if is_hnsw {
    engine.tier2.publish_hnsw_by_id(index_id);
  }
  registration.armed = false;
  Ok(())
}

/// Drops any child partition index descriptors committed before a sibling or
/// parent failure so partitioned index builds never leave partial orphans.
async fn rollback_partition_children<B: KvStore + Clone + 'static, W: LocalWatermarkSource>(
  engine: &EngineCtx<B>,
  executor: &DdlExecutor<B, W>,
  scope: (OrgId, DatabaseId),
  built_children: &[TableMeta],
  index_id: IndexId,
  budget: TimeoutBudget,
) {
  if built_children.is_empty() {
    return;
  }
  let (org_id, db_id) = scope;
  let rb_abort = hio_sync::AbortSource::new();
  let rb_token = rb_abort.token();
  let rb_call = DdlCall {
    budget,
    abort: &rb_token,
  };
  let mut had_err = false;
  for child_meta in built_children.iter().rev() {
    match executor.drop_index(child_meta, index_id, rb_call).await {
      Ok(drop_report) => {
        if let Some(embed) = engine.catalog.dir.borrow_mut().table_mut_in(
          org_id,
          db_id,
          drop_report.meta.schema_id,
          drop_report.meta.name.as_str(),
        ) {
          embed.meta = drop_report.meta.clone();
        }
        engine.evict_table_store(&drop_report.meta);
      }
      Err(rb_err) => {
        had_err = true;
        log::warn!(
          "failed to roll back partial partition index {} on {}: {rb_err}",
          index_id.get(),
          child_meta.name.as_str(),
        );
      }
    }
  }
  if had_err {
    engine.mark_db_stale(org_id, db_id, 0, None);
    if let Err(reload) = engine.ensure_db_loaded(org_id, db_id, budget).await {
      log::warn!(
        "failed to reload database {} after partition index rollback failure: {reload}",
        db_id.get()
      );
    }
  }
}

/// One executor build bound to a target descriptor.
struct BuildReq<'a, B: KvStore + Clone + 'static, W: LocalWatermarkSource> {
  engine: &'a EngineCtx<B>,
  auth: &'a SessionIdentity,
  executor: &'a DdlExecutor<B, W>,
  gin_alloc: Option<&'a GinDocAllocator<'a, B>>,
  call: DdlCall<'a>,
  meta: &'a TableMeta,
  index: IndexMeta,
  gin_cfg: EmbedGinCfg,
  hnsw_target: Option<HnswBuildTarget>,
  is_gin: bool,
}

/// Builds one index on one target descriptor.
#[inline(never)]
async fn build_one<B: KvStore + Clone + 'static, W: LocalWatermarkSource>(
  req: BuildReq<'_, B, W>,
) -> PgResult<anydb_ddl::CreateIndexReport> {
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
  let safe_point = engine.runtime.safe_point.as_ref();
  let guard_ts = engine.store.tso.tso().await.map_err(store_diag)?;
  let guard_reg = SafePointRegistration::new(
    &engine.store.keyspace,
    KeyspaceSlot::Sys,
    index.index_id.get(),
    guard_ts,
  );
  safe_point
    .set_kv_barrier(
      &engine.kv_backend(),
      (guard_reg.keyspace_id(), guard_reg.service_id()),
      guard_ts,
      600,
      call.budget,
    )
    .await
    .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
  let usage_log = Rc::new(RefCell::new(Vec::new()));
  let build = if is_gin {
    let alloc = gin_alloc.ok_or_else(|| {
      pg_error(
        SQLSTATE_INTERNAL_ERROR,
        "GIN backfill requires a document allocator",
      )
    })?;
    let mut host = EmbedGinHost::new(engine, gin_cfg, alloc)
      .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
    cold_pin(|| {
      executor.create_index_with_gin(
        meta,
        index,
        handle_col(meta),
        1_024,
        SafePointReq {
          safe_point,
          req: IndexBuildReq {
            call,
            gin: &mut host,
          },
        },
      )
    })
    .await
  } else if let Some(target) = hnsw_target {
    cold_pin(|| {
      executor.create_index_hnsw_observed(
        meta,
        index,
        SafePointReq {
          safe_point,
          req: HnswBuildCall { call, target },
        },
        &usage_log,
      )
    })
    .await
  } else {
    cold_pin(|| {
      executor.create_index(
        meta,
        index,
        handle_col(meta),
        1_024,
        SafePointReq {
          safe_point,
          req: call,
        },
      )
    })
    .await
  };
  if let Err(rel_err) = safe_point
    .delete_kv_barrier(
      &engine.kv_backend(),
      guard_reg.keyspace_id(),
      guard_reg.service_id(),
      TimeoutBudget::empty(),
    )
    .await
  {
    log::warn!(
      "failed to release index backfill KV barrier {}: {rel_err}",
      guard_reg.service_id()
    );
  }
  let usage_li = usage_log.borrow_mut().split_off(0);
  let report = match build {
    Ok(mut report) => {
      let signed_total = usage_li
        .iter()
        .fold(0_i128, |total, (delta, _)| total + i128::from(*delta));
      if signed_total < 0 {
        record_hnsw_usage_entries(engine, auth, usage_li);
        report.backfilled_byte = 0;
      }
      report
    }
    Err(err) => {
      record_hnsw_usage_entries(engine, auth, usage_li);
      // A failed online build may have persisted an intermediate state and
      // bumped the descriptor version before rolling back. Mark the scope
      // stale so the next entry point installs one fresh snapshot and a retry
      // does not run against a stale version.
      let org_id = OrgId::new(auth.tenant_id.get());
      let db_id = DatabaseId::new(auth.db_id.get());
      engine.mark_db_stale(org_id, db_id, 0, None);
      if let Err(reload) = engine.ensure_db_loaded(org_id, db_id, call.budget).await {
        log::warn!(
          "failed to reload database {} after online index build failure: {reload}",
          db_id.get()
        );
      }
      return Err(pg_error(err.sqlstate(), err.to_string()));
    }
  };
  Ok(report)
}

/// Records committed HNSW graph deltas from a failed or shrunk build.
fn record_hnsw_usage_entries<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  usage_li: Vec<(i64, u64)>,
) {
  for (delta, commit_ts) in usage_li {
    if delta != 0 {
      engine.record_sidecar_usage(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        &RawUsageDelta::new(0, 0, delta),
        commit_ts,
      );
    }
  }
}
