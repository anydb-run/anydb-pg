//! TRUNCATE target resolution, physical swap and extension rebinding.

use core::str::from_utf8;

use anydb_base::{DatabaseId, KeyRange};
use anydb_exec::delete_stats_table;
use anydb_pg_sysview::SetvalRequest;
use anydb_spi_kv::KvStore;

use super::super::{
  context::{DdlCtx, node_id_part_li, resolve_object_schema},
  prelude::*,
};
use crate::{
  auth::role_member_pair_li,
  engine::{OrgId, PRIV_TRUNCATE},
  sql::{exec_bridge::check_one_table_priv, util::unix_now_ms},
  tier2::{HioSpill, StmtTriggerReq},
};

/// Synthetic snapshot-row namespace of one table's pending truncate flags.
const TRUNCATE_MARKER_PREFIX: &str = "__anydb_truncate__";

/// Number of recent truncate markers retained per table.
const TRUNCATE_MARKER_KEEP: u64 = 4;

/// Raw catalog key carrying the truncate flags of one table version.
pub(crate) fn truncate_marker_key(
  org_id: u64,
  db_id: u64,
  table_id: u64,
  table_version: u64,
) -> Vec<u8> {
  anydb_catalog::repl_snapshot_key(
    org_id,
    db_id,
    &format!("{TRUNCATE_MARKER_PREFIX}{table_id}:{table_version:020}"),
  )
}

/// Encodes the cascade/restart flags together with the table version and wall time.
pub(crate) fn encode_truncate_marker(
  cascade: bool,
  restart_identity: bool,
  table_version: u64,
  time_ms: u64,
) -> Vec<u8> {
  let flags = u8::from(cascade) | (u8::from(restart_identity) << 1);
  let mut out = Vec::with_capacity(18);
  out.push(1);
  out.push(flags);
  out.extend_from_slice(&table_version.to_be_bytes());
  out.extend_from_slice(&time_ms.to_be_bytes());
  out
}

/// Decodes the cascade/restart flags of `table_version`, or `None` for any
/// other layout, tag or table version.
pub(crate) fn decode_truncate_marker(raw: &[u8], table_version: u64) -> Option<(bool, bool)> {
  // Tag `1`, flag byte, big-endian table version, then the big-endian wall time.
  let [1, flag, v0, v1, v2, v3, v4, v5, v6, v7, ..] = <[u8; 18]>::try_from(raw).ok()? else {
    return None;
  };
  (u64::from_be_bytes([v0, v1, v2, v3, v4, v5, v6, v7]) == table_version)
    .then_some((flag & 1 != 0, flag & 2 != 0))
}

/// Deletes truncate markers that fell outside the retained version window.
async fn prune_truncate_markers<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  table_id: u64,
  new_version: u64,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let prefix = anydb_catalog::repl_snapshot_key(
    auth.tenant_id.get(),
    auth.db_id.get(),
    &format!("{TRUNCATE_MARKER_PREFIX}{table_id}:"),
  );
  let (begin, end) = KeyRange::prefix_range(&prefix).to_kv_bounds();
  let ts = engine.store.tso.tso().await.map_err(store_diag)?;
  let mut cursor = begin;
  let mut stale_li = Vec::new();
  loop {
    let (pair_li, next) = engine
      .catalog
      .kv
      .scan_page_at(cursor, end.clone(), ts, 64, budget)
      .await
      .map_err(store_diag)?;
    for (key, _) in pair_li {
      let Some(raw) = key.get(prefix.len()..) else {
        continue;
      };
      let Ok(version) = from_utf8(raw).unwrap_or("").parse::<u64>() else {
        continue;
      };
      if version.saturating_add(TRUNCATE_MARKER_KEEP) <= new_version {
        stale_li.push(key);
      }
    }
    let Some(next) = next else {
      break;
    };
    if next >= end {
      break;
    }
    cursor = next;
  }
  if !stale_li.is_empty() {
    engine
      .catalog
      .kv
      .delete_raw_li(&stale_li, budget)
      .await
      .map_err(store_diag)?;
  }
  Ok(())
}

/// One logical relation participating in a `TRUNCATE` target set.
struct TruncateTarget {
  meta: TableMeta,
  schema_name: String,
}

/// One incoming foreign key from a table outside the target set.
struct IncomingFkRef {
  parent_name: String,
  child: TableMeta,
  child_schema_name: String,
}

fn schema_name_of<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  schema_id: SchemaId,
) -> String {
  engine
    .catalog
    .dir
    .borrow()
    .schema_by_id(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      schema_id,
    )
    .map_or_else(String::new, |schema| schema.name.to_string())
}

fn push_target_meta(
  target_li: &mut Vec<TruncateTarget>,
  meta: TableMeta,
  schema_name: String,
) -> bool {
  if target_li
    .iter()
    .any(|target| target.meta.table_id == meta.table_id)
  {
    return false;
  }
  target_li.push(TruncateTarget { meta, schema_name });
  true
}

fn push_exec_meta(exec_li: &mut Vec<TableMeta>, meta: TableMeta) -> bool {
  if exec_li
    .iter()
    .any(|existing| existing.table_id == meta.table_id)
  {
    return false;
  }
  exec_li.push(meta);
  true
}

/// Adds one relation and its partition descendants to the logical target set.
///
/// A partitioned parent has no rows of its own, so only its extension
/// snapshots (if any) and its leaf children join the physical swap list. `ONLY`
/// on a partitioned table is rejected like PostgreSQL instead of silently
/// expanding to the children.
fn add_truncate_tree<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  root: TableMeta,
  only: bool,
  target_li: &mut Vec<TruncateTarget>,
  exec_li: &mut Vec<TableMeta>,
) -> PgResult<()> {
  let mut work_li = vec![(root, only)];
  let mut visited = HashSet::default();
  while let Some((meta, only)) = work_li.pop() {
    let partitioned = engine.tier2.is_partitioned(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      meta.table_id,
    );
    if partitioned && only {
      return Err(Box::new(
        PgDiag::new(
          SQLSTATE_WRONG_OBJECT_TYPE,
          "cannot truncate only a partitioned table",
        )
        .with_hint(
          "Do not specify the ONLY keyword, or use TRUNCATE ONLY on the partitions directly.",
        ),
      ));
    }
    if !visited.insert(meta.table_id) {
      continue;
    }
    let schema_name = schema_name_of(engine, auth, meta.schema_id);
    push_target_meta(target_li, meta.clone(), schema_name);
    if !partitioned {
      push_exec_meta(exec_li, meta);
      continue;
    }
    let parent_has_ext = !engine
      .tier2
      .gin_snapshot_li_for_table(meta.table_id.get())
      .is_empty()
      || !engine
        .tier2
        .hnsw_snapshot_li_for_table(meta.table_id.get())
        .is_empty();
    if parent_has_ext {
      push_exec_meta(exec_li, meta.clone());
    }
    let route_li = engine.tier2.partition_child_li(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      meta.table_id,
    );
    let child_li = {
      let dir = engine.catalog.dir.borrow();
      route_li
        .iter()
        .filter_map(|route| {
          dir
            .table_by_id(
              OrgId::new(auth.tenant_id.get()),
              DatabaseId::new(auth.db_id.get()),
              TableId::new(route.table_id),
            )
            .map(|child| child.meta.clone())
        })
        .collect::<Vec<_>>()
    };
    for child in child_li.into_iter().rev() {
      work_li.push((child, false));
    }
  }
  Ok(())
}

fn fk_refers_to_target(fk: &ForeignKey, target: &TruncateTarget) -> bool {
  if !fk
    .ref_table
    .as_str()
    .eq_ignore_ascii_case(target.meta.name.as_str())
  {
    return false;
  }
  fk.ref_schema.as_ref().is_none_or(|schema| {
    schema
      .as_str()
      .eq_ignore_ascii_case(target.schema_name.as_str())
  })
}

/// Collects one deterministic incoming reference per referencing table outside
/// the current target set, ordered by parent then child name.
fn incoming_fk_ref_li<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  target_li: &[TruncateTarget],
) -> Vec<IncomingFkRef> {
  let dir = engine.catalog.dir.borrow();
  let mut out = Vec::new();
  let mut seen_child = HashSet::default();
  for (_, child) in dir.table_li(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
  ) {
    if child.fk_li.is_empty()
      || target_li
        .iter()
        .any(|target| target.meta.table_id == child.meta.table_id)
    {
      continue;
    }
    let Some(target) = child.fk_li.iter().find_map(|fk| {
      target_li
        .iter()
        .find(|target| fk_refers_to_target(fk, target))
    }) else {
      continue;
    };
    if !seen_child.insert(child.meta.table_id) {
      continue;
    }
    let child_schema_name = dir
      .schema_by_id(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        child.meta.schema_id,
      )
      .map_or_else(String::new, |schema| schema.name.to_string());
    out.push(IncomingFkRef {
      parent_name: target.meta.name.to_string(),
      child: child.meta.clone(),
      child_schema_name,
    });
  }
  out.sort_by(|left, right| {
    left
      .parent_name
      .cmp(&right.parent_name)
      .then_with(|| left.child_schema_name.cmp(&right.child_schema_name))
      .then_with(|| left.child.name.as_str().cmp(right.child.name.as_str()))
  });
  out
}

fn truncate_fk_ref_error(parent_name: &str, child_name: &str) -> Box<PgDiag> {
  Box::new(
    PgDiag::new(
      SQLSTATE_FEATURE_NOT_SUPPORTED,
      "cannot truncate a table referenced in a foreign key constraint",
    )
    .with_detail(format!(
      "Table \"{child_name}\" references \"{parent_name}\"."
    ))
    .with_hint(format!(
      "Truncate table \"{child_name}\" at the same time, or use TRUNCATE ... CASCADE."
    )),
  )
}

/// Truncates one or more tables via O(1) physical identity swap after enforcing
/// inherited `TRUNCATE` privileges, resolving incoming foreign keys under
/// `RESTRICT`/`CASCADE`, and optionally resetting owned sequences and
/// auto-increment watermarks.
pub(crate) async fn exec_truncate<B: KvStore + Clone + 'static>(
  ctx: &DdlCtx<'_, '_, B>,
  trunc: &TruncateStmt,
  bridge: Option<&BridgeCtx<'_, B>>,
) -> PgResult<()> {
  let DdlCtx {
    engine,
    auth,
    arena,
    search_li,
    budget,
    ..
  } = *ctx;
  let mut target_li: Vec<TruncateTarget> = Vec::new();
  let mut exec_li: Vec<TableMeta> = Vec::new();
  let mut explicit_meta_li: Vec<TableMeta> = Vec::new();
  let only_li = arena.list_slice(trunc.only_li);
  for id in arena.list_slice(trunc.table_li) {
    let only = only_li.contains(id);
    let part_li = node_id_part_li(arena, *id);
    let Some(tname) = part_li.last().cloned() else {
      continue;
    };
    let resolved = resolve_object_schema(engine, auth, &part_li, search_li, |schema_id, name| {
      let dir = engine.catalog.dir.borrow();
      dir
        .table_in(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          schema_id,
          name,
        )
        .is_some()
        || dir
          .view_in(
            OrgId::new(auth.tenant_id.get()),
            DatabaseId::new(auth.db_id.get()),
            schema_id,
            name,
          )
          .is_some()
    });
    let Some((schema_id, name)) = resolved else {
      return Err(Box::new(PgDiag::new(
        SQLSTATE_UNDEFINED_TABLE,
        format!("relation \"{tname}\" does not exist"),
      )));
    };
    let meta = {
      let dir = engine.catalog.dir.borrow();
      dir
        .table_in(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          schema_id,
          &name,
        )
        .map(|entry| entry.meta.clone())
    };
    let Some(meta) = meta else {
      return Err(pg_error(
        SQLSTATE_WRONG_OBJECT_TYPE,
        format!("\"{name}\" is not a table"),
      ));
    };
    if !explicit_meta_li
      .iter()
      .any(|existing| existing.table_id == meta.table_id)
    {
      explicit_meta_li.push(meta.clone());
    }
    add_truncate_tree(engine, auth, meta, only, &mut target_li, &mut exec_li)?;
  }
  let snapshot = engine
    .org_snapshot(OrgId::new(auth.tenant_id.get()), budget)
    .await
    .map_err(engine_diag)?;
  let role_member_li = role_member_pair_li(&snapshot).to_vec();
  let cat = EmbedCatalog {
    role_li: snapshot.role_li.clone(),
    role_member_li,
    ..EmbedCatalog::default()
  };
  let backend_pid = ctx
    .temp_owner
    .and_then(|pid| i32::try_from(pid).ok())
    .unwrap_or_else(|| bridge.map_or(0, |b| b.backend_pid));
  for meta in &explicit_meta_li {
    check_one_table_priv(engine, auth, Some(&cat), meta, PRIV_TRUNCATE, backend_pid)?;
  }

  // Resolve incoming foreign keys to a fixpoint. Every target, including
  // cascaded tables and their partitions, is validated before any physical
  // truncation so a permissions or shape failure leaves all data intact.
  loop {
    let incoming_li = incoming_fk_ref_li(engine, auth, &target_li);
    let Some(first) = incoming_li.first() else {
      break;
    };
    if !trunc.cascade {
      return Err(truncate_fk_ref_error(
        &first.parent_name,
        first.child.name.as_str(),
      ));
    }
    for incoming in incoming_li {
      if target_li
        .iter()
        .any(|target| target.meta.table_id == incoming.child.table_id)
      {
        continue;
      }
      check_one_table_priv(
        engine,
        auth,
        Some(&cat),
        &incoming.child,
        PRIV_TRUNCATE,
        backend_pid,
      )?;
      add_truncate_tree(
        engine,
        auth,
        incoming.child,
        false,
        &mut target_li,
        &mut exec_li,
      )?;
    }
  }

  fire_truncate_trigger_li(bridge, &target_li, TriggerTiming::Before).await?;

  let executor = engine
    .ddl_executor()
    .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
  let mut updated_meta_li = Vec::with_capacity(exec_li.len());
  for meta in exec_li {
    let old_meta = meta.clone();
    let purge_plan = engine
      .prepare_partition_child_shared_purge(auth, &meta, budget)
      .await?;
    let expected_version = old_meta.table_version.saturating_add(1);
    let marker = encode_truncate_marker(
      trunc.cascade,
      trunc.restart_identity,
      expected_version,
      unix_now_ms(),
    );
    // Publish the versioned truncate flags before the descriptor swap so a
    // publisher observing the new table version never races the marker write.
    let marker_key = truncate_marker_key(
      auth.tenant_id.get(),
      auth.db_id.get(),
      meta.table_id.get(),
      expected_version,
    );
    engine
      .catalog
      .kv
      .put_raw(&marker_key, &marker, budget)
      .await
      .map_err(store_diag)?;
    let outcome = executor
      .truncate_table(&meta, budget)
      .await
      .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
    if outcome.table_version != expected_version {
      let actual_key = truncate_marker_key(
        auth.tenant_id.get(),
        auth.db_id.get(),
        meta.table_id.get(),
        outcome.table_version,
      );
      engine
        .catalog
        .kv
        .put_raw(&actual_key, &marker, budget)
        .await
        .map_err(store_diag)?;
      engine
        .catalog
        .kv
        .delete_raw_li(&[marker_key], budget)
        .await
        .map_err(store_diag)?;
    }
    if let Err(err) = prune_truncate_markers(
      engine,
      auth,
      meta.table_id.get(),
      outcome.table_version,
      budget,
    )
    .await
    {
      log::debug!("stale truncate marker cleanup failed: {}", err.message);
    }
    if let Some((root_id, handle_li)) = purge_plan {
      engine
        .purge_partition_child_shared_indexes(auth, root_id, &handle_li, budget)
        .await?;
    }
    engine
      .delete_table_storage_usage(&old_meta, auth, outcome.commit_ts, budget)
      .await
      .map_err(store_diag)?;
    // The descriptor swap has committed: remove statistics keyed by the
    // retired physical identity and evict any local cached generation.
    delete_stats_table(
      &engine.catalog.kv,
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      old_meta.phys_table_id,
      budget,
    )
    .await
    .map_err(store_diag)?;
    engine.catalog.stats_cache.evict_phys_table(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      old_meta.phys_table_id,
    );
    let mut next_meta = meta;
    next_meta.table_version = outcome.table_version;
    if let Some(new_phys) = outcome.new_phys_table_id {
      next_meta.phys_table_id = new_phys;
    }
    engine.catalog.kv.cache().remove(TableKey::new(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      next_meta.schema_id,
      next_meta.table_id,
    ));
    engine
      .catalog
      .table_store
      .borrow_mut()
      .remove(&next_meta.table_id);
    engine.catalog.auto_id.0.invalidate_table(
      auth.tenant_id.get(),
      auth.db_id.get(),
      next_meta.table_id.get(),
    );

    rebind_ext_after_truncate(engine, auth, &next_meta)?;

    if let Some(slot) = engine.catalog.dir.borrow_mut().table_mut_in(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      next_meta.schema_id,
      next_meta.name.as_str(),
    ) {
      slot.meta = next_meta.clone();
    }
    updated_meta_li.push(next_meta);
  }

  if trunc.restart_identity {
    let mut seq_reset_li = Vec::new();
    for meta in &updated_meta_li {
      executor
        .restart_identity(meta, budget)
        .await
        .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
      engine.catalog.auto_id.0.invalidate_table(
        auth.tenant_id.get(),
        auth.db_id.get(),
        meta.table_id.get(),
      );
      // Ownership is the single source of truth: a renamed table still resets
      // its identity sequences, while an unrelated same-named sequence with no
      // owner is left untouched.
      for (schema_id, seq_name, min_val) in engine
        .catalog
        .dir
        .borrow()
        .sequence_li(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
        )
        .filter(|entry| {
          entry
            .owned_by
            .is_some_and(|(table_id, _)| table_id == meta.table_id)
        })
        .map(|entry| {
          (
            entry.meta.schema_id,
            entry.meta.name.to_string(),
            entry.meta.min_value,
          )
        })
        .collect::<Vec<_>>()
      {
        let key = (schema_id, seq_name, min_val);
        if !seq_reset_li.contains(&key) {
          seq_reset_li.push(key);
        }
      }
    }
    for (schema_id, seq_name, min_val) in seq_reset_li {
      engine
        .reset_sequence(
          &SetvalRequest {
            org_id: OrgId::new(auth.tenant_id.get()),
            db_id: DatabaseId::new(auth.db_id.get()),
            schema_id,
            name: seq_name,
            value: min_val,
            is_called: false,
          },
          budget,
        )
        .await
        .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
    }
  }
  fire_truncate_trigger_li(bridge, &target_li, TriggerTiming::After).await?;
  Ok(())
}

/// Fires one `TRUNCATE` statement-trigger phase for every affected table.
async fn fire_truncate_trigger_li<B: KvStore + Clone + 'static>(
  bridge: Option<&BridgeCtx<'_, B>>,
  target_li: &[TruncateTarget],
  timing: TriggerTiming,
) -> PgResult<()> {
  let Some(bridge) = bridge else {
    return Ok(());
  };
  let mut host = bridge.routine_host();
  let mut spill = HioSpill::default();
  for target in target_li {
    let Some(set) = bridge.engine.tier2.trigger_set(target.meta.table_id.get()) else {
      continue;
    };
    if !set
      .mask()
      .has(timing, TriggerLevel::Statement, TriggerEvent::Truncate)
    {
      continue;
    }
    let Some(host) = host.as_mut() else {
      continue;
    };
    bridge
      .engine
      .tier2
      .fire_statement_with_host(StmtTriggerReq {
        table_id: target.meta.table_id.get(),
        meta: &target.meta,
        event: TriggerEvent::Truncate,
        timing,
        host,
        capture: None,
        spill: &mut spill,
        engine: bridge.engine,
        budget: bridge.budget,
        abort: bridge.abort,
      })
      .await
      .map_err(|err| Box::new(err.to_diag()))?;
  }
  Ok(())
}

pub(crate) fn rebind_ext_after_truncate<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  meta: &TableMeta,
) -> PgResult<()> {
  let tid = meta.table_id.get();
  if engine
    .tier2
    .parent_of_child(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      meta.table_id,
    )
    .is_some()
  {
    // A partition child only owns transient aliases pointing at the parent
    // prefix; its physical swap must not re-point them at the new child
    // physical space. The next child DML recreates them from the parent.
    engine.tier2.drop_table_gin(tid);
    engine.tier2.drop_table_hnsw(tid);
    return Ok(());
  }
  let gin_li = engine.tier2.gin_snapshot_li_for_table(tid);
  let hnsw_li = engine.tier2.hnsw_snapshot_li_for_table(tid);
  if gin_li.is_empty() && hnsw_li.is_empty() {
    return Ok(());
  }
  // The truncate swap already persisted the descriptor and its extension
  // payload. Re-encoding the same payload through a second CAS would only bump
  // the version again, so the cache invalidation below is all that remains.
  engine.catalog.kv.cache().remove(TableKey::new(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    meta.schema_id,
    meta.table_id,
  ));

  for gin in gin_li {
    let expression = meta
      .column(gin.col_id)
      .is_none_or(|c| c.pg_type != SqlType::TsVector);
    engine
      .tier2
      .register_gin_named(GinSpec {
        table_id: tid,
        index_id: gin.index_id,
        phys_table_id: meta.phys_table_id,
        col_id: gin.col_id,
        tokenizer: gin.tokenizer,
        expression,
        index_name: gin.index_name,
      })
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err))?;
  }
  for hnsw in hnsw_li {
    let backend = engine.kv_backend();
    let kv_spec = KvHnsw {
      phys_table_id: meta.phys_table_id,
      index_id: IndexId::new(hnsw.index_id),
    };
    let index = KvHnswIndex::new(HnswGraphConn::new(backend), kv_spec, hnsw.metric, 4096)
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
    engine.tier2.register_hnsw_built(HnswBuiltReq {
      org_id: OrgId::new(auth.tenant_id.get()),
      db_id: DatabaseId::new(auth.db_id.get()),
      table_id: tid,
      index_id: hnsw.index_id,
      col_id: hnsw.col_id,
      metric: hnsw.metric,
      index_name: hnsw.index_name,
      index,
    });
  }
  if engine
    .tier2
    .is_partitioned(meta.org_id, meta.db_id, meta.table_id)
  {
    let mut stack = engine
      .tier2
      .partition_child_li(meta.org_id, meta.db_id, meta.table_id);
    while let Some(route) = stack.pop() {
      let child_id = TableId::new(route.table_id);
      engine.tier2.drop_table_gin(child_id.get());
      engine.tier2.drop_table_hnsw(child_id.get());
      stack.extend(
        engine
          .tier2
          .partition_child_li(meta.org_id, meta.db_id, child_id),
      );
    }
  }
  Ok(())
}
