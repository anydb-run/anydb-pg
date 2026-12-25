//! `TRUNCATE` storage swap orchestration and versioned marker lifecycle.

use core::str::from_utf8;

use anydb_base::{DatabaseId, KeyRange};
use anydb_exec::delete_stats_table;
use anydb_pg_sysview::SetvalRequest;
use anydb_spi_kv::KvStore;
use ihash::{HashSet, HashSetExt};

use super::super::{context::DdlCtx, prelude::*};
use crate::{auth::role_member_pair_li, engine::OrgId, sql::util::unix_now_ms};

mod rebind;
mod target;

use rebind::fire_truncate_trigger_li;
pub(crate) use rebind::rebind_ext_after_truncate;
use target::resolve_truncate_targets;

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

/// Deletes truncate markers that fell outside the retained version window,
/// rejecting corrupt or unparseable marker keys explicitly.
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
      let raw = key.get(prefix.len()..).ok_or_else(|| {
        pg_error(
          SQLSTATE_INTERNAL_ERROR,
          "corrupt truncate marker key: missing version suffix",
        )
      })?;
      let text = from_utf8(raw).map_err(|_| {
        pg_error(
          SQLSTATE_INTERNAL_ERROR,
          "corrupt truncate marker key: non-UTF8 version suffix",
        )
      })?;
      let version = text.parse::<u64>().map_err(|_| {
        pg_error(
          SQLSTATE_INTERNAL_ERROR,
          format!("corrupt truncate marker key version `{text}`"),
        )
      })?;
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

/// Validates and collects all owned sequences that `RESTART IDENTITY` will
/// reset before any physical table swap is committed.
async fn prepare_sequence_resets<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  exec_li: &[TableMeta],
  budget: TimeoutBudget,
) -> PgResult<Vec<(SchemaId, String, i64)>> {
  let org_id = OrgId::new(auth.tenant_id.get());
  let db_id = DatabaseId::new(auth.db_id.get());
  engine
    .ensure_db_loaded(org_id, db_id, budget)
    .await
    .map_err(engine_diag)?;
  let target_ids: HashSet<TableId> = exec_li.iter().map(|meta| meta.table_id).collect();
  let mut seq_seen: HashSet<(SchemaId, String)> = HashSet::new();
  let mut seq_reset_li = Vec::new();
  let dir = engine.catalog.dir.borrow();
  for entry in dir.sequence_li(org_id, db_id) {
    let Some((table_id, _)) = entry.owned_by else {
      continue;
    };
    if !target_ids.contains(&table_id) {
      continue;
    }
    let name = entry.meta.name.to_string();
    if entry.meta.min_value > entry.meta.max_value {
      return Err(pg_error(
        SQLSTATE_INTERNAL_ERROR,
        format!(
          "cannot restart identity sequence \"{name}\": invalid bounds {}..{}",
          entry.meta.min_value, entry.meta.max_value
        ),
      ));
    }
    if dir
      .sequence_in(org_id, db_id, entry.meta.schema_id, &name)
      .is_none()
    {
      return Err(pg_error(
        SQLSTATE_INTERNAL_ERROR,
        format!("cannot restart identity sequence \"{name}\": missing catalog entry"),
      ));
    }
    if seq_seen.insert((entry.meta.schema_id, name.clone())) {
      seq_reset_li.push((entry.meta.schema_id, name, entry.meta.min_value));
    }
  }
  Ok(seq_reset_li)
}

fn with_partial_truncate_detail(
  mut diag: Box<PgDiag>,
  swapped_li: &[String],
  reset_seq_li: &[String],
) -> Box<PgDiag> {
  if !swapped_li.is_empty() || !reset_seq_li.is_empty() {
    let prev = diag.detail.as_deref().unwrap_or("");
    let prefix = if prev.is_empty() {
      String::new()
    } else {
      format!("{prev} ")
    };
    diag.detail = Some(
      format!(
        "{prefix}Partial TRUNCATE state already committed: tables=[{}], sequences=[{}].",
        swapped_li.join(", "),
        reset_seq_li.join(", "),
      )
      .into(),
    );
  }
  diag
}

/// Truncates one or more tables via O(1) physical identity swap after enforcing
/// inherited `TRUNCATE` privileges, resolving incoming foreign keys under
/// `RESTRICT`/`CASCADE`, and validating owned sequences prior to physical writes.
pub(crate) async fn exec_truncate<B: KvStore + Clone + 'static>(
  ctx: &DdlCtx<'_, '_, B>,
  trunc: &TruncateStmt,
  bridge: Option<&BridgeCtx<'_, B>>,
) -> PgResult<()> {
  let DdlCtx {
    engine,
    auth,
    budget,
    ..
  } = *ctx;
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
  let (target_li, exec_li) = resolve_truncate_targets(ctx, trunc, &cat, backend_pid)?;

  fire_truncate_trigger_li(bridge, &target_li, TriggerTiming::Before).await?;

  let executor = engine
    .ddl_executor()
    .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
  let seq_reset_li = if trunc.restart_identity {
    prepare_sequence_resets(engine, auth, &exec_li, budget).await?
  } else {
    Vec::new()
  };

  let mut updated_meta_li = Vec::with_capacity(exec_li.len());
  let mut swapped_li: Vec<String> = Vec::with_capacity(exec_li.len());
  let mut reset_seq_done_li: Vec<String> = Vec::new();

  for meta in exec_li {
    let old_meta = meta.clone();
    let purge_plan = engine
      .prepare_partition_child_shared_purge(auth, &meta, budget)
      .await
      .map_err(|diag| with_partial_truncate_detail(diag, &swapped_li, &reset_seq_done_li))?;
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
      .map_err(store_diag)
      .map_err(|diag| with_partial_truncate_detail(diag, &swapped_li, &reset_seq_done_li))?;
    let outcome = executor
      .truncate_table(&meta, budget)
      .await
      .map_err(|err| pg_error(err.sqlstate(), err.to_string()))
      .map_err(|diag| with_partial_truncate_detail(diag, &swapped_li, &reset_seq_done_li))?;
    swapped_li.push(old_meta.name.to_string());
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
        .map_err(store_diag)
        .map_err(|diag| with_partial_truncate_detail(diag, &swapped_li, &reset_seq_done_li))?;
      engine
        .catalog
        .kv
        .delete_raw_li(&[marker_key], budget)
        .await
        .map_err(store_diag)
        .map_err(|diag| with_partial_truncate_detail(diag, &swapped_li, &reset_seq_done_li))?;
    }
    prune_truncate_markers(
      engine,
      auth,
      meta.table_id.get(),
      outcome.table_version,
      budget,
    )
    .await
    .map_err(|diag| with_partial_truncate_detail(diag, &swapped_li, &reset_seq_done_li))?;
    if let Some((root_id, handle_li)) = purge_plan {
      engine
        .purge_partition_child_shared_indexes(auth, root_id, &handle_li, budget)
        .await
        .map_err(|diag| with_partial_truncate_detail(diag, &swapped_li, &reset_seq_done_li))?;
    }
    engine
      .delete_table_storage_usage(&old_meta, auth, outcome.commit_ts, budget)
      .await
      .map_err(store_diag)
      .map_err(|diag| with_partial_truncate_detail(diag, &swapped_li, &reset_seq_done_li))?;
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
    .map_err(store_diag)
    .map_err(|diag| with_partial_truncate_detail(diag, &swapped_li, &reset_seq_done_li))?;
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

    rebind_ext_after_truncate(engine, auth, &next_meta)
      .map_err(|diag| with_partial_truncate_detail(diag, &swapped_li, &reset_seq_done_li))?;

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
    for meta in &updated_meta_li {
      executor
        .restart_identity(meta, budget)
        .await
        .map_err(|err| pg_error(err.sqlstate(), err.to_string()))
        .map_err(|diag| with_partial_truncate_detail(diag, &swapped_li, &reset_seq_done_li))?;
      engine.catalog.auto_id.0.invalidate_table(
        auth.tenant_id.get(),
        auth.db_id.get(),
        meta.table_id.get(),
      );
    }
    for (schema_id, seq_name, min_val) in seq_reset_li {
      engine
        .reset_sequence(
          &SetvalRequest {
            org_id: OrgId::new(auth.tenant_id.get()),
            db_id: DatabaseId::new(auth.db_id.get()),
            schema_id,
            name: seq_name.clone(),
            value: min_val,
            is_called: false,
          },
          budget,
        )
        .await
        .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))
        .map_err(|diag| with_partial_truncate_detail(diag, &swapped_li, &reset_seq_done_li))?;
      reset_seq_done_li.push(seq_name);
    }
  }
  fire_truncate_trigger_li(bridge, &target_li, TriggerTiming::After).await?;
  Ok(())
}
