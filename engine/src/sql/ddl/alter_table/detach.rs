//! DETACH PARTITION action handler.

use super::*;

pub(super) async fn detach_partition<B: KvClient>(
  ctx: &DdlCtx<'_, '_, B>,
  _bridge: Option<&BridgeCtx<'_, B>>,
  action: &AlterAction,
  table_name: &str,
  embed: &mut EmbedTable,
  dirty: &mut bool,
) -> PgResult<ActionFlow> {
  let DdlCtx {
    engine,
    auth,
    arena,
    sql: _,
    search_li: _,
    budget,
    temp_owner: _,
  } = *ctx;
  let AlterActionDetail::DetachPartition { child } = &action.detail else {
    return Err(pg_error(
      SQLSTATE_SYNTAX_ERROR,
      "DETACH PARTITION requires a child relation",
    ));
  };
  if *dirty {
    flush_alter_table_ext(engine, auth, embed, budget).await?;
    *dirty = false;
  }
  let child_parts = node_list_part_li(arena, *child);
  let child_name = child_parts.last().cloned().unwrap_or_default();
  let Some(mut part_dir) =
    engine
      .tier2
      .partition_directory(auth.org_id, auth.db_id, embed.meta.table_id)
  else {
    return Err(pg_error(
      SQLSTATE_INVALID_OBJECT_DEFINITION,
      format!("table \"{table_name}\" is not partitioned"),
    ));
  };
  let Some(idx) = part_dir
    .root()
    .part_li()
    .iter()
    .position(|part| part.meta.name.as_str().eq_ignore_ascii_case(&child_name))
  else {
    return Err(pg_error(
      SQLSTATE_UNDEFINED_TABLE,
      format!("partition \"{child_name}\" does not exist"),
    ));
  };
  let path = vec![idx];
  let mut host = EmbedPartitionHost::new(
    engine,
    auth.org_id.get(),
    auth.db_id.get(),
    embed.meta.table_id.get(),
  );
  // The fence is compared against `SYS_NODE_LEASE.applied_schema_ver`, so
  // it must be the published `SYS_SCHEMA_VER`, not the local cache epoch.
  let fence_ts = engine
    .catalog
    .kv
    .get_schema_ver(auth.org_id, auth.db_id, budget)
    .await
    .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?
    .map_or(0, |ver| ver.version);
  let mut fsm = begin_detach(&mut host, &mut part_dir, &path, fence_ts, budget)
    .await
    .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
  match poll_detach(&mut host, &mut part_dir, &mut fsm, budget)
    .await
    .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?
  {
    DetachPoll::Detached => {}
    DetachPoll::Draining { .. } => {
      // `schema_barrier` already blocks on the node-lease wake channel, so
      // a reported drain means convergence was not reached rather than a
      // timer that needs another probe.
      return Err(pg_error(
        SQLSTATE_LOCK_NOT_AVAILABLE,
        "partition detach did not converge",
      ));
    }
  }
  if fsm.phase() != DetachPhase::Detached {
    return Err(pg_error(
      SQLSTATE_OBJECT_IN_USE,
      "partition detach did not reach the detached phase",
    ));
  }
  engine
    .tier2
    .store_partition_directory(auth.org_id, auth.db_id, embed.meta.table_id, part_dir);
  if let Some(persisted) = engine
    .catalog
    .dir
    .borrow()
    .table_by_id(auth.org_id, auth.db_id, embed.meta.table_id)
    .map(|entry| entry.meta.table_version)
  {
    embed.meta.table_version = persisted;
  }
  Ok(ActionFlow::Stop)
}
