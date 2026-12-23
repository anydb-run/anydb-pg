//! Row-level security policy DDL and trigger target resolution.

use anydb_base::DatabaseId;
use anydb_spi_kv::KvStore;

use super::{
  acl_object::effective_obj_owner,
  context::{DdlCtx, node_list_part_li, resolve_object_schema},
  database_role::require_table_owner,
  parse_util::{collect_ident_list, node_list_name},
  prelude::*,
};
use crate::engine::{ObjAclKind, OrgId};

pub(super) async fn exec_create_policy<B: KvStore + Clone + 'static>(
  ctx: &DdlCtx<'_, '_, B>,
  def: &PolicyDef,
) -> PgResult<()> {
  let DdlCtx {
    engine,
    auth,
    arena,
    sql,
    search_li,
    budget,
    temp_owner: _,
  } = *ctx;
  let table_parts = node_list_part_li(arena, def.table);
  let (schema_id, table_name) =
    resolve_object_schema(engine, auth, &table_parts, search_li, |schema_id, name| {
      engine
        .catalog
        .dir
        .borrow()
        .table_in(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          schema_id,
          name,
        )
        .is_some()
    })
    .ok_or_else(|| {
      PgDiag::new(
        SQLSTATE_UNDEFINED_TABLE,
        format!(
          "relation \"{}\" does not exist",
          table_parts.last().cloned().unwrap_or_default()
        ),
      )
    })?;
  let policy_name = node_list_name(arena, def.name)?;
  let using_expr = def
    .using
    .map(|id| LocalHipStr::from(arena.expr(id).span().slice(sql)));
  let check_expr = def
    .check
    .map(|id| LocalHipStr::from(arena.expr(id).span().slice(sql)));
  let role_li: Vec<LocalHipStr<'static>> = collect_ident_list(arena, def.role_li)
    .into_iter()
    .map(LocalHipStr::from)
    .collect();
  let cmd = def.command.unwrap_or(PolicyCommand::All);

  let (table_id, table_owner) = engine
    .catalog
    .dir
    .borrow()
    .table_in(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      schema_id,
      &table_name,
    )
    .map(|embed| (embed.meta.table_id, embed.meta.owner))
    .ok_or_else(|| {
      PgDiag::new(
        SQLSTATE_UNDEFINED_TABLE,
        format!("relation \"{table_name}\" does not exist"),
      )
    })?;
  require_table_owner(auth, table_owner, &table_name, "create policy")?;
  let replace = has_kw_prefix(sql, &["CREATE", "OR", "REPLACE"]);
  let local_pid = engine.tier2.policy_id_of(table_id.get(), &policy_name);
  let live_pid = if local_pid.is_none() {
    catalog_store::live_policy_id(
      &engine.catalog.kv,
      (
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        schema_id,
      ),
      table_id.get(),
      &policy_name,
      budget,
    )
    .await
    .map_err(store_diag)?
  } else {
    None
  };
  if !replace && (local_pid.is_some() || live_pid.is_some()) {
    return Err(pg_error(
      "42710",
      format!("policy \"{policy_name}\" for table \"{table_name}\" already exists"),
    ));
  }
  let pid = match local_pid.or(live_pid) {
    Some(id) => id,
    None => u64::from(
      engine
        .alloc_oid(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          budget,
        )
        .await
        .map_err(store_diag)?,
    ),
  };
  let policy_meta = PolicyMeta {
    table_id,
    name: LocalHipStr::from(policy_name.as_str()),
    using_expr,
    check_expr,
    enabled: true,
    permissive: def.permissive.unwrap_or(true),
    command: cmd,
    role_li,
  };
  let policy_cmd = match cmd {
    PolicyCommand::All => PolicyCmd::All,
    PolicyCommand::Select => PolicyCmd::Select,
    PolicyCommand::Insert => PolicyCmd::Insert,
    PolicyCommand::Update => PolicyCmd::Update,
    PolicyCommand::Delete => PolicyCmd::Delete,
  };
  let pol = if def.permissive.unwrap_or(true) {
    RlsPolicy::permissive(pid, table_id.get(), policy_cmd)
  } else {
    RlsPolicy::restrictive(pid, table_id.get(), policy_cmd)
  };
  catalog_store::persist_policy_row(
    &engine.catalog.kv,
    catalog_store::MetaKey {
      org_id: OrgId::new(auth.tenant_id.get()),
      db_id: DatabaseId::new(auth.db_id.get()),
      schema_id,
      object_id: pid,
    },
    &policy_meta,
    &pol,
    budget,
  )
  .await
  .map_err(store_diag)?;

  {
    let mut dir = engine.catalog.dir.borrow_mut();
    let embed = dir
      .table_mut_in(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        schema_id,
        &table_name,
      )
      .ok_or_else(|| {
        PgDiag::new(
          SQLSTATE_UNDEFINED_TABLE,
          format!("relation \"{table_name}\" does not exist"),
        )
      })?;
    embed
      .policy_li
      .retain(|p| !p.name.as_str().eq_ignore_ascii_case(&policy_name));
    embed.policy_li.push(policy_meta);
  }
  engine
    .tier2
    .record_policy_id(table_id.get(), &policy_name, pid);
  engine.tier2.store_policy(table_id.get(), pol);
  bump_table_version(engine, auth, table_id, budget).await?;
  Ok(())
}

/// Advances the durable and resident descriptor version of one table relation.
///
/// Policy and trigger DDL changes plan semantics on the owning table without
/// rewriting its descriptor; bumping the version makes every cached plan that
/// pins the table stale for local pruning and peer refresh.
pub(super) async fn bump_table_version<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  table_id: TableId,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let Some(mut meta) = engine
    .catalog
    .dir
    .borrow()
    .table_by_id(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      table_id,
    )
    .map(|table| table.meta.clone())
  else {
    return Ok(());
  };
  meta.table_version = meta.table_version.saturating_add(1);
  let part_entry = engine.tier2.part_snapshot_for_table(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    table_id.get(),
  );
  engine
    .persist_table_meta_with_part(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      &meta,
      part_entry.as_ref(),
      budget,
    )
    .await
    .map_err(store_diag)?;
  if let Some(slot) = engine.catalog.dir.borrow_mut().table_mut_in(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    meta.schema_id,
    meta.name.as_str(),
  ) {
    slot.meta.table_version = meta.table_version;
  }
  Ok(())
}

pub(super) struct TriggerTargetRel {
  pub(super) schema_id: SchemaId,
  pub(super) name: String,
  pub(super) rel_id: u64,
  pub(super) owner: RoleId,
  pub(super) is_view: bool,
  pub(super) is_materialized: bool,
  pub(super) column_li: Vec<ColumnMeta>,
}

pub(super) fn resolve_trigger_relation<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  table_parts: &[String],
  search_li: &[String],
) -> PgResult<TriggerTargetRel> {
  let raw_name = table_parts.last().cloned().unwrap_or_default();
  let (schema_id, name) =
    resolve_object_schema(engine, auth, table_parts, search_li, |schema_id, name| {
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
    })
    .ok_or_else(|| {
      PgDiag::new(
        SQLSTATE_UNDEFINED_TABLE,
        format!("relation \"{raw_name}\" does not exist"),
      )
    })?;
  let dir = engine.catalog.dir.borrow();
  if let Some(embed) = dir.table_in(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    schema_id,
    &name,
  ) {
    return Ok(TriggerTargetRel {
      schema_id,
      name,
      rel_id: embed.meta.table_id.get(),
      owner: embed.meta.owner,
      is_view: false,
      is_materialized: false,
      column_li: embed.meta.column_li.clone(),
    });
  }
  if let Some(view) = dir.view_in(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    schema_id,
    &name,
  ) {
    let view_id = view.meta.view_id;
    let is_materialized = view.materialized;
    drop(dir);
    let owner = effective_obj_owner(
      engine,
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      ObjAclKind::View,
      u64::from(view_id),
      schema_id,
    )
    .unwrap_or(RoleId::new(0));
    return Ok(TriggerTargetRel {
      schema_id,
      name,
      rel_id: view_trigger_rel_id(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        view_id,
      ),
      owner,
      is_view: true,
      is_materialized,
      column_li: Vec::new(),
    });
  }
  Err(Box::new(PgDiag::new(
    SQLSTATE_UNDEFINED_TABLE,
    format!("relation \"{name}\" does not exist"),
  )))
}

mod alter;
mod trigger;

pub(super) use alter::{AlterTriggerStateReq, exec_alter_trigger, exec_alter_trigger_state};
pub(super) use trigger::exec_create_trigger;
