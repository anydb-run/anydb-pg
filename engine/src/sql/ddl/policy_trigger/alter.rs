//! Trigger state and rename DDL.

use anydb_base::DatabaseId;
use anydb_spi_kv::KvStore;

use super::{
  super::{
    context::{DdlCtx, node_list_part_li},
    database_role::require_table_owner,
    parse_util::node_list_name,
    prelude::*,
  },
  resolve_trigger_relation,
};
use crate::engine::OrgId;

pub(crate) struct AlterTriggerStateReq<'a> {
  pub(crate) schema_id: SchemaId,
  pub(crate) rel_id: u64,
  pub(crate) rel_name: &'a str,
  pub(crate) target_name: Option<&'a str>,
  pub(crate) new_enable: TriggerEnable,
}

pub(crate) async fn exec_alter_trigger_state<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  req: AlterTriggerStateReq<'_>,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let AlterTriggerStateReq {
    schema_id,
    rel_id,
    rel_name,
    target_name,
    new_enable,
  } = req;
  let mut trig_li = engine
    .tier2
    .trigger_set(rel_id)
    .map(|set| set.trigger_li().to_vec())
    .unwrap_or_default();
  let Some(changed_li) = update_trigger_enable(&mut trig_li, target_name, new_enable) else {
    let name = target_name.unwrap_or("");
    return Err(pg_error(
      SQLSTATE_UNDEFINED_OBJECT,
      format!("trigger \"{name}\" for table \"{rel_name}\" does not exist"),
    ));
  };
  if changed_li.is_empty() {
    return Ok(());
  }
  for idx in changed_li {
    if trig_li[idx].oid == 0 {
      trig_li[idx].oid = u64::from(
        engine
          .alloc_oid(
            OrgId::new(auth.tenant_id.get()),
            DatabaseId::new(auth.db_id.get()),
            budget,
          )
          .await
          .map_err(store_diag)?,
      );
    }
    catalog_store::persist_trigger_row(
      &engine.catalog.kv,
      catalog_store::MetaKey {
        org_id: OrgId::new(auth.tenant_id.get()),
        db_id: DatabaseId::new(auth.db_id.get()),
        schema_id,
        object_id: trig_li[idx].oid,
      },
      rel_id,
      &trig_li[idx],
      budget,
    )
    .await
    .map_err(store_diag)?;
  }
  engine
    .tier2
    .replace_trigger_set(rel_id, trig_li)
    .map_err(|err| pg_error(SQLSTATE_INVALID_OBJECT_DEFINITION, err))?;
  super::bump_table_version(engine, auth, TableId::new(rel_id), budget).await?;
  Ok(())
}

pub(crate) async fn exec_alter_trigger<B: KvStore + Clone + 'static>(
  ctx: &DdlCtx<'_, '_, B>,
  def: &AlterTrigger,
) -> PgResult<()> {
  let DdlCtx {
    engine,
    auth,
    arena,
    search_li,
    budget,
    ..
  } = *ctx;
  let table_parts = node_list_part_li(arena, def.table);
  let target = resolve_trigger_relation(engine, auth, &table_parts, search_li)?;
  require_table_owner(auth, target.owner, &target.name, "alter trigger")?;
  let AlterTriggerAction::Rename(new_name_li) = &def.action else {
    return Err(pg_error(
      SQLSTATE_FEATURE_NOT_SUPPORTED,
      "unsupported ALTER TRIGGER action",
    ));
  };
  let old_name = node_list_name(arena, def.name)?;
  let new_name = node_list_name(arena, *new_name_li)?;
  let mut trig_li = engine
    .tier2
    .trigger_set(target.rel_id)
    .map(|set| set.trigger_li().to_vec())
    .unwrap_or_default();
  let Some(idx) = trig_li
    .iter()
    .position(|item| item.name.as_str().eq_ignore_ascii_case(&old_name))
  else {
    return Err(pg_error(
      SQLSTATE_UNDEFINED_OBJECT,
      format!(
        "trigger \"{old_name}\" for table \"{}\" does not exist",
        target.name
      ),
    ));
  };
  if old_name == new_name {
    return Ok(());
  }
  if trig_li
    .iter()
    .enumerate()
    .any(|(pos, item)| pos != idx && item.name.as_str().eq_ignore_ascii_case(&new_name))
  {
    return Err(pg_error(
      SQLSTATE_DUPLICATE_OBJECT,
      format!(
        "trigger \"{new_name}\" for relation \"{}\" already exists",
        target.name
      ),
    ));
  }
  trig_li[idx].name = LocalHipStr::from(new_name.as_str());
  if trig_li[idx].oid == 0 {
    trig_li[idx].oid = u64::from(
      engine
        .alloc_oid(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          budget,
        )
        .await
        .map_err(store_diag)?,
    );
  }
  trig_li[idx]
    .validate()
    .map_err(|err| pg_error(SQLSTATE_INVALID_OBJECT_DEFINITION, err.to_string()))?;
  catalog_store::persist_trigger_row(
    &engine.catalog.kv,
    catalog_store::MetaKey {
      org_id: OrgId::new(auth.tenant_id.get()),
      db_id: DatabaseId::new(auth.db_id.get()),
      schema_id: target.schema_id,
      object_id: trig_li[idx].oid,
    },
    target.rel_id,
    &trig_li[idx],
    budget,
  )
  .await
  .map_err(store_diag)?;
  engine
    .tier2
    .replace_trigger_set(target.rel_id, trig_li)
    .map_err(|err| pg_error(SQLSTATE_INVALID_OBJECT_DEFINITION, err))?;
  super::bump_table_version(engine, auth, TableId::new(target.rel_id), budget).await?;
  Ok(())
}
