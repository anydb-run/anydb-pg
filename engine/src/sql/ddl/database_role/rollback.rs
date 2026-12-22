//! Rollback and eviction helpers shared by database DDL paths.

use anydb_base::{DatabaseId, OrgId, Tso};
use anydb_engine_spi::SessionIdentity;
use anydb_kv_spi::KvStore;

use crate::{
  engine::ObjAclKind,
  sql::ddl::{prelude::*, storage::drop_one_table_in},
};

/// Removes every catalog and in-memory artifact of a database whose creation
/// failed halfway, so `CREATE DATABASE` stays all-or-nothing.
pub(super) async fn rollback_created_database<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  db_id: DatabaseId,
  budget: TimeoutBudget,
) {
  let table_name_li: Vec<String> = engine
    .catalog
    .dir
    .borrow()
    .table_li(auth.org_id, db_id)
    .map(|(table_name, _)| table_name.to_owned())
    .collect();
  let db_auth = SessionIdentity {
    db_id,
    ..auth.clone()
  };
  for table_name in table_name_li {
    let schema_id = engine
      .catalog
      .dir
      .borrow()
      .table(auth.org_id, db_id, &table_name)
      .map(|entry| entry.meta.schema_id);
    if let Some(schema_id) = schema_id
      && let Err(err) = drop_one_table_in(engine, &db_auth, schema_id, &table_name, budget).await
    {
      log::warn!(
        "anydb: rollback could not drop table {table_name} of database {}: {} ({})",
        db_id.get(),
        err.message,
        err.sqlstate
      );
    }
  }
  // Database-level grants live in the org-wide ACL namespace rather than the
  // database child prefixes, so sweep them explicitly before removing the
  // descriptor.
  let _ = catalog_store::delete_obj_acl(
    &engine.catalog.kv,
    auth.org_id,
    db_id,
    ObjAclKind::Database,
    db_id.get(),
    budget,
  )
  .await;
  engine.catalog.acl.borrow_mut().drop_obj_acl(
    auth.org_id,
    db_id,
    ObjAclKind::Database,
    db_id.get(),
  );
  match engine
    .catalog
    .kv
    .delete_database_ts(auth.org_id, db_id, budget)
    .await
  {
    Ok(drop_ts) => evict_dropped_db(engine, auth.org_id, db_id, drop_ts),
    Err(err) => {
      // The durable rows may still exist, so the next load will observe them;
      // the local partial view must not survive the failed creation. The
      // existence and drop fences are preserved: zeroing them would let a
      // delayed `DatabaseDropped` evict a later recreation of this database.
      log::warn!(
        "anydb: rollback failed to delete database {} of org {}: {err}",
        db_id.get(),
        auth.org_id.get()
      );
      engine.evict_stale_db_gen(auth.org_id, db_id);
      engine
        .catalog
        .dir
        .borrow_mut()
        .drop_database(auth.org_id, db_id);
      engine.invalidate_org_cache(auth.org_id);
    }
  }
}

/// Evicts the local view of one dropped database unless a concurrent recreate
/// already advanced its existence fence.
pub(super) fn evict_dropped_db<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  drop_ts: Tso,
) {
  if engine.is_stale_db_drop(org_id, db_id, drop_ts) {
    return;
  }
  evict_dropped_db_unfenced(engine, org_id, db_id, drop_ts);
}

/// Drops every per-core object of one database and records the drop timestamp.
fn evict_dropped_db_unfenced<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  drop_ts: Tso,
) {
  engine.invalidate_org_cache(org_id);
  // The scope eviction must run while the directory still lists this
  // database's tables, so `evict_db_scope_inner` can read their identifiers and
  // evict the matching `table_store` and Tier-2 state. Only the directory-level
  // metadata is removed afterwards.
  engine.evict_db_scope_at(org_id, db_id, drop_ts);
  engine.catalog.dir.borrow_mut().drop_database(org_id, db_id);
  let _ = engine.bump_catalog_epoch(org_id, db_id, None);
  // Evict every per-database cache after the durable rows are gone, so a
  // database recreated under the same name starts from empty state and the
  // shared extension registry releases installations no other DB references.
  engine.tier2.drop_db_state(org_id, db_id);
  {
    let mut reg = engine.plugin.reg.borrow_mut();
    engine.plugin.host.drop_db_state(org_id, db_id, &mut reg);
  }
  engine.catalog.sequence.borrow_mut().clear_db(org_id, db_id);
  engine.catalog.acl.borrow_mut().clear_db(org_id, db_id);
}
