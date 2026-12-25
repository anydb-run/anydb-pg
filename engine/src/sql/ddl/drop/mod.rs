//! DROP execution dispatch.

use anydb_base::DatabaseId;
use anydb_spi_kv::KvStore;

use super::{
  acl_object::effective_obj_owner,
  acl_owner_to::require_object_owner,
  context::{DdlCtx, PluginDdl, node_id_part_li, resolve_object_schema},
  database_role::{exec_drop_org, require_table_owner, require_tenant_admin},
  extension_drop::{drop_extension_scope, live_extension_exists_in_txn},
  policy_trigger::resolve_trigger_relation,
  prelude::*,
  routine::exec_drop_function,
  schema_type::{drop_enum_type, drop_schema},
  storage::remove_sequence_watermark,
};
use crate::engine::{ObjAclKind, OrgId};

mod table;
mod view;

/// Request shared by the per-kind relation drop handlers.
pub(super) struct DropLiReq<'a, B: KvStore + Clone + 'static> {
  pub(super) engine: &'a EngineCtx<B>,
  pub(super) auth: &'a SessionIdentity,
  pub(super) search_li: &'a [String],
  pub(super) part_li: &'a [Vec<String>],
  pub(super) name_li: &'a [String],
  pub(super) drop: &'a DropStmt,
  pub(super) budget: TimeoutBudget,
}

/// Resolves the table named by one `DROP POLICY` / `DROP TRIGGER` statement.
///
/// The schema qualifier and the session search path both take part, so a
/// same-named relation in another schema never receives the drop.
fn resolve_dropped_table<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  table_parts: &[String],
  search_li: &[String],
) -> Option<(u64, SchemaId, RoleId, String)> {
  resolve_object_schema(engine, auth, table_parts, search_li, |schema_id, name| {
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
  .and_then(|(schema_id, table_name)| {
    engine
      .catalog
      .dir
      .borrow()
      .table_in(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        schema_id,
        &table_name,
      )
      .map(|embed| {
        (
          embed.meta.table_id.get(),
          schema_id,
          embed.meta.owner,
          table_name,
        )
      })
  })
}

pub(super) async fn exec_drop<B: KvStore + Clone + 'static>(
  ctx: &DdlCtx<'_, '_, B>,
  drop: &DropStmt,
  txn: Option<&SharedTxn<B>>,
  plugin_txn: Option<&Rc<RefCell<PluginTxnState>>>,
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
  let part_li: Vec<Vec<String>> = arena
    .list_slice(drop.name_li)
    .iter()
    .map(|id| node_id_part_li(arena, *id))
    .collect();
  let name_li: Vec<String> = part_li
    .iter()
    .map(|parts| parts.last().cloned().unwrap_or_default())
    .collect();
  let req = DropLiReq {
    engine,
    auth,
    search_li,
    part_li: &part_li,
    name_li: &name_li,
    drop,
    budget,
  };
  match drop.kind {
    DropKind::Table => table::drop_table_li(req).await?,
    DropKind::Index => table::drop_index_li(req).await?,
    DropKind::View | DropKind::MaterializedView => view::drop_view_li(req).await?,
    DropKind::Sequence => {
      for (parts, name) in part_li.iter().zip(&name_li) {
        let resolved = resolve_object_schema(engine, auth, parts, search_li, |schema_id, name| {
          engine
            .catalog
            .dir
            .borrow()
            .sequence_in(
              OrgId::new(auth.tenant_id.get()),
              DatabaseId::new(auth.db_id.get()),
              schema_id,
              name,
            )
            .is_some()
        });
        let Some((schema_id, seq_name)) = resolved else {
          if drop.if_exists {
            continue;
          }
          return Err(pg_error(
            SQLSTATE_UNDEFINED_TABLE,
            format!("sequence \"{name}\" does not exist"),
          ));
        };
        let entry = engine
          .catalog
          .dir
          .borrow()
          .sequence_in(
            OrgId::new(auth.tenant_id.get()),
            DatabaseId::new(auth.db_id.get()),
            schema_id,
            &seq_name,
          )
          .cloned();
        if let Some(entry) = entry {
          let seq_oid = u64::from(entry.meta.pg_oid.get());
          let seq_owner = effective_obj_owner(
            engine,
            OrgId::new(auth.tenant_id.get()),
            DatabaseId::new(auth.db_id.get()),
            ObjAclKind::Sequence,
            seq_oid,
            schema_id,
          )
          .ok_or_else(|| {
            PgDiag::new(
              "3F000",
              format!("schema of object \"{seq_name}\" does not exist"),
            )
          })?;
          require_object_owner(auth, seq_owner, &seq_name)?;
          // An owned sequence backs a column default or identity. Dropping it
          // without `CASCADE` would leave a dangling dependency, so PostgreSQL
          // rejects the statement with `2BP01`.
          if entry.owned_by.is_some() && !matches!(drop.behavior, Some(DropBehavior::Cascade)) {
            return Err(pg_error(
              "2BP01",
              format!("cannot drop sequence {seq_name} because other objects depend on it"),
            ));
          }
          // Resolve the allocation key before the metadata disappears; the
          // durable watermark must be dropped in the same operation or the
          // `SYS_AUTOID` row leaks for the rest of the database lifetime.
          let (seq_key, _) = engine
            .sequence_auto_key(
              OrgId::new(auth.tenant_id.get()),
              DatabaseId::new(auth.db_id.get()),
              schema_id,
              &seq_name,
              entry.meta.pg_oid,
            )
            .map_err(engine_diag)?;
          catalog_store::delete_sequence_row(
            &engine.catalog.kv,
            OrgId::new(auth.tenant_id.get()),
            DatabaseId::new(auth.db_id.get()),
            schema_id,
            entry.meta.pg_oid.get(),
            budget,
          )
          .await
          .map_err(engine_diag)?;
          engine.catalog.dir.borrow_mut().drop_sequence_in(
            OrgId::new(auth.tenant_id.get()),
            DatabaseId::new(auth.db_id.get()),
            schema_id,
            &seq_name,
          );
          engine.catalog.sequence.borrow_mut().invalidate_seq(
            OrgId::new(auth.tenant_id.get()),
            DatabaseId::new(auth.db_id.get()),
            schema_id,
            &seq_name,
          );
          remove_sequence_watermark(engine, seq_key, budget).await?;
          catalog_store::delete_obj_acl(
            &engine.catalog.kv,
            OrgId::new(auth.tenant_id.get()),
            DatabaseId::new(auth.db_id.get()),
            ObjAclKind::Sequence,
            seq_oid,
            budget,
          )
          .await
          .map_err(store_diag)?;
          catalog_store::delete_obj_owner(
            &engine.catalog.kv,
            OrgId::new(auth.tenant_id.get()),
            DatabaseId::new(auth.db_id.get()),
            ObjAclKind::Sequence,
            seq_oid,
            budget,
          )
          .await
          .map_err(store_diag)?;
          {
            let mut acl = engine.catalog.acl.borrow_mut();
            acl.drop_obj_acl(
              OrgId::new(auth.tenant_id.get()),
              DatabaseId::new(auth.db_id.get()),
              ObjAclKind::Sequence,
              seq_oid,
            );
            acl.drop_obj_owner(
              OrgId::new(auth.tenant_id.get()),
              DatabaseId::new(auth.db_id.get()),
              ObjAclKind::Sequence,
              seq_oid,
            );
          }
          engine.bump_catalog_epoch(
            OrgId::new(auth.tenant_id.get()),
            DatabaseId::new(auth.db_id.get()),
            None,
          );
        }
      }
    }
    DropKind::Schema => {
      for name in &name_li {
        drop_schema(engine, auth, name, drop, plugin_txn, budget).await?;
      }
    }
    DropKind::Type | DropKind::Domain => {
      for (parts, name) in part_li.iter().zip(&name_li) {
        drop_enum_type(ctx, parts, name, drop).await?;
      }
    }
    DropKind::Publication => {
      require_tenant_admin(engine, auth, "drop publication", budget).await?;
      for name in name_li {
        let entry = engine
          .catalog
          .dir
          .borrow()
          .publication_li(
            OrgId::new(auth.tenant_id.get()),
            DatabaseId::new(auth.db_id.get()),
          )
          .find(|entry| entry.name == name)
          .cloned();
        if let Some(entry) = entry {
          catalog_store::delete_publication_row(
            &engine.catalog.kv,
            OrgId::new(auth.tenant_id.get()),
            DatabaseId::new(auth.db_id.get()),
            entry.pg_oid,
            budget,
          )
          .await
          .map_err(store_diag)?;
          engine.catalog.dir.borrow_mut().drop_publication(
            OrgId::new(auth.tenant_id.get()),
            DatabaseId::new(auth.db_id.get()),
            &name,
          );
        }
      }
    }
    DropKind::Subscription => {
      require_tenant_admin(engine, auth, "drop subscription", budget).await?;
      for name in name_li {
        let entry = engine
          .catalog
          .dir
          .borrow()
          .subscription_li(
            OrgId::new(auth.tenant_id.get()),
            DatabaseId::new(auth.db_id.get()),
          )
          .find(|entry| entry.name == name)
          .cloned();
        let Some(entry) = entry else {
          if drop.if_exists {
            continue;
          }
          return Err(pg_error(
            SQLSTATE_UNDEFINED_OBJECT,
            format!("subscription \"{name}\" does not exist"),
          ));
        };
        engine
          .stop_subscription_and_wait(
            OrgId::new(auth.tenant_id.get()),
            DatabaseId::new(auth.db_id.get()),
            &name,
            budget,
          )
          .await
          .map_err(engine_diag)?;
        catalog_store::delete_subscription_row(
          &engine.catalog.kv,
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          entry.pg_oid,
          budget,
        )
        .await
        .map_err(store_diag)?;
        engine
          .cleanup_subscription_state(
            OrgId::new(auth.tenant_id.get()),
            DatabaseId::new(auth.db_id.get()),
            entry.pg_oid,
            budget,
          )
          .await
          .map_err(engine_diag)?;
        engine.catalog.dir.borrow_mut().drop_subscription(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          &name,
        );
        engine.bump_catalog_epoch(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          None,
        );
      }
    }
    DropKind::Policy => {
      if part_li.len() < 2 {
        return Err(pg_error(
          SQLSTATE_SYNTAX_ERROR,
          "DROP POLICY requires a policy name and table name",
        ));
      }
      let pol_name = &name_li[0];
      let target = resolve_dropped_table(engine, auth, &part_li[1], search_li);
      match target {
        Some((tid, schema_id, owner, table_name)) => {
          require_table_owner(auth, owner, &table_name, "drop policy")?;
          if let Some(pid) = engine.tier2.policy_id_of(tid, pol_name) {
            catalog_store::delete_policy_row(
              &engine.catalog.kv,
              (
                OrgId::new(auth.tenant_id.get()),
                DatabaseId::new(auth.db_id.get()),
                schema_id,
              ),
              tid,
              pid,
              budget,
            )
            .await
            .map_err(store_diag)?;
          }
          if let Some(embed) = engine.catalog.dir.borrow_mut().table_mut_in(
            OrgId::new(auth.tenant_id.get()),
            DatabaseId::new(auth.db_id.get()),
            schema_id,
            &table_name,
          ) {
            embed
              .policy_li
              .retain(|p| !p.name.as_str().eq_ignore_ascii_case(pol_name));
          }
          if let Some(pid) = engine.tier2.take_policy_id(tid, pol_name) {
            engine.tier2.drop_policy(tid, Some(pid));
          }
        }
        None if !drop.if_exists => {
          return Err(pg_error(
            SQLSTATE_UNDEFINED_TABLE,
            format!("relation \"{}\" does not exist", name_li[1]),
          ));
        }
        None => {}
      }
    }
    DropKind::Trigger => {
      if part_li.len() < 2 {
        return Err(pg_error(
          SQLSTATE_SYNTAX_ERROR,
          "DROP TRIGGER requires a trigger name and table name",
        ));
      }
      let trig_name = &name_li[0];
      match resolve_trigger_relation(engine, auth, &part_li[1], search_li) {
        Ok(target) => {
          require_table_owner(auth, target.owner, &target.name, "drop trigger")?;
          let trig_oid = engine.tier2.trigger_set(target.rel_id).and_then(|set| {
            set
              .trigger_li()
              .iter()
              .find(|meta| meta.name.as_str().eq_ignore_ascii_case(trig_name))
              .map(|meta| meta.oid)
          });
          if trig_oid.is_none() && !drop.if_exists {
            return Err(pg_error(
              SQLSTATE_UNDEFINED_OBJECT,
              format!(
                "trigger \"{trig_name}\" for table \"{}\" does not exist",
                target.name
              ),
            ));
          }
          if let Some(trig_id) = trig_oid {
            if trig_id != 0 {
              catalog_store::delete_trigger_row(
                &engine.catalog.kv,
                (
                  OrgId::new(auth.tenant_id.get()),
                  DatabaseId::new(auth.db_id.get()),
                  target.schema_id,
                ),
                target.rel_id,
                trig_id,
                budget,
              )
              .await
              .map_err(store_diag)?;
            }
            engine.tier2.drop_trigger(target.rel_id, trig_name);
          }
        }
        Err(_) if drop.if_exists => {}
        Err(_) => {
          return Err(pg_error(
            SQLSTATE_UNDEFINED_TABLE,
            format!("relation \"{}\" does not exist", name_li[1]),
          ));
        }
      }
    }
    DropKind::Function => {
      exec_drop_function(
        PluginDdl {
          engine,
          auth,
          txn: plugin_txn,
          budget,
        },
        txn,
        arena,
        drop,
        sql,
        search_li,
      )
      .await?;
    }
    DropKind::Extension => {
      // Validate every target against this database's own installation before
      // deleting any catalog row.
      if !drop.if_exists {
        for name in &name_li {
          let org_id = OrgId::new(auth.tenant_id.get());
          let db_id = DatabaseId::new(auth.db_id.get());
          let local = engine.plugin.host.is_ext_installed(org_id, db_id, name);
          let live = !local
            && live_extension_exists_in_txn(engine, txn, org_id, db_id, name, budget).await?;
          if !local && !live {
            return Err(pg_error(
              SQLSTATE_UNDEFINED_OBJECT,
              format!("extension \"{name}\" does not exist"),
            ));
          }
        }
      }
      let cascade = matches!(drop.behavior, Some(DropBehavior::Cascade));
      for name in &name_li {
        let plugin = super::context::PluginDdl {
          engine,
          auth,
          txn: plugin_txn,
          budget,
        };
        drop_extension_scope(plugin, txn, name, cascade).await?;
      }
    }
    DropKind::Org => {
      exec_drop_org(engine, auth, arena, drop, budget).await?;
    }
    other => {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        format!("DROP {other:?} is not supported"),
      ));
    }
  }
  Ok(())
}
