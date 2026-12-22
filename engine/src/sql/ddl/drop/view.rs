//! DROP VIEW and DROP MATERIALIZED VIEW execution.

use anydb_kv_spi::KvStore;

use super::{
  super::{
    acl_object::effective_obj_owner, acl_owner_to::require_object_owner,
    context::resolve_object_schema, database_role::require_table_owner, prelude::*,
    storage::drop_one_table_in,
  },
  DropLiReq,
};
use crate::engine::ObjAclKind;

pub(super) async fn drop_view_li<B: KvStore + Clone + 'static>(
  req: DropLiReq<'_, B>,
) -> PgResult<()> {
  let DropLiReq {
    engine,
    auth,
    search_li,
    part_li,
    name_li,
    drop,
    budget,
  } = req;
  for (parts, name) in part_li.iter().zip(name_li) {
    let resolved = resolve_object_schema(engine, auth, parts, search_li, |schema_id, name| {
      engine
        .catalog
        .dir
        .borrow()
        .view_in(auth.org_id, auth.db_id, schema_id, name)
        .is_some()
    });
    let Some((schema_id, view_name)) = resolved else {
      if drop.if_exists {
        continue;
      }
      return Err(pg_error(
        SQLSTATE_UNDEFINED_TABLE,
        format!("view \"{name}\" does not exist"),
      ));
    };
    let entry = engine
      .catalog
      .dir
      .borrow()
      .view_in(auth.org_id, auth.db_id, schema_id, &view_name)
      .cloned();
    match entry {
      Some(entry) => {
        let view_owner = effective_obj_owner(
          engine,
          auth.org_id,
          auth.db_id,
          ObjAclKind::View,
          u64::from(entry.meta.view_id),
          schema_id,
        )
        .ok_or_else(|| {
          PgDiag::new(
            "3F000",
            format!("schema of object \"{view_name}\" does not exist"),
          )
        })?;
        require_object_owner(auth, view_owner, &view_name)?;
        if let Some(backing_id) = entry.backing_table {
          let backing_owner = engine
            .catalog
            .dir
            .borrow()
            .table_by_id(auth.org_id, auth.db_id, backing_id)
            .map(|e| (e.meta.owner, e.meta.name.to_string()));
          if let Some((owner, bname)) = backing_owner {
            require_table_owner(auth, owner, &bname, "drop materialized view")?;
          }
        }
        // Delete the catalog row before mutating the directory.
        catalog_store::delete_view_row(
          &engine.catalog.kv,
          auth.org_id,
          auth.db_id,
          schema_id,
          entry.meta.view_id,
          budget,
        )
        .await
        .map_err(store_diag)?;
        engine.catalog.dir.borrow_mut().drop_view_in(
          auth.org_id,
          auth.db_id,
          schema_id,
          &view_name,
        );
        let obj_id = u64::from(entry.meta.view_id);
        let _ = catalog_store::delete_obj_acl(
          &engine.catalog.kv,
          auth.org_id,
          auth.db_id,
          ObjAclKind::View,
          obj_id,
          budget,
        )
        .await;
        let _ = catalog_store::delete_obj_owner(
          &engine.catalog.kv,
          auth.org_id,
          auth.db_id,
          ObjAclKind::View,
          obj_id,
          budget,
        )
        .await;
        {
          let mut acl = engine.catalog.acl.borrow_mut();
          acl.drop_obj_acl(auth.org_id, auth.db_id, ObjAclKind::View, obj_id);
          acl.drop_obj_owner(auth.org_id, auth.db_id, ObjAclKind::View, obj_id);
        }
        let view_rel_id = view_trigger_rel_id(auth.org_id, auth.db_id, entry.meta.view_id);
        if let Some(set) = engine.tier2.trigger_set(view_rel_id) {
          for meta in set.trigger_li() {
            if meta.oid != 0 {
              let _ = catalog_store::delete_trigger_row(
                &engine.catalog.kv,
                (auth.org_id, auth.db_id, schema_id),
                view_rel_id,
                meta.oid,
                budget,
              )
              .await;
            }
          }
          engine.tier2.drop_table_trigger(view_rel_id);
        }
        if let Some(backing_id) = entry.backing_table {
          let backing = engine
            .catalog
            .dir
            .borrow()
            .table_by_id(auth.org_id, auth.db_id, backing_id)
            .map(|e| (e.meta.schema_id, e.meta.name.as_str().to_owned()));
          if let Some((b_schema_id, bname)) = backing {
            let _ = drop_one_table_in(engine, auth, b_schema_id, &bname, budget).await?;
          }
        }
        engine.bump_catalog_epoch(auth.org_id, auth.db_id, None);
      }
      None if !drop.if_exists => {
        return Err(pg_error(
          SQLSTATE_UNDEFINED_TABLE,
          format!("view \"{name}\" does not exist"),
        ));
      }
      None => {}
    }
  }
  Ok(())
}
