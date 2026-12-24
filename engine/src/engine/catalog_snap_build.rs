//! Binder catalog snapshot assembly for one `(org_id, db_id)` domain.

use anydb_base::{DatabaseId, OrgId, RoleId, SchemaId, TimeoutCeiling};
use anydb_catalog::DatabaseMeta;
use anydb_pg_sysview::{
  ANYDB_SCHEMA_ID, CRON_SCHEMA_ID, PublicationMeta, PublicationTableMeta, SubscriptionMeta,
  TriggerMeta,
};
use anydb_plan::{SchemaMeta, TableSnapshot, ViewMeta};
use anydb_spi_kv::KvStore;
use anydb_trigger::{Event, Level, Timing};
use hipstr::LocalHipStr;
use ihash::HashMap;

use super::*;
use crate::{
  static_rel::{cron_view_entries, to_pg_table_snapshot},
  tier2::view_trigger_rel_id,
};

impl<B: KvStore + Clone + 'static> EngineCtx<B> {
  /// Materializes a binder catalog snapshot for `(org_id, db_id)`.
  pub(crate) fn build_catalog_snapshot(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    db: DatabaseMeta,
    owner_role_id: RoleId,
    temp_owner: Option<u32>,
  ) -> EmbedCatalog {
    let dir = self.catalog.dir.borrow();
    let mut db_li: Vec<DatabaseMeta> = dir
      .database_li(org_id)
      .map(|(name, id)| {
        if id == db_id {
          db.clone()
        } else if let Some(cached) = dir.database_meta(org_id, id) {
          cached.clone()
        } else {
          DatabaseMeta {
            pg_oid: seed_oid(name.as_str()),
            db_id: id,
            owner_role_id,
            name: name.clone(),
            datlocale: LocalHipStr::from("C"),
            datlocprovider: 'c',
            encoding: 6,
            collate: LocalHipStr::from("C"),
            ctype: LocalHipStr::from("C"),
            timeout_ceiling: TimeoutCeiling::default(),
            max_conn: 0,
            is_template: false,
            allow_connections: true,
            phys_extent_li: Vec::new(),
            phys_alloc_cursor: 0,
          }
        }
      })
      .collect();
    if !db_li.iter().any(|item| item.db_id == db_id) {
      db_li.push(db.clone());
    }
    let mut schema_li: Vec<SchemaMeta> = dir.schema_li(org_id, db_id).cloned().collect();
    if schema_li.is_empty() {
      schema_li.push(SchemaMeta {
        schema_id: DEFAULT_SCHEMA_ID,
        db_id,
        name: LocalHipStr::from("public"),
        owner_role_id,
      });
    }
    let anydb_schema_id = SchemaId::new(ANYDB_SCHEMA_ID.get());
    let cron_schema_id = SchemaId::new(CRON_SCHEMA_ID.get());
    if !schema_li
      .iter()
      .any(|schema| schema.schema_id == anydb_schema_id || schema.name.as_str() == "anydb")
    {
      schema_li.push(SchemaMeta {
        schema_id: anydb_schema_id,
        db_id,
        name: LocalHipStr::from("anydb"),
        owner_role_id: RoleId::new(1),
      });
    }
    if !schema_li
      .iter()
      .any(|schema| schema.schema_id == cron_schema_id || schema.name.as_str() == "cron")
    {
      schema_li.push(SchemaMeta {
        schema_id: cron_schema_id,
        db_id,
        name: LocalHipStr::from("cron"),
        owner_role_id: RoleId::new(1),
      });
    }
    let enum_li: Vec<EnumTypeMeta> = dir.enum_li(org_id, db_id).cloned().collect();
    let mut table_li: Vec<TableSnapshot> = dir
      .table_li(org_id, db_id)
      .filter(|(_, table)| {
        table
          .temp_owner
          .is_none_or(|owner| Some(owner) == temp_owner)
      })
      .map(|(_, table)| TableSnapshot {
        meta: table.meta.clone(),
        policy_li: table.policy_li.clone(),
        fk_li: table.fk_li.clone(),
        auto_id_col_li: table.identity_col.into_iter().collect(),
      })
      .collect();
    for &schema in self.catalog.static_rel.borrow().as_slice() {
      if !table_li
        .iter()
        .any(|t| t.meta.table_id.get() == schema.table_id.get())
      {
        table_li.push(to_pg_table_snapshot(schema, org_id, db_id));
      }
    }
    if let Some(pid) = temp_owner
      && table_li
        .iter()
        .any(|table| table.meta.schema_id == temp_schema_id(pid))
      && !schema_li
        .iter()
        .any(|schema| schema.schema_id == temp_schema_id(pid))
    {
      schema_li.push(SchemaMeta {
        schema_id: temp_schema_id(pid),
        db_id,
        name: LocalHipStr::from(temp_schema_name(pid)),
        owner_role_id,
      });
    }
    let mut view_li: Vec<ViewMeta> = dir
      .view_li(org_id, db_id)
      .map(|entry| entry.meta.clone())
      .collect();
    for entry in cron_view_entries() {
      if !view_li.iter().any(|v| v.view_id == entry.meta.view_id) {
        view_li.push(entry.meta);
      }
    }
    let sequence_li = dir
      .sequence_li(org_id, db_id)
      .map(|entry| entry.meta.clone())
      .collect();
    let schema_for_id = |schema_id: anydb_base::SchemaId| -> String {
      schema_li
        .iter()
        .find(|schema| schema.schema_id == schema_id)
        .map_or_else(|| String::from("public"), |schema| schema.name.to_string())
    };
    let publication_li = dir
      .publication_li(org_id, db_id)
      .map(|entry| PublicationMeta {
        oid: if entry.pg_oid != 0 {
          entry.pg_oid
        } else {
          seed_oid(&format!("publication.{}", entry.name))
        },
        name: entry.name.clone(),
        owner_oid: owner_role_id.get() as u32,
        all_tables: entry.all_table,
        table_li: entry
          .table_name_li
          .iter()
          .map(|raw| {
            let (schema, name) = match raw.rsplit_once('.') {
              Some((schema, name)) => (schema.to_owned(), name.to_owned()),
              None => {
                let schema = dir.table(org_id, db_id, raw).map_or_else(
                  || String::from("public"),
                  |table| schema_for_id(table.meta.schema_id),
                );
                (schema, raw.clone())
              }
            };
            PublicationTableMeta {
              schema,
              name,
              attnames: None,
              rowfilter: None,
            }
          })
          .collect(),
      })
      .collect();
    let subscription_li = dir
      .subscription_li(org_id, db_id)
      .map(|entry| SubscriptionMeta {
        oid: if entry.pg_oid != 0 {
          entry.pg_oid
        } else {
          seed_oid(&format!("subscription.{}", entry.name))
        },
        name: entry.name.clone(),
        owner_oid: owner_role_id.get() as u32,
        enabled: entry.enabled,
        slot_name: (!entry.slot_name.is_empty()).then(|| entry.slot_name.clone()),
        conninfo: entry.conninfo.clone(),
        pub_li: entry.pub_li.clone(),
        binary: entry.binary,
        active: entry.enabled && !entry.conninfo.trim().is_empty(),
        worker_pid: 0,
        received_lsn: 0,
        latest_end_lsn: 0,
      })
      .collect();
    let table_by_id: HashMap<u64, &TableSnapshot> = table_li
      .iter()
      .map(|table| (table.meta.table_id.get(), table))
      .collect();
    let view_by_id: HashMap<u64, &ViewMeta> = view_li
      .iter()
      .map(|view| (view_trigger_rel_id(org_id, db_id, view.view_id), view))
      .collect();
    let trigger_li = self
      .tier2
      .trigger_snapshot_li()
      .into_iter()
      .filter_map(|(rel_id, trigger)| {
        let (table_oid, schema_id, rel_name, table_opt) =
          if let Some(table) = table_by_id.get(&rel_id) {
            (
              table.meta.pg_oid,
              table.meta.schema_id,
              table.meta.name.to_string(),
              Some(*table),
            )
          } else {
            let view = view_by_id.get(&rel_id)?;
            (view.view_id, view.schema_id, view.name.to_string(), None)
          };
        let oid = u32::try_from(trigger.oid)
          .ok()
          .filter(|&id| id != 0)
          .unwrap_or_else(|| seed_oid(&format!("trigger.{}.{}", table_oid, trigger.name.as_str())));
        let update_col_li: Vec<i16> = trigger
          .update_col_li
          .iter()
          .filter_map(|col_id| i16::try_from(col_id.get()).ok())
          .collect();
        let update_col_name_li: Vec<String> = if let Some(table) = table_opt {
          trigger
            .update_col_li
            .iter()
            .filter_map(|col_id| {
              table
                .meta
                .column(*col_id)
                .filter(|col| !col.dropped)
                .map(|col| col.name.to_string())
            })
            .collect()
        } else {
          Vec::new()
        };
        let (constr_rel_oid, constr_rel_schema, constr_rel_table) = trigger
          .constr_rel_id
          .and_then(|ref_id| table_by_id.get(&ref_id.get()))
          .map_or((0, None, None), |ref_table| {
            (
              ref_table.meta.pg_oid,
              Some(schema_for_id(ref_table.meta.schema_id)),
              Some(ref_table.meta.name.to_string()),
            )
          });
        Some(TriggerMeta {
          oid,
          table_oid,
          function_oid: {
            let lower = trigger.function.as_str().to_ascii_lowercase();
            let sig = if lower.contains('.') {
              lower
            } else {
              format!("public.{lower}")
            };
            seed_oid(&format!("routine.pl.{sig}()"))
          },
          name: trigger.name.to_string(),
          schema: schema_for_id(schema_id),
          table: rel_name,
          timing: match trigger.timing {
            Timing::Before => 'B',
            Timing::InsteadOf => 'I',
            Timing::After => 'A',
          },
          for_each_row: trigger.level == Level::Row,
          event_li: [
            (Event::Insert, 'I'),
            (Event::Update, 'U'),
            (Event::Delete, 'D'),
            (Event::Truncate, 'T'),
          ]
          .into_iter()
          .filter_map(|(event, code)| trigger.event_set.has(event).then_some(code))
          .collect(),
          update_col_li,
          update_col_name_li,
          when_expr: trigger.when_expr.as_ref().map(ToString::to_string),
          function: trigger.function.to_string(),
          arg_li: trigger.arg_li.iter().map(ToString::to_string).collect(),
          enabled: trigger.enable.as_char(),
          old_table: trigger.transition.old.as_ref().map(ToString::to_string),
          new_table: trigger.transition.new.as_ref().map(ToString::to_string),
          is_constraint: trigger.is_constraint,
          constraint_oid: if trigger.is_constraint { oid } else { 0 },
          constr_rel_oid,
          constr_rel_schema,
          constr_rel_table,
          deferrable: trigger.deferrable,
          initially_deferred: trigger.initially_deferred,
        })
      })
      .collect();
    drop(table_by_id);
    drop(view_by_id);
    EmbedCatalog {
      db_li,
      schema_li,
      table_li,
      view_li,
      sequence_li,
      enum_li,
      role_li: Vec::new(),
      role_member_li: Vec::new(),
      trigger_li,
      publication_li,
      subscription_li,
      replication_slot_li: Vec::new(),
      plugin_reg: Some(Rc::clone(&self.plugin.reg)),
      sql_func_li: self.tier2.sql_function_li(org_id, db_id),
      is_shared: false,
    }
  }
}
