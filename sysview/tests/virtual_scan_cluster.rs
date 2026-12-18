//! Cluster catalog scan tests: triggers, replication and typed columns.

use anydb_base::{DatabaseId, Datum, OrgId, OwnedDatum, SqlType};
use anydb_pg_binder::SchemaSnapshotExt;
use anydb_pg_sysview::{
  Lookup, MetaSource, PublicationMeta, PublicationTableMeta, ReplicationSlotMeta, SnapshotSource,
  SubscriptionMeta, SysContext, TriggerMeta, UsageCounter, UsageSnapshot, relation,
};
use anydb_plan::SchemaSnapshot;

mod common;

use common::*;

#[test]
fn replication_catalog_surfaces_user_trigger_and_slot_rows() {
  let snapshot = SchemaSnapshot::from_ddl(DDL).expect("snapshot");
  let table = snapshot
    .table_li()
    .iter()
    .find(|table| table.meta.name.as_str() == "orders")
    .expect("orders")
    .clone();
  let table_oid = table.meta.pg_oid;
  let source = SnapshotSource::from_snapshot(&snapshot)
    .with_trigger_li(vec![TriggerMeta {
      oid: 9001,
      table_oid,
      function_oid: 9002,
      name: String::from("orders_audit"),
      schema: String::from("public"),
      table: String::from("orders"),
      timing: 'B',
      for_each_row: true,
      event_li: vec!['I', 'U'],
      update_col_li: Vec::new(),
      update_col_name_li: Vec::new(),
      when_expr: None,
      function: String::from("public.audit()"),
      arg_li: Vec::new(),
      enabled: 'O',
      old_table: None,
      new_table: None,
      is_constraint: false,
      constraint_oid: 0,
      constr_rel_oid: 0,
      constr_rel_schema: None,
      constr_rel_table: None,
      deferrable: false,
      initially_deferred: false,
    }])
    .with_publication_li(vec![PublicationMeta {
      oid: 9100,
      name: String::from("orders_pub"),
      owner_oid: 10,
      all_tables: false,
      table_li: vec![PublicationTableMeta {
        schema: String::from("public"),
        name: String::from("orders"),
        attnames: None,
        rowfilter: None,
      }],
    }])
    .with_subscription_li(vec![SubscriptionMeta {
      oid: 9200,
      name: String::from("orders_sub"),
      owner_oid: 10,
      enabled: true,
      slot_name: Some(String::from("orders_slot")),
      conninfo: String::from("host=127.0.0.1 dbname=publisher"),
      pub_li: vec![String::from("orders_pub")],
      binary: false,
      active: true,
      worker_pid: 4321,
      received_lsn: 0x10_0000_0020,
      latest_end_lsn: 0x10_0000_0040,
    }])
    .with_replication_slot_li(vec![ReplicationSlotMeta {
      name: String::from("orders_slot"),
      plugin: String::from("pgoutput"),
      slot_type: String::from("logical"),
      datoid: 1,
      database: Some(String::from("anydb")),
      temporary: false,
      active: true,
      active_pid: Some(4321),
      restart_lsn: 0x10_0000_0010,
      confirmed_flush_lsn: 0x10_0000_0020,
      two_phase: false,
      failover: false,
      inactive_since: None,
    }]);
  let ctx = SysContext::new(session(), 1_700_000_000, 4242);

  let trigger_li = row_li_for("pg_catalog", "pg_trigger", &source, &ctx, Lookup::none());
  assert_eq!(trigger_li.len(), 1);
  let tgname = relation("pg_trigger")
    .and_then(|spec| spec.column_index("tgname"))
    .expect("tgname");
  let tgtype = relation("pg_trigger")
    .and_then(|spec| spec.column_index("tgtype"))
    .expect("tgtype");
  assert_eq!(trigger_li[0][tgname].as_text(), Some("orders_audit"));
  assert_eq!(trigger_li[0][tgtype].as_i64(), Some(23));
  let deparse = source
    .trigger_by_oid(OrgId::new(1), DatabaseId::new(1), 9001)
    .expect("deparse trigger");
  assert_eq!(deparse.function, "public.audit()");

  let publication_li = row_li_for(
    "pg_catalog",
    "pg_publication",
    &source,
    &ctx,
    Lookup::none(),
  );
  assert_eq!(publication_li.len(), 1);
  let pubname = relation("pg_publication")
    .and_then(|spec| spec.column_index("pubname"))
    .expect("pubname");
  assert_eq!(publication_li[0][pubname].as_text(), Some("orders_pub"));
  let pub_table_li = row_li_for(
    "pg_catalog",
    "pg_publication_tables",
    &source,
    &ctx,
    Lookup::none(),
  );
  assert_eq!(pub_table_li.len(), 1);
  let tablename = relation("pg_publication_tables")
    .and_then(|spec| spec.column_index("tablename"))
    .expect("tablename");
  assert_eq!(pub_table_li[0][tablename].as_text(), Some("orders"));

  let sub_li = row_li_for(
    "pg_catalog",
    "pg_subscription",
    &source,
    &ctx,
    Lookup::none(),
  );
  assert_eq!(sub_li.len(), 1);
  let subname = relation("pg_subscription")
    .and_then(|spec| spec.column_index("subname"))
    .expect("subname");
  let subpublications = relation("pg_subscription")
    .and_then(|spec| spec.column_index("subpublications"))
    .expect("subpublications");
  assert_eq!(sub_li[0][subname].as_text(), Some("orders_sub"));
  assert_eq!(
    sub_li[0][subpublications].as_text(),
    Some("{\"orders_pub\"}")
  );
  let stat_li = row_li_for(
    "pg_catalog",
    "pg_stat_subscription",
    &source,
    &ctx,
    Lookup::none(),
  );
  assert_eq!(stat_li.len(), 1);
  let stat_subname = relation("pg_stat_subscription")
    .and_then(|spec| spec.column_index("subname"))
    .expect("stat subname");
  assert_eq!(stat_li[0][stat_subname].as_text(), Some("orders_sub"));

  let slot_li = row_li_for(
    "pg_catalog",
    "pg_replication_slots",
    &source,
    &ctx,
    Lookup::none(),
  );
  assert_eq!(slot_li.len(), 1);
  let slot_name = relation("pg_replication_slots")
    .and_then(|spec| spec.column_index("slot_name"))
    .expect("slot_name");
  let confirmed = relation("pg_replication_slots")
    .and_then(|spec| spec.column_index("confirmed_flush_lsn"))
    .expect("confirmed_flush_lsn");
  assert_eq!(slot_li[0][slot_name].as_text(), Some("orders_slot"));
  assert_eq!(slot_li[0][confirmed].as_text(), Some("10/20"));
}

#[test]
fn timestamp_date_bytea_and_oid_columns_are_schema_typed() {
  let (source, ctx) = setup();

  let activity = row_li_for(
    "pg_catalog",
    "pg_stat_activity",
    &source,
    &ctx,
    Lookup::none(),
  );
  let backend_start = relation("pg_stat_activity")
    .and_then(|spec| spec.column_index("backend_start"))
    .expect("backend_start");
  assert!(
    matches!(activity[0][backend_start], OwnedDatum::Timestamp(_)),
    "timestamptz column must not stay an integer"
  );

  let mut billing_ctx = ctx.clone();
  billing_ctx.usage = UsageSnapshot {
    current_li: vec![UsageCounter {
      org_id: OrgId::new(1),
      db_id: DatabaseId::new(1),
      storage_byte: 10,
      last_rollup_ts: billing_ctx.now_ts - 5,
      ..UsageCounter::default()
    }],
    ..UsageSnapshot::default()
  };
  let current = row_li_for(
    "pg_catalog",
    "pg_billing_current",
    &source,
    &billing_ctx,
    Lookup::none(),
  );
  let period_start = relation("pg_billing_current")
    .and_then(|spec| spec.column_index("period_start"))
    .expect("period_start");
  assert!(
    matches!(current[0][period_start], OwnedDatum::Date(_)),
    "date column must stay a calendar day"
  );

  let view_snapshot = SchemaSnapshot::from_ddl(
    "CREATE TABLE public.orders (id bigint NOT NULL, name text, amount numeric(10,2));
     CREATE VIEW public.orders_view AS SELECT id, name FROM public.orders;",
  )
  .expect("view snapshot");
  let view_source = SnapshotSource::from_snapshot(&view_snapshot);
  let view_oid = view_source
    .view_at(OrgId::new(1), DatabaseId::new(1), 0)
    .expect("orders_view")
    .view_id;
  let orders_oid = view_source
    .table_at(OrgId::new(1), DatabaseId::new(1), 0)
    .expect("orders")
    .meta
    .pg_oid;
  let trigger_source = view_source.with_trigger_li(vec![
    TriggerMeta {
      oid: 9001,
      table_oid: orders_oid,
      function_oid: 9002,
      name: String::from("orders_audit"),
      schema: String::from("public"),
      table: String::from("orders"),
      timing: 'A',
      for_each_row: true,
      event_li: vec!['U'],
      update_col_li: vec![1, 2],
      update_col_name_li: vec![String::from("id"), String::from("name")],
      when_expr: None,
      function: String::from("public.audit()"),
      arg_li: vec![String::from("'one'"), String::from("'two'")],
      enabled: 'R',
      old_table: Some(String::from("old_r")),
      new_table: Some(String::from("new_r")),
      is_constraint: true,
      constraint_oid: 9100,
      constr_rel_oid: 9200,
      constr_rel_schema: Some(String::from("public")),
      constr_rel_table: Some(String::from("orders")),
      deferrable: true,
      initially_deferred: true,
    },
    TriggerMeta {
      oid: 9003,
      table_oid: view_oid,
      function_oid: 9002,
      name: String::from("orders_view_trg"),
      schema: String::from("public"),
      table: String::from("orders_view"),
      timing: 'I',
      for_each_row: true,
      event_li: vec!['I'],
      update_col_li: Vec::new(),
      update_col_name_li: Vec::new(),
      when_expr: None,
      function: String::from("public.audit()"),
      arg_li: Vec::new(),
      enabled: 'O',
      old_table: None,
      new_table: None,
      is_constraint: false,
      constraint_oid: 0,
      constr_rel_oid: 0,
      constr_rel_schema: None,
      constr_rel_table: None,
      deferrable: false,
      initially_deferred: false,
    },
  ]);
  let trigger_li = row_li_for(
    "pg_catalog",
    "pg_trigger",
    &trigger_source,
    &ctx,
    Lookup::none(),
  );
  assert_eq!(trigger_li.len(), 2);
  let col_idx = |name: &str| {
    relation("pg_trigger")
      .and_then(|spec| spec.column_index(name))
      .expect(name)
  };
  let OwnedDatum::Bytea(raw_args) = &trigger_li[0][col_idx("tgargs")] else {
    panic!("tgargs must be bytea");
  };
  assert_eq!(raw_args.as_slice(), b"one\0two\0");
  assert!(matches!(
    trigger_li[0][col_idx("tgoldtable")].as_text(),
    Some("old_r")
  ));
  assert!(matches!(
    trigger_li[0][col_idx("tgnewtable")].as_text(),
    Some("new_r")
  ));
  assert!(matches!(
    trigger_li[0][col_idx("tgdeferrable")],
    OwnedDatum::Bool(true)
  ));
  assert!(matches!(
    trigger_li[0][col_idx("tginitdeferred")],
    OwnedDatum::Bool(true)
  ));
  assert_eq!(trigger_li[0][col_idx("tgconstraint")].as_i64(), Some(9100));
  assert_eq!(trigger_li[0][col_idx("tgconstrrelid")].as_i64(), Some(9200));
  assert_eq!(trigger_li[0][col_idx("tgenabled")].as_text(), Some("R"));
  assert_eq!(
    trigger_li[1][col_idx("tgrelid")].as_i64(),
    Some(i64::from(view_oid))
  );

  let con = row_li_for("pg_catalog", "pg_constraint", &source, &ctx, Lookup::none());
  let conkey = relation("pg_constraint")
    .and_then(|spec| spec.column_index("conkey"))
    .expect("conkey");
  let OwnedDatum::Array(array) = &con[0][conkey] else {
    panic!("conkey must be a real int2[] datum");
  };
  let view = array.as_ref();
  assert_eq!(view.elem_type(), SqlType::Int2);
  assert_eq!(view.lbound(0), Some(1));
  assert!(matches!(view.get_datum(0), Some(Datum::Int2(1))));
}
