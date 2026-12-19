//! `r4e1c` regression: `pg_get_*` definitions report real catalog metadata.
//!
//! A missing column name errors instead of synthesizing `att<n>`, the access
//! method comes from the stored index kind, and foreign keys render their
//! referential actions.

use core::num::NonZeroU32;

use anydb_base::{
  ColId, DatabaseId, IndexId, OrgId, RoleId, SchemaId, SqlType, TableId, TierPolicy,
};
use anydb_catalog::{
  ColumnMeta, ConstraintKind, ConstraintMeta, FkAction, FkMatch, IndexKind, IndexMeta,
  ReplicaIdentity, TableMeta,
};
use anydb_pg_sysview::deparse::{
  ArgMode, Error, FkTargetMeta, FunctionArgMeta, FunctionMeta, index_expr_text,
  pg_get_constraintdef, pg_get_functiondef, pg_get_indexdef,
};

fn sample_table() -> TableMeta {
  let mut id = ColumnMeta::new(ColId::new(1), "id", SqlType::Int8);
  id.not_null = true;
  let name = ColumnMeta::new(ColId::new(2), "name", SqlType::Text);
  let index = IndexMeta::new(IndexId::new(1), "orders_pkey", 16_401, vec![ColId::new(1)]);
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(1),
    name: "orders".into(),
    pg_oid: 16_400,
    phys_table_id: 1024,
    scope_id: None,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: vec![id, name],
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: vec![index],
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

#[test]
fn indexdef_uses_the_stored_access_method() {
  let table = sample_table();
  let mut index = IndexMeta::new(
    IndexId::new(2),
    "orders_name_idx",
    16_402,
    vec![ColId::new(1)],
  );
  index.unique = true;
  let def = pg_get_indexdef("public", &table, &index, 0, false).expect("indexdef");
  assert!(def.contains("USING btree ("), "{def}");

  index.kind = IndexKind::Gin { raw: Vec::new() };
  let def = pg_get_indexdef("public", &table, &index, 0, false).expect("gin indexdef");
  assert!(def.contains("USING gin ("), "{def}");
}

#[test]
fn index_expr_text_renders_both_stored_forms() {
  let table = sample_table();
  // UTF-8 SQL text passes through verbatim, the stored named-text form the
  // `pg_index.indpred` renderer reports.
  let text = index_expr_text(&table, b"id > 0").expect("stored text");
  assert_eq!(text, "id > 0");

  // An `EXPR_MAGIC` prefix enters the plan decoder: an undecodable payload
  // reports the invalid expression instead of leaking raw bytes as text.
  let mut raw = anydb_index::EXPR_MAGIC.to_le_bytes().to_vec();
  raw.push(anydb_index::EXPR_VERSION);
  raw.extend_from_slice(&[0x00, 0x00, 0x00, 0x00, 0x00]);
  let error = index_expr_text(&table, &raw).expect_err("undecodable plan");
  assert!(matches!(error, Error::InvalidExpression), "{error}");
}

#[test]
fn missing_column_reports_missing_metadata() {
  let table = sample_table();
  // The primary key references a column the table does not carry: the
  // definition must fail instead of printing the `att<col_id>` placeholder.
  let constraint = ConstraintMeta {
    name: "orders_pkey".into(),
    pg_oid: NonZeroU32::MIN,
    kind: ConstraintKind::PrimaryKey,
    conenforced: true,
    conperiod: false,
    convalidated: true,
    col_li: vec![ColId::new(99)],
    expr_raw: None,
  };
  let error = pg_get_constraintdef("public", &table, &constraint, None, false)
    .expect_err("a missing column cannot render");
  assert!(matches!(error, Error::UndefinedObject(_)), "{error}");
}

#[test]
fn foreign_key_renders_target_and_referential_actions() {
  let table = sample_table();
  let constraint = ConstraintMeta {
    name: "orders_customer_fkey".into(),
    pg_oid: NonZeroU32::MIN,
    kind: ConstraintKind::ForeignKey,
    conenforced: true,
    conperiod: false,
    convalidated: true,
    col_li: vec![ColId::new(1)],
    expr_raw: None,
  };
  let target = FkTargetMeta {
    ref_schema: None,
    ref_table: String::from("customers"),
    ref_col_name_li: vec![String::from("id")],
    on_update: FkAction::Cascade,
    on_delete: FkAction::SetNull,
    match_type: FkMatch::Full,
  };
  let def = pg_get_constraintdef("public", &table, &constraint, Some(&target), false)
    .expect("constraintdef");
  assert_eq!(
    def,
    "FOREIGN KEY (id) REFERENCES customers (id) MATCH FULL ON UPDATE CASCADE ON DELETE SET NULL"
  );

  // Silent defaults stay unrendered, like PostgreSQL.
  let default_target = FkTargetMeta {
    ref_schema: Some(String::from("main")),
    ref_table: String::from("customers"),
    ref_col_name_li: Vec::new(),
    on_update: FkAction::NoAction,
    on_delete: FkAction::NoAction,
    match_type: FkMatch::Simple,
  };
  let def = pg_get_constraintdef("public", &table, &constraint, Some(&default_target), false)
    .expect("default constraintdef");
  assert_eq!(def, "FOREIGN KEY (id) REFERENCES main.customers");

  // A foreign key without its target reports the missing metadata.
  let error = pg_get_constraintdef("public", &table, &constraint, None, false)
    .expect_err("a foreign key needs its target");
  assert!(matches!(error, Error::UndefinedObject(_)), "{error}");
}

#[test]
fn functiondef_renders_argument_modes() {
  let func = FunctionMeta {
    schema: String::from("public"),
    name: String::from("split"),
    arg_li: vec![
      FunctionArgMeta {
        mode: ArgMode::In,
        name: Some(String::from("lo")),
        sql_type: SqlType::Int8,
        typmod: -1,
        default_expr: None,
      },
      FunctionArgMeta {
        mode: ArgMode::InOut,
        name: Some(String::from("acc")),
        sql_type: SqlType::Text,
        typmod: -1,
        default_expr: None,
      },
      FunctionArgMeta {
        mode: ArgMode::Table,
        name: Some(String::from("part")),
        sql_type: SqlType::Text,
        typmod: -1,
        default_expr: None,
      },
    ],
    return_type: SqlType::Text,
    language: String::from("sql"),
    body: String::from("SELECT 1"),
    expression_body: false,
  };
  let def = pg_get_functiondef(&func, false);
  assert!(
    def.contains("(lo bigint, INOUT acc text, part text)"),
    "{def}"
  );
}
