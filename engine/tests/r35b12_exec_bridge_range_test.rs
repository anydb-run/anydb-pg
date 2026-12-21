//! Composite IN range bound regression migrated from inline range tests.

use anydb_base::{
  ColId, DatabaseId, OrgId, OwnedDatum, RoleId, SchemaId, SqlType, TableId, TierPolicy, strinc,
};
use anydb_catalog::{ColumnMeta, FIRST_USER_OID, ReplicaIdentity, TableMeta};
use anydb_index::IndexKeyBuf;
use anydb_pg_engine::sql::exec_bridge::{
  ScanPredContextForTest as ScanPredContext, build_composite_key_bound_for_test as build_composite_key_bound,
};

fn table_meta() -> TableMeta {
  let column_li = vec![
    ColumnMeta::new(ColId::new(1), "p", SqlType::Int4),
    ColumnMeta::new(ColId::new(2), "a", SqlType::Int4),
    ColumnMeta::new(ColId::new(3), "b", SqlType::Int4),
  ];
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(1),
    name: "t".into(),
    pg_oid: FIRST_USER_OID,
    phys_table_id: 1024,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li,
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

#[test]
fn composite_in_hits_column_max_and_clamps_to_prefix_stop() {
  let meta = table_meta();
  let mut pred_ctx = ScanPredContext::default();
  pred_ctx
    .eq_li
    .push((ColId::new(1), OwnedDatum::Int4(1)));
  pred_ctx.in_eq_li.push((
    ColId::new(2),
    vec![OwnedDatum::Int4(10), OwnedDatum::Int4(i32::MAX)],
  ));
  let bound = build_composite_key_bound(
    &[],
    &[ColId::new(1), ColId::new(2), ColId::new(3)],
    &meta,
    &pred_ctx,
    true,
  );
  let mut prefix = IndexKeyBuf::new();
  anydb_exec::encode_pk_col_bytes(&OwnedDatum::Int4(1), SqlType::Int4, &mut prefix)
    .expect("prefix key");
  let expected = strinc(&prefix).expect("prefix successor");
  assert_eq!(bound.range_li.len(), 2);
  assert_eq!(
    bound.range_li[1].1.as_deref(),
    Some(expected.as_slice())
  );
}
