//! HNSW write-maintained staging regression migrated from inline module.

use anydb_base::{DatabaseId, IndexId, OrgId, RoleId, SchemaId, TableId, TierPolicy};
use anydb_catalog::{IndexKind, IndexMeta, IndexState, ReplicaIdentity, TableMeta};
use anydb_index::Handle;
use anydb_pg_engine::sql::HnswBufferForTest;

fn table_with_indexes() -> TableMeta {
  let hnsw = |index_id: u64, state: IndexState| {
    let mut index = IndexMeta::new(IndexId::new(index_id), "h", index_id as u32, Vec::new())
      .with_kind(IndexKind::Hnsw { raw: Vec::new() });
    index.state = state;
    index
  };
  let mut btree = IndexMeta::new(IndexId::new(11), "b", 11, Vec::new());
  btree.state = IndexState::Public;
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(4),
    name: "t".into(),
    pg_oid: 100,
    phys_table_id: 1024,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: Vec::new(),
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: vec![
      hnsw(7, IndexState::Public),
      hnsw(8, IndexState::WriteReorg),
      hnsw(9, IndexState::DeleteOnly),
      hnsw(10, IndexState::Absent),
      btree,
    ],
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

#[test]
fn stage_row_for_table_uses_write_maintained_hnsw_metadata() {
  let table = table_with_indexes();
  let mut buffer = HnswBufferForTest::new();
  let handle = Handle::Int(1);
  buffer.stage_row_for_table(&table, &handle, None);
  assert_eq!(buffer.staged_key_li(), vec![(4, 7), (4, 8)]);

  let old_handle = Handle::Int(2);
  buffer.stage_row_for_table(&table, &handle, Some(&old_handle));
  assert_eq!(buffer.len_for_test(), 6);
}
