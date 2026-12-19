//! Type-aware `pgoutput` cell encoding.

use anydb_base::{
  ColId, DatabaseId, OrgId, OwnedDatum, RoleId, SchemaId, SqlType, TableId, TierPolicy,
};
use anydb_catalog::{ColumnMeta, ReplicaIdentity, TableMeta};
use anydb_pg_repl::{EncodedCell, encode_row_cell_li};

fn table() -> TableMeta {
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(4),
    name: "typed".into(),
    pg_oid: 20_001,
    phys_table_id: 2_049,
    scope_id: None,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: vec![
      ColumnMeta::new(ColId::new(1), "ts", SqlType::TimestampTz),
      ColumnMeta::new(ColId::new(2), "net", SqlType::Cidr),
      ColumnMeta::new(ColId::new(3), "flags", SqlType::Bit),
      ColumnMeta::new(ColId::new(4), "tail", SqlType::VarBit),
    ],
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

fn text_cell(cell_li: &[EncodedCell], index: usize) -> String {
  match &cell_li[index] {
    Some((false, raw)) => String::from_utf8(raw.to_vec()).expect("utf8"),
    other => panic!("cell {index} is not text: {other:?}"),
  }
}

#[test]
fn text_encoding_keeps_the_postgresql_forms() {
  let table = table();
  let value_li = vec![
    (
      ColId::new(1),
      OwnedDatum::Timestamp("2020-01-02T03:04:05Z".parse().expect("timestamp")),
    ),
    (
      ColId::new(2),
      OwnedDatum::Inet("192.168.1.5/24".parse().expect("cidr")),
    ),
    (ColId::new(3), OwnedDatum::Text("10110000".into())),
    (ColId::new(4), OwnedDatum::Text("101".into())),
  ];
  let cell_li = encode_row_cell_li(&table, &value_li, false).expect("text encoding");

  assert!(
    text_cell(&cell_li, 0).ends_with("+00"),
    "timestamptz keeps its UTC offset"
  );
  assert_eq!(
    text_cell(&cell_li, 1),
    "192.168.1.0/24",
    "cidr truncates host bits"
  );
  assert_eq!(text_cell(&cell_li, 2), "10110000");
  assert_eq!(text_cell(&cell_li, 3), "101");
}

#[test]
fn binary_bit_and_varbit_are_msb_first() {
  let table = table();
  let value_li = vec![
    (ColId::new(3), OwnedDatum::Text("10110000".into())),
    (ColId::new(4), OwnedDatum::Text("101".into())),
  ];
  let cell_li = encode_row_cell_li(&table, &value_li, true).expect("binary encoding");
  let Some((true, bit)) = &cell_li[0] else {
    panic!("bit must be binary");
  };
  assert_eq!(bit.as_slice(), &[0, 0, 0, 8, 0b1011_0000]);
  let Some((true, varbit)) = &cell_li[1] else {
    panic!("varbit must be binary");
  };
  assert_eq!(varbit.as_slice(), &[0, 0, 0, 3, 0b1010_0000]);
}
