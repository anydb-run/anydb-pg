//! Heap order, `pgoutput` framing and inbound message application.

use core::num::NonZeroU32;

use anydb_base::{
  ColId, DatabaseId, IndexId, OrgId, OwnedDatum, RoleId, SchemaId, ScopeId, SqlType, TableId,
  TierPolicy,
};
use anydb_catalog::{
  ColumnMeta, ConstraintKind, ConstraintMeta, IndexMeta, ReplicaIdentity, TableKey, TableMeta,
};
use anydb_cdc::ResolvedHeap;
use anydb_pg_proto::{
  COLUMN_FLAG_PART_OF_KEY, OldTuple, PgOutputColumn, PgOutputMsg, PgOutputVersion, TupleData,
  TupleValue,
};
use anydb_pg_repl::{
  InboundRelation, InboundRow, InboundSink, InboundState, InboundValue, Result, TypeAnnouncer,
  encode_value_li, key_col_li, parse_text_copy_line, relation, stream_abort, tuple_data,
};
use hio::MockRuntime;

fn table_meta(scope_id: Option<u64>) -> TableMeta {
  let id = ColId::new(1);
  let payload = ColId::new(2);
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(4),
    name: "orders".into(),
    pg_oid: 20_000,
    phys_table_id: 2_048,
    scope_id: scope_id.map(ScopeId::new),
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: vec![
      ColumnMeta::new(id, "id", SqlType::Int8),
      ColumnMeta::new(payload, "payload", SqlType::Uint128),
      ColumnMeta::new(ColId::new(3), "embedding", SqlType::Vector),
    ],
    constraint_li: vec![ConstraintMeta {
      name: "orders_pkey".into(),
      pg_oid: NonZeroU32::MIN,
      kind: ConstraintKind::PrimaryKey,
      conenforced: true,
      conperiod: false,
      convalidated: true,
      col_li: vec![id],
      expr_raw: None,
    }],
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

#[test]
fn heap_release_only_resolved_transaction() {
  let mut heap = ResolvedHeap::new();
  heap.push(300, 10, "c");
  heap.push(100, 30, "a");
  heap.push(100, 20, "early");
  heap.push(200, 40, "b");
  assert_eq!(heap.pop_ready(99), None);
  assert_eq!(heap.pop_ready(100).expect("a").item, "early");
  assert_eq!(heap.pop_ready(100).expect("a").item, "a");
  assert_eq!(heap.peek_commit_ts(), Some(200));
  assert_eq!(heap.pop().expect("b").item, "b");
  assert_eq!(heap.pop().expect("c").item, "c");
  assert!(heap.is_empty());
}

#[test]
fn relation_sets_only_the_key_flag() {
  let meta = table_meta(None);
  assert_eq!(key_col_li(&meta), vec![ColId::new(1)]);
  for scope_id in [None, Some(7)] {
    let meta = table_meta(scope_id);
    let PgOutputMsg::Relation { col_li, .. } = relation(&meta, "public") else {
      panic!("expected Relation");
    };
    assert_eq!(col_li[0].flag, COLUMN_FLAG_PART_OF_KEY);
    assert_eq!(col_li[1].flag, 0);
    assert_eq!(col_li[2].flag, 0);
  }
}

#[test]
fn replica_identity_uses_the_selected_unique_index() {
  let mut meta = table_meta(None);
  let uq_a = IndexId::new(11);
  let uq_b = IndexId::new(12);
  let mut index_a = IndexMeta::new(uq_a, "uq_a", 20_001, vec![ColId::new(1)]);
  index_a.unique = true;
  let mut index_b = IndexMeta::new(uq_b, "uq_b", 20_002, vec![ColId::new(3)]);
  index_b.unique = true;
  meta.index_li = vec![index_a, index_b];
  meta.replica_identity = ReplicaIdentity::Index;
  meta.replica_identity_index_id = Some(uq_b);
  assert_eq!(key_col_li(&meta), vec![ColId::new(3)]);
  let PgOutputMsg::Relation { col_li, .. } = relation(&meta, "public") else {
    panic!("expected Relation");
  };
  assert_eq!(col_li[0].flag, 0);
  assert_eq!(col_li[2].flag, COLUMN_FLAG_PART_OF_KEY);
}

#[test]
fn extension_type_is_announced_once_before_relation() {
  let meta = table_meta(None);
  let mut announcer = TypeAnnouncer::new();
  let first = announcer.announce_table(&meta);
  assert_eq!(first.len(), 2);
  assert!(matches!(
    first.first(),
    Some(PgOutputMsg::Type {
      remote_oid: _,
      nspname: "public",
      typname: "u128",
      stream_xid: None,
    })
  ));
  assert!(
    first
      .iter()
      .all(|message| matches!(message, PgOutputMsg::Type { .. }))
  );
  assert!(announcer.announce_table(&meta).is_empty());
}

#[test]
fn tuple_payload_preserves_null_and_binary_flag() {
  let payload_li = encode_value_li(
    &[
      (ColId::new(1), OwnedDatum::Int8(7)),
      (ColId::new(2), OwnedDatum::Null),
    ],
    &[SqlType::Int8, SqlType::Text],
    false,
  )
  .expect("encode");
  let tuple = tuple_data(&payload_li, false);
  assert_eq!(tuple.col_li.len(), 2);
  assert!(matches!(&tuple.col_li[0], TupleValue::Text(raw) if *raw == b"7"));
  assert_eq!(tuple.col_li[1], TupleValue::Null);
}

#[test]
fn stream_abort_v4_has_a_24_byte_body() {
  let message = stream_abort(9, 0, 123, 456);
  let mut raw = Vec::new();
  message
    .encode(PgOutputVersion::V4, &mut raw)
    .expect("encode");
  assert_eq!(raw.first(), Some(&b'A'));
  assert_eq!(raw.len(), 1 + 24);
  let parsed = PgOutputMsg::parse(PgOutputVersion::V4, &raw).expect("parse");
  assert_eq!(parsed, message);
}

/// Sink that records the changes an inbound stream applies.
#[derive(Default)]
struct RecordingSink {
  relation: Option<InboundRelation>,
  existing: Option<InboundRow>,
  update: Option<(Option<InboundRow>, InboundRow)>,
  delete: Option<InboundRow>,
  begin_cnt: u32,
  commit_cnt: u32,
  role_replica: bool,
}

impl InboundSink for RecordingSink {
  async fn begin(&mut self, _txn_source: u64) -> Result<()> {
    self.begin_cnt += 1;
    Ok(())
  }

  async fn commit(&mut self, _end_lsn: u64) -> Result<()> {
    self.commit_cnt += 1;
    Ok(())
  }

  async fn abort(&mut self) -> Result<()> {
    Ok(())
  }

  async fn relation(&mut self, relation: &InboundRelation) -> Result<()> {
    self.relation = Some(relation.clone());
    Ok(())
  }

  async fn insert(&mut self, _relation: &InboundRelation, _row: &InboundRow) -> Result<()> {
    Ok(())
  }

  async fn update(
    &mut self,
    _relation: &InboundRelation,
    old: Option<&InboundRow>,
    row: &InboundRow,
  ) -> Result<()> {
    self.update = Some((old.cloned(), row.clone()));
    Ok(())
  }

  async fn delete(&mut self, _relation: &InboundRelation, key: &InboundRow) -> Result<()> {
    self.delete = Some(key.clone());
    Ok(())
  }

  async fn truncate(&mut self, _rel_id_li: &[u32], _option: u8) -> Result<()> {
    Ok(())
  }

  async fn read_row(
    &mut self,
    _relation: &InboundRelation,
    _key: &InboundRow,
  ) -> Result<Option<InboundRow>> {
    Ok(self.existing.clone())
  }

  async fn set_session_replication_role(&mut self, replica: bool) -> Result<()> {
    self.role_replica = replica;
    Ok(())
  }
}

fn encode(message: &PgOutputMsg<'_>) -> Vec<u8> {
  let mut raw = Vec::new();
  message
    .encode(PgOutputVersion::V4, &mut raw)
    .expect("encode");
  raw
}

fn relation_message() -> PgOutputMsg<'static> {
  PgOutputMsg::Relation {
    rel_id: 10,
    nspname: "public",
    relname: "orders",
    replica_identity: b'd',
    col_li: vec![
      PgOutputColumn {
        flag: COLUMN_FLAG_PART_OF_KEY,
        name: "id",
        data_type: 20,
        type_modifier: -1,
      },
      PgOutputColumn {
        flag: 0,
        name: "payload",
        data_type: 25,
        type_modifier: -1,
      },
    ],
    stream_xid: None,
  }
}

fn update_message() -> PgOutputMsg<'static> {
  PgOutputMsg::Update {
    stream_xid: None,
    rel_id: 10,
    // PostgreSQL 19 emits a full-width `'K'` tuple with `'n'` on every
    // non-key column.
    old: Some(OldTuple::Key(TupleData {
      col_li: vec![TupleValue::Text(b"1"), TupleValue::Null],
    })),
    tuple: TupleData {
      col_li: vec![TupleValue::Text(b"1"), TupleValue::Toast],
    },
  }
}

/// Relation with `REPLICA IDENTITY FULL`: no column carries the key flag.
fn relation_message_full_identity() -> PgOutputMsg<'static> {
  PgOutputMsg::Relation {
    rel_id: 10,
    nspname: "public",
    relname: "orders",
    replica_identity: b'f',
    col_li: vec![
      PgOutputColumn {
        flag: 0,
        name: "payload",
        data_type: 25,
        type_modifier: -1,
      },
      PgOutputColumn {
        flag: 0,
        name: "id",
        data_type: 20,
        type_modifier: -1,
      },
    ],
    stream_xid: None,
  }
}

/// Relation whose replica-identity column comes after a non-key column.
fn relation_message_key_second() -> PgOutputMsg<'static> {
  PgOutputMsg::Relation {
    rel_id: 10,
    nspname: "public",
    relname: "orders",
    replica_identity: b'd',
    col_li: vec![
      PgOutputColumn {
        flag: 0,
        name: "payload",
        data_type: 25,
        type_modifier: -1,
      },
      PgOutputColumn {
        flag: COLUMN_FLAG_PART_OF_KEY,
        name: "id",
        data_type: 20,
        type_modifier: -1,
      },
    ],
    stream_xid: None,
  }
}

#[test]
fn unchanged_toast_column_keeps_the_stored_value() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let mut state = InboundState::new(PgOutputVersion::V4);
    let mut sink = RecordingSink {
      existing: Some(InboundRow {
        value_li: vec![Some(b"1".to_vec()), Some(b"stored".to_vec())],
        binary_li: Vec::new(),
      }),
      ..RecordingSink::default()
    };
    state
      .apply(
        &encode(&PgOutputMsg::Begin {
          final_lsn: 2,
          commit_time: 0,
          xid: 1,
        }),
        &mut sink,
      )
      .await
      .expect("begin");
    state
      .apply(&encode(&relation_message()), &mut sink)
      .await
      .expect("relation");
    state
      .apply(&encode(&update_message()), &mut sink)
      .await
      .expect("update");
    state
      .apply(
        &encode(&PgOutputMsg::Commit {
          flag: 0,
          commit_lsn: 2,
          end_lsn: 3,
          commit_time: 0,
        }),
        &mut sink,
      )
      .await
      .expect("commit");
    let (old, row) = sink.update.expect("update applied");
    assert_eq!(
      old.expect("old tuple").value_li,
      vec![Some(b"1".to_vec()), None]
    );
    assert_eq!(
      row.value_li,
      vec![Some(b"1".to_vec()), Some(b"stored".to_vec())]
    );
    assert!(matches!(
      sink.relation.expect("relation").col_li[0].sql_type,
      Some(SqlType::Int8)
    ));
    assert_eq!(sink.commit_cnt, 1);
    assert_eq!(state.applied_lsn(), 3);
  });
}

#[test]
fn full_width_key_tuple_yields_a_key_only_sink_row() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let mut state = InboundState::new(PgOutputVersion::V4);
    let mut sink = RecordingSink::default();
    state
      .apply(&encode(&relation_message_key_second()), &mut sink)
      .await
      .expect("relation");
    state
      .apply(
        &encode(&PgOutputMsg::Delete {
          stream_xid: None,
          rel_id: 10,
          old: OldTuple::Key(TupleData {
            // Full width: the key sits in the second column.
            col_li: vec![TupleValue::Null, TupleValue::Text(b"1")],
          }),
        }),
        &mut sink,
      )
      .await
      .expect("delete");
    assert_eq!(
      sink.delete.expect("delete applied").value_li,
      vec![Some(b"1".to_vec())]
    );
  });
}

#[test]
fn full_replica_identity_uses_the_whole_row_as_key() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let mut state = InboundState::new(PgOutputVersion::V4);
    let mut sink = RecordingSink::default();
    state
      .apply(&encode(&relation_message_full_identity()), &mut sink)
      .await
      .expect("relation");
    state
      .apply(
        &encode(&PgOutputMsg::Delete {
          stream_xid: None,
          rel_id: 10,
          old: OldTuple::Full(TupleData {
            col_li: vec![TupleValue::Text(b"payload"), TupleValue::Text(b"1")],
          }),
        }),
        &mut sink,
      )
      .await
      .expect("delete");
    assert_eq!(
      sink.delete.expect("delete applied").value_li,
      vec![Some(b"payload".to_vec()), Some(b"1".to_vec())]
    );
  });
}

#[test]
fn delete_without_a_usable_identity_is_rejected() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let mut state = InboundState::new(PgOutputVersion::V4);
    let mut sink = RecordingSink::default();
    state
      .apply(&encode(&relation_message()), &mut sink)
      .await
      .expect("relation");
    let keyless = PgOutputMsg::Relation {
      rel_id: 10,
      nspname: "public",
      relname: "orders",
      replica_identity: b'd',
      col_li: vec![PgOutputColumn {
        flag: 0,
        name: "payload",
        data_type: 25,
        type_modifier: -1,
      }],
      stream_xid: None,
    };
    state
      .apply(&encode(&keyless), &mut sink)
      .await
      .expect("keyless relation");
    let result = state
      .apply(
        &encode(&PgOutputMsg::Delete {
          stream_xid: None,
          rel_id: 10,
          old: OldTuple::Key(TupleData {
            col_li: vec![TupleValue::Null],
          }),
        }),
        &mut sink,
      )
      .await;
    assert!(result.is_err());
  });
}

#[test]
fn missing_previous_row_is_an_error_not_an_insert() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let mut state = InboundState::new(PgOutputVersion::V4);
    let mut sink = RecordingSink::default();
    state
      .apply(&encode(&relation_message()), &mut sink)
      .await
      .expect("relation");
    let result = state.apply(&encode(&update_message()), &mut sink).await;
    assert!(result.is_err());
    assert!(sink.update.is_none());
  });
}

#[test]
fn inbound_value_marker_is_distinct() {
  assert_ne!(InboundValue::Null, InboundValue::Toast);
  assert_ne!(
    InboundValue::Payload {
      binary: false,
      data: Vec::new(),
    },
    InboundValue::Toast
  );
  let _ = InboundValue::Null;
  let _ = TableKey::new(
    OrgId::new(1),
    DatabaseId::new(2),
    SchemaId::new(3),
    TableId::new(4),
  );
}

#[test]
fn toast_marker_is_rejected_outside_an_update() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let mut state = InboundState::new(PgOutputVersion::V4);
    let mut sink = RecordingSink::default();
    state
      .apply(&encode(&relation_message()), &mut sink)
      .await
      .expect("relation");
    let insert = PgOutputMsg::Insert {
      stream_xid: None,
      rel_id: 10,
      tuple: TupleData {
        col_li: vec![TupleValue::Text(b"1"), TupleValue::Toast],
      },
    };
    assert!(state.apply(&encode(&insert), &mut sink).await.is_err());
  });
}

#[test]
fn begin_prepare_rejected_and_logical_message_consumed() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let mut state = InboundState::new(PgOutputVersion::V4);
    let mut sink = RecordingSink::default();
    state
      .apply(
        &encode(&PgOutputMsg::Origin {
          origin_lsn: 99,
          name: "peer-a",
        }),
        &mut sink,
      )
      .await
      .expect("origin");
    assert_eq!(state.last_origin(), Some((99, "peer-a")));
    let begin_err = state
      .apply(
        &encode(&PgOutputMsg::BeginPrepare {
          final_lsn: 1,
          end_lsn: 2,
          prepare_time: 2,
          xid: 3,
          gid: "gid-1",
        }),
        &mut sink,
      )
      .await
      .expect_err("unnegotiated begin prepare must fail");
    assert!(
      matches!(begin_err, anydb_pg_repl::Error::Protocol(_)),
      "unexpected error: {begin_err}"
    );
    assert_eq!(sink.begin_cnt, 0);
    state
      .apply(
        &encode(&PgOutputMsg::Message {
          stream_xid: None,
          flag: 0,
          lsn: 4,
          prefix: "anydb",
          content: Some(b"payload"),
        }),
        &mut sink,
      )
      .await
      .expect("logical message");
    let prepare_err = state
      .apply(
        &encode(&PgOutputMsg::Prepare {
          flag: 0,
          prepare_lsn: 5,
          end_lsn: 6,
          prepare_time: 7,
          xid: 3,
          gid: "gid-1",
        }),
        &mut sink,
      )
      .await
      .expect_err("unnegotiated prepare must fail");
    assert!(
      matches!(prepare_err, anydb_pg_repl::Error::Protocol(_)),
      "unexpected error: {prepare_err}"
    );
  });
}

#[test]
fn extension_types_and_arrays_round_trip_with_oid_collision() {
  use anydb_base::{ColId, DatabaseId, OrgId, OwnedDatum, SchemaId, SqlArray, TableId, TierPolicy};
  use anydb_catalog::{ColumnMeta, ReplicaIdentity, TableMeta};
  use anydb_pg_err::OidMap;
  use anydb_pg_proto::DynamicOidMap;
  use anydb_pg_repl::{decode_inbound_row, encode_row_cell_li, tuple_data_mixed};

  let mut table = TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(9),
    name: "ext_sync".into(),
    pg_oid: 21_000,
    phys_table_id: 2_000,
    scope_id: None,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: vec![
      ColumnMeta::new(ColId::new(1), "id", SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "c_i8", SqlType::Int1),
      ColumnMeta::new(ColId::new(3), "c_u64", SqlType::Uint8),
      ColumnMeta::new(ColId::new(4), "c_u128", SqlType::Uint128),
      ColumnMeta::new(ColId::new(5), "c_vec", SqlType::Vector),
      ColumnMeta::new(ColId::new(6), "c_veca", SqlType::AnyArray).with_elem_type(SqlType::Vector),
    ],
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  };

  // Announcer emits both scalar and `_vector` array Type messages.
  let mut announcer = TypeAnnouncer::new();
  let announcements = announcer.announce_table(&table);
  assert!(announcements.iter().any(|m| matches!(
    m,
    PgOutputMsg::Type {
      typname: "_vector",
      ..
    }
  )));
  assert!(announcements.iter().any(|m| matches!(
    m,
    PgOutputMsg::Type {
      typname: "u128",
      ..
    }
  )));

  // Mixed binary mode: scalars encoded binary `'b'`, extension array encoded text `'t'`.
  let vec_arr =
    SqlArray::from_owned_slice(SqlType::Vector, &[OwnedDatum::Vector(vec![1.25, -2.5])]).unwrap();
  let vals = vec![
    (ColId::new(1), OwnedDatum::Int8(7)),
    (ColId::new(2), OwnedDatum::Int1(-9)),
    (ColId::new(3), OwnedDatum::Uint8(u64::MAX)),
    (ColId::new(4), OwnedDatum::Uint128(u128::MAX.into())),
    (ColId::new(5), OwnedDatum::Vector(vec![0.5, 1.5])),
    (ColId::new(6), OwnedDatum::Array(vec_arr.clone())),
  ];
  let mixed = encode_row_cell_li(&table, &vals, true).unwrap();
  assert!(matches!(mixed[4], Some((true, _))));
  assert!(matches!(mixed[5], Some((false, _))));
  let tuple = tuple_data_mixed(&mixed);
  assert!(matches!(tuple.col_li[4], TupleValue::Binary(_)));
  assert!(matches!(tuple.col_li[5], TupleValue::Text(_)));

  // Subscriber OID collision guard: swap dynamic OIDs matching OidMap::EXT_BASE!
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let mut state = InboundState::new(PgOutputVersion::V4);
    let mut sink = RecordingSink::default();
    let collided_u64_oid = OidMap::INT1; // collide with static i8 OID!
    let collided_veca_oid = OidMap::INT1_ARRAY; // collide with static _i8 OID!
    state
      .apply(
        &encode(&PgOutputMsg::Type {
          remote_oid: collided_u64_oid,
          nspname: "public",
          typname: "u64",
          stream_xid: None,
        }),
        &mut sink,
      )
      .await
      .unwrap();
    state
      .apply(
        &encode(&PgOutputMsg::Type {
          remote_oid: collided_veca_oid,
          nspname: "public",
          typname: "_vector",
          stream_xid: None,
        }),
        &mut sink,
      )
      .await
      .unwrap();
    let rel = PgOutputMsg::Relation {
      rel_id: 99,
      nspname: "public",
      relname: "ext_sync",
      replica_identity: b'f',
      col_li: vec![
        PgOutputColumn {
          flag: COLUMN_FLAG_PART_OF_KEY,
          name: "c_u64",
          data_type: collided_u64_oid,
          type_modifier: -1,
        },
        PgOutputColumn {
          flag: 0,
          name: "c_veca",
          data_type: collided_veca_oid,
          type_modifier: -1,
        },
      ],
      stream_xid: None,
    };
    state.apply(&encode(&rel), &mut sink).await.unwrap();
    let learned_rel = sink.relation.as_ref().unwrap();
    assert_eq!(learned_rel.col_li[0].sql_type, Some(SqlType::Uint8));
    assert_eq!(learned_rel.col_li[1].sql_type, Some(SqlType::AnyArray));
    assert_eq!(learned_rel.col_li[1].elem_type, Some(SqlType::Vector));

    let row = InboundRow {
      value_li: vec![
        Some(u64::MAX.to_be_bytes().to_vec()),
        Some(b"{\"[1.25,-2.5]\"}".to_vec()),
      ],
      binary_li: vec![true, false],
    };
    let mut oid_map = DynamicOidMap::new();
    oid_map.learn(collided_u64_oid, "u64");
    oid_map.learn(collided_veca_oid, "_vector");
    let decoded = decode_inbound_row(learned_rel, &row, &oid_map).unwrap();
    assert_eq!(decoded[0], OwnedDatum::Uint8(u64::MAX));
    assert_eq!(decoded[1], OwnedDatum::Array(vec_arr));
    let _ = &mut table;
  });
}

#[test]
fn parse_text_copy_line_decodes_octal_hex_and_standard_escapes() {
  // Tabs, newlines, octal `\101` ('A'), `\007` (BEL), and `\x4a` ('J') + literal backslash.
  let line = b"\\N\tabc\\tdef\\n\\101\\007\\x4a\\\\tail";
  let row = parse_text_copy_line(line, 2).expect("parse text copy line");
  assert_eq!(row.value_li[0], None);
  assert_eq!(
    row.value_li[1].as_deref(),
    Some(b"abc\tdef\nA\x07J\\tail".as_slice())
  );
  assert_eq!(row.binary_li, vec![false, false]);
  // Trailing non-octal digit after short octal escape `\01z` -> 0x01 followed by 'z'.
  let short_oct = parse_text_copy_line(b"\\01z", 1).expect("short octal");
  assert_eq!(short_oct.value_li[0].as_deref(), Some(b"\x01z".as_slice()));
}
