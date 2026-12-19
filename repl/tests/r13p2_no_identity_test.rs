//! r13p2: the decoder must validate a relation's replica identity for every
//! update and delete, including keyless-table frames that carry no TOAST
//! lookup, while keyless inserts remain valid.

use anydb_pg_proto::{
  COLUMN_FLAG_PART_OF_KEY, OldTuple, PgOutputColumn, PgOutputMsg, PgOutputVersion, TupleData,
  TupleValue,
};
use anydb_pg_repl::{InboundRelation, InboundRow, InboundSink, InboundState, Result};
use hio::MockRuntime;

#[derive(Default)]
struct CountingSink {
  insert_cnt: u32,
  update_cnt: u32,
  delete_cnt: u32,
}

impl InboundSink for CountingSink {
  async fn begin(&mut self, _txn_source: u64) -> Result<()> {
    Ok(())
  }

  async fn commit(&mut self, _end_lsn: u64) -> Result<()> {
    Ok(())
  }

  async fn abort(&mut self) -> Result<()> {
    Ok(())
  }

  async fn relation(&mut self, _relation: &InboundRelation) -> Result<()> {
    Ok(())
  }

  async fn insert(&mut self, _relation: &InboundRelation, _row: &InboundRow) -> Result<()> {
    self.insert_cnt += 1;
    Ok(())
  }

  async fn update(
    &mut self,
    _relation: &InboundRelation,
    _old: Option<&InboundRow>,
    _row: &InboundRow,
  ) -> Result<()> {
    self.update_cnt += 1;
    Ok(())
  }

  async fn delete(&mut self, _relation: &InboundRelation, _key: &InboundRow) -> Result<()> {
    self.delete_cnt += 1;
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
    Ok(None)
  }

  async fn set_session_replication_role(&mut self, _replica: bool) -> Result<()> {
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

fn row_txt<'a>(value_li: &[&'a str]) -> TupleData<'a> {
  TupleData {
    col_li: value_li
      .iter()
      .map(|value| TupleValue::Text(value.as_bytes()))
      .collect(),
  }
}

fn relation_frame(identity: u8, key: bool) -> Vec<u8> {
  let col = |name: &'static str| PgOutputColumn {
    flag: if key { COLUMN_FLAG_PART_OF_KEY } else { 0 },
    name,
    data_type: 20,
    type_modifier: -1,
  };
  encode(&PgOutputMsg::Relation {
    stream_xid: None,
    rel_id: 1323,
    nspname: "public",
    relname: "t",
    replica_identity: identity,
    col_li: vec![col("a"), col("b")],
  })
}

#[test]
fn zero_identity_update_and_delete_fail_before_sink_dispatch() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let mut state = InboundState::new(PgOutputVersion::V4);
    let mut sink = CountingSink::default();
    state
      .apply(&relation_frame(b'd', false), &mut sink)
      .await
      .expect("relation");

    let err = state
      .apply(
        &encode(&PgOutputMsg::Update {
          stream_xid: None,
          rel_id: 1323,
          old: None,
          tuple: row_txt(&["1", "10"]),
        }),
        &mut sink,
      )
      .await
      .expect_err("update without replica identity must fail");
    assert!(
      err.to_string().contains("no replica identity"),
      "unexpected rejection reason: {err}"
    );

    let err = state
      .apply(
        &encode(&PgOutputMsg::Delete {
          stream_xid: None,
          rel_id: 1323,
          old: OldTuple::Key(TupleData { col_li: Vec::new() }),
        }),
        &mut sink,
      )
      .await
      .expect_err("delete without replica identity must fail");
    assert!(
      err.to_string().contains("no replica identity"),
      "unexpected rejection reason: {err}"
    );
    assert_eq!(sink.update_cnt, 0);
    assert_eq!(sink.delete_cnt, 0);

    state
      .apply(
        &encode(&PgOutputMsg::Insert {
          stream_xid: None,
          rel_id: 1323,
          tuple: row_txt(&["1", "10"]),
        }),
        &mut sink,
      )
      .await
      .expect("keyless insert stays valid");
    assert_eq!(sink.insert_cnt, 1);
  });
}
