//! Subscriber-side policy and two-phase dispatch.

use core::str::FromStr;

use anydb_pg_net::Error as NetError;
use anydb_pg_proto::{OldTuple, PgOutputMsg, PgOutputVersion, ReplMsg, TupleData, TupleValue};
use anydb_pg_repl::{
  Error, InboundRelation, InboundRow, InboundSink, InboundState, Result, SslMode, SubscriberCfg,
  standby_status,
};
use hio::MockRuntime;

#[test]
fn ssl_mode_parsing_and_policy() {
  for mode in [
    SslMode::Disable,
    SslMode::Allow,
    SslMode::Prefer,
    SslMode::Require,
    SslMode::VerifyCa,
    SslMode::VerifyFull,
  ] {
    assert_eq!(SslMode::from_str(mode.as_str()).expect("round trip"), mode);
  }
  assert!(!SslMode::Disable.allows_plaintext());
  assert!(SslMode::Allow.allows_plaintext());
  assert!(SslMode::Prefer.allows_plaintext());
  assert!(SslMode::Require.requires_tls());
  assert!(SslMode::VerifyFull.requires_tls());
  let err = SslMode::from_str("bogus").expect_err("unknown sslmode rejected");
  assert!(
    matches!(&err, Error::Syntax(msg) if msg.contains("bogus")),
    "expected Syntax containing bogus, got {err:?}"
  );
}

#[test]
fn subscriber_config_defaults_to_pgoutput_v4() {
  let cfg = SubscriberCfg::new("publisher", 5432, "repl", "app", "secret", "slot_a");
  assert_eq!(cfg.proto_version, PgOutputVersion::V4);
  assert_eq!(cfg.slot_name, "slot_a");
  assert_eq!(cfg.ssl_mode, SslMode::Prefer);
  assert!(cfg.publication_li.is_empty());
}

#[derive(Default)]
struct TwoPhaseSink {
  begin_cnt: u32,
  commit_cnt: u32,
  abort_cnt: u32,
}

impl InboundSink for TwoPhaseSink {
  async fn begin(&mut self, _txn_source: u64) -> Result<()> {
    self.begin_cnt += 1;
    Ok(())
  }

  async fn commit(&mut self, _end_lsn: u64) -> Result<()> {
    self.commit_cnt += 1;
    Ok(())
  }

  async fn abort(&mut self) -> Result<()> {
    self.abort_cnt += 1;
    Ok(())
  }

  async fn relation(&mut self, _relation: &InboundRelation) -> Result<()> {
    Ok(())
  }

  async fn insert(&mut self, _relation: &InboundRelation, _row: &InboundRow) -> Result<()> {
    Ok(())
  }

  async fn update(
    &mut self,
    _relation: &InboundRelation,
    _old: Option<&InboundRow>,
    _row: &InboundRow,
  ) -> Result<()> {
    Ok(())
  }

  async fn delete(&mut self, _relation: &InboundRelation, _key: &InboundRow) -> Result<()> {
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

fn prepared_frame_li() -> Vec<(&'static str, Vec<u8>)> {
  vec![
    (
      "BeginPrepare",
      encode(&PgOutputMsg::BeginPrepare {
        final_lsn: 100,
        end_lsn: 101,
        prepare_time: 1,
        xid: 7,
        gid: "g1",
      }),
    ),
    (
      "Prepare",
      encode(&PgOutputMsg::Prepare {
        flag: 0,
        prepare_lsn: 102,
        end_lsn: 103,
        prepare_time: 2,
        xid: 7,
        gid: "g1",
      }),
    ),
    (
      "StreamPrepare",
      encode(&PgOutputMsg::StreamPrepare {
        flag: 0,
        prepare_lsn: 104,
        end_lsn: 105,
        prepare_time: 3,
        xid: 7,
        gid: "g1",
      }),
    ),
    (
      "CommitPrepared",
      encode(&PgOutputMsg::CommitPrepared {
        flag: 0,
        commit_lsn: 106,
        end_lsn: 107,
        commit_time: 4,
        xid: 7,
        gid: "g1",
      }),
    ),
    (
      "RollbackPrepared",
      encode(&PgOutputMsg::RollbackPrepared {
        flag: 0,
        prepare_end_lsn: 108,
        rollback_end_lsn: 109,
        prepare_time: 5,
        rollback_time: 6,
        xid: 8,
        gid: "g2",
      }),
    ),
  ]
}

#[test]
fn unnegotiated_prepared_messages_fail_when_idle_and_mid_txn() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    // Idle stream: all five prepared messages fail without advancing LSN or
    // touching the sink.
    let mut state = InboundState::with_applied_lsn(PgOutputVersion::V4, 10);
    let mut sink = TwoPhaseSink::default();
    for (kind, frame) in prepared_frame_li() {
      let err = state
        .apply(&frame, &mut sink)
        .await
        .expect_err("unnegotiated prepared message must fail when idle");
      assert!(
        matches!(err, Error::Protocol(ref msg) if msg.contains(kind)),
        "expected protocol error naming {kind}, got {err}"
      );
      assert_eq!(state.applied_lsn(), 10);
      assert_eq!(sink.begin_cnt, 0);
      assert_eq!(sink.commit_cnt, 0);
      assert_eq!(sink.abort_cnt, 0);
    }

    // Open ordinary transaction: all five prepared messages fail without
    // advancing LSN or altering transaction counters, and the subsequent commit
    // still advances applied_lsn.
    state
      .apply(
        &encode(&PgOutputMsg::Begin {
          final_lsn: 20,
          commit_time: 10,
          xid: 42,
        }),
        &mut sink,
      )
      .await
      .expect("begin");
    for (kind, frame) in prepared_frame_li() {
      let err = state
        .apply(&frame, &mut sink)
        .await
        .expect_err("unnegotiated prepared message must fail mid-transaction");
      assert!(
        matches!(err, Error::Protocol(ref msg) if msg.contains(kind)),
        "expected protocol error naming {kind}, got {err}"
      );
      assert_eq!(state.applied_lsn(), 10);
      assert_eq!(sink.begin_cnt, 1);
      assert_eq!(sink.commit_cnt, 0);
      assert_eq!(sink.abort_cnt, 0);
    }
    state
      .apply(
        &encode(&PgOutputMsg::Commit {
          flag: 0,
          commit_lsn: 20,
          end_lsn: 21,
          commit_time: 11,
        }),
        &mut sink,
      )
      .await
      .expect("ordinary commit");
    assert_eq!(sink.commit_cnt, 1);
    assert_eq!(state.applied_lsn(), 21);
  });
}

#[test]
fn streaming_commit_advances_the_applied_position() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let mut state = InboundState::new(PgOutputVersion::V4);
    let mut sink = TwoPhaseSink::default();
    state
      .apply(
        &encode(&PgOutputMsg::StreamStart {
          xid: 1,
          first_seg: 1,
        }),
        &mut sink,
      )
      .await
      .expect("stream start");
    state
      .apply(
        &encode(&PgOutputMsg::StreamCommit {
          xid: 1,
          flag: 0,
          commit_lsn: 10,
          end_lsn: 11,
          commit_time: 0,
        }),
        &mut sink,
      )
      .await
      .expect("stream commit");
    state
      .apply(
        &encode(&PgOutputMsg::StreamStart {
          xid: 2,
          first_seg: 1,
        }),
        &mut sink,
      )
      .await
      .expect("stream start 2");
    state
      .apply(
        &encode(&PgOutputMsg::StreamAbort {
          xid: 2,
          subxid: 2,
          abort_lsn: Some(12),
          abort_time: Some(0),
        }),
        &mut sink,
      )
      .await
      .expect("stream abort");
    assert_eq!(sink.abort_cnt, 1);
    assert_eq!(state.applied_lsn(), 11);
  });
}

#[test]
fn multi_segment_streamed_transaction_stays_open() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let mut state = InboundState::new(PgOutputVersion::V4);
    let mut sink = TwoPhaseSink::default();
    // Two segments of the same transaction: the first `StreamStart` opens the
    // sink transaction, `StreamStop` only ends the segment.
    for first_seg in [1, 0] {
      state
        .apply(
          &encode(&PgOutputMsg::StreamStart { xid: 7, first_seg }),
          &mut sink,
        )
        .await
        .expect("stream start");
      state
        .apply(&encode(&PgOutputMsg::StreamStop), &mut sink)
        .await
        .expect("stream stop");
    }
    assert_eq!(sink.begin_cnt, 1, "one transaction across both segments");
    assert_eq!(sink.commit_cnt, 0, "the segment end must not commit");
    state
      .apply(
        &encode(&PgOutputMsg::StreamCommit {
          xid: 7,
          flag: 0,
          commit_lsn: 20,
          end_lsn: 21,
          commit_time: 0,
        }),
        &mut sink,
      )
      .await
      .expect("stream commit");
    assert_eq!(sink.commit_cnt, 1);
    assert_eq!(state.applied_lsn(), 21);
  });
}

#[test]
fn subtransaction_stream_abort_is_rejected() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let mut state = InboundState::new(PgOutputVersion::V4);
    let mut sink = TwoPhaseSink::default();
    state
      .apply(
        &encode(&PgOutputMsg::StreamStart {
          xid: 7,
          first_seg: 1,
        }),
        &mut sink,
      )
      .await
      .expect("stream start");
    // A subtransaction abort cannot be rolled back through this sink, so the
    // stream must fail instead of committing the rolled-back rows.
    let err = state
      .apply(
        &encode(&PgOutputMsg::StreamAbort {
          xid: 7,
          subxid: 8,
          abort_lsn: Some(30),
          abort_time: Some(0),
        }),
        &mut sink,
      )
      .await
      .expect_err("subtransaction abort must fail");
    assert!(err.to_string().contains("subtransaction"));
    assert_eq!(sink.abort_cnt, 0);
  });
}

#[test]
fn mid_transaction_keepalive_does_not_advance_flush_lsn() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let mut state = InboundState::with_applied_lsn(PgOutputVersion::V4, 10);
    let mut sink = TwoPhaseSink::default();
    state
      .apply(
        &encode(&PgOutputMsg::Begin {
          final_lsn: 99,
          commit_time: 0,
          xid: 1,
        }),
        &mut sink,
      )
      .await
      .expect("begin");
    // A keepalive may advertise `wal_end` 99 while the transaction is open;
    // only the applied position is acknowledged.
    let message = standby_status(state.applied_lsn(), 0);
    let ReplMsg::StandbyStatusUpdate {
      write_lsn,
      flush_lsn,
      apply_lsn,
      ..
    } = message
    else {
      panic!("expected standby status");
    };
    assert_eq!(write_lsn, 10);
    assert_eq!(flush_lsn, 10);
    assert_eq!(apply_lsn, 10);
  });
}

#[test]
fn allow_mode_retries_a_rejected_plaintext_dial_with_tls() {
  let mut cfg = SubscriberCfg::new("publisher", 5432, "repl", "app", "secret", "slot_a");
  cfg.ssl_mode = SslMode::Allow;
  assert_eq!(cfg.tls_retry_use_tls(&NetError::TlsRequired), Some(true));
  assert_eq!(
    cfg.tls_retry_use_tls(&NetError::ReplRejected("SSL connection is required".into())),
    Some(true)
  );
  assert_eq!(
    cfg.tls_retry_use_tls(&NetError::ReplRejected(
      "password authentication failed".into()
    )),
    None
  );
  cfg.ssl_mode = SslMode::Prefer;
  // Without a connector the first dial was already plaintext, so a plaintext
  // retry would only repeat the same rejection.
  assert_eq!(cfg.tls_retry_use_tls(&NetError::TlsRequired), None);
  cfg.ssl_mode = SslMode::Disable;
  assert_eq!(cfg.tls_retry_use_tls(&NetError::TlsRequired), None);
  cfg.ssl_mode = SslMode::Allow;
  assert_eq!(cfg.tls_retry_use_tls(&NetError::IdleTimeout), None);
}

#[test]
fn inbound_state_can_resume_from_a_persisted_position() {
  let mut state = InboundState::with_applied_lsn(PgOutputVersion::V4, 41);
  assert_eq!(state.applied_lsn(), 41);
  state.set_applied_lsn(42);
  assert_eq!(state.applied_lsn(), 42);
}

#[test]
fn interleaved_begin_inside_open_stream_is_rejected() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let mut state = InboundState::with_applied_lsn(PgOutputVersion::V4, 5);
    let mut sink = TwoPhaseSink::default();
    let relation = PgOutputMsg::Relation {
      stream_xid: None,
      rel_id: 1,
      nspname: "public",
      relname: "t",
      replica_identity: b'd',
      col_li: vec![anydb_pg_proto::PgOutputColumn {
        flag: anydb_pg_proto::COLUMN_FLAG_PART_OF_KEY,
        name: "id",
        data_type: 20,
        type_modifier: -1,
      }],
    };
    state
      .apply(&encode(&relation), &mut sink)
      .await
      .expect("relation");
    state
      .apply(
        &encode(&PgOutputMsg::StreamStart {
          xid: 10,
          first_seg: 1,
        }),
        &mut sink,
      )
      .await
      .expect("stream start");
    state
      .apply(
        &encode(&PgOutputMsg::Insert {
          stream_xid: Some(10),
          rel_id: 1,
          tuple: TupleData {
            col_li: vec![TupleValue::Text(b"1")],
          },
        }),
        &mut sink,
      )
      .await
      .expect("insert");
    state
      .apply(&encode(&PgOutputMsg::StreamStop), &mut sink)
      .await
      .expect("stream stop");
    let err = state
      .apply(
        &encode(&PgOutputMsg::Begin {
          final_lsn: 100,
          commit_time: 0,
          xid: 11,
        }),
        &mut sink,
      )
      .await
      .expect_err("interleaved Begin must fail");
    assert!(err.to_string().contains("stream"));
    assert_eq!(sink.begin_cnt, 1);
    assert_eq!(sink.abort_cnt, 0);
    assert_eq!(state.applied_lsn(), 5);
  });
}

#[derive(Default)]
struct FilterProbeSink {
  relation_li: Vec<String>,
  insert_cnt: u32,
  update_cnt: u32,
  delete_cnt: u32,
  truncate_li: Vec<Vec<u32>>,
}

impl InboundSink for FilterProbeSink {
  async fn begin(&mut self, _txn_source: u64) -> Result<()> {
    Ok(())
  }

  async fn commit(&mut self, _end_lsn: u64) -> Result<()> {
    Ok(())
  }

  async fn abort(&mut self) -> Result<()> {
    Ok(())
  }

  async fn relation(&mut self, relation: &InboundRelation) -> Result<()> {
    self
      .relation_li
      .push(format!("{}.{}", relation.nspname, relation.relname));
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

  async fn truncate(&mut self, rel_id_li: &[u32], _option: u8) -> Result<()> {
    self.truncate_li.push(rel_id_li.to_vec());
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

#[test]
fn subscription_filter_skips_unsubscribed_tables_and_recovers_on_resubscribe() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let mut state = InboundState::with_subscribed_tables(PgOutputVersion::V4, &["public.keep_t"]);
    let mut sink = FilterProbeSink::default();

    let key_col = vec![anydb_pg_proto::PgOutputColumn {
      flag: anydb_pg_proto::COLUMN_FLAG_PART_OF_KEY,
      name: "id",
      data_type: 20,
      type_modifier: -1,
    }];
    state
      .apply(
        &encode(&PgOutputMsg::Relation {
          stream_xid: None,
          rel_id: 10,
          nspname: "public",
          relname: "drop_t",
          replica_identity: b'd',
          col_li: key_col.clone(),
        }),
        &mut sink,
      )
      .await
      .expect("drop relation");
    state
      .apply(
        &encode(&PgOutputMsg::Relation {
          stream_xid: None,
          rel_id: 20,
          nspname: "public",
          relname: "keep_t",
          replica_identity: b'd',
          col_li: key_col,
        }),
        &mut sink,
      )
      .await
      .expect("keep relation");

    assert!(state.relation(10).is_none());
    assert!(state.relation(20).is_some());

    // Events targeting filtered `drop_t` (rel_id 10) must fast-skip without decoding or invoking sink.
    state
      .apply(
        &encode(&PgOutputMsg::Insert {
          stream_xid: None,
          rel_id: 10,
          tuple: TupleData {
            col_li: vec![TupleValue::Text(b"999")],
          },
        }),
        &mut sink,
      )
      .await
      .expect("skip insert");
    state
      .apply(
        &encode(&PgOutputMsg::Update {
          stream_xid: None,
          rel_id: 10,
          old: None,
          tuple: TupleData {
            col_li: vec![TupleValue::Text(b"999")],
          },
        }),
        &mut sink,
      )
      .await
      .expect("skip update");
    state
      .apply(
        &encode(&PgOutputMsg::Delete {
          stream_xid: None,
          rel_id: 10,
          old: OldTuple::Key(TupleData {
            col_li: vec![TupleValue::Text(b"999")],
          }),
        }),
        &mut sink,
      )
      .await
      .expect("skip delete");

    // Events targeting subscribed `keep_t` (rel_id 20) still flow through.
    state
      .apply(
        &encode(&PgOutputMsg::Insert {
          stream_xid: None,
          rel_id: 20,
          tuple: TupleData {
            col_li: vec![TupleValue::Text(b"42")],
          },
        }),
        &mut sink,
      )
      .await
      .expect("apply keep insert");
    state
      .apply(
        &encode(&PgOutputMsg::Truncate {
          stream_xid: None,
          opt: 0,
          rel_id_li: vec![10, 20],
        }),
        &mut sink,
      )
      .await
      .expect("truncate filtered");

    assert_eq!(sink.relation_li, vec![String::from("public.keep_t")]);
    assert_eq!(sink.insert_cnt, 1);
    assert_eq!(sink.update_cnt, 0);
    assert_eq!(sink.delete_cnt, 0);
    assert_eq!(sink.truncate_li, vec![vec![20]]);

    // Large batch of unsubscribed relations skips and unskips without quadratic rebuilds.
    let key_col = vec![anydb_pg_proto::PgOutputColumn {
      flag: anydb_pg_proto::COLUMN_FLAG_PART_OF_KEY,
      name: "id",
      data_type: 20,
      type_modifier: -1,
    }];
    for idx in 100_u32..300 {
      state
        .apply(
          &encode(&PgOutputMsg::Relation {
            stream_xid: None,
            rel_id: idx,
            nspname: "public",
            relname: "drop_bulk",
            replica_identity: b'd',
            col_li: key_col.clone(),
          }),
          &mut sink,
        )
        .await
        .expect("bulk drop relation");
      assert!(state.relation(idx).is_none());
    }

    // Replacing a skipped rel_id with a subscribed table unmarks it in O(1) without resetting filter.
    state
      .apply(
        &encode(&PgOutputMsg::Relation {
          stream_xid: None,
          rel_id: 101,
          nspname: "public",
          relname: "keep_t",
          replica_identity: b'd',
          col_li: key_col.clone(),
        }),
        &mut sink,
      )
      .await
      .expect("unmark_skipped relation");
    assert!(state.relation(101).is_some());
    state
      .apply(
        &encode(&PgOutputMsg::Insert {
          stream_xid: None,
          rel_id: 101,
          tuple: TupleData {
            col_li: vec![TupleValue::Text(b"55")],
          },
        }),
        &mut sink,
      )
      .await
      .expect("insert after unmark_skipped");

    // Resubscribing and re-announcing a previously skipped relation clears its skip status.
    state.set_subscribed_tables(&["public.keep_t", "public.drop_t"]);
    state
      .apply(
        &encode(&PgOutputMsg::Relation {
          stream_xid: None,
          rel_id: 10,
          nspname: "public",
          relname: "drop_t",
          replica_identity: b'd',
          col_li: key_col,
        }),
        &mut sink,
      )
      .await
      .expect("resubscribe drop_t relation");
    assert!(state.relation(10).is_some());

    state
      .apply(
        &encode(&PgOutputMsg::Insert {
          stream_xid: None,
          rel_id: 10,
          tuple: TupleData {
            col_li: vec![TupleValue::Text(b"77")],
          },
        }),
        &mut sink,
      )
      .await
      .expect("insert after resubscribe");
    assert_eq!(
      sink.relation_li,
      vec![
        String::from("public.keep_t"),
        String::from("public.keep_t"),
        String::from("public.drop_t"),
      ]
    );
    assert_eq!(sink.insert_cnt, 3);
  });
}
