//! Subscriber-side policy and two-phase dispatch.

use core::str::FromStr;

use anydb_pg_net::Error as NetError;
use anydb_pg_proto::{PgOutputMsg, PgOutputVersion, ReplMsg, TupleData, TupleValue};
use anydb_pg_repl::{
  InboundRelation, InboundRow, InboundSink, InboundState, Result, SslMode, SubscriberCfg,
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
  assert!(SslMode::from_str("bogus").is_err());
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
  prepare_li: Vec<(u32, String)>,
  commit_li: Vec<(u32, String)>,
  rollback_li: Vec<(u32, String)>,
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

  async fn copy_row(&mut self, _raw: &[u8]) -> Result<()> {
    Ok(())
  }

  async fn set_session_replication_role(&mut self, _replica: bool) -> Result<()> {
    Ok(())
  }

  async fn prepare(&mut self, xid: u32, gid: &str) -> Result<()> {
    self.prepare_li.push((xid, gid.to_owned()));
    Ok(())
  }

  async fn commit_prepared(&mut self, xid: u32, gid: &str, _end_lsn: u64) -> Result<()> {
    self.commit_li.push((xid, gid.to_owned()));
    Ok(())
  }

  async fn rollback_prepared(&mut self, xid: u32, gid: &str, _end_lsn: u64) -> Result<()> {
    self.rollback_li.push((xid, gid.to_owned()));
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

#[test]
fn two_phase_message_reaches_the_sink() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let mut state = InboundState::new(PgOutputVersion::V4);
    let mut sink = TwoPhaseSink::default();
    state
      .apply(
        &encode(&PgOutputMsg::Prepare {
          flag: 0,
          prepare_lsn: 2,
          end_lsn: 3,
          prepare_time: 0,
          xid: 7,
          gid: "g1",
        }),
        &mut sink,
      )
      .await
      .expect("prepare");
    state
      .apply(
        &encode(&PgOutputMsg::CommitPrepared {
          flag: 0,
          commit_lsn: 4,
          end_lsn: 5,
          commit_time: 0,
          xid: 7,
          gid: "g1",
        }),
        &mut sink,
      )
      .await
      .expect("commit prepared");
    state
      .apply(
        &encode(&PgOutputMsg::RollbackPrepared {
          flag: 0,
          prepare_end_lsn: 6,
          rollback_end_lsn: 7,
          prepare_time: 0,
          rollback_time: 0,
          xid: 8,
          gid: "g2",
        }),
        &mut sink,
      )
      .await
      .expect("rollback prepared");
    assert_eq!(sink.prepare_li, vec![(7, "g1".into())]);
    assert_eq!(sink.commit_li, vec![(7, "g1".into())]);
    assert_eq!(sink.rollback_li, vec![(8, "g2".into())]);
    assert_eq!(state.applied_lsn(), 7);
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
