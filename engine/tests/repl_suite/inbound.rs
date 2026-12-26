use anydb_base::OrgId;
use anydb_pg_repl::LsnTsoCodec;

use super::*;
use crate::support;

#[test]
fn inbound_sink_applies_extension_scalars_and_arrays_text_and_binary_with_zero_echo() -> TestResult
{
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org.clone(), database.clone(), role).expect("auth lookup requires non-zero tenant and role ids").identity.clone();
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);

    run_sql(
      &mut session,
      "CREATE TABLE ext_sync (
         id int8 PRIMARY KEY,
         c_i8 i8,
         c_u8 u8,
         c_u16 u16,
         c_u32 u32,
         c_u64 u64,
         c_i128 i128,
         c_u128 u128,
         c_vec vector,
         a_i8 i8[],
         a_u64 u64[],
         a_i128 i128[],
         a_u128 u128[],
         a_vec vector[]
       )",
    )
    .await?;

    let mut sink = EmbedInboundSink::new(
      InboundSinkStorage { backend: engine.backend.clone() },
      Rc::clone(engine.probe().dir),
      OrgId::new(org.tenant_id),
      database.db_id,
      Rc::clone(engine.probe().auto_id),
    );
    let mut state = InboundState::new(PgOutputVersion::V4);

    // 1) Learn remote extension scalar + array OIDs via Type ('Y') messages.
    let type_li = [
      (40001_u32, "i8"),
      (40002, "u8"),
      (40003, "u16"),
      (40004, "u32"),
      (40005, "u64"),
      (40006, "i128"),
      (40007, "u128"),
      (40008, "vector"),
      (41001, "_i8"),
      (41005, "_u64"),
      (41006, "_i128"),
      (41007, "_u128"),
      (41008, "_vector"),
    ];
    for (oid, name) in type_li {
      state
        .apply(
          &push_pgoutput_frame(&PgOutputMsg::Type {
            stream_xid: None,
            remote_oid: oid,
            nspname: "public",
            typname: name,
          }),
          &mut sink,
        )
        .await?;
    }
    sink.set_oid_map(state.oid_map().clone());

    let rel_msg = PgOutputMsg::Relation {
      stream_xid: None,
      rel_id: 9999,
      nspname: "public",
      relname: "ext_sync",
      replica_identity: b'd',
      col_li: vec![
        PgOutputColumn { flag: COLUMN_FLAG_PART_OF_KEY, name: "id", data_type: 20, type_modifier: -1 },
        PgOutputColumn { flag: 0, name: "c_i8", data_type: 40001, type_modifier: -1 },
        PgOutputColumn { flag: 0, name: "c_u8", data_type: 40002, type_modifier: -1 },
        PgOutputColumn { flag: 0, name: "c_u16", data_type: 40003, type_modifier: -1 },
        PgOutputColumn { flag: 0, name: "c_u32", data_type: 40004, type_modifier: -1 },
        PgOutputColumn { flag: 0, name: "c_u64", data_type: 40005, type_modifier: -1 },
        PgOutputColumn { flag: 0, name: "c_i128", data_type: 40006, type_modifier: -1 },
        PgOutputColumn { flag: 0, name: "c_u128", data_type: 40007, type_modifier: -1 },
        PgOutputColumn { flag: 0, name: "c_vec", data_type: 40008, type_modifier: -1 },
        PgOutputColumn { flag: 0, name: "a_i8", data_type: 41001, type_modifier: -1 },
        PgOutputColumn { flag: 0, name: "a_u64", data_type: 41005, type_modifier: -1 },
        PgOutputColumn { flag: 0, name: "a_i128", data_type: 41006, type_modifier: -1 },
        PgOutputColumn { flag: 0, name: "a_u128", data_type: 41007, type_modifier: -1 },
        PgOutputColumn { flag: 0, name: "a_vec", data_type: 41008, type_modifier: -1 },
      ],
    };

    // 2) Transaction 1: text-mode insert.
    state
      .apply(
        &push_pgoutput_frame(&PgOutputMsg::Begin {
          final_lsn: 100,
          commit_time: 1,
          xid: 10,
        }),
        &mut sink,
      )
      .await?;
    state.apply(&push_pgoutput_frame(&rel_msg), &mut sink).await?;
    state
      .apply(
        &push_pgoutput_frame(&PgOutputMsg::Insert {
          stream_xid: None,
          rel_id: 9999,
          tuple: TupleData {
            col_li: vec![
              TupleValue::Text(b"1"),
              TupleValue::Text(b"-128"),
              TupleValue::Text(b"255"),
              TupleValue::Text(b"65535"),
              TupleValue::Text(b"4294967295"),
              TupleValue::Text(b"18446744073709551615"),
              TupleValue::Text(b"-170141183460469231731687303715884105728"),
              TupleValue::Text(b"340282366920938463463374607431768211455"),
              TupleValue::Text(b"[1.5,-2.25,0]"),
              TupleValue::Text(b"{-1,0,127}"),
              TupleValue::Text(b"{1,18446744073709551615}"),
              TupleValue::Text(b"{-170141183460469231731687303715884105728,42}"),
              TupleValue::Text(b"{0,340282366920938463463374607431768211455}"),
              TupleValue::Text(b"{\"[1,2]\",\"[3.5,-4]\"}"),
            ],
          },
        }),
        &mut sink,
      )
      .await?;
    state
      .apply(
        &push_pgoutput_frame(&PgOutputMsg::Commit {
          flag: 0,
          commit_lsn: 110,
          end_lsn: 120,
          commit_time: 2,
        }),
        &mut sink,
      )
      .await?;

    // 3) Transaction 2: binary scalars + text ext-arrays + update with TOAST 'u' + delete.
    let bin_id = 2_i64.to_be_bytes();
    let bin_u8 = [200_u8];
    let bin_u16 = 50000_u16.to_be_bytes();
    let bin_u32 = 3000000000_u32.to_be_bytes();
    let bin_u64 = 12345678901234567890_u64.to_be_bytes();
    let bin_i128 = (-98765432109876543210987654321_i128).to_be_bytes();
    let bin_u128 = 298765432109876543210987654321_u128.to_be_bytes();
    let mut bin_vec = Vec::new();
    bin_vec.extend_from_slice(&2_u16.to_be_bytes());
    bin_vec.extend_from_slice(&0_u16.to_be_bytes());
    bin_vec.extend_from_slice(&4.0_f32.to_be_bytes());
    bin_vec.extend_from_slice(&(-5.5_f32).to_be_bytes());

    state
      .apply(
        &push_pgoutput_frame(&PgOutputMsg::Begin {
          final_lsn: 200,
          commit_time: 3,
          xid: 11,
        }),
        &mut sink,
      )
      .await?;
    state
      .apply(
        &push_pgoutput_frame(&PgOutputMsg::Insert {
          stream_xid: None,
          rel_id: 9999,
          tuple: TupleData {
            col_li: vec![
              TupleValue::Binary(&bin_id),
              TupleValue::Binary(&[(-7_i8) as u8]),
              TupleValue::Binary(&bin_u8),
              TupleValue::Binary(&bin_u16),
              TupleValue::Binary(&bin_u32),
              TupleValue::Binary(&bin_u64),
              TupleValue::Binary(&bin_i128),
              TupleValue::Binary(&bin_u128),
              TupleValue::Binary(&bin_vec),
              TupleValue::Text(b"{10,-20}"),
              TupleValue::Text(b"{99}"),
              TupleValue::Text(b"{-99}"),
              TupleValue::Text(b"{777}"),
              TupleValue::Text(b"{\"[9,8]\"}"),
            ],
          },
        }),
        &mut sink,
      )
      .await?;
    // Update row 1 keeping c_vec and a_vec as Unchanged ('u')!
    state
      .apply(
        &push_pgoutput_frame(&PgOutputMsg::Update {
          stream_xid: None,
          rel_id: 9999,
          old: Some(OldTuple::Key(TupleData {
            col_li: vec![TupleValue::Text(b"1")],
          })),
          tuple: TupleData {
            col_li: vec![
              TupleValue::Text(b"1"),
              TupleValue::Text(b"-1"),
              TupleValue::Text(b"2"),
              TupleValue::Text(b"3"),
              TupleValue::Text(b"4"),
              TupleValue::Text(b"5"),
              TupleValue::Text(b"6"),
              TupleValue::Text(b"7"),
              TupleValue::Toast,
              TupleValue::Text(b"{1,2}"),
              TupleValue::Text(b"{3,4}"),
              TupleValue::Text(b"{5}"),
              TupleValue::Text(b"{6}"),
              TupleValue::Toast,
            ],
          },
        }),
        &mut sink,
      )
      .await?;
    state
      .apply(
        &push_pgoutput_frame(&PgOutputMsg::Commit {
          flag: 0,
          commit_lsn: 210,
          end_lsn: 220,
          commit_time: 4,
        }),
        &mut sink,
      )
      .await?;

    let rows = run_sql(
      &mut session,
      "SELECT id, c_i8::text, c_u8::text, c_u16::text, c_u32::text, c_u64::text, c_i128::text, c_u128::text, c_vec::text, a_u64::text, a_vec::text FROM ext_sync ORDER BY id",
    )
    .await?;
    assert_eq!(rows.len(), 2);
    // Row 1 updated values + preserved TOAST vector and vector[].
    assert_eq!(cell_txt(&rows[0], 0), "1");
    assert_eq!(cell_txt(&rows[0], 1), "-1");
    assert_eq!(cell_txt(&rows[0], 7), "7");
    assert_eq!(cell_txt(&rows[0], 8), "[1.5,-2.25,0.0]");
    assert_eq!(cell_txt(&rows[0], 9), "{3,4}");
    assert_eq!(cell_txt(&rows[0], 10), "{\"[1,2]\",\"[3.5,-4]\"}");
    // Row 2 binary scalar + ext array insert.
    assert_eq!(cell_txt(&rows[1], 0), "2");
    assert_eq!(cell_txt(&rows[1], 1), "-7");
    assert_eq!(cell_txt(&rows[1], 2), "200");
    assert_eq!(cell_txt(&rows[1], 3), "50000");
    assert_eq!(cell_txt(&rows[1], 4), "3000000000");
    assert_eq!(cell_txt(&rows[1], 5), "12345678901234567890");
    assert_eq!(cell_txt(&rows[1], 6), "-98765432109876543210987654321");
    assert_eq!(cell_txt(&rows[1], 7), "298765432109876543210987654321");
    assert_eq!(cell_txt(&rows[1], 8), "[4.0,-5.5]");
    assert_eq!(cell_txt(&rows[1], 10), "{\"[9,8]\"}");

    // 4) Delete row 1 with key-only tuple.
    state
      .apply(
        &push_pgoutput_frame(&PgOutputMsg::Begin {
          final_lsn: 300,
          commit_time: 5,
          xid: 12,
        }),
        &mut sink,
      )
      .await?;
    state
      .apply(
        &push_pgoutput_frame(&PgOutputMsg::Delete {
          stream_xid: None,
          rel_id: 9999,
          old: OldTuple::Key(TupleData {
            col_li: vec![TupleValue::Text(b"1")],
          }),
        }),
        &mut sink,
      )
      .await?;
    state
      .apply(
        &push_pgoutput_frame(&PgOutputMsg::Commit {
          flag: 0,
          commit_lsn: 310,
          end_lsn: 320,
          commit_time: 6,
        }),
        &mut sink,
      )
      .await?;

    let left = run_sql(&mut session, "SELECT count(*) FROM ext_sync").await?;
    assert_eq!(cell_txt(&left[0], 0), "1");

    // 5) Outbound CDC stream with Origin::None must emit ZERO data frames for REPL_INBOUND_SOURCE writes!
    let repl_backend = engine.repl_backend_with::<BackgroundCdcFeed>(
      org.tenant_id,
      database.db_id.get(),
    );
    let cfg = ReplConfig::new(OrgId::new(org.tenant_id), database.db_id, "acme_db");
    let mut slot = SlotState::try_new("slot_loop_check", "pgoutput", LsnTsoCodec::commit_lsn(2))?;
    let now_ms = anydb_base::tso_physical_ms(repl_backend.current_tso().await?);
    slot.acquire(cfg.owner_id, now_ms, cfg.lease_ttl_ms)?;
    repl_backend
      .put(
        &slot_key(org.tenant_id, database.db_id.get(), "slot_loop_check"),
        &slot.encode()?,
      )
      .await?;
    let setup = StreamSetup {
      version: PgOutputVersion::V4,
      origin: Origin::None,
      publication_oid_li: None,
      binary: false,
      streaming: StreamingMode::Off,
      two_phase: false,
      logical_message: false,
      start_lsn: 0,
    };
    let mut stream = PgReplStream::new(
      repl_backend,
      cfg,
      slot,
      setup,
    );
    let abort_src = AbortSource::new();
    let abort = abort_src.token();
    while let Some(frame) = stream
      .next_frame(&abort)
      .await
      .map_err(|d| format!("{} ({})", d.message, d.sqlstate))?
    {
      if let ReplFrame::CopyData(raw) = frame
        && let ReplMsg::XLogData { data, .. } = ReplMsg::parse(raw)?
      {
        let parsed = PgOutputMsg::parse(PgOutputVersion::V4, data)?;
        assert!(
          !matches!(
            parsed,
            PgOutputMsg::Insert { .. } | PgOutputMsg::Update { .. } | PgOutputMsg::Delete { .. }
          ),
          "unexpected echo of REPL_INBOUND_SOURCE write: {parsed:?}"
        );
      }
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn inbound_composite_pk_missing_or_null_part_is_a_hook_error() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org.clone(), database.clone(), role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity
      .clone();
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
    run_sql(
      &mut session,
      "CREATE TABLE repl_comp (k1 int4, k2 int4, v text, PRIMARY KEY (k1, k2))",
    )
    .await?;

    let mut sink = EmbedInboundSink::new(
      InboundSinkStorage {
        backend: engine.backend.clone(),
      },
      Rc::clone(engine.probe().dir),
      OrgId::new(org.tenant_id),
      database.db_id,
      Rc::clone(engine.probe().auto_id),
    );
    let mut state = InboundState::new(PgOutputVersion::V4);
    state
      .apply(
        &push_pgoutput_frame(&PgOutputMsg::Begin {
          final_lsn: 100,
          commit_time: 1,
          xid: 30,
        }),
        &mut sink,
      )
      .await?;
    // Only the leading primary-key column is published as a key column, so a
    // key-only delete cannot address the trailing component.
    state
      .apply(
        &push_pgoutput_frame(&PgOutputMsg::Relation {
          stream_xid: None,
          rel_id: 52,
          nspname: "public",
          relname: "repl_comp",
          replica_identity: b'd',
          col_li: vec![
            PgOutputColumn {
              flag: COLUMN_FLAG_PART_OF_KEY,
              name: "k1",
              data_type: 23,
              type_modifier: -1,
            },
            PgOutputColumn {
              flag: 0,
              name: "k2",
              data_type: 23,
              type_modifier: -1,
            },
            PgOutputColumn {
              flag: 0,
              name: "v",
              data_type: 25,
              type_modifier: -1,
            },
          ],
        }),
        &mut sink,
      )
      .await?;

    // A NULL key component must never be replaced by a single-column handle.
    let null_err = state
      .apply(
        &push_pgoutput_frame(&PgOutputMsg::Insert {
          stream_xid: None,
          rel_id: 52,
          tuple: TupleData {
            col_li: vec![
              TupleValue::Text(b"1"),
              TupleValue::Null,
              TupleValue::Text(b"x"),
            ],
          },
        }),
        &mut sink,
      )
      .await
      .expect_err("a NULL composite key component must fail");
    assert!(
      null_err
        .to_string()
        .contains("cannot be encoded into a row handle"),
      "unexpected error: {null_err}"
    );

    state
      .apply(
        &push_pgoutput_frame(&PgOutputMsg::Insert {
          stream_xid: None,
          rel_id: 52,
          tuple: TupleData {
            col_li: vec![
              TupleValue::Text(b"1"),
              TupleValue::Text(b"2"),
              TupleValue::Text(b"ok"),
            ],
          },
        }),
        &mut sink,
      )
      .await?;

    // The relation does not publish the trailing primary-key column as an
    // identity column, so a key-only delete is rejected before lookup.
    let missing_err = state
      .apply(
        &push_pgoutput_frame(&PgOutputMsg::Delete {
          stream_xid: None,
          rel_id: 52,
          old: OldTuple::Key(TupleData {
            col_li: vec![TupleValue::Text(b"1")],
          }),
        }),
        &mut sink,
      )
      .await
      .expect_err("a partial composite key must fail");
    assert!(
      missing_err
        .to_string()
        .contains("replication identity mismatch"),
      "unexpected error: {missing_err}"
    );
    Ok(())
  })
}

#[test]
fn inbound_null_first_column_allocates_synthetic_row_handle() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org.clone(), database.clone(), role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity
      .clone();
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
    run_sql(&mut session, "CREATE TABLE repl_nopk (id int8, v text)").await?;

    let mut sink = EmbedInboundSink::new(
      InboundSinkStorage {
        backend: engine.backend.clone(),
      },
      Rc::clone(engine.probe().dir),
      OrgId::new(org.tenant_id),
      database.db_id,
      Rc::clone(engine.probe().auto_id),
    )
    .with_trigger_host(Rc::clone(&engine), auth);
    let mut state = InboundState::new(PgOutputVersion::V4);
    state
      .apply(
        &push_pgoutput_frame(&PgOutputMsg::Begin {
          final_lsn: 100,
          commit_time: 1,
          xid: 20,
        }),
        &mut sink,
      )
      .await?;
    state
      .apply(
        &push_pgoutput_frame(&PgOutputMsg::Relation {
          stream_xid: None,
          rel_id: 41,
          nspname: "public",
          relname: "repl_nopk",
          replica_identity: b'd',
          col_li: vec![
            PgOutputColumn {
              flag: 0,
              name: "id",
              data_type: 20,
              type_modifier: -1,
            },
            PgOutputColumn {
              flag: 0,
              name: "v",
              data_type: 25,
              type_modifier: -1,
            },
          ],
        }),
        &mut sink,
      )
      .await?;
    // A primary-key-less insert allocates a synthetic physical handle; a NULL
    // first column is ordinary data rather than a key.
    state
      .apply(
        &push_pgoutput_frame(&PgOutputMsg::Insert {
          stream_xid: None,
          rel_id: 41,
          tuple: TupleData {
            col_li: vec![TupleValue::Null, TupleValue::Text(b"ok")],
          },
        }),
        &mut sink,
      )
      .await?;
    state
      .apply(
        &push_pgoutput_frame(&PgOutputMsg::Commit {
          flag: 0,
          commit_lsn: 100,
          end_lsn: 100,
          commit_time: 1,
        }),
        &mut sink,
      )
      .await?;
    let rows = run_sql(
      &mut session,
      "SELECT count(*), count(*) FILTER (WHERE id IS NULL) FROM repl_nopk",
    )
    .await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0].as_deref(), Some(b"1".as_slice()));
    assert_eq!(rows[0][1].as_deref(), Some(b"1".as_slice()));
    Ok(())
  })
}
