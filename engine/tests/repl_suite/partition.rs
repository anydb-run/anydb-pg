use std::io;

use anydb_base::OrgId;

use super::{
  copy_publisher::{CopyColumn, CopyPublisher, copy_initial_table, text_copy_frames},
  *,
};
use crate::support;

#[hio::test]
async fn inbound_sink_routes_partitions_maintains_gin_and_applies_copy_rows() -> io::Result<()> {
  let body: TestResult = async {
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
      "CREATE TABLE p_docs (id int8 PRIMARY KEY, body text) PARTITION BY RANGE (id)",
    )
    .await?;
    run_sql(
      &mut session,
      "CREATE TABLE p_docs_lo PARTITION OF p_docs FOR VALUES FROM (1) TO (100)",
    )
    .await?;
    run_sql(
      &mut session,
      "CREATE TABLE p_docs_hi PARTITION OF p_docs FOR VALUES FROM (100) TO (200)",
    )
    .await?;
    run_sql(
      &mut session,
      "CREATE INDEX p_docs_gin ON p_docs USING gin (body)",
    )
    .await?;

    let (parent_id, body_col_id) = {
      let dir = engine.probe().dir.borrow();
      let embed = dir
        .table(OrgId::new(org.tenant_id), database.db_id, "p_docs")
        .ok_or("missing parent table")?;
      let body_id = embed
        .meta
        .column_li
        .iter()
        .find(|c| c.name.as_str() == "body")
        .map(|c| c.col_id)
        .unwrap_or(ColId::new(2));
      (embed.meta.table_id.get(), body_id)
    };

    let rel = InboundRelation {
      rel_id: 99,
      nspname: String::from("public"),
      relname: String::from("p_docs"),
      replica_identity: b'd',
      col_li: vec![
        InboundColumn {
          name: String::from("id"),
          flag: COLUMN_FLAG_PART_OF_KEY,
          remote_oid: 20,
          type_modifier: -1,
          sql_type: Some(SqlType::Int8),
          elem_type: None,
        },
        InboundColumn {
          name: String::from("body"),
          flag: 0,
          remote_oid: 25,
          type_modifier: -1,
          sql_type: Some(SqlType::Text),
          elem_type: None,
        },
      ],
    };

    let mut sink = EmbedInboundSink::new(
      InboundSinkStorage {
        backend: engine.backend.clone(),
      },
      Rc::clone(engine.probe().dir),
      OrgId::new(org.tenant_id),
      database.db_id,
      Rc::clone(engine.probe().auto_id),
    )
    .with_tier2(engine.tier2.clone_repl_handle());

    let applied = copy_initial_table(
      &mut sink,
      CopyPublisher {
        rel_id: rel.rel_id,
        schema: String::from("public"),
        table: String::from("p_docs"),
        replica_identity: b'd',
        col_li: vec![
          CopyColumn::new(1, "id", 20, true),
          CopyColumn::new(2, "body", 25, false),
        ],
        dynamic_li: Vec::new(),
        binary: false,
        frames: text_copy_frames(&[b"5\thello\\tworld\\n", b"part1\n150\t\\N\n"]),
      },
    )
    .await?;
    assert_eq!(applied, 2);

    let lo_row_li = run_sql(&mut session, "SELECT id, body FROM p_docs_lo ORDER BY id").await?;
    assert_eq!(
      lo_row_li,
      vec![vec![
        Some(b"5".to_vec()),
        Some(b"hello\tworld\npart1".to_vec())
      ]]
    );
    let hi_row_li = run_sql(&mut session, "SELECT id, body FROM p_docs_hi ORDER BY id").await?;
    assert_eq!(hi_row_li, vec![vec![Some(b"150".to_vec()), None]]);

    let q_hello = TsQuery::parse("hello")?;
    let hit_before_li = gin_hit_li(&engine, parent_id, body_col_id, &q_hello).await?;
    assert_eq!(hit_before_li.len(), 1);

    // Update row 5 -> 155 across partitions and refresh GIN tokens.
    let old_5 = InboundRow {
      value_li: vec![Some(b"5".to_vec())],
      binary_li: vec![false],
    };
    let new_155 = InboundRow {
      value_li: vec![Some(b"155".to_vec()), Some(b"moved_token".to_vec())],
      binary_li: vec![false, false],
    };
    sink.begin(42).await?;
    sink.update(&rel, Some(&old_5), &new_155).await?;
    sink.commit(0).await?;

    let lo_after = run_sql(&mut session, "SELECT count(*) FROM p_docs_lo").await?;
    assert_eq!(cell_txt(&lo_after[0], 0), "0");
    let hi_after = run_sql(&mut session, "SELECT id, body FROM p_docs_hi ORDER BY id").await?;
    assert_eq!(
      hi_after,
      vec![
        vec![Some(b"150".to_vec()), None],
        vec![Some(b"155".to_vec()), Some(b"moved_token".to_vec())],
      ]
    );
    assert!(
      gin_hit_li(&engine, parent_id, body_col_id, &q_hello)
        .await?
        .is_empty()
    );
    let q_moved = TsQuery::parse("moved_token")?;
    let hit_moved_li = gin_hit_li(&engine, parent_id, body_col_id, &q_moved).await?;
    assert_eq!(hit_moved_li.len(), 1);
    assert_ne!(hit_moved_li, hit_before_li);

    // Delete 150 and truncate parent clearing remaining leaf rows & GIN.
    let key_150 = InboundRow {
      value_li: vec![Some(b"150".to_vec())],
      binary_li: vec![false],
    };
    sink.begin(42).await?;
    sink.delete(&rel, &key_150).await?;
    sink.truncate(&[99], 0).await?;
    sink.commit(0).await?;

    let hi_final = run_sql(&mut session, "SELECT count(*) FROM p_docs_hi").await?;
    assert_eq!(cell_txt(&hi_final[0], 0), "0");
    assert!(
      gin_hit_li(&engine, parent_id, body_col_id, &q_moved)
        .await?
        .is_empty()
    );
    Ok::<(), Box<dyn error::Error>>(())
  }
  .await;
  body.map_err(|err| io::Error::other(err.to_string()))
}

#[hio::test]
async fn r10p16_truncate_pages_through_a_large_table() -> io::Result<()> {
  let body: TestResult = async {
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
      "CREATE TABLE r10p16_big (id int8 PRIMARY KEY, v int8)",
    )
    .await?;

    let rel = InboundRelation {
      rel_id: 100,
      nspname: String::from("public"),
      relname: String::from("r10p16_big"),
      replica_identity: b'd',
      col_li: vec![
        InboundColumn {
          name: String::from("id"),
          flag: COLUMN_FLAG_PART_OF_KEY,
          remote_oid: 20,
          type_modifier: -1,
          sql_type: Some(SqlType::Int8),
          elem_type: None,
        },
        InboundColumn {
          name: String::from("v"),
          flag: 0,
          remote_oid: 20,
          type_modifier: -1,
          sql_type: Some(SqlType::Int8),
          elem_type: None,
        },
      ],
    };

    let mut sink = EmbedInboundSink::new(
      InboundSinkStorage {
        backend: engine.backend.clone(),
      },
      Rc::clone(engine.probe().dir),
      OrgId::new(org.tenant_id),
      database.db_id,
      Rc::clone(engine.probe().auto_id),
    )
    .with_tier2(engine.tier2.clone_repl_handle());
    let mut copy = String::new();
    for id in 1..=1100 {
      copy.push_str(&format!("{id}\t{id}\n"));
    }
    let applied = copy_initial_table(
      &mut sink,
      CopyPublisher {
        rel_id: rel.rel_id,
        schema: String::from("public"),
        table: String::from("r10p16_big"),
        replica_identity: b'd',
        col_li: vec![
          CopyColumn::new(1, "id", 20, true),
          CopyColumn::new(2, "v", 20, false),
        ],
        dynamic_li: Vec::new(),
        binary: false,
        frames: text_copy_frames(&[copy.as_bytes()]),
      },
    )
    .await?;
    assert_eq!(applied, 1100);
    let rows = run_sql(&mut session, "SELECT count(*) FROM r10p16_big").await?;
    assert_eq!(cell_txt(&rows[0], 0), "1100");

    sink.begin(2).await?;
    sink.truncate(&[100], 0).await?;
    sink.commit(0).await?;
    let rows = run_sql(&mut session, "SELECT count(*) FROM r10p16_big").await?;
    assert_eq!(cell_txt(&rows[0], 0), "0");
    Ok::<(), Box<dyn error::Error>>(())
  }
  .await;
  body.map_err(|err| io::Error::other(err.to_string()))
}
