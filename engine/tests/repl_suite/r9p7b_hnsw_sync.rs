use std::io;

use anydb_base::OrgId;

use super::{
  copy_publisher::{CopyColumn, CopyPublisher, copy_initial_table, text_copy_frames},
  *,
};
use crate::support;

fn hnsw_relation() -> InboundRelation {
  InboundRelation {
    rel_id: 701,
    nspname: String::from("public"),
    relname: String::from("r9p7b_vec"),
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
        name: String::from("emb"),
        flag: 0,
        remote_oid: 0,
        type_modifier: -1,
        sql_type: Some(SqlType::Vector),
        elem_type: None,
      },
    ],
  }
}

fn vec_row(id: i64, emb: &str) -> InboundRow {
  InboundRow {
    value_li: vec![
      Some(id.to_string().into_bytes()),
      Some(emb.as_bytes().to_vec()),
    ],
    binary_li: vec![false, false],
  }
}

async fn nearest_id(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  probe: &str,
) -> Result<Option<String>, Box<dyn error::Error>> {
  let rows = run_sql(
    session,
    &format!("SELECT id::text FROM r9p7b_vec ORDER BY emb <-> '{probe}' LIMIT 1"),
  )
  .await?;
  Ok(
    rows
      .first()
      .map(|row| cell_txt(row, 0))
      .filter(|text| !text.is_empty()),
  )
}

#[hio::test]
async fn r9p7b_inbound_sink_syncs_hnsw_on_copy_incremental_and_failed_rollback() -> io::Result<()> {
  let body: TestResult = async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org.clone(), database.clone(), role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity
      .clone();
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());

    run_sql(&mut session, "CREATE EXTENSION IF NOT EXISTS vector").await?;
    run_sql(
      &mut session,
      "CREATE TABLE r9p7b_vec (id int8 PRIMARY KEY, emb vector(3))",
    )
    .await?;
    run_sql(
      &mut session,
      "CREATE INDEX r9p7b_vec_hnsw ON r9p7b_vec USING hnsw (emb vector_l2_ops)",
    )
    .await?;

    let rel = hnsw_relation();
    let mut sink = EmbedInboundSink::new(
      InboundSinkStorage {
        backend: engine.backend.clone(),
      },
      Rc::clone(engine.probe().dir),
      OrgId::new(org.tenant_id),
      database.db_id,
      Rc::clone(engine.probe().auto_id),
    )
    .with_tier2(engine.tier2.clone_repl_handle())
    .with_trigger_host(Rc::clone(&engine), auth);

    // Initial COPY rows reach both the base table and the HNSW graph.
    let applied = copy_initial_table(
      &mut sink,
      CopyPublisher {
        rel_id: rel.rel_id,
        schema: String::from("public"),
        table: String::from("r9p7b_vec"),
        replica_identity: b'd',
        col_li: vec![
          CopyColumn::new(1, "id", 20, true),
          CopyColumn::new(2, "emb", 9101, false),
        ],
        dynamic_li: vec![(9101, String::from("vector"))],
        binary: false,
        frames: text_copy_frames(&[b"1\t[1,0,0]\n2\t[0,1,0]\n"]),
      },
    )
    .await?;
    assert_eq!(applied, 2);
    assert_eq!(
      nearest_id(&mut session, "[1,0,0]").await?.as_deref(),
      Some("1")
    );
    assert_eq!(
      nearest_id(&mut session, "[0,1,0]").await?.as_deref(),
      Some("2")
    );

    // Incremental INSERT/UPDATE/DELETE update the graph at commit.
    sink.begin(2).await?;
    sink.insert(&rel, &vec_row(3, "[0,0.5,0.5]")).await?;
    sink
      .update(&rel, Some(&vec_row(2, "[0,1,0]")), &vec_row(2, "[1,0,0]"))
      .await?;
    sink.delete(&rel, &vec_row(1, "[1,0,0]")).await?;
    sink.commit(0).await?;

    let rows = run_sql(
      &mut session,
      "SELECT string_agg(id::text, ',' ORDER BY id) FROM r9p7b_vec",
    )
    .await?;
    assert_eq!(cell_txt(&rows[0], 0), "2,3");
    // The updated vector of row 2 is the nearest to `[1,0,0]`; the deleted row 1
    // no longer occupies the graph.
    assert_eq!(
      nearest_id(&mut session, "[1,0,0]").await?.as_deref(),
      Some("2")
    );
    // The old vector of row 2 must be gone: `[0,1,0]` now resolves to row 3.
    assert_eq!(
      nearest_id(&mut session, "[0,1,0]").await?.as_deref(),
      Some("3")
    );
    assert_eq!(
      nearest_id(&mut session, "[0,0,1]").await?.as_deref(),
      Some("3")
    );

    // An aborted transaction leaves no graph mutation behind.
    sink.begin(3).await?;
    sink.insert(&rel, &vec_row(4, "[1,0,0]")).await?;
    assert_eq!(
      nearest_id(&mut session, "[1,0,0]").await?.as_deref(),
      Some("2")
    );
    sink.abort().await?;
    assert_eq!(
      nearest_id(&mut session, "[1,0,0]").await?.as_deref(),
      Some("2")
    );

    // A row failure after staging rolls its HNSW mutations back with the row
    // savepoint while a later row of the same transaction still commits.
    run_sql(
      &mut session,
      "CREATE FUNCTION r9p7b_fail_row() RETURNS trigger LANGUAGE plpgsql AS $$ \
       BEGIN \
         IF NEW.id = 5 THEN \
           RAISE EXCEPTION 'r9p7b reject'; \
         END IF; \
         RETURN NEW; \
       END $$",
    )
    .await?;
    run_sql(
      &mut session,
      "CREATE TRIGGER r9p7b_fail_trg AFTER INSERT ON r9p7b_vec \
       FOR EACH ROW EXECUTE FUNCTION r9p7b_fail_row()",
    )
    .await?;
    run_sql(
      &mut session,
      "ALTER TABLE r9p7b_vec ENABLE ALWAYS TRIGGER r9p7b_fail_trg",
    )
    .await?;

    sink.begin(4).await?;
    let rejected = sink.insert(&rel, &vec_row(5, "[1,0,0]")).await;
    assert!(rejected.is_err(), "the failing row must report an error");
    sink.insert(&rel, &vec_row(6, "[0,1,0]")).await?;
    sink.commit(0).await?;

    let ids = run_sql(
      &mut session,
      "SELECT string_agg(id::text, ',' ORDER BY id) FROM r9p7b_vec",
    )
    .await?;
    assert_eq!(cell_txt(&ids[0], 0), "2,3,6");
    assert_eq!(
      nearest_id(&mut session, "[1,0,0]").await?.as_deref(),
      Some("2")
    );
    assert_eq!(
      nearest_id(&mut session, "[0,1,0]").await?.as_deref(),
      Some("6")
    );
    Ok::<(), Box<dyn error::Error>>(())
  }
  .await;
  body.map_err(|err| io::Error::other(err.to_string()))
}
