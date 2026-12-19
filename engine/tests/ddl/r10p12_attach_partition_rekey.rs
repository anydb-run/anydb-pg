//! Regression coverage for `r10p12`: ATTACH PARTITION rekeying must use the
//! two-phase shared rekey path so crossed handles never lose rows or indexes.

use std::{error, time::Instant};

use anydb_base::TimeoutBudget;
use anydb_kv::{KvClient, ReadMode, ScanReq};
use anydb_store::index_scope_range;
use ddl::new_session;
use ddl_query::{cell, run};
use hio::MockRuntime;

use crate::{ddl, ddl_query};

type TestResult = Result<(), Box<dyn error::Error>>;

async fn index_entry_count<B: KvClient>(
  engine: &anydb_pg_engine::EngineCtx<B>,
  org_id: anydb_base::OrgId,
  db_id: anydb_base::DatabaseId,
  table: &str,
  index: &str,
) -> Result<usize, Box<dyn error::Error>> {
  let meta = engine
    .probe()
    .dir
    .borrow()
    .table(org_id, db_id, table)
    .ok_or("table missing")?
    .meta
    .clone();
  let idx = meta
    .index_li
    .iter()
    .find(|idx| idx.name.as_str() == index)
    .ok_or("index missing")?;
  let (begin, end) = index_scope_range(
    meta.phys_table_id,
    i64::try_from(idx.index_id.get())?,
    meta.scope_id,
  )
  .to_kv_bounds();
  Ok(
    engine
      .kv_backend()
      .scan(ScanReq {
        begin,
        end,
        limit: 100,
        ts: engine.kv_backend().tso().await?,
        mode: ReadMode::Leader,
        busy_threshold_ms: 0,
        not_fill_cache: true,
        request_source: "r10p12_attach_rekey".into(),
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
      })
      .await?
      .len(),
  )
}

#[test]
fn r10p12_attach_partition_crossed_handles_keep_rows_and_btree() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (engine, mut session, org_id, db_id) = new_session().await?;
    run(
      &mut session,
      "CREATE TABLE p (id int PRIMARY KEY, v text) PARTITION BY RANGE (id)",
    )
    .await?;
    run(&mut session, "CREATE TABLE c (id int, v text)").await?;
    run(&mut session, "CREATE INDEX idx_c_v ON c(v)").await?;
    run(&mut session, "INSERT INTO c VALUES (2, 'same')").await?;
    run(&mut session, "INSERT INTO c VALUES (1, 'same')").await?;
    run(
      &mut session,
      "ALTER TABLE p ATTACH PARTITION c FOR VALUES FROM (0) TO (10)",
    )
    .await?;

    let rows = run(
      &mut session,
      "SELECT string_agg(id::text || ':' || v, ',' ORDER BY id) FROM p",
    )
    .await?;
    assert_eq!(cell(&rows, 0, 0), "1:same,2:same");

    let hits = run(
      &mut session,
      "SELECT string_agg(id::text, ',' ORDER BY id) FROM p WHERE v = 'same'",
    )
    .await?;
    assert_eq!(cell(&hits, 0, 0), "1,2");
    assert_eq!(
      index_entry_count(&engine, org_id, db_id, "c", "idx_c_v").await?,
      2
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r10p12_attach_partition_non_integer_primary_key_rekey() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session, _org_id, _db_id) = new_session().await?;
    run(
      &mut session,
      "CREATE TABLE pt (id text PRIMARY KEY, v text) PARTITION BY LIST (id)",
    )
    .await?;
    run(&mut session, "CREATE TABLE ct (id text, v text)").await?;
    run(&mut session, "CREATE INDEX ct_v_idx ON ct(v)").await?;
    run(&mut session, "INSERT INTO ct VALUES ('b', 'same')").await?;
    run(&mut session, "INSERT INTO ct VALUES ('a', 'same')").await?;
    run(
      &mut session,
      "ALTER TABLE pt ATTACH PARTITION ct FOR VALUES IN ('a', 'b')",
    )
    .await?;

    let rows = run(
      &mut session,
      "SELECT string_agg(id || ':' || v, ',' ORDER BY id) FROM pt",
    )
    .await?;
    assert_eq!(cell(&rows, 0, 0), "a:same,b:same");
    let hits = run(
      &mut session,
      "SELECT string_agg(id, ',' ORDER BY id) FROM pt WHERE v = 'same'",
    )
    .await?;
    assert_eq!(cell(&hits, 0, 0), "a,b");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r10p12_attach_partition_rekeys_gin_and_hnsw_indexes() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session, _org_id, _db_id) = new_session().await?;
    run(&mut session, "CREATE EXTENSION vector").await?;
    run(
      &mut session,
      "CREATE TABLE pg (id int PRIMARY KEY, v text, body text, emb vector(3)) PARTITION BY RANGE (id)",
    )
    .await?;
    run(
      &mut session,
      "CREATE TABLE cg (id int, v text, body text, emb vector(3))",
    )
    .await?;
    run(&mut session, "CREATE INDEX cg_v_idx ON cg(v)").await?;
    run(
      &mut session,
      "CREATE INDEX cg_body_gin ON cg USING gin (to_tsvector('simple', body))",
    )
    .await?;
    run(
      &mut session,
      "CREATE INDEX cg_emb_hnsw ON cg USING hnsw (emb vector_l2_ops)",
    )
    .await?;
    run(
      &mut session,
      "INSERT INTO cg VALUES (2, 'same', 'alpha beta', '[0,1,0]')",
    )
    .await?;
    run(
      &mut session,
      "INSERT INTO cg VALUES (1, 'same', 'gamma delta', '[1,0,0]')",
    )
    .await?;
    run(
      &mut session,
      "ALTER TABLE pg ATTACH PARTITION cg FOR VALUES FROM (0) TO (10)",
    )
    .await?;

    let rows = run(
      &mut session,
      "SELECT string_agg(id::text || ':' || v, ',' ORDER BY id) FROM pg",
    )
    .await?;
    assert_eq!(cell(&rows, 0, 0), "1:same,2:same");
    let hits = run(
      &mut session,
      "SELECT string_agg(id::text, ',' ORDER BY id) FROM pg WHERE v = 'same'",
    )
    .await?;
    assert_eq!(cell(&hits, 0, 0), "1,2");
    let alpha = run(
      &mut session,
      "SELECT string_agg(id::text, ',' ORDER BY id) FROM pg WHERE to_tsvector('simple', body) @@ to_tsquery('simple', 'alpha')",
    )
    .await?;
    assert_eq!(cell(&alpha, 0, 0), "2");
    let delta = run(
      &mut session,
      "SELECT string_agg(id::text, ',' ORDER BY id) FROM pg WHERE to_tsvector('simple', body) @@ to_tsquery('simple', 'delta')",
    )
    .await?;
    assert_eq!(cell(&delta, 0, 0), "1");
    let nearest = run(
      &mut session,
      "SELECT id::text FROM pg ORDER BY emb <-> '[1,0,0]' LIMIT 1",
    )
    .await?;
    assert_eq!(cell(&nearest, 0, 0), "1");

    run(&mut session, "DELETE FROM pg WHERE id = 2").await?;
    let after = run(
      &mut session,
      "SELECT string_agg(id::text, ',' ORDER BY id) FROM pg WHERE to_tsvector('simple', body) @@ to_tsquery('simple', 'alpha')",
    )
    .await?;
    assert_eq!(cell(&after, 0, 0), "NULL");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
