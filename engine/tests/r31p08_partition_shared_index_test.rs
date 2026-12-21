//! `r31p08`: partitioned GIN/HNSW families stay consistent across parent DML,
//! child DML, ATTACH, DETACH and single-partition TRUNCATE.

use std::{error, rc::Rc};

use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_fts::{GinConfig, GinKeySpace};
use anydb_index::{HANDLE_TAG, KvHnsw};
use anydb_kv_mock::MockTiKvClient;
use anydb_pg_engine::{EmbedSqlSession, auth::auth_lookup};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use hio_sync::AbortSource;

mod support;

type TestResult = Result<(), Box<dyn error::Error>>;

async fn exec_sql(
  session: &mut EmbedSqlSession<MockTiKvClient>,
  text: &str,
) -> Result<Vec<Vec<Option<Vec<u8>>>>, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let out_li = session
    .execute_simple(text, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
  let mut rows = Vec::new();
  for out in out_li {
    if let ExecOutput::RowSet(batch) = out {
      for row in batch.row_li {
        rows.push(row.iter().map(|cell| cell.map(<[u8]>::to_vec)).collect());
      }
    }
  }
  Ok(rows)
}

fn cell_text(row: &[Option<Vec<u8>>], col: usize) -> Option<String> {
  row
    .get(col)?
    .as_deref()
    .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
}

async fn scalar(
  session: &mut EmbedSqlSession<MockTiKvClient>,
  sql: &str,
) -> Result<String, Box<dyn error::Error>> {
  let rows = exec_sql(session, sql).await?;
  Ok(
    rows
      .first()
      .and_then(|row| cell_text(row, 0))
      .unwrap_or_else(|| String::from("NULL")),
  )
}

fn raw_key_cnt(
  engine: &support::MockEngine,
  prefix: &[u8],
) -> Result<usize, Box<dyn error::Error>> {
  let backend = engine.probe().kv.backend();
  let codec = backend.keyspace();
  let end = anydb_base::strinc(prefix).ok_or("prefix has no successor")?;
  let packed = codec.pack_range(prefix, &end);
  let cluster = backend.cluster();
  Ok(
    cluster
      .scan_range(&packed.start, &packed.end, cluster.tso_one(), 100_000)
      .len(),
  )
}

#[test]
fn partition_shared_gin_hnsw_lifecycle() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let mut session =
      EmbedSqlSession::new(Rc::clone(&engine), auth_lookup(org, database, role).identity);
    exec_sql(&mut session, "CREATE EXTENSION vector").await?;
    exec_sql(
      &mut session,
      "CREATE TABLE p08_p (id int, k int, body text, emb vector(3)) PARTITION BY RANGE (k)",
    )
    .await?;
    exec_sql(
      &mut session,
      "CREATE TABLE p08_c1 (id int, k int, body text, emb vector(3))",
    )
    .await?;
    exec_sql(
      &mut session,
      "INSERT INTO p08_c1 VALUES (1, 5, 'alpha', '[1,0,0]'), (2, 6, 'beta', '[0,1,0]')",
    )
    .await?;
    exec_sql(
      &mut session,
      "CREATE INDEX p08_body_gin ON p08_p USING gin (to_tsvector('simple', body))",
    )
    .await?;
    exec_sql(
      &mut session,
      "CREATE INDEX p08_emb_hnsw ON p08_p USING hnsw (emb vector_l2_ops)",
    )
    .await?;
    exec_sql(
      &mut session,
      "ALTER TABLE p08_p ATTACH PARTITION p08_c1 FOR VALUES FROM (0) TO (10)",
    )
    .await?;
    assert_eq!(
      scalar(
        &mut session,
        "SELECT id::text FROM p08_p WHERE to_tsvector('simple', body) @@ to_tsquery('simple', 'alpha')",
      )
      .await?,
      "1"
    );
    assert_eq!(
      scalar(
        &mut session,
        "SELECT id::text FROM p08_p ORDER BY emb <-> '[1,0,0]' LIMIT 1",
      )
      .await?,
      "1"
    );

    // Direct child DML must maintain the shared parent GIN and HNSW families.
    exec_sql(
      &mut session,
      "INSERT INTO p08_c1 VALUES (3, 7, 'gamma', '[0,0,1]')",
    )
    .await?;
    assert_eq!(
      scalar(
        &mut session,
        "SELECT id::text FROM p08_p WHERE to_tsvector('simple', body) @@ to_tsquery('simple', 'gamma')",
      )
      .await?,
      "3"
    );
    assert_eq!(
      scalar(
        &mut session,
        "SELECT id::text FROM p08_p ORDER BY emb <-> '[0,0,1]' LIMIT 1",
      )
      .await?,
      "3"
    );
    exec_sql(
      &mut session,
      "UPDATE p08_c1 SET body = 'omega' WHERE id = 2",
    )
    .await?;
    assert_eq!(
      scalar(
        &mut session,
        "SELECT id::text FROM p08_p WHERE to_tsvector('simple', body) @@ to_tsquery('simple', 'omega')",
      )
      .await?,
      "2"
    );
    assert_eq!(
      scalar(
        &mut session,
        "SELECT count(*)::text FROM p08_p WHERE to_tsvector('simple', body) @@ to_tsquery('simple', 'beta')",
      )
      .await?,
      "0"
    );

    // Parent DML routes into the leaf and must keep the HNSW node alive.
    exec_sql(
      &mut session,
      "INSERT INTO p08_p VALUES (4, 8, 'delta', '[0.5,0.5,0]')",
    )
    .await?;
    let (gin_handle_prefix, hnsw_handle_prefix) = {
      let dir = engine.probe().dir.borrow();
      let table = dir
        .table(org.org_id, database.db_id, "p08_p")
        .ok_or("missing p08_p metadata")?;
      let gin_idx = table
        .meta
        .index_li
        .iter()
        .find(|index| index.name.as_str() == "p08_body_gin")
        .ok_or("missing p08_body_gin metadata")?;
      let hnsw_idx = table
        .meta
        .index_li
        .iter()
        .find(|index| index.name.as_str() == "p08_emb_hnsw")
        .ok_or("missing p08_emb_hnsw metadata")?;
      let gin_space = GinKeySpace::new(GinConfig::new(
        table.meta.phys_table_id,
        gin_idx.index_id,
        table.meta.scope_id,
      ))?;
      let mut gin_handle_prefix = gin_space.prefix().to_vec();
      gin_handle_prefix.push(0x03);
      let hnsw = KvHnsw {
        phys_table_id: table.meta.phys_table_id,
        index_id: hnsw_idx.index_id,
        scope_id: table.meta.scope_id,
      };
      let mut hnsw_handle_prefix = hnsw.base_prefix()?;
      hnsw_handle_prefix.push(HANDLE_TAG);
      (gin_handle_prefix, hnsw_handle_prefix)
    };
    assert!(raw_key_cnt(&engine, &gin_handle_prefix)? > 0);
    assert!(raw_key_cnt(&engine, &hnsw_handle_prefix)? > 0);
    assert_eq!(
      scalar(
        &mut session,
        "SELECT id::text FROM p08_p WHERE to_tsvector('simple', body) @@ to_tsquery('simple', 'delta')",
      )
      .await?,
      "4"
    );
    assert_eq!(
      scalar(
        &mut session,
        "SELECT id::text FROM p08_p ORDER BY emb <-> '[0.5,0.5,0]' LIMIT 1",
      )
      .await?,
      "4"
    );

    exec_sql(&mut session, "ALTER TABLE p08_p DETACH PARTITION p08_c1").await?;
    assert_eq!(
      raw_key_cnt(&engine, &gin_handle_prefix)?,
      0,
      "detach must delete shared GIN handle rows"
    );
    assert_eq!(
      raw_key_cnt(&engine, &hnsw_handle_prefix)?,
      0,
      "detach must remove shared HNSW handle mappings"
    );
    assert_eq!(
      scalar(&mut session, "SELECT count(*)::text FROM p08_p").await?,
      "0"
    );
    assert_eq!(
      scalar(
        &mut session,
        "SELECT count(*)::text FROM p08_p WHERE to_tsvector('simple', body) @@ to_tsquery('simple', 'omega')",
      )
      .await?,
      "0"
    );

    // Single-partition TRUNCATE must remove stale shared index entries too.
    exec_sql(
      &mut session,
      "CREATE TABLE p08_p2 (id int, k int, body text) PARTITION BY RANGE (k)",
    )
    .await?;
    exec_sql(
      &mut session,
      "CREATE TABLE p08_c2 PARTITION OF p08_p2 FOR VALUES FROM (0) TO (10)",
    )
    .await?;
    exec_sql(
      &mut session,
      "CREATE INDEX p08_p2_gin ON p08_p2 USING gin (to_tsvector('simple', body))",
    )
    .await?;
    exec_sql(
      &mut session,
      "INSERT INTO p08_p2 VALUES (1, 5, 'trunc_token')",
    )
    .await?;
    let p2_gin_handle_prefix = {
      let dir = engine.probe().dir.borrow();
      let table = dir
        .table(org.org_id, database.db_id, "p08_p2")
        .ok_or("missing p08_p2 metadata")?;
      let gin_idx = table
        .meta
        .index_li
        .iter()
        .find(|index| index.name.as_str() == "p08_p2_gin")
        .ok_or("missing p08_p2_gin metadata")?;
      let gin_space = GinKeySpace::new(GinConfig::new(
        table.meta.phys_table_id,
        gin_idx.index_id,
        table.meta.scope_id,
      ))?;
      let mut prefix = gin_space.prefix().to_vec();
      prefix.push(0x03);
      prefix
    };
    assert!(raw_key_cnt(&engine, &p2_gin_handle_prefix)? > 0);
    assert_eq!(
      scalar(
        &mut session,
        "SELECT id::text FROM p08_p2 WHERE to_tsvector('simple', body) @@ to_tsquery('simple', 'trunc_token')",
      )
      .await?,
      "1"
    );
    exec_sql(&mut session, "TRUNCATE p08_c2").await?;
    assert_eq!(
      raw_key_cnt(&engine, &p2_gin_handle_prefix)?,
      0,
      "truncate must delete shared GIN handle rows"
    );
    assert_eq!(
      scalar(
        &mut session,
        "SELECT count(*)::text FROM p08_p2 WHERE to_tsvector('simple', body) @@ to_tsquery('simple', 'trunc_token')",
      )
      .await?,
      "0"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn detach_purge_keeps_sibling_with_same_implicit_handle() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let mut session =
      EmbedSqlSession::new(Rc::clone(&engine), auth_lookup(org, database, role).identity);
    exec_sql(
      &mut session,
      "CREATE TABLE p08s (id int, k int, body text) PARTITION BY RANGE (k)",
    )
    .await?;
    exec_sql(
      &mut session,
      "CREATE INDEX p08s_gin ON p08s USING gin (to_tsvector('simple', body))",
    )
    .await?;
    exec_sql(
      &mut session,
      "CREATE TABLE p08s_c1 PARTITION OF p08s FOR VALUES FROM (0) TO (10); \
       CREATE TABLE p08s_c2 PARTITION OF p08s FOR VALUES FROM (10) TO (20)",
    )
    .await?;
    exec_sql(
      &mut session,
      "INSERT INTO p08s_c1 VALUES (1, 5, 'c1_token'); \
       INSERT INTO p08s_c2 VALUES (1, 15, 'c2_token')",
    )
    .await?;
    exec_sql(
      &mut session,
      "ALTER TABLE p08s DETACH PARTITION p08s_c1",
    )
    .await?;
    assert_eq!(
      scalar(
        &mut session,
        "SELECT count(*)::text FROM p08s_c2 WHERE to_tsvector('simple', body) @@ to_tsquery('simple', 'c2_token')",
      )
      .await?,
      "1",
      "detaching one child must not delete a sibling posting with the same implicit handle"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
