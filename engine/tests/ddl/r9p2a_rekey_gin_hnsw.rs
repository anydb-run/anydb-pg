//! Regression coverage for `r9p2a`: primary-key rekeying must keep every GIN
//! and HNSW index entry consistent with the new row handles.

use std::error;

use anydb_kv_mock::spi::ScopedMemKvStore;
use anydb_pg_engine::EmbedSqlSession;
use ddl::new_session;
use ddl_query::{cell, run};
use hio::MockRuntime;

use crate::{ddl, ddl_query};

type TestResult = Result<(), Box<dyn error::Error>>;

async fn query_ids(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  sql: &str,
) -> Result<String, Box<dyn error::Error>> {
  let out = run(session, sql).await?;
  Ok(cell(&out, 0, 0))
}

#[test]
fn r9p2a_add_primary_key_keeps_btree_gin_and_hnsw_indexes() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session, _org_id, _db_id) = new_session().await?;
    run(&mut session, "CREATE EXTENSION vector").await?;
    run(
      &mut session,
      "CREATE TABLE t (id int4, tag text, body text, emb vector(3))",
    )
    .await?;
    run(
      &mut session,
      "INSERT INTO t VALUES (10, 'same', 'alpha beta', '[0,1,0]'), (20, 'same', 'gamma delta', '[1,0,0]')",
    )
    .await?;
    run(&mut session, "CREATE INDEX t_tag_idx ON t (tag)").await?;
    run(
      &mut session,
      "CREATE INDEX t_body_gin ON t USING gin (to_tsvector('simple', body))",
    )
    .await?;
    run(
      &mut session,
      "CREATE INDEX t_emb_hnsw ON t USING hnsw (emb vector_l2_ops)",
    )
    .await?;

    run(&mut session, "ALTER TABLE t ADD PRIMARY KEY (id)").await?;

    assert_eq!(
      query_ids(
        &mut session,
        "SELECT string_agg(id::text || ':' || tag, ',' ORDER BY id) FROM t"
      )
      .await?,
      "10:same,20:same"
    );
    assert_eq!(
      query_ids(
        &mut session,
        "SELECT string_agg(id::text, ',' ORDER BY id) FROM t WHERE tag = 'same'"
      )
      .await?,
      "10,20"
    );
    assert_eq!(
      query_ids(
        &mut session,
        "SELECT string_agg(id::text, ',' ORDER BY id) FROM t WHERE to_tsvector('simple', body) @@ to_tsquery('simple', 'alpha')"
      )
      .await?,
      "10"
    );
    assert_eq!(
      query_ids(
        &mut session,
        "SELECT string_agg(id::text, ',' ORDER BY id) FROM t WHERE to_tsvector('simple', body) @@ to_tsquery('simple', 'delta')"
      )
      .await?,
      "20"
    );
    assert_eq!(
      query_ids(
        &mut session,
        "SELECT id::text FROM t ORDER BY emb <-> '[1,0,0]' LIMIT 1"
      )
      .await?,
      "20"
    );
    assert_eq!(
      query_ids(
        &mut session,
        "SELECT id::text FROM t ORDER BY emb <-> '[0,1,0]' LIMIT 1"
      )
      .await?,
      "10"
    );

    // Deletes after the rekey must reach the new handles in every index.
    run(&mut session, "DELETE FROM t WHERE id = 10").await?;
    assert_eq!(
      query_ids(
        &mut session,
        "SELECT string_agg(id::text, ',' ORDER BY id) FROM t WHERE to_tsvector('simple', body) @@ to_tsquery('simple', 'alpha')"
      )
      .await?,
      "NULL"
    );
    assert_eq!(
      query_ids(
        &mut session,
        "SELECT string_agg(id::text, ',' ORDER BY id) FROM t WHERE to_tsvector('simple', body) @@ to_tsquery('simple', 'delta')"
      )
      .await?,
      "20"
    );
    assert_eq!(
      query_ids(
        &mut session,
        "SELECT id::text FROM t ORDER BY emb <-> '[0,1,0]' LIMIT 1"
      )
      .await?,
      "20"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r9p2a_add_primary_key_with_crossed_handles_keeps_gin_and_hnsw() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session, _org_id, _db_id) = new_session().await?;
    run(&mut session, "CREATE EXTENSION vector").await?;
    run(
      &mut session,
      "CREATE TABLE c (id int4, body text, emb vector(3))",
    )
    .await?;
    // Implicit handles 1 and 2; primary keys 2 and 1 cross those handles.
    run(
      &mut session,
      "INSERT INTO c VALUES (2, 'alpha beta', '[0,1,0]')",
    )
    .await?;
    run(
      &mut session,
      "INSERT INTO c VALUES (1, 'gamma delta', '[1,0,0]')",
    )
    .await?;
    run(
      &mut session,
      "CREATE INDEX c_body_gin ON c USING gin (to_tsvector('simple', body))",
    )
    .await?;
    run(
      &mut session,
      "CREATE INDEX c_emb_hnsw ON c USING hnsw (emb vector_l2_ops)",
    )
    .await?;

    run(&mut session, "ALTER TABLE c ADD PRIMARY KEY (id)").await?;

    assert_eq!(
      query_ids(
        &mut session,
        "SELECT string_agg(id::text, ',' ORDER BY id) FROM c WHERE to_tsvector('simple', body) @@ to_tsquery('simple', 'alpha')"
      )
      .await?,
      "2"
    );
    assert_eq!(
      query_ids(
        &mut session,
        "SELECT string_agg(id::text, ',' ORDER BY id) FROM c WHERE to_tsvector('simple', body) @@ to_tsquery('simple', 'gamma')"
      )
      .await?,
      "1"
    );
    assert_eq!(
      query_ids(
        &mut session,
        "SELECT id::text FROM c ORDER BY emb <-> '[0,1,0]' LIMIT 1"
      )
      .await?,
      "2"
    );
    assert_eq!(
      query_ids(
        &mut session,
        "SELECT id::text FROM c ORDER BY emb <-> '[1,0,0]' LIMIT 1"
      )
      .await?,
      "1"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
