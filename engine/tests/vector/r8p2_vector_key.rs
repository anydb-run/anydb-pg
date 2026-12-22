//! r8p2: ordinary vector indexes must sort in SQL order, share one key for
//! numerically equal elements, and keep backfill, DML and reload consistent.

use std::error;

use anydb_base::TimeoutBudget;
use anydb_kv_mock::spi::ScopedMemKvStore;
use anydb_pg_engine::EmbedSqlSession;
use hio::MockRuntime;

use crate::{
  ddl::new_session,
  ddl_error::run_err,
  ddl_query::{cell, run},
};

type TestResult = Result<(), Box<dyn error::Error>>;

async fn ids(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  sql: &str,
) -> Result<Vec<String>, Box<dyn error::Error>> {
  let out = run(session, sql).await?;
  Ok(
    (0..out.row_li.len())
      .map(|row| cell(&out, row, 0))
      .collect(),
  )
}

#[test]
fn r8p2_vector_ordinary_index_orders_like_sql() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session, _org_id, _db_id) = new_session().await?;
    run(&mut session, "CREATE EXTENSION IF NOT EXISTS vector").await?;
    run(
      &mut session,
      "CREATE TABLE r (id int PRIMARY KEY, v vector(1) NOT NULL)",
    )
    .await?;
    run(
      &mut session,
      "INSERT INTO r VALUES (1,'[-2]'),(2,'[-1]'),(3,'[0]'),(4,'[1]'),(5,'[2]')",
    )
    .await?;
    let before = ids(&mut session, "SELECT id FROM r ORDER BY v ASC, id").await?;
    assert_eq!(before, ["1", "2", "3", "4", "5"]);
    assert_eq!(
      ids(
        &mut session,
        "SELECT id FROM r ORDER BY v ASC NULLS FIRST LIMIT 1"
      )
      .await?,
      ["1"]
    );

    run(&mut session, "CREATE INDEX r_v ON r(v)").await?;
    let expected = ["1", "2", "3", "4", "5"];
    assert_eq!(
      ids(&mut session, "SELECT id FROM r ORDER BY v ASC, id").await?,
      expected
    );
    assert_eq!(
      ids(&mut session, "SELECT id FROM r ORDER BY v DESC, id DESC").await?,
      ["5", "4", "3", "2", "1"]
    );
    assert_eq!(
      ids(
        &mut session,
        "SELECT id FROM r ORDER BY v ASC NULLS FIRST LIMIT 1"
      )
      .await?,
      ["1"]
    );
    assert_eq!(
      ids(
        &mut session,
        "SELECT id FROM r ORDER BY v DESC NULLS LAST LIMIT 1"
      )
      .await?,
      ["5"]
    );
    assert_eq!(
      ids(&mut session, "SELECT id FROM r WHERE v = '[0]' ORDER BY id").await?,
      ["3"]
    );
    assert_eq!(
      ids(
        &mut session,
        "SELECT id FROM r WHERE v > '[0]' ORDER BY v, id"
      )
      .await?,
      ["4", "5"]
    );
    assert_eq!(
      ids(
        &mut session,
        "SELECT id FROM r WHERE v <= '[0]' ORDER BY v, id"
      )
      .await?,
      ["1", "2", "3"]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })
}

#[test]
fn r8p2_vector_index_backfill_handles_prefix_lengths() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session, _org_id, _db_id) = new_session().await?;
    run(&mut session, "CREATE EXTENSION IF NOT EXISTS vector").await?;
    run(
      &mut session,
      "CREATE TABLE p (id int PRIMARY KEY, v vector NOT NULL)",
    )
    .await?;
    run(
      &mut session,
      "INSERT INTO p VALUES (1,'[1]'),(2,'[1,0]'),(3,'[1,-1]'),(4,'[0,5]')",
    )
    .await?;
    let before = ids(&mut session, "SELECT id FROM p ORDER BY v ASC, id").await?;
    run(&mut session, "CREATE INDEX p_v ON p(v)").await?;
    let after = ids(&mut session, "SELECT id FROM p ORDER BY v ASC, id").await?;
    assert_eq!(before, after);
    assert_eq!(after, ["4", "1", "3", "2"]);
    Ok::<(), Box<dyn error::Error>>(())
  })
}

#[test]
fn r8p2_vector_unique_zero_backfill_update_delete_and_reload() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (engine, mut session, org_id, db_id) = new_session().await?;
    run(&mut session, "CREATE EXTENSION IF NOT EXISTS vector").await?;
    run(
      &mut session,
      "CREATE TABLE u (id int PRIMARY KEY, v vector(1) NOT NULL)",
    )
    .await?;
    run(&mut session, "CREATE UNIQUE INDEX u_v ON u(v)").await?;
    run(&mut session, "INSERT INTO u VALUES (1,'[0]')").await?;
    let conflict = run_err(&mut session, "INSERT INTO u VALUES (2,'[-0]')").await?;
    assert_eq!(conflict.sqlstate, "23505", "signed zero must collide");
    run(&mut session, "INSERT INTO u VALUES (2,'[1]')").await?;
    let update_conflict = run_err(&mut session, "UPDATE u SET v = '[-0]' WHERE id = 2").await?;
    assert_eq!(update_conflict.sqlstate, "23505");

    run(&mut session, "UPDATE u SET v = '[-2]' WHERE id = 2").await?;
    assert_eq!(
      ids(
        &mut session,
        "SELECT id FROM u ORDER BY v ASC NULLS FIRST, id"
      )
      .await?,
      ["2", "1"]
    );
    run(&mut session, "DELETE FROM u WHERE id = 1").await?;
    run(&mut session, "INSERT INTO u VALUES (3,'[-0]')").await?;
    assert_eq!(
      ids(
        &mut session,
        "SELECT id FROM u ORDER BY v ASC NULLS FIRST, id"
      )
      .await?,
      ["2", "3"]
    );

    engine.mark_db_stale(org_id, db_id, 0, None);
    engine
      .ensure_db_loaded(org_id, db_id, TimeoutBudget::empty())
      .await?;
    assert_eq!(
      ids(
        &mut session,
        "SELECT id FROM u ORDER BY v ASC NULLS FIRST, id"
      )
      .await?,
      ["2", "3"]
    );
    let reload_conflict = run_err(&mut session, "INSERT INTO u VALUES (4,'[0]')").await?;
    assert_eq!(reload_conflict.sqlstate, "23505");

    run(
      &mut session,
      "CREATE TABLE dup (id int PRIMARY KEY, v vector(1) NOT NULL)",
    )
    .await?;
    run(&mut session, "INSERT INTO dup VALUES (1,'[0]'),(2,'[-0]')").await?;
    let backfill = run_err(&mut session, "CREATE UNIQUE INDEX dup_v ON dup(v)").await?;
    assert_eq!(backfill.sqlstate, "23505");
    Ok::<(), Box<dyn error::Error>>(())
  })
}
