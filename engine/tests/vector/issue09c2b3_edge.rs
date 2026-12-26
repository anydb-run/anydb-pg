//! End-to-end boundary regressions for the `09c2b3` review round.
//!
//! The cases cover single-leaf partition secondary indexes, subquery `OR`
//! pruning, streaming `INSERT ... SELECT` coercion, cross-partition partial
//! uniqueness, HNSW transactional guards and RFC 4180 `COPY FROM STDIN`.

use std::{error, rc::Rc};

use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, QueryOutcome, auth::try_auth_lookup};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use hio::MockRuntime;
use hio_sync::AbortSource;
use outcome::{instance, row_li, sql};
use worker::{diag, on_worker};

use crate::{outcome, support, worker};

type TestResult = Result<(), Box<dyn error::Error>>;

fn cell_text(out: &QueryOutcome, row: usize, col: usize) -> String {
  out.row_li[row][col].as_ref().map_or_else(
    || String::from("NULL"),
    |raw| String::from_utf8_lossy(raw).into_owned(),
  )
}

async fn new_spi_session() -> Result<EmbedSqlSession<ScopedMemKvStore>, Box<dyn error::Error>> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
  let (org, database, role) = engine
    .seed("edge", "edge_db", "edge_user", TimeoutCeiling::default())
    .await?;
  let auth = try_auth_lookup(org, database, role)
    .expect("auth lookup requires non-zero tenant and role ids")
    .identity
    .clone();
  Ok(EmbedSqlSession::new(engine, auth))
}

async fn run_spi(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  sql: &str,
) -> Result<(), Box<dyn error::Error>> {
  session
    .execute_simple(sql, TimeoutBudget::empty(), &AbortSource::new().token())
    .await
    .map_err(diag)?;
  Ok(())
}

#[test]
fn single_leaf_partition_secondary_index_update_and_delete() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let instance = instance().await?;
      let mut session = instance.session().map_err(|err| err.to_string())?;
      sql(
        session
          .execute(
            "CREATE TABLE sl (id int PRIMARY KEY, tag text, v int) PARTITION BY RANGE (id); \
             CREATE TABLE sl_a PARTITION OF sl FOR VALUES FROM (0) TO (10); \
             CREATE INDEX sl_tag ON sl (tag); \
             INSERT INTO sl VALUES (1, 'a', 0), (2, 'b', 0)",
          )
          .await,
      )?;
      sql(session.execute("UPDATE sl SET v = 7 WHERE tag = 'b'").await)?;
      let out = sql(session.execute("SELECT v FROM sl WHERE id = 2").await)?;
      assert_eq!(cell_text(&out, 0, 0), "7");
      sql(session.execute("DELETE FROM sl WHERE tag = 'a'").await)?;
      let left = sql(session.execute("SELECT id FROM sl ORDER BY id").await)?;
      assert_eq!(row_li(&left), vec![vec![String::from("2")]]);
      Ok::<(), String>(())
    })?;
    Ok(())
  })
}

#[test]
fn subquery_or_branch_is_not_pruned_from_a_pk_scan() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let instance = instance().await?;
      let mut session = instance.session().map_err(|err| err.to_string())?;
      sql(
        session
          .execute(
            "CREATE TABLE tor (id int PRIMARY KEY, v int); \
             INSERT INTO tor VALUES (1, 0), (2, 0), (3, 0)",
          )
          .await,
      )?;
      // The subquery slot is not materialized when the target scan runs, so
      // folding it as `NULL` must not drop the second `OR` branch.
      sql(
        session
          .execute("UPDATE tor SET v = 9 WHERE id = 1 OR id = (SELECT 2)")
          .await,
      )?;
      let out = sql(session.execute("SELECT id, v FROM tor ORDER BY id").await)?;
      assert_eq!(
        row_li(&out),
        vec![
          vec![String::from("1"), String::from("9")],
          vec![String::from("2"), String::from("9")],
          vec![String::from("3"), String::from("0")],
        ]
      );
      sql(
        session
          .execute("DELETE FROM tor WHERE id = 1 OR id = (SELECT 2)")
          .await,
      )?;
      let left = sql(session.execute("SELECT id FROM tor").await)?;
      assert_eq!(row_li(&left), vec![vec![String::from("3")]]);
      Ok::<(), String>(())
    })?;
    Ok(())
  })
}

#[test]
fn streaming_insert_select_coerces_every_supplied_column() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let instance = instance().await?;
      let mut session = instance.session().map_err(|err| err.to_string())?;
      sql(
        session
          .execute("CREATE EXTENSION IF NOT EXISTS vector")
          .await,
      )?;
      sql(
        session
          .execute("CREATE TABLE ssel (id int PRIMARY KEY, arr int[], bits bit(4), emb vector(3))")
          .await,
      )?;
      // The source pipeline feeds `InsertExec` directly, so the executor must
      // apply the same coercion as a plain `VALUES` insert.
      sql(
        session
          .execute(
            "INSERT INTO ssel (id, arr, bits, emb) \
             SELECT 1, '{1,2}', '1010', '[1,2,3]'",
          )
          .await,
      )?;
      let out = sql(
        session
          .execute("SELECT arr, bits, emb FROM ssel WHERE id = 1")
          .await,
      )?;
      assert_eq!(cell_text(&out, 0, 0), "{1,2}");
      assert_eq!(cell_text(&out, 0, 1), "1010");
      assert_eq!(cell_text(&out, 0, 2), "[1.0,2.0,3.0]");
      Ok::<(), String>(())
    })?;
    Ok(())
  })
}

#[test]
fn on_conflict_move_checks_destination_partial_unique() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let instance = instance().await?;
      let mut session = instance.session().map_err(|err| err.to_string())?;
      sql(
        session
          .execute(
            "CREATE TABLE ocm (id int PRIMARY KEY, tag text, flag boolean) \
             PARTITION BY RANGE (id); \
             CREATE TABLE ocm_a PARTITION OF ocm FOR VALUES FROM (0) TO (10); \
             CREATE TABLE ocm_b PARTITION OF ocm FOR VALUES FROM (10) TO (20); \
             CREATE UNIQUE INDEX ocm_tag ON ocm (tag) WHERE flag",
          )
          .await,
      )?;
      sql(
        session
          .execute("INSERT INTO ocm VALUES (1, 'b', true), (12, 'b', true)")
          .await,
      )?;
      // The arbiter hits the primary key of the row in the first leaf, and the
      // rewritten key moves it into the second leaf where `tag = 'b'` is taken.
      let err = session
        .execute("INSERT INTO ocm VALUES (1, 'b', true) ON CONFLICT (id) DO UPDATE SET id = 11")
        .await
        .expect_err("the destination partial unique index rejects the move");
      assert_eq!(err.sqlstate, "23505");
      let left = sql(session.execute("SELECT count(*) FROM ocm").await)?;
      assert_eq!(cell_text(&left, 0, 0), "2");
      Ok::<(), String>(())
    })?;
    Ok(())
  })
}

#[test]
fn hnsw_rejects_explicit_transaction_and_accepts_a_null_vector() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let instance = instance().await?;
      let mut session = instance.session().map_err(|err| err.to_string())?;
      sql(
        session
          .execute("CREATE EXTENSION IF NOT EXISTS vector")
          .await,
      )?;
      sql(
        session
          .execute(
            "CREATE TABLE hv (id int PRIMARY KEY, emb vector(3)); \
             INSERT INTO hv VALUES (1, '[1,0,0]'), (2, '[0,1,0]')",
          )
          .await,
      )?;
      sql(
        session
          .execute("CREATE INDEX hv_hnsw ON hv USING hnsw (emb vector_l2_ops)")
          .await,
      )?;
      sql(session.execute("BEGIN").await)?;
      let err = session
        .execute("UPDATE hv SET emb = '[0,1,0]' WHERE id = 1")
        .await
        .expect_err("the graph write cannot join an explicit transaction");
      assert_eq!(err.sqlstate, "25001");
      sql(session.execute("ROLLBACK").await)?;
      sql(
        session
          .execute("UPDATE hv SET emb = NULL WHERE id = 1")
          .await,
      )?;
      let out = sql(
        session
          .execute("SELECT emb IS NULL FROM hv WHERE id = 1")
          .await,
      )?;
      assert_eq!(cell_text(&out, 0, 0), "t");
      // A primary-key change must retarget the graph node as well.
      sql(session.execute("UPDATE hv SET id = 3 WHERE id = 2").await)?;
      sql(session.execute("DELETE FROM hv WHERE id = 3").await)?;
      let left = sql(session.execute("SELECT count(*) FROM hv").await)?;
      assert_eq!(cell_text(&left, 0, 0), "1");
      Ok::<(), String>(())
    })?;
    Ok(())
  })
}

#[test]
fn copy_from_csv_honors_rfc_4180_and_fails_the_explicit_transaction() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let mut session = new_spi_session().await?;
      let budget = TimeoutBudget::empty();
      run_spi(
        &mut session,
        "CREATE TABLE cpi (id int PRIMARY KEY, tag text)",
      )
      .await?;
      session
        .execute_simple(
          "COPY cpi FROM STDIN (FORMAT csv)",
          budget,
          &AbortSource::new().token(),
        )
        .await
        .map_err(diag)?;
      session
        .copy_in_data(
          b"1,\"a,b\"\n2,\"say \"\"hi\"\"\"\n3,\"x\ny\"\n4,\n5,\"\"\n",
          budget,
          &AbortSource::new().token(),
        )
        .await
        .map_err(diag)?;
      assert_eq!(
        session
          .copy_in_finish(budget, &AbortSource::new().token())
          .await
          .map_err(diag)?,
        5
      );
      let out = session
        .execute_simple(
          "SELECT id, tag FROM cpi ORDER BY id",
          budget,
          &AbortSource::new().token(),
        )
        .await
        .map_err(diag)?;
      let [ExecOutput::RowSet(batch)] = out.as_slice() else {
        return Err("row set expected".into());
      };
      assert_eq!(batch.row_li[0][1], Some(b"a,b".as_slice()));
      assert_eq!(batch.row_li[1][1], Some(b"say \"hi\"".as_slice()));
      assert_eq!(batch.row_li[2][1], Some(b"x\ny".as_slice()));
      assert_eq!(batch.row_li[3][1], None);
      assert_eq!(batch.row_li[4][1], Some(b"".as_slice()));

      // A malformed record inside an explicit transaction leaves the block in
      // the failed state instead of accepting the next statement.
      run_spi(&mut session, "BEGIN").await?;
      session
        .execute_simple(
          "COPY cpi FROM STDIN (FORMAT csv)",
          budget,
          &AbortSource::new().token(),
        )
        .await
        .map_err(diag)?;
      session
        .copy_in_data(b"6,a,extra\n", budget, &AbortSource::new().token())
        .await
        .map_err(diag)?;
      let err = session
        .copy_in_finish(budget, &AbortSource::new().token())
        .await
        .expect_err("a short CSV record is rejected");
      assert_eq!(err.sqlstate, "22P04");
      let failed = session
        .execute_simple("SELECT 1", budget, &AbortSource::new().token())
        .await
        .expect_err("the explicit transaction is already aborted");
      assert_eq!(failed.sqlstate, "25P02");
      run_spi(&mut session, "ROLLBACK").await?;
      Ok::<(), Box<dyn error::Error>>(())
    })
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}
