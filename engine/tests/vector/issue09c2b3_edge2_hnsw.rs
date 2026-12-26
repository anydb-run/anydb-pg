//! HNSW commit-time publication and explicit-transaction boundaries.
//!
//! These cases exercise the transaction-scoped HNSW staging queue: graph
//! mutations reach the index only after the owning transaction commits, and a
//! nested routine or trigger write is rejected inside an explicit block.

use std::{error, rc::Rc};

use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, auth::try_auth_lookup};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use hio::MockRuntime;
use hio_sync::AbortSource;
use worker::{diag, on_worker};

use crate::{support, worker};

type TestResult = Result<(), Box<dyn error::Error>>;

async fn spi_session() -> Result<EmbedSqlSession<ScopedMemKvStore>, Box<dyn error::Error>> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
  let (org, database, role) = engine
    .seed("edge2", "edge2_db", "edge2_user", TimeoutCeiling::default())
    .await?;
  let auth = try_auth_lookup(org, database, role)
    .expect("auth lookup requires non-zero tenant and role ids")
    .identity
    .clone();
  Ok(EmbedSqlSession::new(engine, auth))
}

/// Opens two sessions over one engine so their transactions can interleave.
async fn spi_session_pair() -> Result<
  (
    EmbedSqlSession<ScopedMemKvStore>,
    EmbedSqlSession<ScopedMemKvStore>,
  ),
  Box<dyn error::Error>,
> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
  let (org, database, role) = engine
    .seed("edge2", "edge2_db", "edge2_user", TimeoutCeiling::default())
    .await?;
  let auth = try_auth_lookup(org, database, role)
    .expect("auth lookup requires non-zero tenant and role ids")
    .identity
    .clone();
  let writer = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
  let observer = EmbedSqlSession::new(engine, auth);
  Ok((writer, observer))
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

/// Creates the extension and an HNSW-indexed table shared by several cases.
async fn hnsw_table(session: &mut EmbedSqlSession<ScopedMemKvStore>, table: &str) -> TestResult {
  run_spi(session, "CREATE EXTENSION IF NOT EXISTS vector").await?;
  run_spi(
    session,
    &format!("CREATE TABLE {table} (id int PRIMARY KEY, emb vector(3))"),
  )
  .await?;
  run_spi(
    session,
    &format!("CREATE INDEX {table}_hnsw ON {table} USING hnsw (emb vector_l2_ops)"),
  )
  .await?;
  Ok(())
}

/// Ids returned by an approximate nearest-neighbour probe.
async fn ann_id_li(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  table: &str,
) -> Result<Vec<String>, Box<dyn error::Error>> {
  let budget = TimeoutBudget::empty();
  let out = session
    .execute_simple(
      &format!("SELECT id FROM {table} ORDER BY emb <-> '[1,0,0]' LIMIT 2"),
      budget,
      &AbortSource::new().token(),
    )
    .await
    .map_err(diag)?;
  let [ExecOutput::RowSet(batch)] = out.as_slice() else {
    return Err("row set expected".into());
  };
  Ok(
    batch
      .row_li
      .iter()
      .map(|row| String::from_utf8_lossy(row[0].unwrap_or_default()).into_owned())
      .collect(),
  )
}

#[test]
fn hnsw_graph_forgets_cleared_changed_and_deleted_vectors() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let mut session = spi_session().await?;
      let budget = TimeoutBudget::empty();
      hnsw_table(&mut session, "hv_ann").await?;
      run_spi(
        &mut session,
        "INSERT INTO hv_ann VALUES (1, '[1,0,0]'), (2, '[0,1,0]'), (3, '[0,0,1]')",
      )
      .await?;
      assert_eq!(
        ann_id_li(&mut session, "hv_ann")
          .await?
          .first()
          .map(String::as_str),
        Some("1")
      );

      // Clearing the vector tombstones the graph node without deleting the row.
      run_spi(&mut session, "UPDATE hv_ann SET emb = NULL WHERE id = 1").await?;
      let cleared = ann_id_li(&mut session, "hv_ann").await?;
      assert_eq!(cleared.len(), 2);
      assert!(!cleared.contains(&String::from("1")));

      // A primary-key change must tombstone the old node and index the new one.
      run_spi(&mut session, "UPDATE hv_ann SET id = 4 WHERE id = 3").await?;
      let renamed = ann_id_li(&mut session, "hv_ann").await?;
      assert!(!renamed.contains(&String::from("3")));
      assert!(renamed.contains(&String::from("4")));

      // Deleting the renamed row removes the node from later ANN results.
      run_spi(&mut session, "DELETE FROM hv_ann WHERE id = 4").await?;
      let deleted = ann_id_li(&mut session, "hv_ann").await?;
      assert!(!deleted.contains(&String::from("4")));
      run_spi(&mut session, "DELETE FROM hv_ann WHERE id = 2").await?;
      session
        .execute_simple(
          "SELECT count(*) FROM hv_ann",
          budget,
          &AbortSource::new().token(),
        )
        .await
        .map_err(diag)?;
      Ok::<(), Box<dyn error::Error>>(())
    })
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn hnsw_write_inside_explicit_txn_from_function_and_trigger_reports_25001() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let mut session = spi_session().await?;
      hnsw_table(&mut session, "hv_guard").await?;
      run_spi(&mut session, "CREATE TABLE hv_src (id int)").await?;
      run_spi(
        &mut session,
        "CREATE FUNCTION hv_insert() RETURNS int LANGUAGE plpgsql AS $$ \
         BEGIN INSERT INTO hv_guard VALUES (9, '[1,0,0]'); RETURN 1; END $$",
      )
      .await?;
      run_spi(
        &mut session,
        "CREATE FUNCTION hv_trg() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN INSERT INTO hv_guard VALUES (NEW.id, '[1,0,0]'); RETURN NEW; END $$",
      )
      .await?;
      run_spi(
        &mut session,
        "CREATE TRIGGER hv_src_trg AFTER INSERT ON hv_src \
         FOR EACH ROW EXECUTE FUNCTION hv_trg()",
      )
      .await?;

      run_spi(&mut session, "BEGIN").await?;
      let err = session
        .execute_simple(
          "SELECT hv_insert()",
          TimeoutBudget::empty(),
          &AbortSource::new().token(),
        )
        .await
        .expect_err("nested routine write must be rejected");
      assert_eq!(err.sqlstate, "25001", "{}", err.message);
      run_spi(&mut session, "ROLLBACK").await?;

      run_spi(&mut session, "BEGIN").await?;
      let err = session
        .execute_simple(
          "INSERT INTO hv_src VALUES (10)",
          TimeoutBudget::empty(),
          &AbortSource::new().token(),
        )
        .await
        .expect_err("cross-table trigger write must be rejected");
      assert_eq!(err.sqlstate, "25001", "{}", err.message);
      run_spi(&mut session, "ROLLBACK").await?;
      Ok::<(), Box<dyn error::Error>>(())
    })
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn concurrent_rc_update_trigger_observes_the_locked_old_row() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let (mut writer, mut observer) = spi_session_pair().await?;
      run_spi(
        &mut writer,
        "CREATE TABLE rc_trg (id int PRIMARY KEY, v int); \
         CREATE TABLE rc_trg_log (old_v int, new_v int)",
      )
      .await?;
      run_spi(
        &mut writer,
        "CREATE FUNCTION rc_trg_fn() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN \
           INSERT INTO rc_trg_log VALUES (OLD.v, NEW.v); \
           RETURN NEW; \
         END $$",
      )
      .await?;
      run_spi(
        &mut writer,
        "CREATE TRIGGER rc_trg_u BEFORE UPDATE ON rc_trg \
         FOR EACH ROW EXECUTE FUNCTION rc_trg_fn()",
      )
      .await?;
      run_spi(&mut writer, "INSERT INTO rc_trg VALUES (1, 10)").await?;

      // The observer pins a snapshot that still sees `v = 10`.
      run_spi(&mut observer, "BEGIN").await?;
      let budget = TimeoutBudget::empty();
      let stale = observer
        .execute_simple(
          "SELECT v FROM rc_trg WHERE id = 1",
          budget,
          &AbortSource::new().token(),
        )
        .await
        .map_err(diag)?;
      let [ExecOutput::RowSet(batch)] = stale.as_slice() else {
        return Err("row set expected".into());
      };
      assert_eq!(batch.row_li[0][0], Some(b"10".as_slice()));
      drop(stale);

      // The writer commits a fresh value before the observer's update.
      run_spi(&mut writer, "UPDATE rc_trg SET v = 20 WHERE id = 1").await?;
      // An open savepoint makes the update take the explicit row lock, so Read
      // Committed re-evaluates it against the row it actually locked and the
      // trigger observes `OLD.v = 20`, not the stale snapshot value.
      run_spi(&mut observer, "SAVEPOINT rc_sp").await?;
      run_spi(&mut observer, "UPDATE rc_trg SET v = 30 WHERE id = 1").await?;
      run_spi(&mut observer, "COMMIT").await?;

      let log = writer
        .execute_simple(
          "SELECT old_v, new_v FROM rc_trg_log ORDER BY new_v",
          budget,
          &AbortSource::new().token(),
        )
        .await
        .map_err(diag)?;
      let [ExecOutput::RowSet(batch)] = log.as_slice() else {
        return Err("row set expected".into());
      };
      assert_eq!(batch.row_li.len(), 2);
      assert_eq!(batch.row_li[0][0], Some(b"10".as_slice()));
      assert_eq!(batch.row_li[0][1], Some(b"20".as_slice()));
      assert_eq!(batch.row_li[1][0], Some(b"20".as_slice()));
      assert_eq!(batch.row_li[1][1], Some(b"30".as_slice()));
      Ok::<(), Box<dyn error::Error>>(())
    })
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn failed_dml_cte_and_failing_row_leave_no_hnsw_node() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let mut session = spi_session().await?;
      hnsw_table(&mut session, "hv_cte").await?;
      run_spi(&mut session, "CREATE TABLE hv_fail (id int PRIMARY KEY)").await?;

      // The data-modifying CTE runs before the failing outer INSERT.
      let err = session
        .execute_simple(
          "WITH d AS (INSERT INTO hv_cte VALUES (7, '[1,0,0]') RETURNING id) \
           INSERT INTO hv_fail VALUES (NULL)",
          TimeoutBudget::empty(),
          &AbortSource::new().token(),
        )
        .await
        .expect_err("the outer insert violates the primary key");
      assert_eq!(err.sqlstate, "23502");
      let budget = TimeoutBudget::empty();
      let out = session
        .execute_simple(
          "SELECT count(*) FROM hv_cte",
          budget,
          &AbortSource::new().token(),
        )
        .await
        .map_err(diag)?;
      let [ExecOutput::RowSet(batch)] = out.as_slice() else {
        return Err("row set expected".into());
      };
      assert_eq!(batch.row_li[0][0], Some(b"0".as_slice()));
      assert!(ann_id_li(&mut session, "hv_cte").await?.is_empty());

      // A multi-row statement rejected after the first row must not publish it.
      run_spi(
        &mut session,
        "ALTER TABLE hv_cte ALTER COLUMN emb SET NOT NULL",
      )
      .await?;
      let err = session
        .execute_simple(
          "INSERT INTO hv_cte VALUES (8, '[1,0,0]'), (9, NULL)",
          budget,
          &AbortSource::new().token(),
        )
        .await
        .expect_err("the second row violates NOT NULL");
      assert_eq!(err.sqlstate, "23502");
      assert!(ann_id_li(&mut session, "hv_cte").await?.is_empty());
      Ok::<(), Box<dyn error::Error>>(())
    })
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}
