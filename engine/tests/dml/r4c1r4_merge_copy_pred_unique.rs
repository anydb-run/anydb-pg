//! End-to-end regressions of the r4c1r4 MERGE/COPY text-predicate unique
//! wiring.
//!
//! Since `f647e2a3` the DDL layer compiles index predicates eagerly and
//! rejects text forms with `0A000`, so text-form partial unique indexes can
//! only be loaded from legacy catalogs; this wiring is defense-in-depth
//! against such stock snapshots.
//!
//! One partial unique index declared with a text predicate guards every
//! scenario: a violating `MERGE` insert arm, a violating in-place `MERGE`
//! update arm and a violating `COPY FROM` row must fail with `23505`, and a
//! compliant row must land in the store. The two serializable scenarios pin
//! the write-skew coordination of the same arms: disjoint `MERGE` writers on
//! one predicated-unique table must abort the second commit with `40001`,
//! whether the epoch arrives through the probe funnel or the target scan.

use std::{borrow::Cow, error, rc::Rc};

use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, SessionHandle, auth::try_auth_lookup};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use hio::MockRuntime;
use hio_sync::AbortSource;
use outcome::{instance, row_li, sql};
use support::MockInstance;
use worker::{diag, on_worker};

use crate::{outcome, support, worker};

type TestResult = Result<(), Box<dyn error::Error>>;

/// Session over one shared instance, driven through the owned-query helper.
type OwnSession = SessionHandle<ScopedMemKvStore>;

async fn own_session(inst: &MockInstance) -> Result<OwnSession, String> {
  inst.session().map_err(|error| error.to_string())
}

async fn spi_session() -> Result<EmbedSqlSession<ScopedMemKvStore>, Box<dyn error::Error>> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
  let (org, database, role) = engine
    .seed(
      "r4c1r4",
      "r4c1r4_db",
      "r4c1r4_user",
      TimeoutCeiling::default(),
    )
    .await?;
  let auth = try_auth_lookup(org, database, role)
    .expect("auth lookup requires non-zero tenant and role ids")
    .identity
    .clone();
  Ok(EmbedSqlSession::new(engine, auth))
}

/// Extracts the one row set a verification query produces.
fn rows_of(out: &[ExecOutput<'_>]) -> Result<Vec<Vec<String>>, String> {
  let [ExecOutput::RowSet(batch)] = out else {
    return Err(String::from("row set expected"));
  };
  Ok(
    batch
      .row_li
      .iter()
      .map(|row| {
        (0..row.len())
          .map(|idx| {
            row[idx]
              .map(String::from_utf8_lossy)
              .map_or_else(|| String::from("NULL"), Cow::into_owned)
          })
          .collect()
      })
      .collect(),
  )
}

#[test]
fn merge_insert_arm_reports_23505_and_stores_compliant_rows() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let inst = instance().await?;
      let mut session = own_session(&inst).await?;
      sql(
        session
          .execute(
            "CREATE TABLE mi (id int PRIMARY KEY, tag text, v int); \
             CREATE UNIQUE INDEX mi_tag_u ON mi (tag) WHERE v > 0; \
             INSERT INTO mi VALUES (1, 'dupe', 1); \
             CREATE TABLE mi_src (id int, tag text, v int); \
             INSERT INTO mi_src VALUES (5, 'dupe', 1), (6, 'fresh', 1)",
          )
          .await,
      )?;
      let err = session
        .execute(
          "MERGE INTO mi USING mi_src ON mi.id = mi_src.id \
           WHEN NOT MATCHED THEN INSERT (id, tag, v) \
           VALUES (mi_src.id, mi_src.tag, mi_src.v)",
        )
        .await
        .expect_err("a text-predicate unique hit on the insert arm must raise 23505");
      assert_eq!(err.sqlstate, "23505");
      sql(session.execute("DELETE FROM mi_src WHERE id = 5").await)?;
      sql(
        session
          .execute(
            "MERGE INTO mi USING mi_src ON mi.id = mi_src.id \
             WHEN NOT MATCHED THEN INSERT (id, tag, v) \
             VALUES (mi_src.id, mi_src.tag, mi_src.v)",
          )
          .await,
      )?;
      let out = sql(session.execute("SELECT id, tag FROM mi ORDER BY id").await)?;
      assert_eq!(
        row_li(&out),
        vec![
          vec![String::from("1"), String::from("dupe")],
          vec![String::from("6"), String::from("fresh")],
        ]
      );
      Ok::<(), String>(())
    })?;
    Ok(())
  })
}

#[test]
fn merge_update_arm_reports_23505_and_keeps_clean_update() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let inst = instance().await?;
      let mut session = own_session(&inst).await?;
      sql(
        session
          .execute(
            "CREATE TABLE mu (id int PRIMARY KEY, tag text, v int); \
             CREATE UNIQUE INDEX mu_tag_u ON mu (tag) WHERE v > 0; \
             INSERT INTO mu VALUES (1, 'a', 0), (2, 'dupe', 1); \
             CREATE TABLE mu_src (id int, tag text, v int); \
             INSERT INTO mu_src VALUES (1, 'dupe', 1)",
          )
          .await,
      )?;
      let err = session
        .execute(
          "MERGE INTO mu USING mu_src ON mu.id = mu_src.id \
           WHEN MATCHED THEN UPDATE SET tag = mu_src.tag, v = mu_src.v",
        )
        .await
        .expect_err("a text-predicate unique hit on the update arm must raise 23505");
      assert_eq!(err.sqlstate, "23505");
      sql(session.execute("DELETE FROM mu_src").await)?;
      sql(
        session
          .execute("INSERT INTO mu_src VALUES (1, 'renamed', 1)")
          .await,
      )?;
      sql(
        session
          .execute(
            "MERGE INTO mu USING mu_src ON mu.id = mu_src.id \
             WHEN MATCHED THEN UPDATE SET tag = mu_src.tag, v = mu_src.v",
          )
          .await,
      )?;
      let out = sql(
        session
          .execute("SELECT id, tag, v FROM mu ORDER BY id")
          .await,
      )?;
      assert_eq!(
        row_li(&out),
        vec![
          vec![
            String::from("1"),
            String::from("renamed"),
            String::from("1")
          ],
          vec![String::from("2"), String::from("dupe"), String::from("1")],
        ]
      );
      Ok::<(), String>(())
    })?;
    Ok(())
  })
}

#[test]
fn copy_reports_23505_and_stores_compliant_rows() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let scenario = async {
        let mut session = spi_session().await?;
        sql(
          session
            .execute_simple(
              "CREATE TABLE mc (id int PRIMARY KEY, tag text, v int); \
               CREATE UNIQUE INDEX mc_tag_u ON mc (tag) WHERE v > 0; \
               INSERT INTO mc VALUES (1, 'dupe', 1)",
              TimeoutBudget::empty(),
              &AbortSource::new().token(),
            )
            .await,
        )?;
        let budget = TimeoutBudget::empty();
        session
          .execute_simple("COPY mc FROM STDIN", budget, &AbortSource::new().token())
          .await
          .map_err(diag)?;
        let sqlstate = match session
          .copy_in_data(b"5\tdupe\t1\n", budget, &AbortSource::new().token())
          .await
        {
          Err(diag) => diag.sqlstate,
          Ok(()) => match session
            .copy_in_finish(budget, &AbortSource::new().token())
            .await
          {
            Ok(_) => {
              return Err(
                String::from("a text-predicate unique hit on COPY must raise 23505").into(),
              );
            }
            Err(diag) => diag.sqlstate,
          },
        };
        assert_eq!(sqlstate, "23505");
        session
          .execute_simple("COPY mc FROM STDIN", budget, &AbortSource::new().token())
          .await
          .map_err(diag)?;
        session
          .copy_in_data(b"6\tfresh\t1\n", budget, &AbortSource::new().token())
          .await
          .map_err(diag)?;
        let row_cnt = session
          .copy_in_finish(budget, &AbortSource::new().token())
          .await
          .map_err(diag)?;
        assert_eq!(row_cnt, 1);
        let out = session
          .execute_simple(
            "SELECT id, tag FROM mc ORDER BY id",
            budget,
            &AbortSource::new().token(),
          )
          .await
          .map_err(diag)?;
        assert_eq!(
          rows_of(&out)?,
          vec![
            vec![String::from("1"), String::from("dupe")],
            vec![String::from("6"), String::from("fresh")],
          ]
        );
        Ok::<(), Box<dyn error::Error>>(())
      };
      scenario.await.map_err(|err| err.to_string())?;
      Ok::<(), String>(())
    })?;
    Ok(())
  })
}

#[test]
fn merge_insert_write_skew_aborts_second_serializable_commit() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let inst = instance().await?;
      let mut s1 = own_session(&inst).await?;
      let mut s2 = own_session(&inst).await?;
      sql(
        s1.execute(
          "CREATE TABLE mi_skew (id int PRIMARY KEY, tag text, v int); \
             CREATE UNIQUE INDEX mi_skew_tag_u ON mi_skew (tag) WHERE v > 0; \
             CREATE TABLE skew_a (id int, tag text, v int); \
             INSERT INTO skew_a VALUES (1, 'a', 1); \
             CREATE TABLE skew_b (id int, tag text, v int); \
             INSERT INTO skew_b VALUES (2, 'b', 1)",
        )
        .await,
      )?;
      sql(s1.execute("BEGIN ISOLATION LEVEL SERIALIZABLE").await)?;
      sql(s2.execute("BEGIN ISOLATION LEVEL SERIALIZABLE").await)?;
      // Both arms insert disjoint rows under the same predicate: the predicate
      // epoch must reach the transaction through the probe funnel or the
      // target scan, so the second commit sees the first writer's bucket bump.
      sql(
        s1.execute(
          "MERGE INTO mi_skew USING skew_a ON mi_skew.id = skew_a.id \
             WHEN NOT MATCHED THEN INSERT (id, tag, v) \
             VALUES (skew_a.id, skew_a.tag, skew_a.v)",
        )
        .await,
      )?;
      sql(
        s2.execute(
          "MERGE INTO mi_skew USING skew_b ON mi_skew.id = skew_b.id \
             WHEN NOT MATCHED THEN INSERT (id, tag, v) \
             VALUES (skew_b.id, skew_b.tag, skew_b.v)",
        )
        .await,
      )?;
      sql(s1.execute("COMMIT").await)?;
      let err = s2
        .execute("COMMIT")
        .await
        .expect_err("the second serializable commit must reject the skew");
      assert_eq!(err.sqlstate, "40001");
      Ok::<(), String>(())
    })?;
    Ok(())
  })
}

#[test]
fn merge_update_write_skew_aborts_second_serializable_commit() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let inst = instance().await?;
      let mut s1 = own_session(&inst).await?;
      let mut s2 = own_session(&inst).await?;
      sql(
        s1.execute(
          "CREATE TABLE mu_skew (id int PRIMARY KEY, tag text, v int); \
             CREATE UNIQUE INDEX mu_skew_tag_u ON mu_skew (tag) WHERE v > 0; \
             INSERT INTO mu_skew VALUES (1, 'a', 0), (2, 'b', 0); \
             CREATE TABLE mu_skew_a (id int, v int); \
             INSERT INTO mu_skew_a VALUES (1, 1); \
             CREATE TABLE mu_skew_b (id int, v int); \
             INSERT INTO mu_skew_b VALUES (2, 2)",
        )
        .await,
      )?;
      sql(s1.execute("BEGIN ISOLATION LEVEL SERIALIZABLE").await)?;
      sql(s2.execute("BEGIN ISOLATION LEVEL SERIALIZABLE").await)?;
      // Both arms rewrite disjoint rows into the predicate: the predicate
      // epoch must reach the transaction through the probe funnel or the
      // target scan, so the second commit sees the first writer's bucket bump.
      sql(
        s1.execute(
          "MERGE INTO mu_skew USING mu_skew_a ON mu_skew.id = mu_skew_a.id \
             WHEN MATCHED THEN UPDATE SET v = mu_skew_a.v",
        )
        .await,
      )?;
      sql(
        s2.execute(
          "MERGE INTO mu_skew USING mu_skew_b ON mu_skew.id = mu_skew_b.id \
             WHEN MATCHED THEN UPDATE SET v = mu_skew_b.v",
        )
        .await,
      )?;
      sql(s1.execute("COMMIT").await)?;
      let err = s2
        .execute("COMMIT")
        .await
        .expect_err("the second serializable commit must reject the skew");
      assert_eq!(err.sqlstate, "40001");
      Ok::<(), String>(())
    })?;
    Ok(())
  })
}
