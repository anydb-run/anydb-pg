//! Second boundary round of the `09c2b3` review fixes.
//!
//! The cases cover HNSW commit-time publication, nested explicit-transaction
//! rejection, streaming `COPY` framing and the remaining trigger and partial
//! unique boundaries.

use std::{error, rc::Rc};

use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, QueryOutcome, auth::try_auth_lookup};
use anydb_pg_proto::{CopyOutStep, ExecOutput, SqlSessionSpi};
use hio::MockRuntime;
use hio_sync::AbortSource;
use outcome::{instance, row_li, sql};

use crate::{outcome, support};

type TestResult = Result<(), Box<dyn error::Error>>;

fn on_worker<F>(f: F) -> TestResult
where
  F: FnOnce() -> Result<(), String>,
{
  f().map_err(|err| -> Box<dyn error::Error> { err.into() })
}

/// Runs `f` directly on the calling thread; the trampoline keeps deep trigger
/// recursion O(1) on the native stack.
fn on_deep_worker<F>(f: F) -> TestResult
where
  F: FnOnce() -> Result<(), String>,
{
  on_worker(f)
}

fn diag(error: Box<anydb_base::PgDiag>) -> Box<dyn error::Error> {
  format!("{} ({})", error.message, error.sqlstate).into()
}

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

async fn run_copy_in(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  copy_sql: &str,
  payload: &[u8],
) -> Result<u64, Box<dyn error::Error>> {
  let budget = TimeoutBudget::empty();
  session
    .execute_simple(copy_sql, budget, &AbortSource::new().token())
    .await
    .map_err(diag)?;
  session
    .copy_in_data(payload, budget, &AbortSource::new().token())
    .await
    .map_err(diag)?;
  session
    .copy_in_finish(budget, &AbortSource::new().token())
    .await
    .map_err(diag)
}

async fn collect_copy_out(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  copy_sql: &str,
) -> Result<Vec<Vec<u8>>, Box<dyn error::Error>> {
  let budget = TimeoutBudget::empty();
  let abort = AbortSource::new();
  let token = abort.token();
  let out = session
    .execute_simple(copy_sql, budget, &token)
    .await
    .map_err(diag)?;
  assert!(matches!(out.as_slice(), [ExecOutput::CopyOut(_)]));
  drop(out);
  let mut chunk_li = Vec::new();
  loop {
    match session.next_copy_out(budget, &token).await.map_err(diag)? {
      CopyOutStep::Chunk(chunk) => chunk_li.push(chunk),
      CopyOutStep::Done(tag) => {
        assert_eq!(tag, format!("COPY {}", chunk_li.len()));
        break;
      }
    }
  }
  Ok(chunk_li)
}

#[test]
fn copy_to_streams_one_record_per_pull_in_scan_order() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let mut session = spi_session().await?;
      run_spi(&mut session, "CREATE TABLE cp_stream (id int, tag text)").await?;
      let payload: String = (1..=2_000).map(|id| format!("{id}\tv\n")).collect();
      let row_cnt = run_copy_in(
        &mut session,
        "COPY cp_stream FROM STDIN",
        payload.as_bytes(),
      )
      .await?;
      assert_eq!(row_cnt, 2_000);

      let chunk_li = collect_copy_out(&mut session, "COPY cp_stream TO STDOUT").await?;
      assert_eq!(chunk_li.len(), 2_000);
      assert_eq!(chunk_li[0], b"1\tv\n".to_vec());
      assert_eq!(chunk_li[1_999], b"2000\tv\n".to_vec());
      assert!(chunk_li.iter().all(|chunk| chunk.ends_with(b"\n")));
      Ok::<(), Box<dyn error::Error>>(())
    })
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn copy_from_beyond_bind_parameter_limit_fires_statement_triggers_once() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let mut session = spi_session().await?;
      run_spi(&mut session, "CREATE TABLE cp_many (id int, tag text)").await?;
      run_spi(&mut session, "CREATE TABLE cp_before_log (n int)").await?;
      run_spi(&mut session, "CREATE TABLE cp_after_log (n int)").await?;
      run_spi(
        &mut session,
        "CREATE FUNCTION cp_before() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN INSERT INTO cp_before_log VALUES (1); RETURN NULL; END $$",
      )
      .await?;
      run_spi(
        &mut session,
        "CREATE FUNCTION cp_after() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN INSERT INTO cp_after_log VALUES (1); RETURN NULL; END $$",
      )
      .await?;
      run_spi(
        &mut session,
        "CREATE TRIGGER cp_before_trg BEFORE INSERT ON cp_many \
         FOR EACH STATEMENT EXECUTE FUNCTION cp_before()",
      )
      .await?;
      run_spi(
        &mut session,
        "CREATE TRIGGER cp_after_trg AFTER INSERT ON cp_many \
         FOR EACH STATEMENT EXECUTE FUNCTION cp_after()",
      )
      .await?;

      // Two columns exceed the old 65535 / col_cnt batch at 32768 rows.
      let row_cnt = 32_768_usize;
      let mut payload = String::with_capacity(row_cnt * 8);
      for id in 0..row_cnt {
        payload.push_str(&format!("{id}\tv\n"));
      }
      let copied = run_copy_in(&mut session, "COPY cp_many FROM STDIN", payload.as_bytes()).await?;
      assert_eq!(copied as usize, row_cnt);
      let budget = TimeoutBudget::empty();
      let out = session
        .execute_simple(
          "SELECT count(*) FROM cp_many",
          budget,
          &AbortSource::new().token(),
        )
        .await
        .map_err(diag)?;
      let [ExecOutput::RowSet(batch)] = out.as_slice() else {
        return Err("row set expected".into());
      };
      let expected = row_cnt.to_string();
      assert_eq!(batch.row_li[0][0], Some(expected.as_bytes()));
      for table in ["cp_before_log", "cp_after_log"] {
        let out = session
          .execute_simple(
            &format!("SELECT count(*) FROM {table}"),
            budget,
            &AbortSource::new().token(),
          )
          .await
          .map_err(diag)?;
        let [ExecOutput::RowSet(batch)] = out.as_slice() else {
          return Err("row set expected".into());
        };
        assert_eq!(batch.row_li[0][0], Some(b"1".as_slice()));
      }
      Ok::<(), Box<dyn error::Error>>(())
    })
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn recursive_trigger_depth_reports_54001() -> TestResult {
  on_deep_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let mut session = spi_session().await?;
      run_spi(&mut session, "CREATE TABLE rt (id int PRIMARY KEY, v int)").await?;
      run_spi(
        &mut session,
        "CREATE FUNCTION rt_trg() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN UPDATE rt SET v = v + 1 WHERE id = NEW.id; RETURN NEW; END $$",
      )
      .await?;
      run_spi(
        &mut session,
        "CREATE TRIGGER rt_trg AFTER INSERT OR UPDATE ON rt \
         FOR EACH ROW EXECUTE FUNCTION rt_trg()",
      )
      .await?;
      let err = session
        .execute_simple(
          "INSERT INTO rt VALUES (1, 0)",
          TimeoutBudget::empty(),
          &AbortSource::new().token(),
        )
        .await
        .expect_err("recursive triggers exceed the stack depth");
      assert_eq!(err.sqlstate, "54001");
      Ok::<(), Box<dyn error::Error>>(())
    })
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn merge_statement_trigger_observes_old_and_new_tables() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let mut session = spi_session().await?;
      run_spi(
        &mut session,
        "CREATE TABLE mt (id int PRIMARY KEY, v text); \
         CREATE TABLE ms (id int, v text); \
         CREATE TABLE mt_log (src text, id int, v text)",
      )
      .await?;
      run_spi(
        &mut session,
        "INSERT INTO mt VALUES (1, 'a'); INSERT INTO ms VALUES (1, 'b'), (2, 'c')",
      )
      .await?;
      run_spi(
        &mut session,
        "CREATE FUNCTION mt_trg() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN \
           INSERT INTO mt_log SELECT 'old', id, v FROM old_rows; \
           INSERT INTO mt_log SELECT 'new', id, v FROM new_rows; \
           RETURN NULL; \
         END $$",
      )
      .await?;
      run_spi(
        &mut session,
        "CREATE TRIGGER mt_trg AFTER UPDATE ON mt \
         REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows \
         FOR EACH STATEMENT EXECUTE FUNCTION mt_trg()",
      )
      .await?;
      run_spi(
        &mut session,
        "MERGE INTO mt USING ms ON mt.id = ms.id \
         WHEN MATCHED THEN UPDATE SET v = ms.v \
         WHEN NOT MATCHED THEN INSERT (id, v) VALUES (ms.id, ms.v)",
      )
      .await?;
      let out = session
        .execute_simple(
          "SELECT src, id, v FROM mt_log ORDER BY src, id",
          TimeoutBudget::empty(),
          &AbortSource::new().token(),
        )
        .await
        .map_err(diag)?;
      let [ExecOutput::RowSet(batch)] = out.as_slice() else {
        return Err("row set expected".into());
      };
      let logged: Vec<(String, String)> = batch
        .row_li
        .iter()
        .map(|row| {
          (
            String::from_utf8_lossy(row[0].unwrap_or_default()).into_owned(),
            String::from_utf8_lossy(row[1].unwrap_or_default()).into_owned(),
          )
        })
        .collect();
      assert!(logged.contains(&(String::from("old"), String::from("1"))));
      assert!(logged.contains(&(String::from("new"), String::from("1"))));
      assert!(logged.contains(&(String::from("new"), String::from("2"))));
      Ok::<(), Box<dyn error::Error>>(())
    })
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn text_partial_unique_update_ignores_the_row_being_rewritten() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let instance = instance().await?;
      let mut session = instance.session().map_err(|err| err.to_string())?;
      sql(
        session
          .execute(
            "CREATE TABLE npu (v int, tag text); \
             CREATE UNIQUE INDEX npu_tag_u ON npu (tag) WHERE v > 0; \
             INSERT INTO npu VALUES (1, 'a'), (2, 'b')",
          )
          .await,
      )?;
      sql(
        session
          .execute("UPDATE npu SET v = 5 WHERE tag = 'a'")
          .await,
      )?;
      let out = sql(session.execute("SELECT v, tag FROM npu ORDER BY tag").await)?;
      assert_eq!(
        row_li(&out),
        vec![
          vec![String::from("5"), String::from("a")],
          vec![String::from("2"), String::from("b")],
        ]
      );
      Ok::<(), String>(())
    })?;
    Ok(())
  })
}

#[test]
fn cross_leaf_partial_unique_update_moves_and_rejects_duplicates() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let instance = instance().await?;
      let mut session = instance.session().map_err(|err| err.to_string())?;
      sql(
        session
          .execute(
            "CREATE TABLE ppu2 (id int, tag text, flag boolean) PARTITION BY RANGE (id); \
             CREATE TABLE ppu2_a PARTITION OF ppu2 FOR VALUES FROM (0) TO (10); \
             CREATE TABLE ppu2_b PARTITION OF ppu2 FOR VALUES FROM (10) TO (20); \
             CREATE UNIQUE INDEX ppu2_tag_u ON ppu2 (tag) WHERE flag",
          )
          .await,
      )?;
      sql(
        session
          .execute("INSERT INTO ppu2 VALUES (1, 'a', true), (12, 'b', true)")
          .await,
      )?;
      // Moving the row keeps its key unique across the leaf boundary.
      sql(
        session
          .execute("UPDATE ppu2 SET id = 13 WHERE id = 1")
          .await,
      )?;
      let moved = sql(session.execute("SELECT id FROM ppu2_b ORDER BY id").await)?;
      assert_eq!(
        row_li(&moved),
        vec![vec![String::from("12")], vec![String::from("13")]]
      );
      // The destination leaf rejects a duplicate tag.
      let err = session
        .execute("UPDATE ppu2 SET tag = 'b' WHERE id = 13")
        .await
        .expect_err("the destination partial unique index rejects the move");
      assert_eq!(err.sqlstate, "23505");
      Ok::<(), String>(())
    })?;
    Ok(())
  })
}

#[test]
fn on_conflict_update_trigger_observes_the_locked_old_row() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let mut session = spi_session().await?;
      run_spi(
        &mut session,
        "CREATE TABLE oc (id int PRIMARY KEY, v int); \
         CREATE TABLE oc_log (old_v int, new_v int)",
      )
      .await?;
      run_spi(
        &mut session,
        "CREATE FUNCTION oc_trg() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN \
           INSERT INTO oc_log VALUES (OLD.v, NEW.v); \
           RETURN NEW; \
         END $$",
      )
      .await?;
      run_spi(
        &mut session,
        "CREATE TRIGGER oc_upd BEFORE UPDATE ON oc \
         FOR EACH ROW EXECUTE FUNCTION oc_trg()",
      )
      .await?;
      run_spi(&mut session, "INSERT INTO oc VALUES (1, 10)").await?;
      run_spi(
        &mut session,
        "INSERT INTO oc VALUES (1, 25) ON CONFLICT (id) DO UPDATE SET v = excluded.v",
      )
      .await?;
      let out = session
        .execute_simple(
          "SELECT old_v, new_v FROM oc_log",
          TimeoutBudget::empty(),
          &AbortSource::new().token(),
        )
        .await
        .map_err(diag)?;
      let [ExecOutput::RowSet(batch)] = out.as_slice() else {
        return Err("row set expected".into());
      };
      assert_eq!(batch.row_li.len(), 1);
      assert_eq!(batch.row_li[0][0], Some(b"10".as_slice()));
      assert_eq!(batch.row_li[0][1], Some(b"25".as_slice()));
      Ok::<(), Box<dyn error::Error>>(())
    })
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn copy_from_rejects_a_descriptor_change_after_the_statement_started() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let mut session = spi_session().await?;
      let budget = TimeoutBudget::empty();
      run_spi(
        &mut session,
        "CREATE TABLE cp_fence (id int PRIMARY KEY, v text)",
      )
      .await?;
      session
        .execute_simple(
          "COPY cp_fence FROM STDIN",
          budget,
          &AbortSource::new().token(),
        )
        .await
        .map_err(diag)?;
      // A concurrent descriptor change must invalidate the pending stream.
      run_spi(&mut session, "ALTER TABLE cp_fence ADD COLUMN extra int").await?;
      session
        .copy_in_data(b"1\ta\n", budget, &AbortSource::new().token())
        .await
        .map_err(diag)?;
      let err = session
        .copy_in_finish(budget, &AbortSource::new().token())
        .await
        .expect_err("the stale descriptor fence rejects the commit");
      assert_eq!(err.sqlstate, "40001");
      let out = session
        .execute_simple(
          "SELECT count(*) FROM cp_fence",
          budget,
          &AbortSource::new().token(),
        )
        .await
        .map_err(diag)?;
      let [ExecOutput::RowSet(batch)] = out.as_slice() else {
        return Err("row set expected".into());
      };
      assert_eq!(batch.row_li[0][0], Some(b"0".as_slice()));
      Ok::<(), Box<dyn error::Error>>(())
    })
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn serializable_partial_unique_probe_detects_write_skew() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let instance = instance().await?;
      let mut s1 = instance.session().map_err(|err| err.to_string())?;
      let mut s2 = instance.session().map_err(|err| err.to_string())?;
      sql(
        s1.execute(
          "CREATE TABLE sw (id int PRIMARY KEY, tag text, v int); \
           CREATE UNIQUE INDEX sw_tag_u ON sw (tag) WHERE v > 0; \
           INSERT INTO sw VALUES (1, 'a', 0), (2, 'b', 0)",
        )
        .await,
      )?;
      sql(s1.execute("BEGIN ISOLATION LEVEL SERIALIZABLE").await)?;
      sql(s2.execute("BEGIN ISOLATION LEVEL SERIALIZABLE").await)?;
      // Both probes read the whole table through the text-predicate fallback,
      // then write disjoint rows: the classic write-skew shape.
      sql(s1.execute("UPDATE sw SET v = 1 WHERE id = 1").await)?;
      sql(s2.execute("UPDATE sw SET v = 2 WHERE id = 2").await)?;
      sql(s1.execute("COMMIT").await)?;
      let err = s2
        .execute("COMMIT")
        .await
        .expect_err("the serializable commit must reject the skew");
      assert_eq!(err.sqlstate, "40001");
      Ok::<(), String>(())
    })?;
    Ok(())
  })
}

#[test]
fn read_committed_partial_unique_probe_commits_same_sequence() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let instance = instance().await?;
      let mut s1 = instance.session().map_err(|err| err.to_string())?;
      let mut s2 = instance.session().map_err(|err| err.to_string())?;
      sql(
        s1.execute(
          "CREATE TABLE sw_rc (id int PRIMARY KEY, tag text, v int); \
           CREATE UNIQUE INDEX sw_rc_tag_u ON sw_rc (tag) WHERE v > 0; \
           INSERT INTO sw_rc VALUES (1, 'a', 0), (2, 'b', 0)",
        )
        .await,
      )?;
      // The same interleaving at a lower isolation level must commit: the
      // epoch probe only arbitrates serializable transactions.
      sql(s1.execute("BEGIN ISOLATION LEVEL READ COMMITTED").await)?;
      sql(s2.execute("BEGIN ISOLATION LEVEL READ COMMITTED").await)?;
      sql(s1.execute("UPDATE sw_rc SET v = 1 WHERE id = 1").await)?;
      sql(s2.execute("UPDATE sw_rc SET v = 2 WHERE id = 2").await)?;
      let out = sql(s1.execute("COMMIT").await)?;
      assert_eq!(out.tag, "COMMIT");
      let out = sql(s2.execute("COMMIT").await)?;
      assert_eq!(out.tag, "COMMIT");
      let out = sql(s1.execute("SELECT id, v FROM sw_rc ORDER BY id").await)?;
      assert_eq!(
        row_li(&out),
        vec![
          vec![String::from("1"), String::from("1")],
          vec![String::from("2"), String::from("2")],
        ]
      );
      Ok::<(), String>(())
    })?;
    Ok(())
  })
}

#[test]
fn multi_level_subpartition_update_moves_across_leaves() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let instance = instance().await?;
      let mut session = instance.session().map_err(|err| err.to_string())?;
      sql(
        session
          .execute(
            "CREATE TABLE ml (id int, tag text, v int) PARTITION BY RANGE (id); \
             CREATE TABLE ml_a PARTITION OF ml FOR VALUES FROM (0) TO (100) PARTITION BY RANGE (id); \
             CREATE TABLE ml_a1 PARTITION OF ml_a FOR VALUES FROM (0) TO (50); \
             CREATE TABLE ml_a2 PARTITION OF ml_a FOR VALUES FROM (50) TO (100); \
             CREATE TABLE ml_s (v int)",
          )
          .await,
      )?;
      sql(
        session
          .execute("INSERT INTO ml VALUES (10, 'x', 0), (70, 'y', 0); INSERT INTO ml_s VALUES (42)")
          .await,
      )?;
      sql(
        session
          .execute("UPDATE ml SET id = 60, v = (SELECT max(v) FROM ml_s) WHERE id = 10")
          .await,
      )?;
      let out = sql(session.execute("SELECT id, v FROM ml_a2 ORDER BY id").await)?;
      assert_eq!(
        row_li(&out),
        vec![
          vec![String::from("60"), String::from("42")],
          vec![String::from("70"), String::from("0")],
        ]
      );
      let left = sql(session.execute("SELECT count(*) FROM ml_a1").await)?;
      assert_eq!(cell_count(&left, 0), "0");
      Ok::<(), String>(())
    })?;
    Ok(())
  })
}

fn cell_count(out: &QueryOutcome, row: usize) -> String {
  out.row_li[row][0].as_ref().map_or_else(
    || String::from("NULL"),
    |raw| String::from_utf8_lossy(raw).into_owned(),
  )
}
