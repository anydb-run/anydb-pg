//! Regression tests for expression GIN `TsConfig` propagation, `ReadCommitted`
//! pessimistic row locking, `NOWAIT`/`SKIP LOCKED`, and EPQ re-evaluation.

use std::{error, rc::Rc};

use anydb_base::TimeoutCeiling;
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, QueryOutcome, auth::try_auth_lookup};
use hio::MockRuntime;
use simple::{exec, try_exec};
use stack::on_test_stack;

use crate::{simple, stack, support};

type TestResult = Result<(), Box<dyn error::Error>>;

async fn new_engine_session_pair() -> Result<
  (
    EmbedSqlSession<ScopedMemKvStore>,
    EmbedSqlSession<ScopedMemKvStore>,
  ),
  Box<dyn error::Error>,
> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
  let (org, db, role) = engine
    .seed("rc_org", "rc_db", "rc_user", TimeoutCeiling::default())
    .await?;
  let auth = try_auth_lookup(org, db, role)
    .expect("auth lookup requires non-zero tenant and role ids")
    .identity
    .clone();
  let s1 = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
  let s2 = EmbedSqlSession::new(engine, auth);
  Ok((s1, s2))
}

fn cell(res: &QueryOutcome, row: usize, col: usize) -> String {
  res.row_li[row][col].as_ref().map_or_else(
    || String::from("NULL"),
    |raw| String::from_utf8_lossy(raw).into_owned(),
  )
}

#[test]
fn gin_expression_index_respects_tsconfig() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let (mut session, _) = new_engine_session_pair().await?;

      exec(&mut session, "CREATE TABLE docs (id int8 PRIMARY KEY, body text)").await?;
      exec(
        &mut session,
        "CREATE INDEX idx_docs_simple ON docs USING gin (to_tsvector('simple'::regconfig, body))",
      )
      .await?;
      exec(
        &mut session,
        "INSERT INTO docs VALUES
          (1, 'running tests quickly'),
          (2, 'run fast'),
          (3, '数据库全文索引测试')",
      )
      .await?;

      let simple_res = exec(
        &mut session,
        "SELECT id FROM docs WHERE to_tsvector('simple', body) @@ to_tsquery('simple', 'run') ORDER BY id",
      )
      .await?;
      assert_eq!(simple_res.row_li.len(), 1);
      assert_eq!(cell(&simple_res, 0, 0), "2");

      let auto_res = exec(
        &mut session,
        "SELECT id FROM docs WHERE to_tsvector('auto', body) @@ to_tsquery('auto', 'run') ORDER BY id",
      )
      .await?;
      assert_eq!(auto_res.row_li.len(), 2);
      assert_eq!(cell(&auto_res, 0, 0), "1");
      assert_eq!(cell(&auto_res, 1, 0), "2");

      let zh_res = exec(
        &mut session,
        "SELECT id FROM docs WHERE to_tsvector('auto', body) @@ to_tsquery('auto', '数据库')",
      )
      .await?;
      assert_eq!(zh_res.row_li.len(), 1);
      assert_eq!(cell(&zh_res, 0, 0), "3");

      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|e| e.to_string())?;
    Ok(())
  })
}

#[test]
fn read_committed_for_update_nowait_and_skip_locked() -> TestResult {
  on_test_stack(|| {
    (|| -> TestResult {
      let rt = MockRuntime::new()?;
      rt.block_on(Box::pin(async {
        let (mut s1, mut s2) = new_engine_session_pair().await?;

        exec(
          &mut s1,
          "CREATE TABLE jobs (id int8 PRIMARY KEY, status text)",
        )
        .await?;
        exec(
          &mut s1,
          "INSERT INTO jobs VALUES (1, 'pending'), (2, 'pending'), (3, 'pending')",
        )
        .await?;

        exec(&mut s1, "BEGIN").await?;
        let locked = exec(&mut s1, "SELECT id FROM jobs WHERE id = 1 FOR UPDATE").await?;
        assert_eq!(locked.row_li.len(), 1);
        assert_eq!(cell(&locked, 0, 0), "1");

        exec(&mut s2, "BEGIN").await?;
        let nowait_err = try_exec(
          &mut s2,
          "SELECT id FROM jobs WHERE id = 1 FOR UPDATE NOWAIT",
        )
        .await
        .expect_err("NOWAIT must fail immediately when row is locked");
        assert_eq!(nowait_err.sqlstate, "55P03");
        exec(&mut s2, "ROLLBACK").await?;

        exec(&mut s2, "BEGIN").await?;
        let skipped = exec(
          &mut s2,
          "SELECT id FROM jobs WHERE status = 'pending' ORDER BY id FOR UPDATE SKIP LOCKED LIMIT 1",
        )
        .await?;
        assert_eq!(skipped.row_li.len(), 1);
        assert_eq!(cell(&skipped, 0, 0), "2");
        exec(&mut s2, "ROLLBACK").await?;

        exec(&mut s1, "COMMIT").await?;

        let unlocked = exec(
          &mut s2,
          "SELECT id FROM jobs WHERE id = 1 FOR UPDATE NOWAIT",
        )
        .await?;
        assert_eq!(unlocked.row_li.len(), 1);
        assert_eq!(cell(&unlocked, 0, 0), "1");

        Ok::<(), Box<dyn error::Error>>(())
      }))?;
      Ok(())
    })()
    .map_err(|e| e.to_string())
  })
}

#[test]
fn read_committed_nowait_and_skip_locked_after_concurrent_commit() -> TestResult {
  on_test_stack(|| {
    (|| -> TestResult {
      let rt = MockRuntime::new()?;
      rt.block_on(Box::pin(async {
        let (mut s1, mut s2) = new_engine_session_pair().await?;

        exec(
          &mut s1,
          "CREATE TABLE items (id int8 PRIMARY KEY, val int8)",
        )
        .await?;
        exec(&mut s1, "INSERT INTO items VALUES (1, 10), (2, 20)").await?;

        // s1 begins, takes an initial snapshot, and locks row 1.
        exec(&mut s1, "BEGIN").await?;
        let locked = exec(&mut s1, "SELECT id FROM items WHERE id = 1 FOR UPDATE").await?;
        assert_eq!(cell(&locked, 0, 0), "1");

        // s2 concurrently updates and commits row 2 after s1's start_ts.
        exec(&mut s2, "UPDATE items SET val = 200 WHERE id = 2").await?;

        // In READ COMMITTED, NOWAIT / SKIP LOCKED on a committed write must succeed with
        // the fresh committed value (not 40001) and must keep s1's lock on row 1 intact.
        let nowait_row = exec(
          &mut s1,
          "SELECT val FROM items WHERE id = 2 FOR UPDATE NOWAIT",
        )
        .await?;
        assert_eq!(nowait_row.row_li.len(), 1);
        assert_eq!(cell(&nowait_row, 0, 0), "200");

        let skip_row = exec(
          &mut s1,
          "SELECT val FROM items WHERE id = 2 FOR UPDATE SKIP LOCKED",
        )
        .await?;
        assert_eq!(skip_row.row_li.len(), 1);
        assert_eq!(cell(&skip_row, 0, 0), "200");

        // Verify s1 still holds its lock on row 1 against s2.
        let s2_err = try_exec(
          &mut s2,
          "SELECT id FROM items WHERE id = 1 FOR UPDATE NOWAIT",
        )
        .await
        .expect_err("s1 lock on row 1 must remain held");
        assert_eq!(s2_err.sqlstate, "55P03");

        exec(&mut s1, "COMMIT").await?;
        Ok::<(), Box<dyn error::Error>>(())
      }))?;
      Ok(())
    })()
    .map_err(|e| e.to_string())
  })
}

#[test]
fn read_committed_for_update_limit_after_concurrent_delete() -> TestResult {
  on_test_stack(|| {
    (|| -> TestResult {
      let rt = MockRuntime::new()?;
      rt.block_on(Box::pin(async {
        let (mut s1, mut s2) = new_engine_session_pair().await?;

        exec(
          &mut s1,
          "CREATE TABLE queue (id int8 PRIMARY KEY, tag text)",
        )
        .await?;
        exec(
          &mut s1,
          "INSERT INTO queue VALUES (1, 'a'), (2, 'b'), (3, 'c')",
        )
        .await?;

        exec(&mut s1, "BEGIN").await?;
        let snap = exec(&mut s1, "SELECT COUNT(*) FROM queue").await?;
        assert_eq!(cell(&snap, 0, 0), "3");

        // s2 deletes and commits row 1 while s1 is open at an older start_ts.
        exec(&mut s2, "DELETE FROM queue WHERE id = 1").await?;

        // TableScanExec under ReadCommitted must skip the deleted row without
        // truncating LIMIT 2 down to 1 row.
        let res = exec(
          &mut s1,
          "SELECT id FROM queue ORDER BY id FOR UPDATE LIMIT 2",
        )
        .await?;
        assert_eq!(res.row_li.len(), 2);
        assert_eq!(cell(&res, 0, 0), "2");
        assert_eq!(cell(&res, 1, 0), "3");

        exec(&mut s1, "COMMIT").await?;
        Ok::<(), Box<dyn error::Error>>(())
      }))?;
      Ok(())
    })()
    .map_err(|e| e.to_string())
  })
}

#[test]
fn read_committed_epq_update_and_delete() -> TestResult {
  on_test_stack(|| {
    (|| -> TestResult {
      let rt = MockRuntime::new()?;
      rt.block_on(Box::pin(async {
        let (mut s1, mut s2) = new_engine_session_pair().await?;

        exec(&mut s1, "CREATE TABLE acct (id int8 PRIMARY KEY, bal int8)").await?;
        exec(&mut s1, "INSERT INTO acct VALUES (1, 100), (2, 200)").await?;

        // Concurrent committed UPDATE after s1's BEGIN snapshot: s1's ReadCommitted UPDATE
        // must re-fetch the latest committed row version instead of overwriting with stale bal.
        exec(&mut s1, "BEGIN").await?;
        let snap = exec(&mut s1, "SELECT bal FROM acct WHERE id = 1").await?;
        assert_eq!(cell(&snap, 0, 0), "100");

        exec(&mut s2, "UPDATE acct SET bal = bal + 50 WHERE id = 1").await?;

        let upd = exec(&mut s1, "UPDATE acct SET bal = bal + 10 WHERE id = 1").await?;
        assert_eq!(upd.tag, "UPDATE 1");
        exec(&mut s1, "COMMIT").await?;

        let after_upd = exec(&mut s2, "SELECT bal FROM acct WHERE id = 1").await?;
        assert_eq!(cell(&after_upd, 0, 0), "160");

        // Concurrent committed UPDATE invalidates s1's DELETE predicate under EPQ.
        exec(&mut s1, "BEGIN").await?;
        let snap2 = exec(&mut s1, "SELECT bal FROM acct WHERE id = 2").await?;
        assert_eq!(cell(&snap2, 0, 0), "200");

        exec(&mut s2, "UPDATE acct SET bal = 0 WHERE id = 2").await?;

        let del = exec(&mut s1, "DELETE FROM acct WHERE id = 2 AND bal > 100").await?;
        assert_eq!(del.tag, "DELETE 0");
        exec(&mut s1, "COMMIT").await?;

        let rem = exec(&mut s2, "SELECT bal FROM acct WHERE id = 2").await?;
        assert_eq!(rem.row_li.len(), 1);
        assert_eq!(cell(&rem, 0, 0), "0");

        Ok::<(), Box<dyn error::Error>>(())
      }))?;
      Ok(())
    })()
    .map_err(|e| e.to_string())
  })
}

#[test]
fn gin_elision_keeps_residual_conjuncts_and_config_boundaries() -> TestResult {
  on_test_stack(|| {
    (|| -> TestResult {
      let rt = MockRuntime::new()?;
      rt.block_on(Box::pin(async {
        let (mut session, _) = new_engine_session_pair().await?;

        exec(
          &mut session,
          "CREATE TABLE docs (id int8 PRIMARY KEY, body text)",
        )
        .await?;
        exec(
          &mut session,
          "CREATE INDEX idx_docs_simple ON docs USING gin (to_tsvector('simple'::regconfig, body))",
        )
        .await?;
        exec(
          &mut session,
          "INSERT INTO docs VALUES
          (1, 'running tests quickly'),
          (2, 'run fast'),
          (3, '数据库全文索引测试')",
        )
        .await?;

        // The GIN-covered match is elided while the remaining conjunct still filters.
        let filtered = exec(
          &mut session,
          "SELECT id FROM docs
         WHERE to_tsvector('simple', body) @@ to_tsquery('simple', 'run') AND id > 1
         ORDER BY id",
        )
        .await?;
        assert_eq!(filtered.row_li.len(), 1);
        assert_eq!(cell(&filtered, 0, 0), "2");

        // A different vector config must not reuse the index answer, because the
        // index cannot reproduce `to_tsvector('auto', body)` exactly.
        let cross_cfg = exec(
          &mut session,
          "SELECT id FROM docs
         WHERE to_tsvector('auto', body) @@ to_tsquery('auto', 'run')
         ORDER BY id",
        )
        .await?;
        assert_eq!(cross_cfg.row_li.len(), 2);
        assert_eq!(cell(&cross_cfg, 0, 0), "1");
        assert_eq!(cell(&cross_cfg, 1, 0), "2");

        Ok::<(), Box<dyn error::Error>>(())
      }))?;
      Ok(())
    })()
    .map_err(|e| e.to_string())
  })
}
