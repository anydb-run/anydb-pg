//! End-to-end engine tests for `r18m3b` chunk-streaming simple queries.

use std::{error, rc::Rc};

use anydb_base::{OrgId, PgDiag, TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, auth::try_auth_lookup};
use anydb_pg_proto::{
  DataRowFieldList, ExecOutput, SimpleStreamChunk, SimpleStreamStart, SqlSessionSpi,
};
use hio::MockRuntime;
use hio_sync::AbortSource;

mod support;

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;

fn diag(error: Box<PgDiag>) -> Box<dyn error::Error> {
  format!("{} ({})", error.message, error.sqlstate).into()
}

fn decode_row_li(row_li: &[DataRowFieldList<'_>]) -> Vec<String> {
  row_li
    .iter()
    .map(|row| {
      row
        .first()
        .and_then(|cell| *cell)
        .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
        .unwrap_or_else(|| "NULL".to_owned())
    })
    .collect()
}

#[test]
fn simple_stream_small_buffered_large_streamed_and_abort_clean() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default().validate()?;
    let cluster = MockKvCluster::new();
    let keyspace = support::resolve_keyspace(&cluster, cfg.as_inner())?;
    let backend = cluster.scoped(keyspace.clone());
    let engine = Rc::new(EngineCtx::from_backend_with_keyspace(
      backend,
      keyspace,
      cfg.as_inner(),
    )?);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let identity = try_auth_lookup(org, database, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), identity);
    let abort = AbortSource::new();
    let token = abort.token();

    session
      .execute_simple(
        "CREATE TABLE big_stream (id BIGINT PRIMARY KEY, payload TEXT NOT NULL)",
        TimeoutBudget::empty(),
        &token,
      )
      .await
      .map_err(diag)?;

    let pad = "p".repeat(120);
    let row_cnt = 900_usize;
    let mut values = Vec::with_capacity(row_cnt);
    for i in 0..row_cnt {
      values.push(format!("({i}, '{pad}-{i}')"));
    }
    let insert_sql = format!("INSERT INTO big_stream VALUES {}", values.join(","));
    session
      .execute_simple(&insert_sql, TimeoutBudget::empty(), &token)
      .await
      .map_err(diag)?;

    // 1. Small result stays on the buffered path under the 64 KiB threshold.
    let small = session
      .execute_simple_stream(
        "SELECT payload FROM big_stream WHERE id < 5 ORDER BY id",
        TimeoutBudget::empty(),
        &token,
      )
      .await
      .map_err(diag)?;
    match small {
      SimpleStreamStart::Buffered(out_li) => {
        let Some(ExecOutput::RowSet(batch)) = out_li.into_iter().next() else {
          return Err("expected RowSet for small query".into());
        };
        assert_eq!(batch.row_li.len(), 5);
        assert_eq!(batch.cmd_tag.as_ref(), "SELECT 5");
      }
      SimpleStreamStart::Streaming { .. } => {
        return Err("expected Buffered for small query".into());
      }
    }

    // 2. Large result (> 64 KiB) streams across chunks and matches full output.
    let mut collected = Vec::new();
    let mut chunk_cnt = 0_usize;
    let start = session
      .execute_simple_stream(
        "SELECT payload FROM big_stream ORDER BY id",
        TimeoutBudget::empty(),
        &token,
      )
      .await
      .map_err(diag)?;
    match start {
      SimpleStreamStart::Streaming {
        col_li,
        first_row_li,
      } => {
        assert_eq!(col_li.len(), 1);
        collected.extend(decode_row_li(&first_row_li));
        chunk_cnt += 1;
        drop(col_li);
        drop(first_row_li);
        assert!(!session.can_dehydrate());
        loop {
          match session
            .next_simple_chunk(TimeoutBudget::empty(), &token)
            .await
            .map_err(diag)?
          {
            SimpleStreamChunk::Rows(row_li) => {
              collected.extend(decode_row_li(&row_li));
              chunk_cnt += 1;
            }
            SimpleStreamChunk::End { row_li, cmd_tag } => {
              collected.extend(decode_row_li(&row_li));
              chunk_cnt += 1;
              assert_eq!(cmd_tag.as_ref(), format!("SELECT {row_cnt}"));
              break;
            }
          }
        }
      }
      SimpleStreamStart::Buffered(_) => {
        return Err("expected Streaming for >64 KiB result set".into());
      }
    }
    assert!(chunk_cnt >= 2, "expected multiple chunks, got {chunk_cnt}");
    assert_eq!(collected.len(), row_cnt);
    for (i, val) in collected.iter().enumerate() {
      assert_eq!(val, &format!("{pad}-{i}"));
    }
    assert!(session.can_dehydrate());

    // 3. Aborting an active stream releases the internal portal cleanly.
    let start = session
      .execute_simple_stream(
        "SELECT payload FROM big_stream ORDER BY id",
        TimeoutBudget::empty(),
        &token,
      )
      .await
      .map_err(diag)?;
    assert!(matches!(start, SimpleStreamStart::Streaming { .. }));
    drop(start);
    assert!(!session.can_dehydrate());
    session.abort_simple_stream().await;
    assert!(session.can_dehydrate());

    // 4. `pg_notify` remains valid through `execute_simple_stream`.
    session
      .execute_simple("LISTEN r18m3b_ch", TimeoutBudget::empty(), &token)
      .await
      .map_err(diag)?;
    let _ = session
      .execute_simple_stream(
        "SELECT pg_notify('r18m3b_ch', 'hello')",
        TimeoutBudget::empty(),
        &token,
      )
      .await
      .map_err(diag)?;
    let note_li = SqlSessionSpi::take_notification_li(&mut session);
    assert_eq!(note_li.len(), 1);
    assert_eq!(note_li[0].payload.as_str(), "hello");

    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn simple_stream_runs_stats_opt_and_enforces_txn_guards() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default().validate()?;
    let cluster = MockKvCluster::new();
    let keyspace = support::resolve_keyspace(&cluster, cfg.as_inner())?;
    let backend = cluster.scoped(keyspace.clone());
    let engine = Rc::new(EngineCtx::from_backend_with_keyspace(
      backend,
      keyspace,
      cfg.as_inner(),
    )?);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let org_id = OrgId::new(org.tenant_id);
    let db_id = database.db_id;
    let identity = try_auth_lookup(org, database, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), identity);
    let abort = AbortSource::new();
    let token = abort.token();

    session
      .execute_simple(
        "CREATE TABLE ss_a (id BIGINT PRIMARY KEY, val TEXT)",
        TimeoutBudget::empty(),
        &token,
      )
      .await
      .map_err(diag)?;
    session
      .execute_simple(
        "CREATE TABLE ss_b (id BIGINT PRIMARY KEY, a_id BIGINT)",
        TimeoutBudget::empty(),
        &token,
      )
      .await
      .map_err(diag)?;
    session
      .execute_simple(
        "INSERT INTO ss_a VALUES (1, 'x'), (2, 'y')",
        TimeoutBudget::empty(),
        &token,
      )
      .await
      .map_err(diag)?;
    session
      .execute_simple(
        "INSERT INTO ss_b VALUES (10, 1), (20, 2)",
        TimeoutBudget::empty(),
        &token,
      )
      .await
      .map_err(diag)?;

    // 1. Multi-table join produces correct results through `execute_simple_stream`.
    let join_sql =
      "SELECT ss_a.val, ss_b.id FROM ss_a JOIN ss_b ON ss_a.id = ss_b.a_id ORDER BY ss_a.id";
    let joined = session
      .execute_simple_stream(join_sql, TimeoutBudget::empty(), &token)
      .await
      .map_err(diag)?;
    match joined {
      SimpleStreamStart::Buffered(out_li) => {
        let Some(ExecOutput::RowSet(batch)) = out_li.into_iter().next() else {
          return Err("expected RowSet for join query".into());
        };
        assert_eq!(batch.row_li.len(), 2);
        assert_eq!(batch.cmd_tag.as_ref(), "SELECT 2");
      }
      SimpleStreamStart::Streaming { .. } => {
        return Err("expected Buffered for small join query".into());
      }
    }

    // 2. Corrupt `SYS_STATS` must be caught by `prepare_query_stream_rc` instead of skipped.
    let meta = engine
      .probe()
      .dir
      .borrow()
      .table(org_id, db_id, "ss_a")
      .map(|t| t.meta.clone())
      .ok_or("missing ss_a metadata")?;
    let stat_key = anydb_exec::stats_key(
      meta.org_id,
      meta.db_id,
      meta.phys_table_id,
      anydb_exec::TABLE_STAT_COL,
    );
    let mut txn = engine
      .begin_aux_txn(TimeoutBudget::empty())
      .await
      .map_err(|e| format!("{e:?}"))?;
    txn
      .put(&stat_key, b"BAD_STATS_PAYLOAD")
      .map_err(|e| format!("{e:?}"))?;
    txn.commit().await.map_err(|e| format!("{e:?}"))?;
    let stats_err = match session
      .execute_simple_stream(join_sql, TimeoutBudget::empty(), &token)
      .await
    {
      Ok(_) => return Err("corrupt SYS_STATS must fail execute_simple_stream".into()),
      Err(err) => err,
    };
    assert!(
      stats_err.message.contains("SYS_STATS"),
      "unexpected diagnostic: {} ({})",
      stats_err.message,
      stats_err.sqlstate
    );

    // 3. Explicit transaction error -> FailedTransaction rejects `SELECT 1` with 25P02.
    session
      .execute_simple("BEGIN", TimeoutBudget::empty(), &token)
      .await
      .map_err(diag)?;
    let _ = session
      .execute_simple("SELECT 1 / 0", TimeoutBudget::empty(), &token)
      .await;
    let failed_err = match session
      .execute_simple_stream("SELECT 1", TimeoutBudget::empty(), &token)
      .await
    {
      Ok(_) => return Err("expected 25P02 in failed transaction".into()),
      Err(err) => err,
    };
    assert_eq!(failed_err.sqlstate, "25P02");
    session
      .execute_simple("ROLLBACK", TimeoutBudget::empty(), &token)
      .await
      .map_err(diag)?;

    // 4. Read-only transaction rejects `SELECT ... FOR UPDATE` with 25006.
    session
      .execute_simple("BEGIN READ ONLY", TimeoutBudget::empty(), &token)
      .await
      .map_err(diag)?;
    let ro_err = match session
      .execute_simple_stream(
        "SELECT id FROM ss_a FOR UPDATE",
        TimeoutBudget::empty(),
        &token,
      )
      .await
    {
      Ok(_) => return Err("expected 25006 for FOR UPDATE in read-only transaction".into()),
      Err(err) => err,
    };
    assert_eq!(ro_err.sqlstate, "25006");
    session
      .execute_simple("ROLLBACK", TimeoutBudget::empty(), &token)
      .await
      .map_err(diag)?;

    Ok::<(), Box<dyn error::Error>>(())
  }))
}
