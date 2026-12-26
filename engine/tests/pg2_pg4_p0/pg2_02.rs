use std::{error, rc::Rc};

use anydb_base::{TimeoutBudget, TimeoutCeiling, Tso};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_pg_engine::{
  AnyDbBuilder, AnyDbConfig, AnyDbInstance, EmbedSqlSession, EngineCtx, auth::try_auth_lookup,
};
use anydb_pg_proto::{BindReq, ExecOutput, FormatCode, SqlSessionSpi};
use hio::MockRuntime;
use hio_sync::AbortSource;

use super::{
  TestResult, first_cell_text,
  probe_store::{ProbeCdcFeed, ProbeStore},
  sql, support,
};

#[test]
fn pg2_02_extended_dml_cte_deferred_trigger_fires_and_does_not_leak() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let cluster = MockKvCluster::new();
    let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
    let (probe, _metric) = ProbeStore::new(cluster.scoped(keyspace.clone()));
    let engine = EngineCtx::from_backend_with_keyspace(probe, keyspace, &cfg)?;
    let instance: AnyDbInstance<ProbeStore, ProbeCdcFeed> = AnyDbBuilder::new(cfg)
      .build_with_engine(engine, Tso::ZERO)
      .await?;
    let engine = instance.engine_handle();
    let (org, db, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org, db, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    let mut sess = EmbedSqlSession::new(Rc::clone(&engine), auth);
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new().token();

    sql(
      sess
        .execute_simple(
          "CREATE TABLE parent (id INT PRIMARY KEY);
           CREATE TABLE ok_t (id INT PRIMARY KEY);
           CREATE FUNCTION reject_def() RETURNS trigger AS $$
           BEGIN
             RAISE EXCEPTION 'deferred trigger fired' USING ERRCODE = 'P0001';
             RETURN NULL;
           END;
           $$ LANGUAGE plpgsql;
           CREATE CONSTRAINT TRIGGER parent_def AFTER INSERT ON parent
             DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION reject_def();",
          budget,
          &abort,
        )
        .await,
    )?;

    let fmt = [FormatCode::Text];
    sql(
      sess
        .parse(
          "cte_ins",
          "WITH ins AS (INSERT INTO parent VALUES (1) RETURNING id) SELECT id FROM ins",
          &[],
          budget,
          &abort,
        )
        .await,
    )?;
    // Standalone autocommit extended execution (`Parse` -> `Bind` -> `Execute(0)`):
    // must fire the `INITIALLY DEFERRED` constraint trigger and roll back.
    sql(
      sess
        .bind(BindReq {
          portal: "p",
          stmt: "cte_ins",
          param_format_li: &fmt,
          param_val_li: &[],
          result_format_li: &fmt,
        })
        .await,
    )?;
    let err = sess
      .execute_portal("p", 0, budget, &abort)
      .await
      .expect_err("deferred constraint trigger must reject autocommit DML-CTE portal");
    assert_eq!(err.sqlstate, "P0001", "got {err:?}");
    let _ = sess.sync(false).await;

    // Implicit extended pipeline (`begin_simple_batch` -> `Bind` -> `Execute(0)` -> `Sync(true)`)
    // must also fire the deferred trigger at `Sync` and roll back.
    sql(sess.begin_simple_batch(budget, &abort).await)?;
    sql(
      sess
        .bind(BindReq {
          portal: "p2",
          stmt: "cte_ins",
          param_format_li: &fmt,
          param_val_li: &[],
          result_format_li: &fmt,
        })
        .await,
    )?;
    let _ = sql(sess.execute_portal("p2", 0, budget, &abort).await)?;
    let sync_err = sess
      .sync(true)
      .await
      .expect_err("deferred constraint trigger must reject DML-CTE pipeline at Sync");
    assert_eq!(sync_err.sqlstate, "P0001", "got {sync_err:?}");

    // Row must be rolled back.
    let parent_cnt = sql(
      sess
        .execute_simple("SELECT count(*) FROM parent", budget, &abort)
        .await,
    )?;
    assert_eq!(
      parent_cnt
        .into_iter()
        .next()
        .and_then(first_cell_text)
        .as_deref(),
      Some("0")
    );

    // Subsequent unrelated transaction must succeed with zero leaked deferred triggers.
    sql(
      sess
        .execute_simple("INSERT INTO ok_t VALUES (42)", budget, &abort)
        .await,
    )?;
    let ok_val = sql(
      sess
        .execute_simple("SELECT id FROM ok_t", budget, &abort)
        .await,
    )?;
    assert_eq!(
      ok_val
        .into_iter()
        .next()
        .and_then(first_cell_text)
        .as_deref(),
      Some("42")
    );

    instance.shutdown().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn pg2_02_streaming_portal_enforces_work_mem_and_streams_large_result() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig {
      work_mem: 128 * 1024,
      ..AnyDbConfig::default()
    };
    let cluster = MockKvCluster::new();
    let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
    let (probe, _metric) = ProbeStore::new(cluster.scoped(keyspace.clone()));
    let engine = EngineCtx::from_backend_with_keyspace(probe, keyspace, &cfg)?;
    let instance: AnyDbInstance<ProbeStore, ProbeCdcFeed> = AnyDbBuilder::new(cfg)
      .build_with_engine(engine, Tso::ZERO)
      .await?;
    let engine = instance.engine_handle();
    let (org, db, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org, db, role).expect("auth lookup requires non-zero tenant and role ids").identity;
    let mut sess = EmbedSqlSession::new(Rc::clone(&engine), auth);
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new().token();

    sql(
      sess
        .execute_simple(
          "CREATE TABLE big (id INT PRIMARY KEY, payload TEXT);",
          budget,
          &abort,
        )
        .await,
    )?;
    for batch in 0..15_i32 {
      let batch_start = batch * 100 + 1;
      let batch_end = batch_start + 99;
      sql(
        sess
          .execute_simple(
            &format!(
              "INSERT INTO big SELECT g, repeat('x', 512) FROM generate_series({batch_start}, {batch_end}) g;"
            ),
            budget,
            &abort,
          )
          .await,
      )?;
    }

    // Full unchunked `Execute(max_row = 0)` over ~780 KiB exceeds `work_mem * 4` (512 KiB)
    // inside `pull_portal_stream` and must return `53200` instead of unbounded growth.
    let fmt = [FormatCode::Text];
    sql(
      sess
        .parse("big_q", "SELECT id, payload FROM big", &[], budget, &abort)
        .await,
    )?;
    sql(sess.begin_simple_batch(budget, &abort).await)?;
    sql(
      sess
        .bind(BindReq {
          portal: "p_all",
          stmt: "big_q",
          param_format_li: &fmt,
          param_val_li: &[],
          result_format_li: &fmt,
        })
        .await,
    )?;
    let mem_err = sess
      .execute_portal("p_all", 0, budget, &abort)
      .await
      .expect_err("unbounded Execute(0) past work_mem*4 must fail cleanly");
    assert_eq!(mem_err.sqlstate, "53200", "got {mem_err:?}");
    let _ = sess.sync(false).await;

    // Bounded incremental `Execute(max_row = 100)` across all 1,500 rows stays within
    // `work_mem` per batch and drains every row accurately.
    sql(sess.begin_simple_batch(budget, &abort).await)?;
    sql(
      sess
        .bind(BindReq {
          portal: "p_chunk",
          stmt: "big_q",
          param_format_li: &fmt,
          param_val_li: &[],
          result_format_li: &fmt,
        })
        .await,
    )?;
    let mut total_rows = 0_usize;
    loop {
      match sql(sess.execute_portal("p_chunk", 100, budget, &abort).await)? {
        ExecOutput::RowSet(batch) => {
          total_rows += batch.row_li.len();
          if !batch.suspended {
            break;
          }
        }
        other => panic!("unexpected output {other:?}"),
      }
    }
    assert_eq!(total_rows, 1_500);
    sql(sess.sync(true).await)?;

    instance.shutdown().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))
}
