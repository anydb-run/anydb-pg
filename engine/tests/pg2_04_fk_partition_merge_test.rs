//! `PG2_04`: batched FK validation, short-circuit/paged unindexed FK checks &
//! cascades, partition DML pushdown, and streaming `MERGE`.

use std::{error, rc::Rc};

use anydb_base::{TimeoutBudget, TimeoutCeiling, Tso};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_pg_engine::{
  AnyDbBuilder, AnyDbConfig, AnyDbInstance, EmbedSqlSession, EngineCtx, auth::try_auth_lookup,
};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use hio::MockRuntime;
use hio_sync::AbortSource;
use probe_store::{ProbeCdcFeed, ProbeMetric, ProbeStore};

#[path = "support/probe_store.rs"]
mod probe_store;
#[path = "support/mod.rs"]
mod support;

type TestResult = Result<(), Box<dyn error::Error>>;

async fn setup_probe() -> Result<
  (
    AnyDbInstance<ProbeStore, ProbeCdcFeed>,
    EmbedSqlSession<ProbeStore>,
    Rc<ProbeMetric>,
  ),
  Box<dyn error::Error>,
> {
  let cfg = AnyDbConfig::default();
  let cluster = MockKvCluster::new();
  let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
  let (client, metric) = ProbeStore::new(cluster.scoped(keyspace.clone()));
  let engine = EngineCtx::from_backend_with_keyspace(client, keyspace, &cfg)?;
  let instance = AnyDbBuilder::new(cfg)
    .build_with_engine(engine, Tso::ZERO)
    .await?;
  let handle = instance.engine_handle();
  let (org, db, role) = handle
    .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
    .await?;
  let session = EmbedSqlSession::new(
    handle,
    try_auth_lookup(org, db, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity,
  );
  Ok((instance, session, metric))
}

async fn exec_rows(
  session: &mut EmbedSqlSession<ProbeStore>,
  sql: &str,
) -> Result<Vec<Vec<Option<String>>>, Box<dyn error::Error>> {
  let abort = AbortSource::new().token();
  let out_li = session
    .execute_simple(sql, TimeoutBudget::empty(), &abort)
    .await
    .map_err(|diag| format!("{}: {}", diag.sqlstate, diag.message))?;
  let mut rows = Vec::new();
  for out in out_li {
    if let ExecOutput::RowSet(batch) = out {
      for row in batch.row_li {
        rows.push(
          row
            .iter()
            .map(|c| c.map(|b| String::from_utf8_lossy(b).into_owned()))
            .collect(),
        );
      }
    }
  }
  Ok(rows)
}

async fn scalar_text(
  session: &mut EmbedSqlSession<ProbeStore>,
  sql: &str,
) -> Result<String, Box<dyn error::Error>> {
  let rows = exec_rows(session, sql).await?;
  Ok(
    rows
      .first()
      .and_then(|r| r.first())
      .and_then(Clone::clone)
      .unwrap_or_else(|| "NULL".to_owned()),
  )
}

async fn exec_expect_sqlstate(
  session: &mut EmbedSqlSession<ProbeStore>,
  sql: &str,
  expected_state: &str,
) -> TestResult {
  let abort = AbortSource::new().token();
  match session
    .execute_simple(sql, TimeoutBudget::empty(), &abort)
    .await
  {
    Ok(_) => Err(format!("expected SQLSTATE {expected_state} for `{sql}`, got Ok").into()),
    Err(diag) => {
      assert_eq!(
        diag.sqlstate, expected_state,
        "unexpected diag for `{sql}`: {}",
        diag.message
      );
      Ok(())
    }
  }
}

#[test]
fn partitioned_dml_pruning_and_secondary_index_streaming() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_instance, mut session, metric) = setup_probe().await?;
    exec_rows(
      &mut session,
      "CREATE TABLE p_part (id INT PRIMARY KEY, grp INT, v TEXT) PARTITION BY RANGE (id);
       CREATE TABLE p_part_0 PARTITION OF p_part FOR VALUES FROM (0) TO (100);
       CREATE TABLE p_part_1 PARTITION OF p_part FOR VALUES FROM (100) TO (200);
       CREATE TABLE p_part_2 PARTITION OF p_part FOR VALUES FROM (200) TO (300);
       CREATE TABLE p_part_3 PARTITION OF p_part FOR VALUES FROM (300) TO (400);
       CREATE TABLE p_part_4 PARTITION OF p_part FOR VALUES FROM (400) TO (500);
       CREATE TABLE p_part_5 PARTITION OF p_part FOR VALUES FROM (500) TO (600);
       CREATE TABLE p_part_6 PARTITION OF p_part FOR VALUES FROM (600) TO (700);
       CREATE TABLE p_part_7 PARTITION OF p_part FOR VALUES FROM (700) TO (800);
       CREATE INDEX idx_p_part_grp ON p_part (grp);
       INSERT INTO p_part
         SELECT p * 100 + g, g, 'init'
         FROM generate_series(0, 7) AS p, generate_series(0, 9) AS g;",
    )
    .await?;

    // Single PK point UPDATE/DELETE must route to 1 leaf without table scans.
    metric.reset();
    exec_rows(
      &mut session,
      "UPDATE p_part SET v = 'hit' WHERE id = 305;
       DELETE FROM p_part WHERE id = 505;",
    )
    .await?;
    assert_eq!(metric.base_scan_cnt.get(), 0);
    assert_eq!(metric.index_scan_cnt.get(), 0);
    assert_eq!(metric.user_scan_req_cnt.get(), 0);
    assert_eq!(
      scalar_text(&mut session, "SELECT v FROM p_part WHERE id = 305").await?,
      "hit"
    );
    assert_eq!(
      scalar_text(&mut session, "SELECT count(*) FROM p_part WHERE id = 505").await?,
      "0"
    );

    // Range predicate prunes 8 leaves down to 1 leaf for PK range scan pushdown.
    metric.reset();
    exec_rows(
      &mut session,
      "UPDATE p_part SET v = 'rng' WHERE id >= 200 AND id < 203;",
    )
    .await?;
    assert!(
      metric.base_scan_cnt.get() <= 2,
      "expected pruned 1-leaf scan, saw base_scan_cnt={}",
      metric.base_scan_cnt.get()
    );
    assert_eq!(
      scalar_text(&mut session, "SELECT count(*) FROM p_part WHERE v = 'rng'").await?,
      "3"
    );

    // Secondary-index DML on partitioned table must prune leaves and use bounded index lookup.
    metric.reset();
    exec_rows(
      &mut session,
      "DELETE FROM p_part WHERE id >= 100 AND id < 200 AND grp = 7;",
    )
    .await?;
    assert!(
      metric.index_scan_cnt.get() <= 2,
      "expected pruned 1-leaf index scan, saw {}",
      metric.index_scan_cnt.get()
    );
    assert!(
      metric
        .scan_limit_li
        .borrow()
        .iter()
        .all(|&lim| lim < u32::MAX),
      "unbounded scan limit observed: {:?}",
      *metric.scan_limit_li.borrow()
    );
    assert_eq!(
      scalar_text(&mut session, "SELECT count(*) FROM p_part WHERE id = 107").await?,
      "0"
    );
    assert_eq!(
      scalar_text(&mut session, "SELECT count(*) FROM p_part").await?,
      "78"
    );

    // Partitioned PK-less table secondary-index DML must page via SCAN_PAGE + batch_get.
    exec_rows(
      &mut session,
      "CREATE TABLE p_nokey (p INT, grp INT, v TEXT) PARTITION BY RANGE (p);
       CREATE TABLE p_nokey_0 PARTITION OF p_nokey FOR VALUES FROM (0) TO (10);
       CREATE TABLE p_nokey_1 PARTITION OF p_nokey FOR VALUES FROM (10) TO (20);
       CREATE INDEX idx_p_nokey_grp ON p_nokey (grp);
       INSERT INTO p_nokey
         SELECT CASE WHEN g < 20 THEN 5 ELSE 15 END, g % 5, 'n'
         FROM generate_series(0, 39) AS g;",
    )
    .await?;
    metric.reset();
    exec_rows(
      &mut session,
      "UPDATE p_nokey SET v = 'u' WHERE p = 5 AND grp = 2;",
    )
    .await?;
    assert!(
      metric.scan_limit_li.borrow().iter().all(|&lim| lim <= 1024),
      "expected bounded SCAN_PAGE index scan, saw {:?}",
      *metric.scan_limit_li.borrow()
    );
    assert_eq!(
      scalar_text(&mut session, "SELECT count(*) FROM p_nokey WHERE v = 'u'").await?,
      "4"
    );
    Ok(())
  })
}

#[test]
fn alter_add_fk_and_batch_probe_stay_constant_rpc() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_instance, mut session, metric) = setup_probe().await?;
    exec_rows(
      &mut session,
      "CREATE TABLE fk_parent (id INT PRIMARY KEY, code INT UNIQUE);
       INSERT INTO fk_parent SELECT g, g * 10 FROM generate_series(1, 1050) AS g;
       CREATE TABLE fk_child (id INT PRIMARY KEY, pid INT);
       INSERT INTO fk_child SELECT g, g FROM generate_series(1, 1000) AS g;",
    )
    .await?;

    // ALTER TABLE ADD FOREIGN KEY over 1,000 existing rows must batch-probe instead of 1,000 point RPCs.
    metric.reset();
    exec_rows(
      &mut session,
      "ALTER TABLE fk_child ADD CONSTRAINT fk_cp FOREIGN KEY (pid) REFERENCES fk_parent (id);",
    )
    .await?;
    assert!(
      metric.lock_req_cnt.get() <= 16 && metric.get_req_cnt.get() <= 16,
      "expected O(1) batched FK validation RPCs, saw lock_req={} get_req={}",
      metric.lock_req_cnt.get(),
      metric.get_req_cnt.get()
    );
    assert_eq!(metric.base_scan_cnt.get(), 1); // Child table scan itself, not parent scans.

    // Multi-row INSERT must also batch FK probes.
    exec_rows(&mut session, "DELETE FROM fk_child WHERE id > 500;").await?;
    metric.reset();
    exec_rows(
      &mut session,
      "INSERT INTO fk_child SELECT g, g FROM generate_series(501, 1000) AS g;",
    )
    .await?;
    assert!(
      metric.lock_req_cnt.get() <= 8,
      "expected O(1) batched FK prefetch lock RPCs on multi-row INSERT, saw {}",
      metric.lock_req_cnt.get()
    );

    // Non-matching orphan row fails ADD FOREIGN KEY cleanly with 23503.
    exec_rows(
      &mut session,
      "CREATE TABLE fk_bad (id INT PRIMARY KEY, pid INT);
       INSERT INTO fk_bad SELECT g, g FROM generate_series(1, 50) AS g;
       INSERT INTO fk_bad VALUES (9999, 99999);",
    )
    .await?;
    exec_expect_sqlstate(
      &mut session,
      "ALTER TABLE fk_bad ADD CONSTRAINT fk_bad_p FOREIGN KEY (pid) REFERENCES fk_parent (id);",
      "23503",
    )
    .await?;

    // Unique secondary index referenced by FK also validates in O(1) batches.
    exec_rows(
      &mut session,
      "CREATE TABLE fk_u_child (id INT PRIMARY KEY, pcode INT);
       INSERT INTO fk_u_child SELECT g, g * 10 FROM generate_series(1, 400) AS g;",
    )
    .await?;
    metric.reset();
    exec_rows(
      &mut session,
      "ALTER TABLE fk_u_child ADD CONSTRAINT fk_uc FOREIGN KEY (pcode) REFERENCES fk_parent (code);",
    )
    .await?;
    assert!(
      metric.lock_req_cnt.get() <= 16 && metric.batch_get_req_cnt.get() <= 16,
      "expected batched unique-index FK validation, saw lock_req={} batch_get={}",
      metric.lock_req_cnt.get(),
      metric.batch_get_req_cnt.get()
    );
    Ok(())
  })
}

#[test]
fn unindexed_fk_restrict_short_circuits_and_cascade_pages() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_instance, mut session, metric) = setup_probe().await?;
    exec_rows(
      &mut session,
      "CREATE TABLE p_rest (id INT PRIMARY KEY);
       INSERT INTO p_rest VALUES (1), (2);
       CREATE TABLE ch_rest (
         cid INT PRIMARY KEY,
         pid INT REFERENCES p_rest (id) ON DELETE RESTRICT,
         pad TEXT
       );
       INSERT INTO ch_rest
         SELECT g, CASE WHEN g = 1 THEN 1 ELSE 2 END, repeat('x', 1200)
         FROM generate_series(1, 1000) AS g;",
    )
    .await?;

    // Unindexed RESTRICT hitting early row must short-circuit without reading the full table.
    metric.reset();
    exec_expect_sqlstate(&mut session, "DELETE FROM p_rest WHERE id = 1;", "23503").await?;
    assert!(
      metric.scan_row_cnt.get() < 400,
      "expected early short-circuit on unindexed RESTRICT, scanned {} rows",
      metric.scan_row_cnt.get()
    );
    assert!(
      metric
        .base_scan_limit_li
        .borrow()
        .iter()
        .all(|&lim| lim <= 1024),
      "expected bounded TablePageCursor limits, saw {:?}",
      *metric.base_scan_limit_li.borrow()
    );

    // Unindexed CASCADE across multi-page (>256 KiB) child table must page cleanly and mutate all matches.
    exec_rows(
      &mut session,
      "CREATE TABLE p_cas (id INT PRIMARY KEY);
       INSERT INTO p_cas VALUES (10), (20);
       CREATE TABLE ch_cas (
         cid INT PRIMARY KEY,
         pid INT REFERENCES p_cas (id) ON DELETE CASCADE ON UPDATE CASCADE,
         pad TEXT
       );
       INSERT INTO ch_cas
         SELECT g, CASE WHEN g IN (1, 250, 500) THEN 10 ELSE 20 END, repeat('y', 800)
         FROM generate_series(1, 520) AS g;",
    )
    .await?;
    metric.reset();
    exec_rows(&mut session, "UPDATE p_cas SET id = 11 WHERE id = 10;").await?;
    assert!(
      metric
        .base_scan_limit_li
        .borrow()
        .iter()
        .all(|&lim| lim <= 1024),
      "expected bounded TablePageCursor limits during CASCADE UPDATE, saw {:?}",
      *metric.base_scan_limit_li.borrow()
    );
    assert_eq!(
      scalar_text(&mut session, "SELECT count(*) FROM ch_cas WHERE pid = 11").await?,
      "3"
    );
    assert_eq!(
      scalar_text(&mut session, "SELECT count(*) FROM ch_cas WHERE pid = 10").await?,
      "0"
    );

    exec_rows(&mut session, "DELETE FROM p_cas WHERE id = 11;").await?;
    assert_eq!(
      scalar_text(&mut session, "SELECT count(*) FROM ch_cas").await?,
      "517"
    );
    Ok(())
  })
}

#[test]
fn streaming_merge_handles_partitioned_and_pkless_targets() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_instance, mut session, metric) = setup_probe().await?;
    exec_rows(
      &mut session,
      "CREATE TABLE m_tgt (id INT PRIMARY KEY, k INT, val TEXT) PARTITION BY RANGE (id);
       CREATE TABLE m_tgt_0 PARTITION OF m_tgt FOR VALUES FROM (0) TO (100);
       CREATE TABLE m_tgt_1 PARTITION OF m_tgt FOR VALUES FROM (100) TO (200);
       CREATE TABLE m_tgt_2 PARTITION OF m_tgt FOR VALUES FROM (200) TO (300);
       CREATE TABLE m_tgt_3 PARTITION OF m_tgt FOR VALUES FROM (300) TO (400);
       CREATE TABLE m_src (id INT PRIMARY KEY, k INT, val TEXT);
       INSERT INTO m_tgt SELECT g, 1, 'old' FROM generate_series(1, 300) AS g;
       INSERT INTO m_src
         SELECT g, CASE WHEN g % 3 = 0 THEN 0 ELSE 2 END, 'new'
         FROM generate_series(251, 350) AS g;",
    )
    .await?;

    metric.reset();
    exec_rows(
      &mut session,
      "MERGE INTO m_tgt AS t
       USING m_src AS s
       ON t.id = s.id
       WHEN MATCHED AND s.k = 0 THEN DELETE
       WHEN MATCHED THEN UPDATE SET k = s.k, val = s.val
       WHEN NOT MATCHED THEN INSERT (id, k, val) VALUES (s.id, s.k, s.val);",
    )
    .await?;
    assert!(
      metric
        .scan_limit_li
        .borrow()
        .iter()
        .all(|&lim| lim < u32::MAX),
      "expected streaming MERGE without u32::MAX scan, saw {:?}",
      *metric.scan_limit_li.borrow()
    );
    // 251..=300 matched (50 rows): multiples of 3 (252..=300 = 17 rows) deleted, 33 updated.
    // 301..=350 inserted (50 rows). Total: 300 - 17 + 50 = 333.
    assert_eq!(
      scalar_text(&mut session, "SELECT count(*) FROM m_tgt").await?,
      "333"
    );
    assert_eq!(
      scalar_text(&mut session, "SELECT count(*) FROM m_tgt WHERE val = 'new'").await?,
      "83"
    );

    // Also cover PK-less MERGE path (reserving synthetic row_id_li).
    exec_rows(
      &mut session,
      "CREATE TABLE m_nk (id INT, val TEXT);
       INSERT INTO m_nk VALUES (1, 'a'), (2, 'b');
       MERGE INTO m_nk AS t
       USING (VALUES (2, 'b2'), (3, 'c3')) AS s(id, val)
       ON t.id = s.id
       WHEN MATCHED THEN UPDATE SET val = s.val
       WHEN NOT MATCHED THEN INSERT (id, val) VALUES (s.id, s.val);",
    )
    .await?;
    assert_eq!(
      scalar_text(
        &mut session,
        "SELECT string_agg(id || ':' || val, ',' ORDER BY id) FROM m_nk"
      )
      .await?,
      "1:a,2:b2,3:c3"
    );
    Ok(())
  })
}
