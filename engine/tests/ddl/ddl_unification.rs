//! Regression coverage for DDL unification: matview refresh host, O(1)
//! TRUNCATE/DROP TABLE via `DdlExecutor`, volatile `ADD COLUMN` backfill,
//! partition error SQLSTATE mapping, and maintenance owner/Tier-2 checks.

use std::{error, rc::Rc};

use anydb_base::{OrgId, TimeoutBudget};
use anydb_ddl::{GcQueue, physical_range_li};
use anydb_pg_engine::{
  AnyDbConfig, CreateRoleSpec, EmbedSqlSession, auth::try_auth_lookup, engine::DEFAULT_SCHEMA_ID,
};
use anydb_spi_tenant::CapMask;
use ddl::new_session;
use ddl_error::run_err;
use ddl_query::{cell, run};
use hio::MockRuntime;

use crate::{ddl, ddl_error, ddl_query, support};

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn matview_full_concurrent_schema_and_with_no_data() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (engine, mut session, org_id, db_id) = new_session().await?;
    run(
      &mut session,
      "CREATE TABLE mv_src (id int8 PRIMARY KEY, val text)",
    )
    .await?;
    run(
      &mut session,
      "INSERT INTO mv_src VALUES (1, 'one'), (2, 'two')",
    )
    .await?;

    // CREATE ... WITH NO DATA starts unpopulated and blocks reads & concurrent refresh.
    run(
      &mut session,
      "CREATE MATERIALIZED VIEW mv_empty AS SELECT id, val FROM mv_src WITH NO DATA",
    )
    .await?;
    let scan_err = run_err(&mut session, "SELECT * FROM mv_empty").await?;
    assert_eq!(scan_err.sqlstate, "55000");

    let conc_unpop = run_err(
      &mut session,
      "REFRESH MATERIALIZED VIEW CONCURRENTLY mv_empty",
    )
    .await?;
    assert_eq!(conc_unpop.sqlstate, "55000");

    let conc_nodata = run_err(
      &mut session,
      "REFRESH MATERIALIZED VIEW CONCURRENTLY mv_empty WITH NO DATA",
    )
    .await?;
    assert_eq!(conc_nodata.sqlstate, "0A000");

    let backing_id_0 = engine
      .probe()
      .dir
      .borrow()
      .view_in(org_id, db_id, DEFAULT_SCHEMA_ID, "mv_empty")
      .and_then(|v| v.backing_table)
      .ok_or("missing backing table")?;
    let old_phys_0 = engine
      .probe()
      .dir
      .borrow()
      .table_by_id(org_id, db_id, backing_id_0)
      .ok_or("missing backing meta")?
      .meta
      .phys_table_id;

    // Full refresh swaps physical table and queues retired range for GC.
    run(&mut session, "REFRESH MATERIALIZED VIEW mv_empty").await?;
    let rows = run(&mut session, "SELECT id, val FROM mv_empty ORDER BY id").await?;
    assert_eq!(rows.row_li.len(), 2);
    assert_eq!(cell(&rows, 0, 1), "one");
    assert_eq!(cell(&rows, 1, 1), "two");

    let new_phys_1 = engine
      .probe()
      .dir
      .borrow()
      .table_by_id(org_id, db_id, backing_id_0)
      .ok_or("missing backing meta")?
      .meta
      .phys_table_id;
    assert_ne!(new_phys_1, old_phys_0);
    let pending = GcQueue::new()
      .pending_li(&engine.kv_backend(), TimeoutBudget::empty())
      .await?;
    assert!(
      pending
        .iter()
        .any(|task| task.range_li.contains(&physical_range_li(old_phys_0)[0])),
      "old matview backing range must be queued for GC"
    );

    // Concurrent refresh requires a suitable unique index, then applies inserts, updates, deletes.
    let no_uidx = run_err(
      &mut session,
      "REFRESH MATERIALIZED VIEW CONCURRENTLY mv_empty",
    )
    .await?;
    assert_eq!(no_uidx.sqlstate, "55000");

    run(
      &mut session,
      "CREATE UNIQUE INDEX mv_empty_id_u ON mv_empty (id)",
    )
    .await?;
    let epoch_before = engine
      .probe()
      .dir
      .borrow()
      .view_in(org_id, db_id, DEFAULT_SCHEMA_ID, "mv_empty")
      .ok_or("missing view")?
      .refresh_epoch;

    run(&mut session, "DELETE FROM mv_src WHERE id = 1").await?;
    run(&mut session, "UPDATE mv_src SET val = 'TWO' WHERE id = 2").await?;
    run(&mut session, "INSERT INTO mv_src VALUES (3, 'three')").await?;

    run(
      &mut session,
      "REFRESH MATERIALIZED VIEW CONCURRENTLY mv_empty",
    )
    .await?;
    let rows = run(&mut session, "SELECT id, val FROM mv_empty ORDER BY id").await?;
    assert_eq!(rows.row_li.len(), 2);
    assert_eq!(cell(&rows, 0, 0), "2");
    assert_eq!(cell(&rows, 0, 1), "TWO");
    assert_eq!(cell(&rows, 1, 0), "3");
    assert_eq!(cell(&rows, 1, 1), "three");

    let view_after = engine
      .probe()
      .dir
      .borrow()
      .view_in(org_id, db_id, DEFAULT_SCHEMA_ID, "mv_empty")
      .cloned()
      .ok_or("missing view")?;
    assert!(view_after.refresh_epoch > epoch_before);
    assert!(view_after.refresh_fence.is_none());

    // Schema-qualified refresh resolves target schema instead of ignoring schema_id.
    run(&mut session, "CREATE SCHEMA mv_s1").await?;
    run(
      &mut session,
      "CREATE MATERIALIZED VIEW mv_s1.mv_scoped AS SELECT id, val FROM mv_src",
    )
    .await?;
    run(&mut session, "INSERT INTO mv_src VALUES (4, 'four')").await?;
    run(&mut session, "REFRESH MATERIALIZED VIEW mv_s1.mv_scoped").await?;
    let scoped = run(&mut session, "SELECT count(*) FROM mv_s1.mv_scoped").await?;
    assert_eq!(cell(&scoped, 0, 0), "3");

    // REFRESH ... WITH NO DATA empties and marks unpopulated.
    run(
      &mut session,
      "REFRESH MATERIALIZED VIEW mv_empty WITH NO DATA",
    )
    .await?;
    let unpop_again = run_err(&mut session, "SELECT * FROM mv_empty").await?;
    assert_eq!(unpop_again.sqlstate, "55000");
    Ok(())
  })
}

#[test]
fn matview_refresh_is_atomic_and_preserves_gin() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (engine, mut session, org_id, db_id) = new_session().await?;
    run(
      &mut session,
      "CREATE TABLE mv_fts_src (id int8 PRIMARY KEY, body text)",
    )
    .await?;
    run(
      &mut session,
      "INSERT INTO mv_fts_src VALUES (1, 'alpha beta'), (2, 'gamma delta')",
    )
    .await?;
    run(
      &mut session,
      "CREATE MATERIALIZED VIEW mv_fts AS SELECT id, body FROM mv_fts_src",
    )
    .await?;
    run(
      &mut session,
      "CREATE INDEX mv_fts_gin ON mv_fts USING gin (to_tsvector('simple', body))",
    )
    .await?;
    let query =
      "SELECT id FROM mv_fts WHERE to_tsvector('simple', body) @@ to_tsquery('simple', 'alpha')";
    assert_eq!(cell(&run(&mut session, query).await?, 0, 0), "1");

    let before = engine
      .probe()
      .dir
      .borrow()
      .view_in(org_id, db_id, DEFAULT_SCHEMA_ID, "mv_fts")
      .cloned()
      .ok_or("missing mv_fts")?;
    assert!(before.populated);
    assert!(before.refresh_fence.is_none());

    // The full refresh swaps in one atomic step: the view becomes populated at
    // a fresh epoch with the fence cleared, and the staged GIN is rebound.
    run(&mut session, "REFRESH MATERIALIZED VIEW mv_fts").await?;
    let refreshed = engine
      .probe()
      .dir
      .borrow()
      .view_in(org_id, db_id, DEFAULT_SCHEMA_ID, "mv_fts")
      .cloned()
      .ok_or("missing mv_fts")?;
    assert!(refreshed.populated);
    assert!(refreshed.refresh_fence.is_none());
    assert_eq!(refreshed.refresh_epoch, before.refresh_epoch + 1);
    assert_eq!(cell(&run(&mut session, query).await?, 0, 0), "1");

    // WITH NO DATA swaps to an empty backing table and still rebinds the index.
    run(
      &mut session,
      "REFRESH MATERIALIZED VIEW mv_fts WITH NO DATA",
    )
    .await?;
    let emptied = engine
      .probe()
      .dir
      .borrow()
      .view_in(org_id, db_id, DEFAULT_SCHEMA_ID, "mv_fts")
      .cloned()
      .ok_or("missing mv_fts")?;
    assert!(!emptied.populated);
    assert!(emptied.refresh_fence.is_none());
    assert_eq!(emptied.refresh_epoch, refreshed.refresh_epoch + 1);

    // Repopulating the emptied view backfills the staging GIN before swap.
    run(&mut session, "REFRESH MATERIALIZED VIEW mv_fts").await?;
    assert_eq!(cell(&run(&mut session, query).await?, 0, 0), "1");
    Ok(())
  })
}

#[test]
fn truncate_uses_ddl_executor_swaps_phys_id_and_rebinds_gin() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (engine, mut session, org_id, db_id) = new_session().await?;
    run(
      &mut session,
      "CREATE TABLE tr_docs (id bigserial PRIMARY KEY, body text)",
    )
    .await?;
    run(
      &mut session,
      "CREATE INDEX tr_docs_gin ON tr_docs USING gin (to_tsvector('simple', body))",
    )
    .await?;
    run(
      &mut session,
      "INSERT INTO tr_docs (body) VALUES ('alpha beta'), ('gamma delta')",
    )
    .await?;

    let old_phys = engine
      .probe().dir
      .borrow()
      .table(org_id, db_id, "tr_docs")
      .ok_or("missing tr_docs")?
      .meta
      .phys_table_id;
    let ver_before = engine
      .probe().kv
      .get_schema_ver(org_id, db_id, TimeoutBudget::empty())
      .await?
      .map_or(0, |v| v.version);

    run(&mut session, "TRUNCATE TABLE tr_docs RESTART IDENTITY").await?;

    let new_phys = engine
      .probe().dir
      .borrow()
      .table(org_id, db_id, "tr_docs")
      .ok_or("missing tr_docs")?
      .meta
      .phys_table_id;
    assert_ne!(new_phys, old_phys, "TRUNCATE must swap phys_table_id");

    let ver_after = engine
      .probe().kv
      .get_schema_ver(org_id, db_id, TimeoutBudget::empty())
      .await?
      .map_or(0, |v| v.version);
    assert!(ver_after > ver_before, "TRUNCATE must bump SYS_SCHEMA_VER");

    let pending = GcQueue::new()
      .pending_li(&engine.kv_backend(), TimeoutBudget::empty())
      .await?;
    assert!(
      pending
        .iter()
        .any(|task| task.range_li.contains(&physical_range_li(old_phys)[0])),
      "old table range must be queued in SYS_GC_TASK"
    );

    let after_trunc_fts = run(
      &mut session,
      "SELECT count(*) FROM tr_docs WHERE to_tsvector('simple', body) @@ to_tsquery('simple', 'alpha')",
    )
    .await?;
    assert_eq!(cell(&after_trunc_fts, 0, 0), "0");

    // Re-inserting restarts serial at 1 and writes into the rebound GIN index.
    run(
      &mut session,
      "INSERT INTO tr_docs (body) VALUES ('epsilon zeta')",
    )
    .await?;
    let rows = run(
      &mut session,
      "SELECT id FROM tr_docs WHERE to_tsvector('simple', body) @@ to_tsquery('simple', 'epsilon')",
    )
    .await?;
    assert_eq!(rows.row_li.len(), 1);
    assert_eq!(cell(&rows, 0, 0), "1");
    Ok(())
  })
}

#[test]
fn drop_table_uses_ddl_executor_and_cleans_dependents() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (engine, mut session, org_id, db_id) = new_session().await?;
    run(
      &mut session,
      "CREATE TABLE dt_tbl (id int8 PRIMARY KEY, tag text)",
    )
    .await?;
    run(&mut session, "INSERT INTO dt_tbl VALUES (1, 'ok')").await?;
    run(&mut session, "ALTER TABLE dt_tbl ENABLE ROW LEVEL SECURITY").await?;
    run(
      &mut session,
      "CREATE POLICY dt_pol ON dt_tbl FOR SELECT USING (id > 0)",
    )
    .await?;
    run(
      &mut session,
      "CREATE FUNCTION dt_trig_fn() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$",
    )
    .await?;
    run(
      &mut session,
      "CREATE TRIGGER dt_trig BEFORE INSERT ON dt_tbl FOR EACH ROW EXECUTE FUNCTION dt_trig_fn()",
    )
    .await?;

    let meta = engine
      .probe().dir
      .borrow()
      .table(org_id, db_id, "dt_tbl")
      .ok_or("missing dt_tbl")?
      .meta
      .clone();
    let ver_before = engine
      .probe().kv
      .get_schema_ver(org_id, db_id, TimeoutBudget::empty())
      .await?
      .map_or(0, |v| v.version);

    run(&mut session, "DROP TABLE dt_tbl").await?;

    let ver_after = engine
      .probe().kv
      .get_schema_ver(org_id, db_id, TimeoutBudget::empty())
      .await?
      .map_or(0, |v| v.version);
    assert!(ver_after > ver_before, "DROP TABLE must bump SYS_SCHEMA_VER");

    let pending = GcQueue::new()
      .pending_li(&engine.kv_backend(), TimeoutBudget::empty())
      .await?;
    assert!(
      pending
        .iter()
        .any(|task| task.range_li.contains(&physical_range_li(meta.phys_table_id)[0])),
      "dropped table range must reach SYS_GC_TASK"
    );
    assert!(
      engine.probe().dir.borrow().table(org_id, db_id, "dt_tbl").is_none(),
      "dropped table must be evicted from directory"
    );
    let pol_rows = run(
      &mut session,
      "SELECT count(*) FROM pg_policies WHERE tablename = 'dt_tbl'",
    )
    .await?;
    assert_eq!(cell(&pol_rows, 0, 0), "0");
    let trig_rows = run(
      &mut session,
      "SELECT count(*) FROM information_schema.triggers WHERE trigger_name = 'dt_trig'",
    )
    .await?;
    assert_eq!(cell(&trig_rows, 0, 0), "0");
    engine.mark_db_stale(org_id, db_id, 0, None);
    engine.ensure_db_loaded(org_id, db_id, TimeoutBudget::empty()).await?;
    assert!(
      engine.probe().dir.borrow().table(org_id, db_id, "dt_tbl").is_none(),
      "dropped table must stay absent after catalog reload"
    );
    Ok(())
  })
}

#[test]
fn alter_table_volatile_defaults_multi_action_and_partition_sqlstate() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (engine, mut session, org_id, db_id) = new_session().await?;
    run(&mut session, "CREATE SEQUENCE alt_seq START 1").await?;
    run(
      &mut session,
      "CREATE TABLE alt_t (id int8 PRIMARY KEY, label text)",
    )
    .await?;
    run(
      &mut session,
      "INSERT INTO alt_t VALUES (1, 'a'), (2, 'b'), (3, 'c')",
    )
    .await?;

    // Volatile UUID default backfills distinct values for existing rows.
    run(
      &mut session,
      "ALTER TABLE alt_t ADD COLUMN tok text DEFAULT gen_random_uuid()::text",
    )
    .await?;
    let toks = run(&mut session, "SELECT id, tok FROM alt_t ORDER BY id").await?;
    assert_eq!(toks.row_li.len(), 3);
    let t1 = cell(&toks, 0, 1);
    let t2 = cell(&toks, 1, 1);
    let t3 = cell(&toks, 2, 1);
    assert_ne!(t1, "NULL");
    assert_ne!(t1, t2);
    assert_ne!(t2, t3);

    // Volatile nextval default backfills sequential values without failing later inserts.
    run(
      &mut session,
      "ALTER TABLE alt_t ADD COLUMN seq_n int8 DEFAULT nextval('alt_seq')",
    )
    .await?;
    run(
      &mut session,
      "INSERT INTO alt_t (id, label) VALUES (4, 'd')",
    )
    .await?;
    let seqs = run(&mut session, "SELECT id, seq_n, tok FROM alt_t ORDER BY id").await?;
    assert_eq!(cell(&seqs, 0, 1), "1");
    assert_eq!(cell(&seqs, 1, 1), "2");
    assert_eq!(cell(&seqs, 2, 1), "3");
    assert_eq!(cell(&seqs, 3, 1), "4");
    assert_ne!(cell(&seqs, 3, 2), "NULL");

    // Multi-action ALTER TABLE bumps SYS_SCHEMA_VER via DdlExecutor CAS.
    let ver_before = engine
      .probe()
      .kv
      .get_schema_ver(org_id, db_id, TimeoutBudget::empty())
      .await?
      .map_or(0, |v| v.version);
    run(
      &mut session,
      "ALTER TABLE alt_t ALTER COLUMN label SET NOT NULL, RENAME COLUMN label TO tag",
    )
    .await?;
    let ver_after = engine
      .probe()
      .kv
      .get_schema_ver(org_id, db_id, TimeoutBudget::empty())
      .await?
      .map_or(0, |v| v.version);
    assert!(ver_after > ver_before);

    // Partition attach error preserves `anydb_partition::Error::sqlstate()` (`42710`).
    run(
      &mut session,
      "CREATE TABLE p_host (id int8, k int8) PARTITION BY RANGE (k)",
    )
    .await?;
    run(&mut session, "CREATE TABLE p_part (id int8, k int8)").await?;
    run(
      &mut session,
      "ALTER TABLE p_host ATTACH PARTITION p_part FOR VALUES FROM (0) TO (10)",
    )
    .await?;
    let attach_err = run_err(
      &mut session,
      "ALTER TABLE p_host ATTACH PARTITION p_part FOR VALUES FROM (10) TO (20)",
    )
    .await?;
    assert_eq!(attach_err.sqlstate, "42710");
    Ok(())
  })
}

#[test]
fn maintenance_tier2_visibility_owner_checks_and_drop_unsupported() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, database, alice) = engine
      .seed("acme", "acme_db", "alice", Default::default())
      .await?;
    let bob = engine
      .create_role(CreateRoleSpec::login(
        OrgId::new(org.tenant_id),
        database.db_id,
        "bob",
        false,
        CapMask::EMPTY,
        None,
      ))
      .await?;
    let mut alice_sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org.clone(), database.clone(), alice)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    let mut bob_sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, database, bob)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );

    run(
      &mut alice_sess,
      "CREATE TABLE own_docs (id int8 PRIMARY KEY, body text)",
    )
    .await?;
    run(
      &mut alice_sess,
      "CREATE INDEX own_docs_gin ON own_docs USING gin (to_tsvector('simple', body))",
    )
    .await?;

    // Tier-2 GIN index is visible to COMMENT ON INDEX, REINDEX INDEX, and CLUSTER USING.
    run(
      &mut alice_sess,
      "COMMENT ON INDEX own_docs_gin IS 'fts gin index'",
    )
    .await?;
    run(&mut alice_sess, "REINDEX INDEX own_docs_gin").await?;
    run(&mut alice_sess, "CLUSTER own_docs USING own_docs_gin").await?;

    // Non-owner must be rejected with 42501 on REINDEX and CLUSTER.
    let reindex_tbl = run_err(&mut bob_sess, "REINDEX TABLE own_docs").await?;
    assert_eq!(reindex_tbl.sqlstate, "42501");
    let reindex_idx = run_err(&mut bob_sess, "REINDEX INDEX own_docs_gin").await?;
    assert_eq!(reindex_idx.sqlstate, "42501");
    let cluster_err = run_err(&mut bob_sess, "CLUSTER own_docs").await?;
    assert_eq!(cluster_err.sqlstate, "42501");

    // Unhandled DROP DOMAIN/COLLATION/etc. returns 0A000 instead of silent success.
    let drop_err = run_err(&mut alice_sess, "DROP TEXT SEARCH CONFIGURATION my_cfg").await?;
    assert_eq!(drop_err.sqlstate, "0A000");
    Ok(())
  })
}
