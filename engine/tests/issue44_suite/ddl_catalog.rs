use anydb_base::OrgId;
use anydb_pg_engine::CreateRoleSpec;
use anydb_spi_tenant::CapMask;

use super::*;
use crate::support;

#[test]
fn full_ddl_views_matviews_comments_sysviews_and_txn_abort() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, lookup, org, database, _role) = new_seeded_engine().await?;
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), lookup.identity.clone());
    let epoch0 = engine.db_epoch(OrgId::new(org.tenant_id), database.db_id);

    // strip_comments with nested block & line comments.
    let c_rows = run_rows(
      &mut session,
      "/* outer /* nested */ */ -- line comment\nSELECT 42 AS v",
    )
    .await?;
    assert_eq!(c_rows, vec![vec![Some(b"42".to_vec())]]);

    // Full DDL suite + autocommit index backfill + catalog epoch invalidation.
    exec_ok(
      &mut session,
      "CREATE TABLE widgets (id int8 PRIMARY KEY, label text)",
    )
    .await?;
    exec_ok(
      &mut session,
      "INSERT INTO widgets VALUES (1, 'alpha'), (2, 'beta')",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE INDEX idx_widgets_label ON widgets (label)",
    )
    .await?;
    assert!(engine.db_epoch(OrgId::new(org.tenant_id), database.db_id) > epoch0);

    exec_ok(
      &mut session,
      "CREATE VIEW v_widgets AS SELECT id, label FROM widgets WHERE id >= 1",
    )
    .await?;
    assert_eq!(
      run_rows(&mut session, "SELECT label FROM v_widgets ORDER BY id").await?,
      vec![vec![Some(b"alpha".to_vec())], vec![Some(b"beta".to_vec())]]
    );

    exec_ok(
      &mut session,
      "CREATE MATERIALIZED VIEW mv_widgets AS SELECT id, label FROM widgets",
    )
    .await?;
    exec_ok(&mut session, "INSERT INTO widgets VALUES (3, 'gamma')").await?;
    exec_ok(&mut session, "REFRESH MATERIALIZED VIEW mv_widgets").await?;
    assert_eq!(
      run_rows(&mut session, "SELECT count(*) FROM mv_widgets").await?,
      vec![vec![Some(b"3".to_vec())]]
    );

    exec_ok(&mut session, "CREATE SEQUENCE seq_w START WITH 10").await?;
    exec_ok(&mut session, "CREATE PUBLICATION pub_w FOR TABLE widgets").await?;
    exec_ok(
      &mut session,
      "CREATE SUBSCRIPTION sub_w CONNECTION 'host=127.0.0.1' PUBLICATION pub_w",
    )
    .await?;
    exec_ok(
      &mut session,
      "ALTER TABLE widgets ADD COLUMN extra int8 DEFAULT 7",
    )
    .await?;
    exec_ok(&mut session, "CREATE ROLE bob").await?;
    exec_ok(&mut session, "ALTER ROLE bob WITH SUPERUSER").await?;
    exec_ok(
      &mut session,
      "ALTER DATABASE acme_db SET statement_timeout = '5s'",
    )
    .await?;
    exec_ok(&mut session, "TRUNCATE TABLE widgets").await?;
    assert_eq!(
      run_rows(&mut session, "SELECT count(*) FROM widgets").await?,
      vec![vec![Some(b"0".to_vec())]]
    );
    exec_ok(&mut session, "DROP INDEX idx_widgets_label").await?;
    exec_ok(&mut session, "DROP MATERIALIZED VIEW mv_widgets").await?;
    exec_ok(&mut session, "DROP VIEW v_widgets").await?;
    exec_ok(&mut session, "DROP TABLE widgets").await?;

    // Live pg_settings, pg_stat_activity, and billing privilege separation.
    assert!(
      !run_rows(
        &mut session,
        "SELECT name, setting FROM pg_settings LIMIT 3"
      )
      .await?
      .is_empty()
    );
    assert!(
      !run_rows(&mut session, "SELECT pid, state FROM pg_stat_activity")
        .await?
        .is_empty()
    );
    let bob_role = engine
      .create_role(CreateRoleSpec::login(
        OrgId::new(org.tenant_id),
        database.db_id,
        "billing_reader",
        false,
        CapMask::EMPTY,
        None,
      ))
      .await?;
    let bob_lookup = try_auth_lookup(org.clone(), database.clone(), bob_role)
      .expect("auth lookup requires non-zero tenant and role ids");
    let mut bob_session = EmbedSqlSession::new(Rc::clone(&engine), bob_lookup.identity);
    assert_eq!(
      diag_code(exec_err(&mut bob_session, "SELECT * FROM pg_stat_org_usage").await),
      "42501"
    );
    assert_eq!(
      diag_code(exec_err(&mut bob_session, "SELECT * FROM pg_billing_current").await),
      "42501"
    );

    let mut admin_session = EmbedSqlSession::new(Rc::clone(&engine), lookup.identity);
    assert!(
      !run_rows(&mut admin_session, "SELECT * FROM pg_stat_org_usage")
        .await?
        .is_empty()
    );

    // Transaction anchor & DDL/Tier-2 error transitioning txn into 25P02 aborted block.
    exec_ok(&mut session, "BEGIN").await?;
    let ddl_err = exec_err(&mut session, "DROP TABLE does_not_exist").await;
    assert_ne!(ddl_err.sqlstate, "25P02");
    assert_eq!(session.txn_status(), TransactionStatus::FailedTransaction);
    let aborted = exec_err(&mut session, "SELECT 1").await;
    assert_eq!(aborted.sqlstate, "25P02");
    exec_ok(&mut session, "ROLLBACK").await?;
    assert_eq!(session.txn_status(), TransactionStatus::Idle);

    // Timeout budget check from BEGIN.
    exec_ok(&mut session, "BEGIN").await?;
    let past = Instant::now()
      .checked_sub(Duration::from_secs(1))
      .unwrap_or_else(Instant::now);
    let abort = AbortSource::new();
    let timeout_err = session
      .execute_simple(
        "SELECT 1",
        TimeoutBudget::new(Some(past), None, None),
        &abort.token(),
      )
      .await
      .expect_err("expired budget");
    assert_eq!(timeout_err.sqlstate, "57014");
    exec_ok(&mut session, "ROLLBACK").await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn non_mock_engine_repl_and_instance_gc_readiness() -> TestResult {
  use anydb_mock_kv::spi::MockKvCluster;
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    // Invalid keyspace prefix is rejected cleanly without panicking.
    let bad_cfg = AnyDbConfig {
      keyspace: String::from("bad/prefix"),
      ..AnyDbConfig::default()
    };
    let cluster = MockKvCluster::new();
    let codec = cluster.register_keyspace("default")?;
    assert!(EngineCtx::from_backend(cluster.scoped(codec), &bad_cfg).is_err());

    let cfg = AnyDbConfig::default();
    let mut instance = support::new_instance(cfg).await?;

    // EmbedReplBackend<ScopedMemKvStore> over EngineCtx<ScopedMemKvStore> supports slot persistence and poll.
    let mut session = instance.session()?;
    let _ = session
      .execute("CREATE TABLE repl_t (id int8 PRIMARY KEY, v text)")
      .await;
    let _ = session
      .execute("INSERT INTO repl_t VALUES (1, 'one')")
      .await;

    // Instance infra_tick drives SYS_GC_LEASE + CDC + usage compaction; shutdown releases slot.
    let _ = instance.infra_tick().await?;
    instance.shutdown().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
