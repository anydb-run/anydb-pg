use std::{error, rc::Rc};

use anydb_base::{TimeoutBudget, TimeoutCeiling, Tso};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_pg_engine::{
  AnyDbBuilder, AnyDbConfig, AnyDbInstance, EmbedSqlSession, EngineCtx, auth::try_auth_lookup,
};
use anydb_pg_proto::SqlSessionSpi;
use hio::MockRuntime;
use hio_sync::AbortSource;

use super::{
  TestResult, first_cell_text,
  probe_store::{ProbeCdcFeed, ProbeStore},
  sql, support,
};

#[test]
fn pg4_01_plpgsql_exception_rolls_back_extension_and_prevents_ghost_ddl() -> TestResult {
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
          "CREATE TABLE keep_tbl (id INT PRIMARY KEY);
           INSERT INTO keep_tbl VALUES (7);",
          budget,
          &abort,
        )
        .await,
    )?;

    // 1. `CREATE TABLE` inside `BEGIN ... EXCEPTION` must never leave a ghost table.
    sql(
      sess
        .execute_simple(
          "DO $$
           BEGIN
             CREATE TABLE ghost_tbl (id INT);
             RAISE EXCEPTION 'boom';
           EXCEPTION WHEN OTHERS THEN
             NULL;
           END $$;",
          budget,
          &abort,
        )
        .await,
    )?;
    let ghost_err = sess
      .execute_simple("SELECT * FROM ghost_tbl", budget, &abort)
      .await
      .expect_err("ghost_tbl must not exist after caught exception");
    assert_eq!(ghost_err.sqlstate, "42P01", "got {ghost_err:?}");

    // 2. `DROP TABLE` and `ALTER TABLE` inside `BEGIN ... EXCEPTION` must preserve `keep_tbl`.
    sql(
      sess
        .execute_simple(
          "DO $$
           BEGIN
             DROP TABLE keep_tbl;
           EXCEPTION WHEN OTHERS THEN
             NULL;
           END $$;
           DO $$
           BEGIN
             ALTER TABLE keep_tbl ADD COLUMN extra TEXT;
           EXCEPTION WHEN OTHERS THEN
             NULL;
           END $$;",
          budget,
          &abort,
        )
        .await,
    )?;
    let kept = sql(
      sess
        .execute_simple("SELECT id FROM keep_tbl", budget, &abort)
        .await,
    )?;
    assert_eq!(
      kept.into_iter().next().and_then(first_cell_text).as_deref(),
      Some("7")
    );
    let col_err = sess
      .execute_simple("SELECT extra FROM keep_tbl", budget, &abort)
      .await
      .expect_err("rolled-back ALTER TABLE column must not exist");
    assert_eq!(col_err.sqlstate, "42703", "got {col_err:?}");

    // 3. `CREATE EXTENSION` followed by `RAISE EXCEPTION` in DO block and function must roll back
    // both `pg_extension` / KV and `PluginReg`.
    sql(
      sess
        .execute_simple(
          "DO $$
           BEGIN
             CREATE EXTENSION pg_trgm;
             RAISE EXCEPTION 'rollback ext';
           EXCEPTION WHEN OTHERS THEN
             NULL;
           END $$;",
          budget,
          &abort,
        )
        .await,
    )?;
    let ext_cnt = sql(
      sess
        .execute_simple(
          "SELECT count(*) FROM pg_extension WHERE extname = 'pg_trgm'",
          budget,
          &abort,
        )
        .await,
    )?;
    assert_eq!(
      ext_cnt
        .into_iter()
        .next()
        .and_then(first_cell_text)
        .as_deref(),
      Some("0"),
      "failed subtransaction CREATE EXTENSION must not persist in pg_extension"
    );

    // 3b. PL/pgSQL function `BEGIN CREATE EXTENSION pg_trgm; RAISE EXCEPTION ... EXCEPTION`
    // and `DROP EXTENSION` rollback preserve extension state cleanly.
    sql(
      sess
        .execute_simple(
          "CREATE FUNCTION try_ext() RETURNS INT AS $$
           BEGIN
             CREATE EXTENSION pg_trgm;
             RAISE EXCEPTION 'boom inside fn';
           EXCEPTION WHEN OTHERS THEN
             RETURN 1;
           END;
           $$ LANGUAGE plpgsql;
           SELECT try_ext();",
          budget,
          &abort,
        )
        .await,
    )?;
    let fn_ext_cnt = sql(
      sess
        .execute_simple(
          "SELECT count(*) FROM pg_extension WHERE extname = 'pg_trgm'",
          budget,
          &abort,
        )
        .await,
    )?;
    assert_eq!(
      fn_ext_cnt
        .into_iter()
        .next()
        .and_then(first_cell_text)
        .as_deref(),
      Some("0"),
      "failed PL function CREATE EXTENSION must roll back pg_extension"
    );

    sql(
      sess
        .execute_simple("CREATE EXTENSION pg_trgm", budget, &abort)
        .await,
    )?;
    sql(
      sess
        .execute_simple(
          "DO $$
           BEGIN
             DROP EXTENSION pg_trgm;
             RAISE EXCEPTION 'rollback drop ext';
           EXCEPTION WHEN OTHERS THEN
             NULL;
           END $$;",
          budget,
          &abort,
        )
        .await,
    )?;
    let kept_ext_cnt = sql(
      sess
        .execute_simple(
          "SELECT count(*) FROM pg_extension WHERE extname = 'pg_trgm'",
          budget,
          &abort,
        )
        .await,
    )?;
    assert_eq!(
      kept_ext_cnt
        .into_iter()
        .next()
        .and_then(first_cell_text)
        .as_deref(),
      Some("1"),
      "rolled-back DROP EXTENSION must keep pg_trgm installed"
    );
    sql(
      sess
        .execute_simple("DROP EXTENSION pg_trgm", budget, &abort)
        .await,
    )?;

    // 4. Explicit outer transaction GUC + table visibility survives inner EXCEPTION rollback.
    sql(sess.execute_simple("BEGIN", budget, &abort).await)?;
    sql(
      sess
        .execute_simple("SET LOCAL application_name = 'outer_app'", budget, &abort)
        .await,
    )?;
    sql(
      sess
        .execute_simple("INSERT INTO keep_tbl VALUES (99)", budget, &abort)
        .await,
    )?;
    sql(
      sess
        .execute_simple(
          "DO $$
           BEGIN
             SET LOCAL application_name = 'inner_app';
             INSERT INTO keep_tbl VALUES (100);
             CREATE EXTENSION pg_trgm;
             RAISE EXCEPTION 'abort inner';
           EXCEPTION WHEN OTHERS THEN
             NULL;
           END $$;",
          budget,
          &abort,
        )
        .await,
    )?;
    let app_name = sql(
      sess
        .execute_simple("SHOW application_name", budget, &abort)
        .await,
    )?;
    assert_eq!(
      app_name
        .into_iter()
        .next()
        .and_then(first_cell_text)
        .as_deref(),
      Some("outer_app")
    );
    let rows = sql(
      sess
        .execute_simple("SELECT count(*) FROM keep_tbl", budget, &abort)
        .await,
    )?;
    assert_eq!(
      rows.into_iter().next().and_then(first_cell_text).as_deref(),
      Some("2")
    );
    sql(sess.execute_simple("COMMIT", budget, &abort).await)?;

    instance.shutdown().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))
}
