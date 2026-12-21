use anydb_pg_repl::{MetaEvent, parse_event_key};

use super::*;
use crate::support;

fn publication_error_text(err: Box<dyn error::Error>) -> String {
  err.to_string()
}

#[test]
fn r31p28_unimplemented_publication_clauses_are_rejected() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = auth_lookup(org.clone(), database.clone(), role)
      .identity
      .clone();
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
    run_sql(
      &mut session,
      "CREATE TABLE t_filter (id int8 PRIMARY KEY, v int8)",
    )
    .await?;

    for sql in [
      "CREATE PUBLICATION pub_where FOR TABLE t_filter WHERE (id > 0)",
      "CREATE PUBLICATION pub_cols FOR TABLE t_filter (id)",
      "CREATE PUBLICATION pub_schema FOR TABLES IN SCHEMA public",
      "CREATE PUBLICATION pub_except FOR ALL TABLES EXCEPT (TABLE t_filter)",
      "CREATE PUBLICATION pub_opt FOR TABLE t_filter WITH (publish = 'insert')",
    ] {
      let err = run_sql(&mut session, sql)
        .await
        .expect_err("unsupported publication clause must be rejected");
      assert!(
        publication_error_text(err).contains("0A000"),
        "{sql} must report 0A000"
      );
    }

    let err = run_sql(
      &mut session,
      "CREATE SUBSCRIPTION sub_origin CONNECTION 'host=127.0.0.1 port=1' \
       PUBLICATION pub_a WITH (enabled = false, origin = 'none')",
    )
    .await
    .expect_err("unknown subscription option must be rejected");
    assert!(publication_error_text(err).contains("0A000"));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r31p28_truncate_emits_metadata_event_with_restart_identity() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = auth_lookup(org.clone(), database.clone(), role)
      .identity
      .clone();
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
    run_sql(
      &mut session,
      "CREATE TABLE t_trunc (id int8 PRIMARY KEY, v int8)",
    )
    .await?;
    run_sql(&mut session, "CREATE PUBLICATION pub_all FOR ALL TABLES").await?;

    let mut backend = engine.repl_backend_with::<MockCdcFeed, _>(
      org.org_id.get(),
      database.db_id.get(),
      Rc::new(engine.sim_cluster().ok_or("missing mock cluster")?),
    );
    backend
      .set_publication_name_li(&[String::from("pub_all")])
      .await?;
    let checkpoint = backend.current_tso().await?;
    run_sql(&mut session, "TRUNCATE TABLE t_trunc RESTART IDENTITY").await?;
    let meta = {
      let dir = engine.probe().dir.borrow();
      dir
        .table(org.org_id, database.db_id, "t_trunc")
        .map(|table| table.meta.clone())
        .ok_or("missing truncated table")?
    };
    let batch = backend
      .poll(checkpoint)
      .await?
      .ok_or("truncate metadata batch missing")?;
    let found = batch.meta_li.iter().find_map(|event| match event {
      MetaEvent::Truncate {
        pg_oid,
        restart_identity,
        cascade,
        ..
      } => Some((*pg_oid, *restart_identity, *cascade)),
      _ => None,
    });
    let (pg_oid, restart_identity, cascade) =
      found.ok_or("TRUNCATE did not emit a Truncate metadata event")?;
    assert_eq!(pg_oid, meta.pg_oid);
    assert!(restart_identity, "RESTART IDENTITY must be preserved");
    assert!(!cascade);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r31p28_all_tables_publishes_table_created_after_stream_start() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = auth_lookup(org.clone(), database.clone(), role)
      .identity
      .clone();
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
    run_sql(&mut session, "CREATE PUBLICATION pub_all FOR ALL TABLES").await?;

    let mut backend = engine.repl_backend_with::<MockCdcFeed, _>(
      org.org_id.get(),
      database.db_id.get(),
      Rc::new(engine.sim_cluster().ok_or("missing mock cluster")?),
    );
    backend
      .set_publication_name_li(&[String::from("pub_all")])
      .await?;
    let checkpoint = backend.current_tso().await?;
    run_sql(
      &mut session,
      "CREATE TABLE t_late (id int8 PRIMARY KEY, v int8)",
    )
    .await?;
    run_sql(&mut session, "INSERT INTO t_late (id, v) VALUES (1, 10)").await?;
    let late_phys = {
      let dir = engine.probe().dir.borrow();
      dir
        .table(org.org_id, database.db_id, "t_late")
        .map(|table| table.meta.phys_table_id)
        .ok_or("missing late table")?
    };
    let batch = backend
      .poll(checkpoint)
      .await?
      .ok_or("late table change batch missing")?;
    let published_row = batch
      .event_li
      .iter()
      .any(|event| parse_event_key(&event.key).is_some_and(|key| key.phys_table_id == late_phys));
    assert!(
      published_row,
      "a table created after START_REPLICATION must enter the ALL TABLES publication"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r36p12_drop_publication_with_old_value_stops_delivery() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = auth_lookup(org.clone(), database.clone(), role)
      .identity
      .clone();
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
    run_sql(
      &mut session,
      "CREATE TABLE t_pub_drop (id int8 PRIMARY KEY, v int8)",
    )
    .await?;
    run_sql(
      &mut session,
      "CREATE PUBLICATION pub_drop FOR TABLE t_pub_drop",
    )
    .await?;

    let mut backend = engine.repl_backend_with::<MockCdcFeed, _>(
      org.org_id.get(),
      database.db_id.get(),
      Rc::new(engine.sim_cluster().ok_or("missing mock cluster")?),
    );
    backend
      .set_publication_name_li(&[String::from("pub_drop")])
      .await?;
    let checkpoint = backend.current_tso().await?;
    run_sql(&mut session, "DROP PUBLICATION pub_drop").await?;
    run_sql(
      &mut session,
      "INSERT INTO t_pub_drop (id, v) VALUES (1, 10)",
    )
    .await?;
    let phys = {
      let dir = engine.probe().dir.borrow();
      dir
        .table(org.org_id, database.db_id, "t_pub_drop")
        .map(|table| table.meta.phys_table_id)
        .ok_or("missing publication table")?
    };
    let batch = backend
      .poll(checkpoint)
      .await?
      .ok_or("change batch missing after drop publication")?;
    let delivered = batch
      .event_li
      .iter()
      .any(|event| parse_event_key(&event.key).is_some_and(|key| key.phys_table_id == phys));
    assert!(
      !delivered,
      "DROP PUBLICATION carries old_value but must stop subsequent delivery"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
