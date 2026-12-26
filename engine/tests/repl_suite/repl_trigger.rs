use anydb_base::OrgId;

use super::*;
use crate::support;

fn rt_relation() -> InboundRelation {
  InboundRelation {
    rel_id: 501,
    nspname: String::from("public"),
    relname: String::from("rt_rep"),
    replica_identity: b'd',
    col_li: vec![
      InboundColumn {
        name: String::from("id"),
        flag: COLUMN_FLAG_PART_OF_KEY,
        remote_oid: 20,
        type_modifier: -1,
        sql_type: Some(SqlType::Int8),
        elem_type: None,
      },
      InboundColumn {
        name: String::from("v"),
        flag: 0,
        remote_oid: 20,
        type_modifier: -1,
        sql_type: Some(SqlType::Int8),
        elem_type: None,
      },
    ],
  }
}

fn full_row(id: i64, v: i64) -> InboundRow {
  InboundRow {
    value_li: vec![
      Some(id.to_string().into_bytes()),
      Some(v.to_string().into_bytes()),
    ],
    binary_li: vec![false, false],
  }
}

async fn create_trigger_fixture(session: &mut EmbedSqlSession<ScopedMemKvStore>) -> TestResult {
  run_sql(session, "CREATE TABLE rt_rep (id int8 PRIMARY KEY, v int8)").await?;
  run_sql(session, "CREATE TABLE rlog_rep (msg text, rid int8)").await?;
  run_sql(
    session,
    "CREATE FUNCTION log_rep() RETURNS trigger LANGUAGE plpgsql AS $$ \
     BEGIN \
       IF TG_OP = 'DELETE' THEN \
         INSERT INTO rlog_rep VALUES (TG_NAME || ':' || TG_OP, OLD.id); \
         RETURN OLD; \
       END IF; \
       INSERT INTO rlog_rep VALUES (TG_NAME || ':' || TG_OP, NEW.id); \
       RETURN NEW; \
     END $$",
  )
  .await?;
  for (name, enable) in [
    ("origin_trg", ""),
    (
      "replica_trg",
      "ALTER TABLE rt_rep ENABLE REPLICA TRIGGER replica_trg;",
    ),
    (
      "always_trg",
      "ALTER TABLE rt_rep ENABLE ALWAYS TRIGGER always_trg;",
    ),
  ] {
    run_sql(
      session,
      &format!(
        "CREATE TRIGGER {name} AFTER INSERT OR UPDATE OR DELETE ON rt_rep \
         FOR EACH ROW EXECUTE FUNCTION log_rep()"
      ),
    )
    .await?;
    if !enable.is_empty() {
      for stmt in enable.split(';') {
        let stmt = stmt.trim();
        if !stmt.is_empty() {
          run_sql(session, stmt).await?;
        }
      }
    }
  }
  Ok(())
}

async fn log_names(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
) -> Result<String, Box<dyn error::Error>> {
  let row_li = run_sql(
    session,
    "SELECT string_agg(msg, ',' ORDER BY msg) FROM rlog_rep",
  )
  .await?;
  Ok(
    row_li
      .first()
      .map(|row| cell_txt(row, 0))
      .unwrap_or_default(),
  )
}

#[test]
fn inbound_sink_fires_replica_and_always_row_triggers() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org.clone(), database.clone(), role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity
      .clone();
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
    create_trigger_fixture(&mut session).await?;

    let rel = rt_relation();
    let mut sink = EmbedInboundSink::new(
      InboundSinkStorage {
        backend: engine.backend.clone(),
      },
      Rc::clone(engine.probe().dir),
      OrgId::new(org.tenant_id),
      database.db_id,
      Rc::clone(engine.probe().auto_id),
    )
    .with_tier2(engine.tier2.clone_repl_handle())
    .with_trigger_host(Rc::clone(&engine), auth);
    sink.relation(&rel).await?;
    sink.set_session_replication_role(true).await?;

    sink.begin(41).await?;
    sink.insert(&rel, &full_row(1, 10)).await?;
    sink
      .update(&rel, Some(&full_row(1, 10)), &full_row(1, 20))
      .await?;
    sink.delete(&rel, &full_row(1, 20)).await?;
    sink.commit(0).await?;

    assert_eq!(
      log_names(&mut session).await?,
      "always_trg:DELETE,always_trg:INSERT,always_trg:UPDATE,\
       replica_trg:DELETE,replica_trg:INSERT,replica_trg:UPDATE"
    );

    // Origin role keeps firing origin and always triggers, skipping replica.
    sink.set_session_replication_role(false).await?;
    sink.begin(42).await?;
    sink.insert(&rel, &full_row(2, 1)).await?;
    sink.commit(0).await?;
    assert_eq!(
      log_names(&mut session).await?,
      "always_trg:DELETE,always_trg:INSERT,always_trg:INSERT,always_trg:UPDATE,\
       origin_trg:INSERT,replica_trg:DELETE,replica_trg:INSERT,replica_trg:UPDATE"
    );
    Ok(())
  })
}

#[test]
fn inbound_sink_trigger_failure_rolls_back_row_and_transaction() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org.clone(), database.clone(), role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity
      .clone();
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
    run_sql(
      &mut session,
      "CREATE TABLE rt_fail (id int8 PRIMARY KEY, v int8)",
    )
    .await?;
    run_sql(&mut session, "CREATE TABLE rlog_fail (rid int8)").await?;
    run_sql(
      &mut session,
      "CREATE FUNCTION fail_trg() RETURNS trigger LANGUAGE plpgsql AS $$ \
       BEGIN \
         INSERT INTO rlog_fail VALUES (NEW.id); \
         IF NEW.id = 99 THEN \
           RAISE EXCEPTION 'boom'; \
         END IF; \
         RETURN NEW; \
       END $$",
    )
    .await?;
    run_sql(
      &mut session,
      "CREATE TRIGGER fail_t AFTER INSERT ON rt_fail \
       FOR EACH ROW EXECUTE FUNCTION fail_trg()",
    )
    .await?;
    run_sql(
      &mut session,
      "ALTER TABLE rt_fail ENABLE ALWAYS TRIGGER fail_t",
    )
    .await?;

    let rel = InboundRelation {
      rel_id: 502,
      nspname: String::from("public"),
      relname: String::from("rt_fail"),
      replica_identity: b'd',
      col_li: rt_relation().col_li,
    };
    let mut sink = EmbedInboundSink::new(
      InboundSinkStorage {
        backend: engine.backend.clone(),
      },
      Rc::clone(engine.probe().dir),
      OrgId::new(org.tenant_id),
      database.db_id,
      Rc::clone(engine.probe().auto_id),
    )
    .with_tier2(engine.tier2.clone_repl_handle())
    .with_trigger_host(Rc::clone(&engine), auth);
    sink.relation(&rel).await?;
    sink.set_session_replication_role(true).await?;

    sink.begin(51).await?;
    sink.insert(&rel, &full_row(98, 1)).await?;
    let err = sink
      .insert(&rel, &full_row(99, 2))
      .await
      .expect_err("after-row trigger failure must abort the row");
    assert!(err.to_string().contains("boom"), "unexpected error: {err}");
    sink.abort().await?;

    let row_li = run_sql(&mut session, "SELECT count(*) FROM rt_fail").await?;
    assert_eq!(cell_txt(&row_li[0], 0), "0");
    let log_li = run_sql(&mut session, "SELECT count(*) FROM rlog_fail").await?;
    assert_eq!(cell_txt(&log_li[0], 0), "0");
    Ok(())
  })
}
