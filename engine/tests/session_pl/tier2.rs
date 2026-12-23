//! Tier-2 wiring: PL/pgSQL, triggers, hash partitioning, FTS and `NOTIFY`.

use std::error;

use anydb_base::{DatabaseId, OrgId, TableId};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{
  QueryOutcome,
  tier2::{PartitionRoot, Tier2State},
};
use anydb_pg_proto::PgResult;
use anydb_pg_server::notify::Notification;
use anydb_plan::rls::{Cmd as RlsCmd, RlsExpr, RlsPolicy};
use anydb_pg_engine::AnyDbConfig;
use anydb_sql_ir::PolicyCommand as PolicyCmd;
use anydb_trigger::{Event as TriggerEvent, Level as TriggerLevel, Timing as TriggerTiming};
use hio::MockRuntime;

use crate::support;

type TestResult = Result<(), Box<dyn error::Error>>;

fn sql<T>(out: PgResult<T>) -> Result<T, Box<dyn error::Error>> {
  out.map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

fn rt() -> Result<MockRuntime, Box<dyn error::Error>> {
  Ok(MockRuntime::new()?)
}

#[test]
fn plpgsql_do_and_routines_run() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let _engine = instance.engine_handle();
    let mut session = instance.session()?;

    let out = sql(
      session
        .execute("DO $$ BEGIN RAISE NOTICE 'hello'; END $$")
        .await,
    )?;
    assert_eq!(out.tag, "DO");

    let out = sql(
      session
        .execute(
          "CREATE FUNCTION answer() RETURNS int LANGUAGE plpgsql AS $$ BEGIN RETURN 42; END $$",
        )
        .await,
    )?;
    assert_eq!(out.tag, "CREATE FUNCTION");

    let out = sql(session.execute("SELECT answer()").await)?;
    assert_eq!(out.tag, "SELECT 1");
    assert_eq!(out.row_li[0][0].as_deref(), Some(b"42".as_slice()));

    let out = sql(session.execute("CALL answer()").await)?;
    assert_eq!(out.tag, "CALL");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn statement_trigger_fires_around_insert() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let engine = instance.engine_handle();
    let mut session = instance.session()?;

    sql(session.execute("CREATE TABLE audits (id int)").await)?;
    sql(
      session
        .execute(
          "CREATE FUNCTION audit_trg() RETURNS trigger LANGUAGE plpgsql AS \
           $$ BEGIN RAISE NOTICE 'fired'; RETURN NULL; END $$",
        )
        .await,
    )?;
    sql(
      session
        .execute(
          "CREATE TRIGGER audit_ins BEFORE INSERT ON audits \
           FOR EACH STATEMENT EXECUTE FUNCTION audit_trg()",
        )
        .await,
    )?;
    let org = engine.probe().dir.borrow().org("default").expect("org");
    let db = engine
      .probe()
      .dir
      .borrow()
      .database(org, "anydb")
      .expect("database");
    let table_id = engine
      .probe()
      .dir
      .borrow()
      .table(org, db, "audits")
      .expect("audits")
      .meta
      .table_id
      .get();
    assert!(engine.tier2.has_trigger(table_id));

    let out = sql(session.execute("INSERT INTO audits VALUES (1)").await)?;
    assert_eq!(out.tag, "INSERT 0 1");

    sql(session.execute("DROP TRIGGER audit_ins ON audits").await)?;
    assert!(!engine.tier2.has_trigger(table_id));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn hash_partition_routes_a_key() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let _engine = instance.engine_handle();
    let mut session = instance.session()?;
    let out = sql(
      session
        .execute("CREATE TABLE parts (id int) PARTITION BY HASH (id) PARTITIONS 4")
        .await,
    )?;
    assert_eq!(out.tag, "CREATE TABLE");
    let phys = session
      .partition_for("parts", 42)
      .expect("partitioned")
      .expect("route");
    assert!(phys >= 1024, "physical id starts at the user table base");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn row_security_policies_gate_visibility() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let engine = instance.engine_handle();
    let mut session = instance.session()?;
    sql(session.execute("CREATE TABLE secured (id int)").await)?;

    let org = engine.probe().dir.borrow().org("default").expect("org");
    let db = engine
      .probe()
      .dir
      .borrow()
      .database(org, "anydb")
      .expect("database");
    let table_id = engine
      .probe()
      .dir
      .borrow()
      .table(org, db, "secured")
      .expect("secured")
      .meta
      .table_id
      .get();
    assert!(
      !session
        .rls_visible("secured", RlsCmd::Select, &[])
        .expect("table")
        .expect("plan"),
      "RLS without a permissive policy denies every row"
    );

    engine.tier2.store_policy(
      table_id,
      RlsPolicy::permissive(1, table_id, PolicyCmd::Select).with_using(RlsExpr::True),
    );
    assert!(
      session
        .rls_visible("secured", RlsCmd::Select, &[])
        .expect("table")
        .expect("plan")
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn text_search_and_notify_are_wired() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut listener = instance.session()?;
    let mut sender = instance.session()?;

    let QueryOutcome { row_li, tag, .. } = sql(
      listener
        .execute(
          "SELECT to_tsvector('english', 'The quick brown fox') @@ to_tsquery('quick & fox')",
        )
        .await,
    )?;
    assert_eq!(tag, "SELECT 1");
    assert_eq!(row_li[0][0].as_deref(), Some(b"t".as_slice()));

    sql(listener.execute("LISTEN anydb_events").await)?;
    sql(sender.execute("NOTIFY anydb_events, 'hello'").await)?;
    assert_eq!(
      listener.take_notification_li(),
      vec![(String::from("anydb_events"), String::from("hello"))]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn statement_trigger_fires_once_per_timing() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let engine = instance.engine_handle();
    let mut session = instance.session()?;

    sql(session.execute("CREATE TABLE counters (id int)").await)?;
    sql(
      session
        .execute(
          "CREATE FUNCTION counter_trg() RETURNS trigger LANGUAGE plpgsql AS \
           $$ BEGIN RAISE NOTICE 'fired'; RETURN NULL; END $$",
        )
        .await,
    )?;
    sql(
      session
        .execute(
          "CREATE TRIGGER counter_before BEFORE INSERT ON counters \
           FOR EACH STATEMENT EXECUTE FUNCTION counter_trg()",
        )
        .await,
    )?;
    sql(
      session
        .execute(
          "CREATE TRIGGER counter_after AFTER INSERT ON counters \
           FOR EACH STATEMENT EXECUTE FUNCTION counter_trg()",
        )
        .await,
    )?;

    let (table_id, meta) = {
      let dir = engine.probe().dir.borrow();
      let org = dir.org("default").expect("org");
      let db = dir.database(org, "anydb").expect("database");
      let embed = dir.table(org, db, "counters").expect("counters");
      (embed.meta.table_id.get(), embed.meta.clone())
    };

    // One phase per call: the old implementation fired both phases from a
    // single invocation, so the counter jumped by two.
    assert_eq!(
      session
        .fire_statement(table_id, &meta, TriggerEvent::Insert, TriggerTiming::Before)
        .await
        .expect("before phase"),
      1
    );
    assert_eq!(
      session
        .fire_statement(table_id, &meta, TriggerEvent::Insert, TriggerTiming::After)
        .await
        .expect("after phase"),
      1
    );

    let out = sql(session.execute("INSERT INTO counters VALUES (1)").await)?;
    assert_eq!(out.tag, "INSERT 0 1");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn create_or_replace_and_drop_if_exists() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let _engine = instance.engine_handle();
    let mut session = instance.session()?;

    sql(
      session
        .execute(
          "CREATE FUNCTION answer() RETURNS int LANGUAGE plpgsql AS $$ BEGIN RETURN 42; END $$",
        )
        .await,
    )?;
    let out = sql(session.execute("SELECT answer()").await)?;
    assert_eq!(out.row_li[0][0].as_deref(), Some(b"42".as_slice()));

    let out = sql(
      session
        .execute(
          "CREATE OR REPLACE FUNCTION answer() RETURNS int LANGUAGE plpgsql \
           AS $$ BEGIN RETURN 7; END $$",
        )
        .await,
    )?;
    assert_eq!(out.tag, "CREATE FUNCTION");
    let out = sql(session.execute("SELECT answer()").await)?;
    assert_eq!(out.row_li[0][0].as_deref(), Some(b"7".as_slice()));

    let out = sql(session.execute("DROP FUNCTION IF EXISTS answer").await)?;
    assert_eq!(out.tag, "DROP FUNCTION");
    // Dropping a missing routine with `IF EXISTS` is still a no-op.
    sql(session.execute("DROP FUNCTION IF EXISTS answer").await)?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn text_search_splits_arguments_at_top_level_commas() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let _engine = instance.engine_handle();
    let mut session = instance.session()?;

    let out = sql(
      session
        .execute("SELECT to_tsvector('hello, world') @@ to_tsquery('hello & world')")
        .await,
    )?;
    assert_eq!(out.row_li[0][0].as_deref(), Some(b"t".as_slice()));

    let out = sql(
      session
        .execute("SELECT to_tsvector('english', 'cat, dog') @@ to_tsquery('cat & dog')")
        .await,
    )?;
    assert_eq!(out.row_li[0][0].as_deref(), Some(b"t".as_slice()));

    // Multilingual Auto morphology + Chinese Trad/Simp + websearch/phrase + Simple non-stemming.
    let out = sql(
      session
        .execute("SELECT to_tsvector('Cuting tools') @@ to_tsquery('cut')")
        .await,
    )?;
    assert_eq!(out.row_li[0][0].as_deref(), Some(b"t".as_slice()));

    let out = sql(
      session
        .execute("SELECT to_tsvector('數據庫系統') @@ plainto_tsquery('数据库')")
        .await,
    )?;
    assert_eq!(out.row_li[0][0].as_deref(), Some(b"t".as_slice()));

    let out = sql(
      session
        .execute("SELECT to_tsvector('fast rust database') @@ websearch_to_tsquery('\"fast rust\" -python')")
        .await,
    )?;
    assert_eq!(out.row_li[0][0].as_deref(), Some(b"t".as_slice()));

    let out = sql(
      session
        .execute("SELECT to_tsvector('simple', 'Cutting') @@ to_tsquery('simple', 'cut')")
        .await,
    )?;
    assert_eq!(out.row_li[0][0].as_deref(), Some(b"f".as_slice()));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn notify_expression_evaluates_in_projection_filter_and_cte() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut listener = instance.session()?;
    let mut sender = instance.session()?;

    sql(listener.execute("LISTEN expr_events").await)?;
    sql(
      sender
        .execute("CREATE TABLE notify_src (id int, payload text)")
        .await,
    )?;
    sql(
      sender
        .execute("INSERT INTO notify_src VALUES (1, 'one'), (2, 'two')")
        .await,
    )?;

    sql(
      sender
        .execute(
          "SELECT pg_notify('expr_events', payload) FROM notify_src \
           WHERE id > 1 ORDER BY id",
        )
        .await,
    )?;
    sql(
      sender
        .execute(
          "WITH picked AS (SELECT 'cte'::text AS payload) \
           SELECT pg_notify('expr_events', payload) FROM picked",
        )
        .await,
    )?;
    sql(
      sender
        .execute("SELECT pg_notify('expr_events', (SELECT 'sub'::text))")
        .await,
    )?;

    assert_eq!(
      listener.take_notification_li(),
      vec![
        (String::from("expr_events"), String::from("two")),
        (String::from("expr_events"), String::from("cte")),
        (String::from("expr_events"), String::from("sub")),
      ]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[path = "tier2/notify_and_trigger.rs"]
mod notify_and_trigger;
