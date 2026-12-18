//! Tier-2 wiring: PL/pgSQL, triggers, hash partitioning, FTS and `NOTIFY`.

use std::error;

use anydb_base::{DatabaseId, OrgId, TableId};
use anydb_kv_mock::MockTiKvClient;
use anydb_pg_engine::{
  QueryOutcome,
  tier2::{PartitionRoot, Tier2State},
};
use anydb_pg_proto::PgResult;
use anydb_pg_server::notify::Notification;
use anydb_plan::rls::{Cmd as RlsCmd, PolicyCmd, RlsExpr, RlsPolicy};
use anydb_runtime::AnyDbConfig;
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
    let org = engine.probe().dir.borrow().org("anydb").expect("org");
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

    let org = engine.probe().dir.borrow().org("anydb").expect("org");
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
      let org = dir.org("anydb").expect("org");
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

#[test]
fn notification_reaches_the_issuing_session_with_its_backend_pid() -> TestResult {
  let tier2 = Tier2State::<MockTiKvClient>::new();
  let session = tier2.new_session();
  let channel = "self_events";
  let org = OrgId::new(1);
  let db = DatabaseId::new(2);
  tier2.listen(session, org, db, channel)?;
  tier2.deliver_from(4242, org, db, &[Notification::new(channel, "own")?]);
  assert_eq!(
    tier2
      .take_pending(session)
      .into_iter()
      .map(|(pid, ch, payload)| (pid, ch.to_string(), payload.to_string()))
      .collect::<Vec<_>>(),
    vec![(4242, String::from(channel), String::from("own"))]
  );
  assert!(tier2.take_pending(session).is_empty());

  tier2.unlisten(session, org, db, Some(channel))?;
  tier2.deliver_from(4242, org, db, &[Notification::new(channel, "late")?]);
  assert!(tier2.take_pending(session).is_empty());
  Ok(())
}

#[test]
fn notify_committed_in_an_explicit_transaction_is_delivered_once() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut listener = instance.session()?;
    let mut sender = instance.session()?;

    sql(listener.execute("LISTEN commit_events").await)?;
    sql(sender.execute("BEGIN").await)?;
    sql(
      sender
        .execute("SELECT pg_notify('commit_events', 'kept')")
        .await,
    )?;
    assert!(
      listener.take_notification_li().is_empty(),
      "an open transaction must not publish notifications"
    );
    sql(sender.execute("COMMIT").await)?;
    assert_eq!(
      listener.take_notification_li(),
      vec![(String::from("commit_events"), String::from("kept"))]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn notify_staged_in_a_rolled_back_transaction_is_discarded() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut listener = instance.session()?;
    let mut sender = instance.session()?;

    sql(listener.execute("LISTEN rollback_events").await)?;
    sql(sender.execute("BEGIN").await)?;
    sql(sender.execute("NOTIFY rollback_events, 'lost'").await)?;
    sql(sender.execute("ROLLBACK").await)?;
    assert!(
      listener.take_notification_li().is_empty(),
      "a rolled-back NOTIFY must never reach a listener"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn failed_statement_discards_staged_notifications() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut listener = instance.session()?;
    let mut sender = instance.session()?;

    sql(listener.execute("LISTEN failed_events").await)?;
    sql(sender.execute("BEGIN").await)?;
    sql(sender.execute("NOTIFY failed_events, 'lost'").await)?;
    // The bind failure aborts the explicit transaction.
    assert!(
      sender
        .execute("SELECT * FROM missing_relation")
        .await
        .is_err()
    );
    // `COMMIT` of an aborted transaction behaves as `ROLLBACK`.
    let out = sql(sender.execute("COMMIT").await)?;
    assert_eq!(out.tag, "ROLLBACK");
    assert!(
      listener.take_notification_li().is_empty(),
      "an aborted transaction must not publish its notifications"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn dropping_a_session_releases_its_tier2_state() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let engine = instance.engine_handle();
    let baseline = engine.tier2.session_cnt();
    let listener = instance.session()?;
    let sender = instance.session()?;
    assert_eq!(engine.tier2.session_cnt(), baseline + 2);

    drop(listener);
    assert_eq!(engine.tier2.session_cnt(), baseline + 1);
    drop(sender);
    assert_eq!(engine.tier2.session_cnt(), baseline);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn partition_invalidation_drops_affected_scheme() -> TestResult {
  let state = Tier2State::<MockTiKvClient>::new();
  let org_id = OrgId::new(1);
  let db_id = DatabaseId::new(2);
  let root = PartitionRoot {
    org_id,
    db_id,
    table: "parts",
    root_table_id: 10,
    root_phys_table_id: 1_000,
  };
  for _ in 0..2 {
    state
      .create_hash_partition(root, 2)
      .map_err(|err| format!("partition scheme: {err}"))?;
    assert!(state.is_partitioned(org_id, db_id, TableId::new(10)));
    assert_eq!(
      state.invalidate_partition_table(org_id, db_id, 10),
      1,
      "the table handler must drop the scheme rooted at the changed table"
    );
    assert!(!state.is_partitioned(org_id, db_id, TableId::new(10)));
  }
  state
    .create_hash_partition(root, 2)
    .map_err(|err| format!("partition scheme: {err}"))?;
  assert_eq!(state.invalidate_partition_db(org_id, db_id), 1);
  assert!(!state.is_partitioned(org_id, db_id, TableId::new(10)));
  state
    .create_hash_partition(root, 2)
    .map_err(|err| format!("partition scheme: {err}"))?;
  assert_eq!(state.invalidate_partition_org(org_id), 1);
  state
    .create_hash_partition(root, 2)
    .map_err(|err| format!("partition scheme: {err}"))?;
  assert_eq!(state.clear_partition(), 1);
  assert!(!state.is_partitioned(org_id, db_id, TableId::new(10)));
  Ok(())
}

#[test]
fn pg_listening_channels_and_sequence_refill_inside_exception_block() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(session.execute("LISTEN chan_alpha").await)?;
    sql(session.execute("LISTEN chan_beta").await)?;
    sql(
      session
        .execute(
          r#"
          CREATE FUNCTION list_channels_pl() RETURNS text LANGUAGE plpgsql AS $$
          DECLARE
            out_v text;
          BEGIN
            SELECT string_agg(c, ',') INTO out_v
            FROM (SELECT unnest(pg_listening_channels()) AS c ORDER BY 1) s;
            RETURN out_v;
          END
          $$;
          "#,
        )
        .await,
    )?;
    let channels_out = sql(session.execute("SELECT list_channels_pl()").await)?;
    assert_eq!(
      channels_out
        .row_li
        .first()
        .and_then(|row| row.first())
        .and_then(|cell| cell.as_deref()),
      Some(b"chan_alpha,chan_beta".as_slice())
    );

    sql(session.execute("UNLISTEN chan_alpha").await)?;
    let remaining_out = sql(session.execute("SELECT list_channels_pl()").await)?;
    assert_eq!(
      remaining_out
        .row_li
        .first()
        .and_then(|row| row.first())
        .and_then(|cell| cell.as_deref()),
      Some(b"chan_beta".as_slice())
    );

    sql(session.execute("CREATE SEQUENCE pl_exc_seq").await)?;
    sql(
      session
        .execute(
          r#"
          CREATE FUNCTION next_seq_safe() RETURNS int8 LANGUAGE plpgsql AS $$
          DECLARE
            v int8;
          BEGIN
            v := (SELECT nextval('pl_exc_seq'));
            RETURN v;
          EXCEPTION WHEN OTHERS THEN
            RETURN -1;
          END
          $$;
          "#,
        )
        .await,
    )?;
    let seq_out = sql(session.execute("SELECT next_seq_safe()").await)?;
    assert_eq!(
      seq_out
        .row_li
        .first()
        .and_then(|row| row.first())
        .and_then(|cell| cell.as_deref()),
      Some(b"1".as_slice())
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn after_insert_and_before_delete_triggers_skip_before_insert_mask() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let engine = instance.engine_handle();
    let mut session = instance.session()?;

    sql(
      session
        .execute(
          "CREATE TABLE skip_bi (
             id serial PRIMARY KEY,
             qty int CHECK (qty > 0),
             total int GENERATED ALWAYS AS (qty * 2) STORED
           )",
        )
        .await,
    )?;
    sql(
      session
        .execute("CREATE INDEX skip_bi_total_idx ON skip_bi (total)")
        .await,
    )?;
    sql(
      session
        .execute("CREATE TABLE skip_bi_log (id int, total int)")
        .await,
    )?;
    sql(
      session
        .execute(
          "CREATE FUNCTION skip_bi_after_ins() RETURNS trigger LANGUAGE plpgsql AS $$
           BEGIN
             INSERT INTO skip_bi_log VALUES (NEW.id, NEW.total);
             RETURN NULL;
           END $$",
        )
        .await,
    )?;
    sql(
      session
        .execute(
          "CREATE FUNCTION skip_bi_veto_del() RETURNS trigger LANGUAGE plpgsql AS $$
           BEGIN
             RAISE EXCEPTION 'before delete should not run on insert';
             RETURN OLD;
           END $$",
        )
        .await,
    )?;
    sql(
      session
        .execute(
          "CREATE TRIGGER trg_ai AFTER INSERT ON skip_bi
           FOR EACH ROW EXECUTE FUNCTION skip_bi_after_ins()",
        )
        .await,
    )?;
    sql(
      session
        .execute(
          "CREATE TRIGGER trg_bd BEFORE DELETE ON skip_bi
           FOR EACH ROW EXECUTE FUNCTION skip_bi_veto_del()",
        )
        .await,
    )?;

    let table_id = {
      let dir = engine.probe().dir.borrow();
      let org = dir.org("anydb").expect("org");
      let db = dir.database(org, "anydb").expect("database");
      dir
        .table(org, db, "skip_bi")
        .expect("skip_bi")
        .meta
        .table_id
        .get()
    };
    let set = engine
      .tier2
      .trigger_set(table_id)
      .expect("cached trigger set");
    assert!(!set.mask().has(
      TriggerTiming::Before,
      TriggerLevel::Row,
      TriggerEvent::Insert
    ));
    assert!(set.mask().has(
      TriggerTiming::After,
      TriggerLevel::Row,
      TriggerEvent::Insert
    ));
    assert!(set.mask().has(
      TriggerTiming::Before,
      TriggerLevel::Row,
      TriggerEvent::Delete
    ));

    let out = sql(
      session
        .execute("INSERT INTO skip_bi (qty) VALUES (3), (5)")
        .await,
    )?;
    assert_eq!(out.tag, "INSERT 0 2");

    let by_idx = sql(
      session
        .execute("SELECT id, qty, total FROM skip_bi WHERE total = 10")
        .await,
    )?;
    assert_eq!(
      by_idx.row_li,
      vec![vec![
        Some(b"2".to_vec()),
        Some(b"5".to_vec()),
        Some(b"10".to_vec()),
      ]]
    );

    let logged = sql(
      session
        .execute("SELECT id, total FROM skip_bi_log ORDER BY id")
        .await,
    )?;
    assert_eq!(
      logged.row_li,
      vec![
        vec![Some(b"1".to_vec()), Some(b"6".to_vec())],
        vec![Some(b"2".to_vec()), Some(b"10".to_vec())],
      ]
    );

    let err = session
      .execute("INSERT INTO skip_bi (qty) VALUES (-1)")
      .await
      .expect_err("CHECK violation must still fire");
    assert_eq!(err.sqlstate, "23514");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn before_row_rewrite_drives_generated_check_partition_and_index() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(
      session
        .execute(
          "CREATE TABLE rw_part (
             id int PRIMARY KEY,
             qty int NOT NULL CHECK (qty > 0),
             total int GENERATED ALWAYS AS (qty * 2) STORED
           ) PARTITION BY RANGE (id)",
        )
        .await,
    )?;
    sql(
      session
        .execute("CREATE TABLE rw_part_p1 PARTITION OF rw_part FOR VALUES FROM (0) TO (100)")
        .await,
    )?;
    sql(
      session
        .execute("CREATE TABLE rw_part_p2 PARTITION OF rw_part FOR VALUES FROM (100) TO (200)")
        .await,
    )?;
    sql(
      session
        .execute("CREATE INDEX rw_part_total_idx ON rw_part (total)")
        .await,
    )?;
    sql(
      session
        .execute(
          "CREATE FUNCTION rw_before_fn() RETURNS trigger LANGUAGE plpgsql AS $$
           BEGIN
             IF NEW.qty = 99 THEN
               NEW.qty := -5;
               RETURN NEW;
             END IF;
             IF NEW.qty = 88 THEN
               NEW.qty := NULL;
               RETURN NEW;
             END IF;
             IF NEW.qty = 77 THEN
               NEW.id := 25;
               NEW.qty := 7;
               RETURN NEW;
             END IF;
             NEW.id := NEW.id + 100;
             NEW.qty := NEW.qty + 10;
             RETURN NEW;
           END $$",
        )
        .await,
    )?;
    sql(
      session
        .execute(
          "CREATE TRIGGER trg_rw_bi BEFORE INSERT ON rw_part
           FOR EACH ROW EXECUTE FUNCTION rw_before_fn()",
        )
        .await,
    )?;
    sql(
      session
        .execute(
          "CREATE TRIGGER trg_rw_bu BEFORE UPDATE ON rw_part
           FOR EACH ROW EXECUTE FUNCTION rw_before_fn()",
        )
        .await,
    )?;

    // BEFORE INSERT rewrites id (1 -> 101) and qty (4 -> 14), so sql/exec
    // must recompute total (28), route into rw_part_p2, and index total = 28.
    sql(
      session
        .execute("INSERT INTO rw_part (id, qty) VALUES (1, 4)")
        .await,
    )?;
    assert!(
      sql(session.execute("SELECT id FROM rw_part_p1").await)?
        .row_li
        .is_empty()
    );
    assert_eq!(
      sql(
        session
          .execute("SELECT id, qty, total FROM rw_part_p2")
          .await
      )?
      .row_li,
      vec![vec![
        Some(b"101".to_vec()),
        Some(b"14".to_vec()),
        Some(b"28".to_vec()),
      ]]
    );
    assert_eq!(
      sql(
        session
          .execute("SELECT id FROM rw_part WHERE total = 28")
          .await
      )?
      .row_li,
      vec![vec![Some(b"101".to_vec())]]
    );

    // BEFORE INSERT rewriting qty to violate CHECK or NOT NULL is rejected by sql/exec.
    let check_err = session
      .execute("INSERT INTO rw_part (id, qty) VALUES (2, 99)")
      .await
      .expect_err("CHECK violation after BEFORE rewrite");
    assert_eq!(check_err.sqlstate, "23514");

    let nn_err = session
      .execute("INSERT INTO rw_part (id, qty) VALUES (3, 88)")
      .await
      .expect_err("NOT NULL violation after BEFORE rewrite");
    assert_eq!(nn_err.sqlstate, "23502");

    // BEFORE UPDATE rewrite recomputes generated column and updates index.
    sql(
      session
        .execute("UPDATE rw_part SET id = 50, qty = 5 WHERE id = 101")
        .await,
    )?;
    assert_eq!(
      sql(
        session
          .execute("SELECT id, qty, total FROM rw_part WHERE total = 30")
          .await
      )?
      .row_li,
      vec![vec![
        Some(b"150".to_vec()),
        Some(b"15".to_vec()),
        Some(b"30".to_vec()),
      ]]
    );
    assert!(
      sql(
        session
          .execute("SELECT id FROM rw_part WHERE total = 28")
          .await
      )?
      .row_li
      .is_empty()
    );

    // BEFORE UPDATE rewrite moves the row across partitions (rw_part_p2 -> rw_part_p1)
    // and updates total + secondary index.
    sql(
      session
        .execute("UPDATE rw_part SET qty = 77 WHERE id = 150")
        .await,
    )?;
    assert!(
      sql(session.execute("SELECT id FROM rw_part_p2").await)?
        .row_li
        .is_empty()
    );
    assert_eq!(
      sql(
        session
          .execute("SELECT id, qty, total FROM rw_part_p1")
          .await
      )?
      .row_li,
      vec![vec![
        Some(b"25".to_vec()),
        Some(b"7".to_vec()),
        Some(b"14".to_vec()),
      ]]
    );
    assert_eq!(
      sql(
        session
          .execute("SELECT id FROM rw_part WHERE total = 14")
          .await
      )?
      .row_li,
      vec![vec![Some(b"25".to_vec())]]
    );
    assert!(
      sql(
        session
          .execute("SELECT id FROM rw_part WHERE total = 30")
          .await
      )?
      .row_li
      .is_empty()
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
