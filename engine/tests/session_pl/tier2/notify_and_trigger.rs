use super::*;

#[test]
fn notification_reaches_the_issuing_session_with_its_backend_pid() -> TestResult {
  let tier2 = Tier2State::<ScopedMemKvStore>::new();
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
  let state = Tier2State::<ScopedMemKvStore>::new();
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
      let org = dir.org("default").expect("org");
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
