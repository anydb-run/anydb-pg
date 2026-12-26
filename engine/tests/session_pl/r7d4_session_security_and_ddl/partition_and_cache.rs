use anydb_base::OrgId;

use super::*;

#[test]
fn temp_schema_isolated_between_sessions() -> TestResult {
  run_on_stack(|| async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed("ts_org", "ts_db", "postgres", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org, db, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    let mut s1 = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
    let mut s2 = EmbedSqlSession::new(Rc::clone(&engine), auth);

    exec(
      &mut s1,
      "CREATE TEMP TABLE t_iso (id int); INSERT INTO t_iso VALUES (1);",
    )
    .await?;
    let pid1 = scalar(&exec(&mut s1, "SELECT pg_backend_pid()").await?);
    assert_eq!(scalar(&exec(&mut s1, "SELECT id FROM t_iso").await?), "1");
    assert_eq!(
      scalar(&exec(&mut s1, &format!("SELECT id FROM pg_temp_{pid1}.t_iso")).await?),
      "1"
    );

    // Same role in another session must not resolve or access session 1's temp table.
    assert_eq!(err_sqlstate(&mut s2, "SELECT * FROM t_iso").await?, "42P01");
    assert_eq!(
      err_sqlstate(&mut s2, &format!("SELECT * FROM pg_temp_{pid1}.t_iso")).await?,
      "42P01"
    );
    Ok(())
  })
}

#[test]
fn alter_sequence_persists_pg_sequence_immediately_and_across_reload() -> TestResult {
  run_on_stack(|| async {
    let cfg = AnyDbConfig::default();
    let (engine1, cluster) = engine_parts(&cfg)?;
    let engine1 = Rc::new(engine1);
    let (org, db, role) = engine1
      .seed("sq_org", "sq_db", "postgres", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org.clone(), db.clone(), role.clone())
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    let mut s1 = EmbedSqlSession::new(Rc::clone(&engine1), auth.clone());

    exec(
      &mut s1,
      "CREATE SEQUENCE seq_p INCREMENT BY 1 MINVALUE 1 MAXVALUE 100;\
       SELECT nextval('seq_p');\
       ALTER SEQUENCE seq_p INCREMENT BY 5 MINVALUE 2 MAXVALUE 500;",
    )
    .await?;

    let row1 = exec(
      &mut s1,
      "SELECT seqincrement, seqmin, seqmax FROM pg_sequence WHERE seqrelid = 'seq_p'::regclass",
    )
    .await?;
    assert_eq!(cell(&row1, 0, 0), "5");
    assert_eq!(cell(&row1, 0, 1), "2");
    assert_eq!(cell(&row1, 0, 2), "500");
    let next = scalar(&exec(&mut s1, "SELECT nextval('seq_p')").await?)
      .parse::<i64>()
      .map_err(|err| err.to_string())?;
    assert!(
      next > 1,
      "ALTER SEQUENCE INCREMENT must not rewind the reserved watermark: {next}"
    );
    drop(s1);
    drop(engine1);

    // Reload a fresh EngineCtx over the same persisted cluster storage.
    let keyspace = resolve_keyspace(&cluster, &cfg)?;
    let engine2 = Rc::new(EngineCtx::from_backend_with_keyspace(
      cluster.scoped(keyspace.clone()),
      keyspace,
      &cfg,
    )?);
    engine2
      .ensure_db_loaded(OrgId::new(org.tenant_id), db.db_id, TimeoutBudget::empty())
      .await?;
    let mut s2 = EmbedSqlSession::new(Rc::clone(&engine2), auth);
    let row2 = exec(
      &mut s2,
      "SELECT seqincrement, seqmin, seqmax FROM pg_sequence WHERE seqrelid = 'seq_p'::regclass",
    )
    .await?;
    assert_eq!(cell(&row2, 0, 0), "5");
    assert_eq!(cell(&row2, 0, 1), "2");
    assert_eq!(cell(&row2, 0, 2), "500");
    let _ = role;
    Ok(())
  })
}

#[test]
fn pred_cache_invalidates_after_alter_table_rename_column() -> TestResult {
  run_on_stack(|| async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed("pc_org", "pc_db", "postgres", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org, db, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    let mut sess = EmbedSqlSession::new(Rc::clone(&engine), auth);

    exec(
      &mut sess,
      "CREATE TABLE pc_e2e (id int PRIMARY KEY, flag int, v text);\
       CREATE UNIQUE INDEX pc_e2e_idx ON pc_e2e (id) WHERE flag > 0;\
       INSERT INTO pc_e2e VALUES (1, 1, 'a');\
       INSERT INTO pc_e2e VALUES (1, 1, 'b') \
         ON CONFLICT (id) WHERE flag > 0 DO UPDATE SET v = excluded.v;",
    )
    .await?;
    assert_eq!(
      scalar(&exec(&mut sess, "SELECT v FROM pc_e2e WHERE id = 1").await?),
      "b"
    );

    exec(&mut sess, "ALTER TABLE pc_e2e RENAME COLUMN flag TO active").await?;
    exec(
      &mut sess,
      "INSERT INTO pc_e2e VALUES (1, 1, 'c') \
         ON CONFLICT (id) WHERE active > 0 DO UPDATE SET v = excluded.v;",
    )
    .await?;
    assert_eq!(
      scalar(&exec(&mut sess, "SELECT v FROM pc_e2e WHERE id = 1").await?),
      "c"
    );
    assert_eq!(
      err_sqlstate(
        &mut sess,
        "INSERT INTO pc_e2e VALUES (2, 1, 'd') \
           ON CONFLICT (id) WHERE flag > 0 DO UPDATE SET v = excluded.v",
      )
      .await?,
      "42703"
    );
    Ok(())
  })
}

#[test]
fn attach_partition_rejects_out_of_range_and_overlap_without_mutating() -> TestResult {
  run_on_stack(|| async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed(
        "ap_oob_org",
        "ap_oob_db",
        "postgres",
        TimeoutCeiling::default(),
      )
      .await?;
    let auth = try_auth_lookup(org, db, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    let mut sess = EmbedSqlSession::new(Rc::clone(&engine), auth);

    exec(
      &mut sess,
      "CREATE TABLE p_ord (id int PRIMARY KEY, val int) PARTITION BY RANGE (id);\
       CREATE INDEX p_ord_val_idx ON p_ord (val);\
       CREATE TABLE c_oob (id int NOT NULL, val int);\
       INSERT INTO c_oob VALUES (15, 1), (99, 2);",
    )
    .await?;

    assert_eq!(
      err_sqlstate(
        &mut sess,
        "ALTER TABLE p_ord ATTACH PARTITION c_oob FOR VALUES FROM (10) TO (20)",
      )
      .await?,
      "23514"
    );
    assert_eq!(
      scalar(&exec(&mut sess, "SELECT count(*) FROM c_oob").await?),
      "2"
    );
    assert_eq!(
      scalar(&exec(&mut sess, "SELECT count(*) FROM p_ord").await?),
      "0"
    );

    exec(
      &mut sess,
      "CREATE TABLE c_ok (id int NOT NULL, val int);\
       INSERT INTO c_ok VALUES (15, 10);\
       ALTER TABLE p_ord ATTACH PARTITION c_ok FOR VALUES FROM (10) TO (20);\
       CREATE TABLE c_ov (id int NOT NULL, val int);\
       INSERT INTO c_ov VALUES (18, 20);",
    )
    .await?;
    let ov_err = try_exec(
      &mut sess,
      "ALTER TABLE p_ord ATTACH PARTITION c_ov FOR VALUES FROM (15) TO (25)",
    )
    .await;
    assert!(ov_err.is_err(), "overlapping partition bound must fail");
    assert_eq!(
      scalar(&exec(&mut sess, "SELECT count(*) FROM c_ov").await?),
      "1"
    );
    assert_eq!(
      scalar(&exec(&mut sess, "SELECT count(*) FROM p_ord").await?),
      "1"
    );
    Ok(())
  })
}

#[test]
fn attach_partition_rejects_explicit_txn_and_rekeys_secondary_index() -> TestResult {
  run_on_stack(|| async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed(
        "ap_tx_org",
        "ap_tx_db",
        "postgres",
        TimeoutCeiling::default(),
      )
      .await?;
    let auth = try_auth_lookup(org, db, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    let mut sess = EmbedSqlSession::new(Rc::clone(&engine), auth);

    exec(
      &mut sess,
      "CREATE TABLE p_tx (id int PRIMARY KEY, k text, val int NOT NULL) PARTITION BY RANGE (id);\
       CREATE TABLE c_tx (id int NOT NULL, k text, val int NOT NULL);\
       INSERT INTO c_tx VALUES (5, 'hello', 50);\
       CREATE INDEX c_tx_k_idx ON c_tx (k);",
    )
    .await?;

    exec(&mut sess, "BEGIN").await?;
    assert_eq!(
      err_sqlstate(
        &mut sess,
        "ALTER TABLE p_tx ATTACH PARTITION c_tx FOR VALUES FROM (0) TO (10)",
      )
      .await?,
      "25001"
    );
    exec(&mut sess, "ROLLBACK").await?;
    assert_eq!(
      scalar(&exec(&mut sess, "SELECT count(*) FROM p_tx").await?),
      "0"
    );
    assert_eq!(
      scalar(&exec(&mut sess, "SELECT count(*) FROM c_tx").await?),
      "1"
    );

    exec(
      &mut sess,
      "ALTER TABLE p_tx ATTACH PARTITION c_tx FOR VALUES FROM (0) TO (10)",
    )
    .await?;
    let c_row = exec(&mut sess, "SELECT id, val FROM c_tx WHERE k = 'hello'").await?;
    assert_eq!(cell(&c_row, 0, 0), "5");
    assert_eq!(cell(&c_row, 0, 1), "50");
    let p_row = exec(&mut sess, "SELECT id, val FROM p_tx WHERE k = 'hello'").await?;
    assert_eq!(cell(&p_row, 0, 0), "5");
    assert_eq!(cell(&p_row, 0, 1), "50");
    exec(&mut sess, "INSERT INTO p_tx VALUES (6, 'world', 60)").await?;
    assert_eq!(
      scalar(&exec(&mut sess, "SELECT id FROM c_tx WHERE k = 'world'").await?),
      "6"
    );
    Ok(())
  })
}

#[test]
fn view_trigger_cache_cleared_on_reload_and_db_drop() -> TestResult {
  run_on_stack(|| async {
    let cfg = AnyDbConfig::default();
    let (engine1, cluster) = engine_parts(&cfg)?;
    let engine1 = Rc::new(engine1);
    let (org, db, role) = engine1
      .seed("vt_org", "vt_db", "postgres", TimeoutCeiling::default())
      .await?;
    let org_id = OrgId::new(org.tenant_id);
    let db_id = db.db_id;
    let auth1 = try_auth_lookup(org, db, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    let mut s1 = EmbedSqlSession::new(Rc::clone(&engine1), auth1.clone());

    exec(
      &mut s1,
      "CREATE TABLE v_base (id int);\
       CREATE VIEW v_ev AS SELECT id FROM v_base;\
       CREATE FUNCTION v_ev_fn() RETURNS trigger AS $$ \
       BEGIN INSERT INTO v_base VALUES (NEW.id); RETURN NEW; END; \
       $$ LANGUAGE plpgsql;\
       CREATE TRIGGER trg_v_ev INSTEAD OF INSERT ON v_ev FOR EACH ROW EXECUTE FUNCTION v_ev_fn();",
    )
    .await?;
    assert!(
      engine1
        .tier2
        .trigger_snapshot_li()
        .iter()
        .any(|(_, meta)| meta.name.as_str() == "trg_v_ev")
    );

    let keyspace2 = resolve_keyspace(&cluster, &cfg)?;
    let engine2 = Rc::new(EngineCtx::from_backend_with_keyspace(
      cluster.scoped(keyspace2.clone()),
      keyspace2,
      &cfg,
    )?);
    engine2
      .ensure_db_loaded(org_id, db_id, TimeoutBudget::empty())
      .await?;
    let mut s2 = EmbedSqlSession::new(Rc::clone(&engine2), auth1);
    exec(&mut s2, "DROP TRIGGER trg_v_ev ON v_ev").await?;

    engine1.mark_db_stale(org_id, db_id, 0, None);
    engine1
      .ensure_db_loaded(org_id, db_id, TimeoutBudget::empty())
      .await?;
    assert!(
      !engine1
        .tier2
        .trigger_snapshot_li()
        .iter()
        .any(|(_, meta)| meta.name.as_str() == "trg_v_ev")
    );

    exec(&mut s1, "CREATE DATABASE vt_drop_db").await?;
    let org_auth = PgOrgAuth::new(Rc::clone(&engine1), Some("vt_org"));
    let auth_drop = login(&org_auth, "vt_org", "postgres", "vt_drop_db").await?;
    let mut s_drop = EmbedSqlSession::new(Rc::clone(&engine1), auth_drop);
    exec(
      &mut s_drop,
      "CREATE TABLE v_drop_base (id int);\
       CREATE VIEW v_drop AS SELECT id FROM v_drop_base;\
       CREATE FUNCTION v_drop_fn() RETURNS trigger AS $$ \
       BEGIN INSERT INTO v_drop_base VALUES (NEW.id); RETURN NEW; END; \
       $$ LANGUAGE plpgsql;\
       CREATE TRIGGER trg_v_drop INSTEAD OF INSERT ON v_drop FOR EACH ROW EXECUTE FUNCTION v_drop_fn();",
    )
    .await?;
    assert!(
      engine1
        .tier2
        .trigger_snapshot_li()
        .iter()
        .any(|(_, meta)| meta.name.as_str() == "trg_v_drop")
    );

    drop(s_drop);
    exec(&mut s1, "DROP DATABASE vt_drop_db").await?;
    assert!(
      !engine1
        .tier2
        .trigger_snapshot_li()
        .iter()
        .any(|(_, meta)| meta.name.as_str() == "trg_v_drop")
    );
    Ok(())
  })
}

#[test]
fn attach_partition_preserves_sorted_index_li_with_two_child_indexes() -> TestResult {
  run_on_stack(|| async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed(
        "ap_sort_org",
        "ap_sort_db",
        "postgres",
        TimeoutCeiling::default(),
      )
      .await?;
    let org_id = OrgId::new(org.tenant_id);
    let db_id = db.db_id;
    let auth = try_auth_lookup(org, db, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    let mut sess = EmbedSqlSession::new(Rc::clone(&engine), auth);

    // Parent created BEFORE child, with PRIMARY KEY + p_tx_val_idx (smaller index_id).
    exec(
      &mut sess,
      "CREATE TABLE p_tx (id int PRIMARY KEY, k text, val int) PARTITION BY RANGE (id);\
       CREATE INDEX p_tx_val_idx ON p_tx (val);\
       CREATE TABLE c_tx (id int NOT NULL, k text, val int);\
       CREATE INDEX c_tx_k_idx ON c_tx (k);\
       CREATE INDEX c_tx_val_idx2 ON c_tx (val);\
       INSERT INTO c_tx VALUES (5, 'hello', 50);",
    )
    .await?;

    exec(
      &mut sess,
      "ALTER TABLE p_tx ATTACH PARTITION c_tx FOR VALUES FROM (0) TO (10)",
    )
    .await?;

    // Verify child `index_li` stays strictly ascending by `index_id` and every index lookup works.
    let child_meta = engine
      .probe()
      .dir
      .borrow()
      .table(org_id, db_id, "c_tx")
      .ok_or("missing c_tx")?
      .meta
      .clone();
    assert!(
      child_meta
        .index_li
        .windows(2)
        .all(|pair| pair[0].index_id < pair[1].index_id),
      "c_tx index_li must stay strictly sorted: {:?}",
      child_meta.index_li
    );

    assert_eq!(
      scalar(&exec(&mut sess, "SELECT id FROM c_tx WHERE k = 'hello'").await?),
      "5"
    );
    assert_eq!(
      scalar(&exec(&mut sess, "SELECT k FROM c_tx WHERE val = 50").await?),
      "hello"
    );
    assert_eq!(
      scalar(&exec(&mut sess, "SELECT id FROM p_tx WHERE val = 50").await?),
      "5"
    );

    exec(&mut sess, "DROP INDEX p_tx_val_idx").await?;
    assert_eq!(
      scalar(
        &exec(
          &mut sess,
          "SELECT count(*) FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid WHERE c.relname = 'p_tx_val_idx'",
        )
        .await?,
      ),
      "0"
    );
    assert_eq!(
      scalar(&exec(&mut sess, "SELECT id FROM p_tx WHERE val = 50").await?),
      "5"
    );
    Ok(())
  })
}
