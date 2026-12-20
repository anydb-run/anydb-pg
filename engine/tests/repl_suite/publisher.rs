use support::SimEngine;

use super::*;
use crate::support;

#[test]
fn publisher_discovery_snapshot_pin_merge_and_sub_ddl_regressions() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = auth_lookup(org.clone(), database.clone(), role).identity.clone();
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);

    run_sql(
      &mut session,
      "CREATE TABLE t_pub (id int8 PRIMARY KEY, v_i8 i8, vals _u32, extra u128)",
    )
    .await?;
    run_sql(&mut session, "CREATE PUBLICATION pub_a FOR TABLE t_pub").await?;
    // `ALTER TABLE ADD COLUMN` where column name contains `u8` must still resolve explicit type `i8`.
    run_sql(&mut session, "ALTER TABLE t_pub ADD COLUMN u8_named i8").await?;
    let col_ty_row = run_sql(
      &mut session,
      "SELECT data_type FROM information_schema.columns WHERE table_name = 't_pub' AND column_name = 'u8_named'",
    )
    .await?;
    assert_eq!(cell_txt(&col_ty_row[0], 0), "i8");

    // 1) Publisher `pg_publication_tables` discovery without alias `t`.
    let pub_row_li = run_sql(
      &mut session,
      "SELECT DISTINCT schemaname, tablename FROM pg_catalog.pg_publication_tables WHERE pubname IN ('pub_a') ORDER BY schemaname, tablename",
    )
    .await?;
    assert_eq!(pub_row_li.len(), 1);
    assert_eq!(cell_txt(&pub_row_li[0], 0), "public");
    assert_eq!(cell_txt(&pub_row_li[0], 1), "t_pub");

    // PG 19's sequence discovery query must be answered without entering the
    // SQL engine; anydb publications carry no replicated sequences.
    let seq_row_li = run_sql(
      &mut session,
      "SELECT DISTINCT P.pubname AS pubname FROM pg_publication P, \
       LATERAL pg_get_publication_sequences(P.pubname) GPS \
       JOIN pg_subscription_rel PS ON (GPS.relid = PS.srrelid), \
       pg_class C JOIN pg_namespace N ON (N.oid = C.relnamespace) \
       WHERE C.oid = GPS.relid AND P.pubname IN ('pub_a')",
    )
    .await?;
    assert!(seq_row_li.is_empty());

    // 2) Publisher `copy_initial_table` attribute metadata query.
    let meta_row_li = run_sql(
      &mut session,
      "SELECT c.oid, c.relreplident, a.attname, a.atttypid, COALESCE(a.attnum = ANY(i.indkey), false) \
       FROM pg_catalog.pg_class c \
       JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
       JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid \
       LEFT JOIN pg_catalog.pg_index i ON i.indexrelid = pg_get_replica_identity_index(c.oid) \
       WHERE n.nspname = 'public' AND c.relname = 't_pub' AND a.attnum > 0 AND NOT a.attisdropped AND a.attgenerated = '' ORDER BY a.attnum",
    )
    .await?;
    assert_eq!(meta_row_li.len(), 5);
    assert_eq!(cell_txt(&meta_row_li[0], 2), "id");
    assert_eq!(cell_txt(&meta_row_li[0], 4), "t");

    // 3) `MERGE ... WHEN NOT MATCHED THEN INSERT` with array text literal `'{1,2}'`.
    run_sql(&mut session, "INSERT INTO t_pub (id, v_i8, vals, extra) VALUES (1, 5, '{1,2}', 10)").await?;
    run_sql(
      &mut session,
      "MERGE INTO t_pub AS tgt USING (SELECT 2 AS id) AS src ON tgt.id = src.id \
       WHEN NOT MATCHED THEN INSERT (id, v_i8, vals, extra) VALUES (2, 7, '{10,20}', 99)",
    )
    .await?;
    let merged = run_sql(&mut session, "SELECT vals FROM t_pub WHERE id = 2").await?;
    assert_eq!(cell_txt(&merged[0], 0), "{10,20}");

    // 4) `SET TRANSACTION SNAPSHOT` pins read timestamp to exported snapshot_ts.
    let snap_ts = engine.sim_cluster().expect("mock engine").tso_one();
    let backend = engine.repl_backend_with::<MockCdcFeed, _>(
      org.org_id.get(),
      database.db_id.get(),
      Rc::new(engine.sim_cluster().expect("mock engine")),
    );
    let snap_now_ms = Tso::new(snap_ts).physical_ms();
    let snap_rec = SnapshotRecord::new(
      "slot_snap",
      snap_ts,
      1,
      snap_now_ms.saturating_add(60_000),
      database.db_id.get(),
    );
    backend
      .put(
        &snapshot_key(org.org_id.get(), database.db_id.get(), "slot_snap"),
        &snap_rec.encode()?,
      )
      .await?;
    // Expiry is measured in PD TSO physical milliseconds: a record whose TTL
    // equals the current physical time is already dead.
    let expired_rec = SnapshotRecord::new(
      "slot_expired",
      snap_ts,
      1,
      snap_now_ms,
      database.db_id.get(),
    );
    backend
      .put(
        &snapshot_key(
          org.org_id.get(),
          database.db_id.get(),
          "slot_expired",
        ),
        &expired_rec.encode()?,
      )
      .await?;
    // Commit another row strictly AFTER `snap_ts`.
    run_sql(&mut session, "INSERT INTO t_pub (id, v_i8, vals, extra) VALUES (3, 9, '{30}', 100)").await?;
    run_sql(&mut session, "BEGIN READ ONLY ISOLATION LEVEL REPEATABLE READ").await?;
    run_sql(&mut session, "SET TRANSACTION SNAPSHOT 'slot_snap'").await?;
    let snap_cnt = run_sql(&mut session, "SELECT count(*) FROM t_pub").await?;
    assert_eq!(cell_txt(&snap_cnt[0], 0), "2");
    run_sql(&mut session, "COMMIT").await?;
    let live_cnt = run_sql(&mut session, "SELECT count(*) FROM t_pub").await?;
    assert_eq!(cell_txt(&live_cnt[0], 0), "3");

    // Unknown or expired snapshot rejects with `22023`.
    run_sql(&mut session, "BEGIN READ ONLY ISOLATION LEVEL REPEATABLE READ").await?;
    let err = run_sql(&mut session, "SET TRANSACTION SNAPSHOT 'no_such_snap'")
      .await
      .expect_err("unknown snapshot must fail")
      .to_string();
    assert!(err.contains("22023"), "{err}");
    run_sql(&mut session, "ROLLBACK").await?;
    run_sql(&mut session, "BEGIN READ ONLY ISOLATION LEVEL REPEATABLE READ").await?;
    let err = run_sql(&mut session, "SET TRANSACTION SNAPSHOT 'slot_expired'")
      .await
      .expect_err("expired snapshot must fail")
      .to_string();
    assert!(err.contains("22023"), "{err}");
    run_sql(&mut session, "ROLLBACK").await?;

    // 5) Duplicate `CREATE SUBSCRIPTION` / `RENAME TO` rejected with `42710`.
    run_sql(
      &mut session,
      "CREATE SUBSCRIPTION sub_dup1 CONNECTION 'host=127.0.0.1 port=1' PUBLICATION pub_a WITH (enabled = false)",
    )
    .await?;
    run_sql(
      &mut session,
      "CREATE SUBSCRIPTION sub_dup2 CONNECTION 'host=127.0.0.1 port=1' PUBLICATION pub_a WITH (enabled = false)",
    )
    .await?;
    let dup_create = run_sql(
      &mut session,
      "CREATE SUBSCRIPTION sub_dup1 CONNECTION 'host=127.0.0.1 port=1' PUBLICATION pub_a WITH (enabled = false)",
    )
    .await
    .expect_err("duplicate subscription must fail")
    .to_string();
    assert!(dup_create.contains("42710"), "{dup_create}");
    let dup_rename = run_sql(&mut session, "ALTER SUBSCRIPTION sub_dup2 RENAME TO sub_dup1")
      .await
      .expect_err("duplicate subscription rename must fail")
      .to_string();
    assert!(dup_rename.contains("42710"), "{dup_rename}");
    run_sql(&mut session, "DROP SUBSCRIPTION sub_dup1").await?;
    run_sql(&mut session, "DROP SUBSCRIPTION sub_dup2").await?;

    // 6) Array column enforces element parsing/coercion and rejects incompatible datums via SQL DML.
    let mismatch = run_sql(&mut session, "INSERT INTO t_pub (id, vals) VALUES (99, 42)")
      .await
      .expect_err("non-array datum must fail for _u32 array column")
      .to_string();
    assert!(
      mismatch.contains("cannot cast") || mismatch.contains("42804"),
      "{mismatch}"
    );
    let bad_elem = run_sql(&mut session, "INSERT INTO t_pub (id, vals) VALUES (99, '{-1}')")
      .await
      .expect_err("negative element must fail for _u32 array column")
      .to_string();
    assert!(bad_elem.contains("22023") || bad_elem.contains("invalid"), "{bad_elem}");
    run_sql(
      &mut session,
      "INSERT INTO t_pub (id, vals) VALUES (98, '{7,8}')",
    )
    .await?;
    let arr_row_li = run_sql(&mut session, "SELECT vals FROM t_pub WHERE id = 98").await?;
    assert_eq!(cell_txt(&arr_row_li[0], 0), "{7,8}");

    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
