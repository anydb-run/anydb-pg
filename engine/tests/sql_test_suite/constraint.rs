use anydb_base::OrgId;
use anydb_pg_engine::CreateRoleSpec;
use anydb_spi_tenant::CapMask;

use super::*;
use crate::support;

#[test]
fn merge_and_on_conflict_enforce_rls_filters_and_checks() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let alice_auth = try_auth_lookup(org.clone(), database.clone(), role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity
      .clone();
    let mut alice = EmbedSqlSession::new(Rc::clone(&engine), alice_auth);
    for stmt in [
      "CREATE TABLE rls_items (id int8 PRIMARY KEY, owner text, val int8)",
      "INSERT INTO rls_items VALUES (1, 'alice', 25), (2, 'bob', 25), (3, 'bob', 15)",
      "ALTER TABLE rls_items ENABLE ROW LEVEL SECURITY",
      "CREATE POLICY p_sel ON rls_items FOR SELECT USING (owner = 'bob')",
      "CREATE POLICY p_ins ON rls_items FOR INSERT WITH CHECK (owner = 'bob')",
      "CREATE POLICY p_upd ON rls_items FOR UPDATE USING (val >= 20) WITH CHECK (val <= 50)",
    ] {
      run_sql(&mut alice, stmt, TimeoutBudget::empty()).await?;
    }

    let bob_role = engine
      .create_role(CreateRoleSpec::login(
        OrgId::new(org.tenant_id),
        database.db_id,
        "bob",
        false,
        CapMask::EMPTY,
        None,
      ))
      .await?;
    for stmt in [
      "GRANT USAGE ON SCHEMA public TO bob",
      "GRANT SELECT ON TABLE public.rls_items TO bob",
      "GRANT INSERT ON TABLE public.rls_items TO bob",
      "GRANT UPDATE ON TABLE public.rls_items TO bob",
      "GRANT DELETE ON TABLE public.rls_items TO bob",
    ] {
      run_sql(&mut alice, stmt, TimeoutBudget::empty()).await?;
    }
    let mut bob = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, database, bob_role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity
        .clone(),
    );
    let abort = AbortSource::new();

    // ON CONFLICT DO UPDATE rejects existing row violating UPDATE USING policy with 42501.
    let err = bob
      .execute_simple(
        "INSERT INTO rls_items VALUES (3, 'bob', 30) ON CONFLICT (id) DO UPDATE SET val = 30",
        TimeoutBudget::empty(),
        &abort.token(),
      )
      .await
      .expect_err("ON CONFLICT DO UPDATE on row violating UPDATE USING must fail");
    assert_eq!(err.sqlstate, "42501", "{}", err.message);

    // MERGE UPDATE violating UPDATE WITH CHECK raises 42501.
    let err = bob
      .execute_simple(
        "MERGE INTO rls_items USING (VALUES (2, 60)) AS s(id, val) ON rls_items.id = s.id \
         WHEN MATCHED THEN UPDATE SET val = s.val",
        TimeoutBudget::empty(),
        &abort.token(),
      )
      .await
      .expect_err("MERGE UPDATE violating WITH CHECK must fail");
    assert_eq!(err.sqlstate, "42501", "{}", err.message);

    // MERGE skips target row hidden by SELECT policy (`id = 1`) and updates allowed row (`id = 2`).
    run_sql(
      &mut bob,
      "MERGE INTO rls_items USING (VALUES (1, 'bob', 30), (2, 'bob', 40)) AS s(id, owner, val) \
       ON rls_items.id = s.id AND rls_items.owner = s.owner \
       WHEN MATCHED THEN UPDATE SET val = s.val",
      TimeoutBudget::empty(),
    )
    .await?;
    let check = run_sql(
      &mut alice,
      "SELECT id, val FROM rls_items ORDER BY id",
      TimeoutBudget::empty(),
    )
    .await?;
    let ExecOutput::RowSet(batch) = &check[0] else {
      return Err("expected rows from rls_items".into());
    };
    let mut got = Vec::with_capacity(batch.row_li.len());
    for row in &batch.row_li {
      got.push(
        row
          .iter()
          .map(|c| c.as_deref().map(<[u8]>::to_vec))
          .collect::<Vec<_>>(),
      );
    }
    assert_eq!(
      got,
      vec![
        vec![Some(b"1".to_vec()), Some(b"25".to_vec())],
        vec![Some(b"2".to_vec()), Some(b"40".to_vec())],
        vec![Some(b"3".to_vec()), Some(b"15".to_vec())],
      ]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn create_unique_index_duplicate_fails_cleanly_and_respects_nulls() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;
    sql(
      session
        .execute("CREATE TABLE u_idx_t (id int8 PRIMARY KEY, tag text, k2 text)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO u_idx_t VALUES (1, 'dup', NULL), (2, 'dup', NULL)")
        .await,
    )?;
    let dup_err = session
      .execute("CREATE UNIQUE INDEX u_idx_bad ON u_idx_t (tag)")
      .await
      .expect_err("duplicate values must reject CREATE UNIQUE INDEX");
    assert_eq!(dup_err.sqlstate, "23505", "{}", dup_err.message);

    // Previous failed CREATE UNIQUE INDEX did not leave catalog metadata behind.
    sql(session.execute("DELETE FROM u_idx_t WHERE id = 2").await)?;
    sql(
      session
        .execute("CREATE UNIQUE INDEX u_idx_bad ON u_idx_t (tag)")
        .await,
    )?;

    sql(
      session
        .execute("INSERT INTO u_idx_t VALUES (2, 'uniq', NULL)")
        .await,
    )?;
    sql(
      session
        .execute("CREATE UNIQUE INDEX u_null_ok ON u_idx_t (k2)")
        .await,
    )?;
    let null_dup_err = session
      .execute("CREATE UNIQUE INDEX u_null_nnd ON u_idx_t (k2) NULLS NOT DISTINCT")
      .await
      .expect_err("NULLS NOT DISTINCT must reject duplicate NULLs");
    assert_eq!(null_dup_err.sqlstate, "23505", "{}", null_dup_err.message);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn pkless_and_composite_pk_rows_stay_distinct_across_dml_and_ddl() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    // PK-less table with multiple NULLs and duplicate values in column 0.
    sql(
      session
        .execute("CREATE TABLE pkless_t (a int4, b int4, tag text)")
        .await,
    )?;
    sql(
      session
        .execute(
          "INSERT INTO pkless_t VALUES (NULL, 1, 'n1'), (NULL, 2, 'n2'), (5, 1, 'd1'), (5, 2, 'd2')",
        )
        .await,
    )?;
    let out = sql(session.execute("SELECT COUNT(*) FROM pkless_t").await)?;
    assert_eq!(row_text_li(&out.row_li), vec![vec![Some("4".to_owned())]]);

    sql(
      session
        .execute("UPDATE pkless_t SET tag = 'n2_upd' WHERE b = 2 AND a IS NULL")
        .await,
    )?;
    let after_upd = sql(
      session
        .execute("SELECT tag FROM pkless_t WHERE a IS NULL ORDER BY b")
        .await,
    )?;
    assert_eq!(
      row_text_li(&after_upd.row_li),
      vec![
        vec![Some("n1".to_owned())],
        vec![Some("n2_upd".to_owned())],
      ]
    );

    sql(
      session
        .execute("CREATE INDEX pkless_b_idx ON pkless_t (b)")
        .await,
    )?;
    sql(session.execute("DELETE FROM pkless_t WHERE a = 5 AND b = 1").await)?;
    let after_del = sql(
      session
        .execute("SELECT a, b, tag FROM pkless_t ORDER BY a NULLS FIRST, b")
        .await,
    )?;
    assert_eq!(
      row_text_li(&after_del.row_li),
      vec![
        vec![None, Some("1".to_owned()), Some("n1".to_owned())],
        vec![None, Some("2".to_owned()), Some("n2_upd".to_owned())],
        vec![Some("5".to_owned()), Some("2".to_owned()), Some("d2".to_owned())],
      ]
    );
    sql(session.execute("TRUNCATE pkless_t").await)?;
    let after_trunc = sql(session.execute("SELECT COUNT(*) FROM pkless_t").await)?;
    assert_eq!(
      row_text_li(&after_trunc.row_li),
      vec![vec![Some("0".to_owned())]]
    );

    // Composite primary key sharing column 0.
    sql(
      session
        .execute("CREATE TABLE comp_pk_t (a int4, b int4, v text, PRIMARY KEY (a, b))")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO comp_pk_t VALUES (1, 1, 'x'), (1, 2, 'y')")
        .await,
    )?;
    sql(
      session
        .execute("UPDATE comp_pk_t SET v = 'y2' WHERE a = 1 AND b = 2")
        .await,
    )?;
    sql(
      session
        .execute("DELETE FROM comp_pk_t WHERE a = 1 AND b = 1")
        .await,
    )?;
    let comp_out = sql(
      session
        .execute("SELECT a, b, v FROM comp_pk_t ORDER BY a, b")
        .await,
    )?;
    assert_eq!(
      row_text_li(&comp_out.row_li),
      vec![vec![Some("1".to_owned()), Some("2".to_owned()), Some("y2".to_owned())]]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
