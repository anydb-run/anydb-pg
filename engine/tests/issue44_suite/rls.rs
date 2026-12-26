use anydb_base::OrgId;
use anydb_pg_engine::CreateRoleSpec;
use anydb_spi_tenant::CapMask;

use super::*;

#[test]
fn rls_permissive_restrictive_and_force_owner_vs_non_owner() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, alice_lookup, alice_org, alice_database, _role) = new_seeded_engine().await?;
    let owner_role = engine
      .create_role(CreateRoleSpec::login(
        OrgId::new(alice_org.tenant_id),
        alice_database.db_id,
        "doc_owner",
        false,
        CapMask::EMPTY,
        None,
      ))
      .await?;
    let owner_lookup = try_auth_lookup(alice_org.clone(), alice_database.clone(), owner_role)
      .expect("auth lookup requires non-zero tenant and role ids");
    let mut owner_session = EmbedSqlSession::new(Rc::clone(&engine), owner_lookup.identity);
    let mut grantor = EmbedSqlSession::new(Rc::clone(&engine), alice_lookup.identity.clone());
    exec_ok(
      &mut grantor,
      "GRANT USAGE, CREATE ON SCHEMA public TO doc_owner",
    )
    .await?;
    exec_ok(
      &mut owner_session,
      "CREATE TABLE docs (id int8 PRIMARY KEY, owner text, secret bool)",
    )
    .await?;
    exec_ok(
      &mut owner_session,
      "INSERT INTO docs VALUES (1, 'bob', false), (2, 'alice', false), (3, 'bob', true)",
    )
    .await?;
    exec_ok(
      &mut owner_session,
      "ALTER TABLE docs ENABLE ROW LEVEL SECURITY",
    )
    .await?;
    exec_ok(
      &mut owner_session,
      "CREATE POLICY p_bob ON docs FOR SELECT USING (owner = 'bob')",
    )
    .await?;
    exec_ok(
      &mut owner_session,
      "CREATE POLICY r_public ON docs AS RESTRICTIVE FOR SELECT USING (NOT secret)",
    )
    .await?;

    // Non-superuser table owner bypasses RLS until FORCE ROW LEVEL SECURITY is set.
    let owner_before = run_rows(&mut owner_session, "SELECT id FROM docs ORDER BY id").await?;
    assert_eq!(owner_before.len(), 3);

    // Non-owner session is subject to permissive & restrictive policies immediately.
    let bob_role = engine
      .create_role(CreateRoleSpec::login(
        OrgId::new(alice_org.tenant_id),
        alice_database.db_id,
        "bob",
        false,
        CapMask::EMPTY,
        None,
      ))
      .await?;
    exec_ok(&mut grantor, "GRANT USAGE ON SCHEMA public TO bob").await?;
    exec_ok(&mut grantor, "GRANT SELECT ON TABLE public.docs TO bob").await?;
    let bob_lookup = try_auth_lookup(alice_org.clone(), alice_database.clone(), bob_role)
      .expect("auth lookup requires non-zero tenant and role ids");
    let mut bob_session = EmbedSqlSession::new(Rc::clone(&engine), bob_lookup.identity.clone());
    let bob_rows = run_rows(&mut bob_session, "SELECT id FROM docs ORDER BY id").await?;
    assert_eq!(bob_rows, vec![vec![Some(b"1".to_vec())]]);

    // FORCE ROW LEVEL SECURITY makes non-superuser owner observe RLS policies,
    // while ClusterSuperuser (`alice`) still bypasses RLS.
    exec_ok(
      &mut owner_session,
      "ALTER TABLE docs FORCE ROW LEVEL SECURITY",
    )
    .await?;
    let owner_after = run_rows(&mut owner_session, "SELECT id FROM docs ORDER BY id").await?;
    assert_eq!(owner_after, vec![vec![Some(b"1".to_vec())]]);
    let mut super_session = EmbedSqlSession::new(Rc::clone(&engine), alice_lookup.identity);
    let super_rows = run_rows(&mut super_session, "SELECT id FROM docs ORDER BY id").await?;
    assert_eq!(super_rows.len(), 3);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
