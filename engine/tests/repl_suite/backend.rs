use super::*;
use crate::support;

#[test]
fn catalog_rows_support_lease_style_compare_and_put() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = support::mock_engine(&AnyDbConfig::default())?;
    let (org, database, _role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let mut backend = engine.repl_backend_with::<MockCdcFeed, _>(
      org.org_id.get(),
      database.db_id.get(),
      Rc::new(engine.sim_cluster().expect("mock engine")),
    );
    assert_eq!(backend.keyspace_id(), engine.probe().keyspace.id().get());
    assert_eq!(backend.cluster_id(), 7);
    let key = b"repl/slot/s1";
    assert!(backend.get(key).await?.is_none());
    backend.put(key, b"epoch-1").await?;
    assert_eq!(
      backend.get(key).await?.as_deref(),
      Some(b"epoch-1".as_slice())
    );
    assert!(
      !backend
        .compare_and_put(key, Some(b"stale"), b"epoch-2")
        .await?
    );
    assert!(
      backend
        .compare_and_put(key, Some(b"epoch-1"), b"epoch-2")
        .await?
    );
    assert_eq!(
      backend.get(key).await?.as_deref(),
      Some(b"epoch-2".as_slice())
    );
    backend.delete(key).await?;
    assert!(backend.get(key).await?.is_none());
    // The same writes are visible through the CDC feed.
    let batch = backend
      .poll(0)
      .await?
      .ok_or("the committed writes must reach the CDC feed")?;
    assert!(!batch.event_li.is_empty());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn parse_conninfo_supports_kv_quoted_and_uri() -> TestResult {
  let kv = parse_conninfo(
    "host=10.0.0.5 port=15439 user=repl password='p@ss\\' word''1' dbname=app sslmode=require application_name=sub1",
  )?;
  assert_eq!(kv.host, "10.0.0.5");
  assert_eq!(kv.port, 15439);
  assert_eq!(kv.user, "repl");
  assert_eq!(kv.password, "p@ss' word'1");
  assert_eq!(kv.database, "app");
  assert_eq!(kv.ssl_mode, SslMode::Require);
  assert_eq!(kv.application_name.as_deref(), Some("sub1"));

  let uri = parse_conninfo("postgresql://alice:s%20ecret@db.local:6432/prod?sslmode=disable")?;
  assert_eq!(uri.host, "db.local");
  assert_eq!(uri.port, 6432);
  assert_eq!(uri.user, "alice");
  assert_eq!(uri.password, "s ecret");
  assert_eq!(uri.database, "prod");
  assert_eq!(uri.ssl_mode, SslMode::Disable);
  Ok(())
}

#[test]
fn subscription_ddl_parses_options_and_cleans_up() -> TestResult {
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
      "CREATE SUBSCRIPTION sub_opts CONNECTION 'host=127.0.0.1 port=59999 dbname=postgres' PUBLICATION pub_a WITH (enabled = false, binary = true, copy_data = false, create_slot = false, slot_name = 'custom_slot')",
    )
    .await?;

    {
      let dir = engine.probe().dir.borrow();
      let entry = dir
        .subscription_li(org.org_id, database.db_id)
        .find(|s| s.name == "sub_opts")
        .ok_or("missing subscription entry")?;
      assert!(!entry.enabled);
      assert!(entry.binary);
      assert!(!entry.copy_data);
      assert!(!entry.create_slot);
      assert_eq!(entry.slot_name, "custom_slot");
    }

    run_sql(&mut session, "DROP SUBSCRIPTION sub_opts").await?;
    assert!(
      engine
        .probe().dir
        .borrow()
        .subscription_li(org.org_id, database.db_id)
        .next()
        .is_none()
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn replication_slot_listing_reads_persisted_slots() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = support::mock_engine(&AnyDbConfig::default())?;
    let (org, database, _role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let backend = engine.repl_backend_with::<MockCdcFeed, _>(
      org.org_id.get(),
      database.db_id.get(),
      Rc::new(engine.sim_cluster().expect("mock engine")),
    );
    let slot = SlotState::new("slot_a", "pgoutput", 0x10_0000_0010);
    backend
      .put(
        &slot_key(org.org_id.get(), database.db_id.get(), "slot_a"),
        &slot.encode()?,
      )
      .await?;
    let slot_li = backend.list_repl_slot_li().await?;
    assert_eq!(slot_li.len(), 1);
    assert_eq!(slot_li[0].name, "slot_a");
    assert_eq!(slot_li[0].plugin, "pgoutput");
    assert_eq!(slot_li[0].restart_lsn, 0x10_0000_0010);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
