// Shared/exclusive holder accounting of one coordinator.

#[test]
fn same_core_sessions_hold_shared_locks_independently() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
      let (org, db, role) = engine
        .seed(
          "shared_t",
          "shared_db",
          "shared_u",
          TimeoutCeiling::default(),
        )
        .await?;
      let auth = try_auth_lookup(org, db, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity;
      let mut first = session_for(&engine, auth.clone());
      let mut second = session_for(&engine, auth.clone());
      let mut probe = session_for(&engine, auth);
      exec(&mut first, "SELECT pg_advisory_lock_shared(31)").await?;
      exec(&mut second, "SELECT pg_advisory_lock_shared(31)").await?;
      assert_eq!(
        query_text(&mut probe, "SELECT pg_try_advisory_lock(31)").await?,
        "f"
      );
      exec(&mut first, "SELECT pg_advisory_unlock_shared(31)").await?;
      assert_eq!(
        query_text(&mut probe, "SELECT pg_try_advisory_lock(31)").await?,
        "f",
        "one remaining shared holder still excludes the exclusive request"
      );
      exec(&mut second, "SELECT pg_advisory_unlock_shared(31)").await?;
      assert_eq!(
        query_text(&mut probe, "SELECT pg_try_advisory_lock(31)").await?,
        "t"
      );
      exec(&mut probe, "SELECT pg_advisory_unlock(31)").await?;
      assert_eq!(engine.probe().advisory.held_cnt(), 0);
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn same_core_concurrent_exclusive_requests_grant_exactly_one() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
      let (org, db, role) = engine
        .seed(
          "race_x_t",
          "race_x_db",
          "race_x_u",
          TimeoutCeiling::default(),
        )
        .await?;
      let auth = try_auth_lookup(org, db, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity;
      let mut first = session_for(&engine, auth.clone());
      let mut second = session_for(&engine, auth);
      let left = async { query_text(&mut first, "SELECT pg_try_advisory_lock(51)").await };
      let right = async { query_text(&mut second, "SELECT pg_try_advisory_lock(51)").await };
      let (left, right) = hio::join(left, right).await;
      let (left, right) = (left?, right?);
      assert_ne!(
        left, right,
        "exactly one concurrent exclusive request may win"
      );
      let (mut winner, mut loser) = if left == "t" {
        (first, second)
      } else {
        (second, first)
      };
      exec(&mut winner, "SELECT pg_advisory_unlock(51)").await?;
      assert_eq!(
        query_text(&mut loser, "SELECT pg_try_advisory_lock(51)").await?,
        "t",
        "the loser must acquire once the winner releases"
      );
      exec(&mut loser, "SELECT pg_advisory_unlock(51)").await?;
      assert_eq!(engine.probe().advisory.held_cnt(), 0);
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn same_core_concurrent_shared_and_exclusive_requests_exclude() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
      let (org, db, role) = engine
        .seed(
          "race_s_t",
          "race_s_db",
          "race_s_u",
          TimeoutCeiling::default(),
        )
        .await?;
      let auth = try_auth_lookup(org, db, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity;
      let mut shared_sess = session_for(&engine, auth.clone());
      let mut excl_sess = session_for(&engine, auth);
      let shared =
        async { query_text(&mut shared_sess, "SELECT pg_try_advisory_lock_shared(52)").await };
      let excl = async { query_text(&mut excl_sess, "SELECT pg_try_advisory_lock(52)").await };
      let (shared, excl) = hio::join(shared, excl).await;
      let (shared, excl) = (shared?, excl?);
      assert_ne!(
        shared, excl,
        "shared and exclusive requests must not both win"
      );
      if shared == "t" {
        exec(&mut shared_sess, "SELECT pg_advisory_unlock_shared(52)").await?;
        assert_eq!(
          query_text(&mut excl_sess, "SELECT pg_try_advisory_lock(52)").await?,
          "t"
        );
        exec(&mut excl_sess, "SELECT pg_advisory_unlock(52)").await?;
      } else {
        exec(&mut excl_sess, "SELECT pg_advisory_unlock(52)").await?;
        assert_eq!(
          query_text(&mut shared_sess, "SELECT pg_try_advisory_lock_shared(52)").await?,
          "t"
        );
        exec(&mut shared_sess, "SELECT pg_advisory_unlock_shared(52)").await?;
      }
      assert_eq!(engine.probe().advisory.held_cnt(), 0);
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn one_session_mixes_exclusive_and_shared_counts() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
      let (org, db, role) = engine
        .seed("mixed_t", "mixed_db", "mixed_u", TimeoutCeiling::default())
        .await?;
      let auth = try_auth_lookup(org, db, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity;
      let mut holder = session_for(&engine, auth.clone());
      let mut probe = session_for(&engine, auth);
      exec(&mut holder, "SELECT pg_advisory_lock(41)").await?;
      exec(&mut holder, "SELECT pg_advisory_lock_shared(41)").await?;
      assert_eq!(
        query_text(&mut probe, "SELECT pg_try_advisory_lock(41)").await?,
        "f"
      );
      assert_eq!(
        query_text(&mut holder, "SELECT pg_advisory_unlock(41)").await?,
        "t"
      );
      assert_eq!(
        query_text(&mut probe, "SELECT pg_try_advisory_lock(41)").await?,
        "f",
        "releasing the exclusive count must leave the shared count held"
      );
      assert_eq!(
        query_text(&mut holder, "SELECT pg_advisory_unlock(41)").await?,
        "f",
        "a second exclusive unlock must not consume the shared count"
      );
      assert_eq!(
        query_text(&mut holder, "SELECT pg_advisory_unlock_shared(41)").await?,
        "t"
      );
      assert_eq!(engine.probe().advisory.held_cnt(), 0);
      assert_eq!(
        query_text(&mut probe, "SELECT pg_try_advisory_lock(41)").await?,
        "t"
      );
      exec(&mut probe, "SELECT pg_advisory_unlock(41)").await?;
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}
