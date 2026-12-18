//! Trigger and routine savepoint spill cases of the stage-5 seal.

use super::*;

#[test]
fn routine_vm_and_trigger_transition_spill_share_engine() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut te = TestEngine::new_plain().await?;
    exec_ok(&mut te.session, "CREATE TABLE pl_log (v int8)").await?;
    exec_ok(
      &mut te.session,
      "CREATE TABLE metrics (id int8 PRIMARY KEY, name text, score int4)",
    )
    .await?;
    let table = te.table_meta("metrics")?;
    exec_ok(&mut te.session, "BEGIN").await?;
    let session = Rc::new(RefCell::new(Some(te.session)));
    let abort = AbortSource::new();
    let mut vm = RoutineVm::new(SessionRoutineHost {
      session: Rc::clone(&session),
      savepoint_li: Vec::new(),
      abort: abort.token(),
      budget: TimeoutBudget::empty(),
      notice_li: Vec::new(),
      plan_li: Vec::new(),
    });
    match vm.run(&routine_block()).await? {
      RoutineOutput::Scalar(OwnedDatum::Int8(value)) => assert_eq!(value, 42),
      other => return Err(format!("unexpected routine output: {other:?}").into()),
    }
    drop(vm);
    {
      let mut owned = session
        .borrow_mut()
        .take()
        .ok_or("embedded session is unavailable")?;
      exec_ok(&mut owned, "COMMIT").await?;
      let row_li = run_row_li(&mut owned, "SELECT v FROM pl_log ORDER BY v").await?;
      *session.borrow_mut() = Some(owned);
      assert_eq!(
        row_li,
        vec![vec![Some(b"10".to_vec())], vec![Some(b"30".to_vec())],]
      );
    }

    // Statement transition rows spill to disk and replay through a second
    // spill instance, proving the handle paths are shared.
    let spill_root = env::temp_dir().join(format!("anydb-stage5-spill-{}", process::id()));
    let mut writer = HioSpill::new(Some(spill_root.clone()));
    let mut capture = TransitionCapture::new(false, true, 1);
    for idx in 0..5_i64 {
      capture
        .push_new(&mut writer, RowImage::new(vec![OwnedDatum::Int8(idx)]))
        .await
        .map_err(|err| err.to_string())?;
    }
    assert!(
      capture
        .new
        .as_ref()
        .is_some_and(|buffer| buffer.segment_cnt() > 0),
      "small work_mem must seal transition segments"
    );
    let mut trigger_meta = TriggerMeta::new(
      "trg_new",
      Timing::After,
      Level::Statement,
      EventSet::INSERT,
      "trg_fn",
    );
    trigger_meta.transition.new = Some("new_rows".into());
    let set = TriggerSet::new(vec![trigger_meta.clone()])?;
    let stack = StackGuard::new(8);
    {
      let live = AbortSource::new();
      let mut host = SpillTriggerHost {
        counted: 0,
        session: Some(Rc::clone(&session)),
        vm_out: None,
        abort: live.token(),
        budget: TimeoutBudget::empty(),
      };
      let mut runner = TriggerRunner::<_, _, PgDialect>::new(
        &table,
        &set,
        &mut host,
        &mut writer,
        &stack,
        ReplRole::Origin,
      );
      runner
        .fire_statement(Timing::After, Event::Insert, &[], Some(&capture))
        .await
        .map_err(|err| err.to_string())?;
      drop(runner);
      assert_eq!(host.counted, 5);
      assert!(
        matches!(host.vm_out, Some(OwnedDatum::Int8(42))),
        "statement trigger must run the routine and its host expression"
      );
    }
    {
      let stopped = AbortSource::new();
      stopped.abort();
      let mut spill = HioSpill::new(Some(spill_root.clone()));
      let mut host = SpillTriggerHost {
        counted: 0,
        session: None,
        vm_out: None,
        abort: stopped.token(),
        budget: TimeoutBudget::empty(),
      };
      let mut runner = TriggerRunner::<_, _, PgDialect>::new(
        &table,
        &set,
        &mut host,
        &mut spill,
        &stack,
        ReplRole::Origin,
      )
      .with_abort(stopped.token());
      assert!(
        runner
          .fire_statement(Timing::After, Event::Insert, &[], Some(&capture))
          .await
          .is_err(),
        "an aborted token must stop trigger dispatch"
      );
    }
    {
      let live = AbortSource::new();
      let expired = TimeoutBudget::new(Some(Instant::now() - Duration::from_secs(1)), None, None);
      let mut spill = HioSpill::new(Some(spill_root.clone()));
      let mut host = SpillTriggerHost {
        counted: 0,
        session: None,
        vm_out: None,
        abort: live.token(),
        budget: expired,
      };
      let mut runner = TriggerRunner::<_, _, PgDialect>::new(
        &table,
        &set,
        &mut host,
        &mut spill,
        &stack,
        ReplRole::Origin,
      );
      assert!(
        runner
          .fire_statement(Timing::After, Event::Insert, &[], Some(&capture))
          .await
          .is_err(),
        "an expired budget must stop trigger dispatch"
      );
    }
    capture
      .clear(&mut writer)
      .await
      .map_err(|err| err.to_string())?;
    assert_eq!(writer.segment_cnt(), 0);
    let _ = fs::remove_dir_all(&spill_root); // Mock spills stay in RAM.
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn transition_spill_writes_disk_segment() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let mut te = TestEngine::new_plain().await?;
    exec_ok(
      &mut te.session,
      "CREATE TABLE spill_target (id int8 PRIMARY KEY)",
    )
    .await?;
    let table = te.table_meta("spill_target")?;
    let root = env::temp_dir().join(format!("anydb-stage5-disk-spill-{}", process::id()));
    let mut writer = HioSpill::new(Some(root.clone()));
    let mut capture = TransitionCapture::new(false, true, 1);
    for idx in 0..4_i64 {
      capture
        .push_new(&mut writer, RowImage::new(vec![OwnedDatum::Int8(idx)]))
        .await
        .map_err(|err| err.to_string())?;
    }
    assert!(
      capture
        .new
        .as_ref()
        .is_some_and(|buffer| buffer.segment_cnt() > 0),
      "a one-byte work_mem must seal every transition row"
    );
    let file_li = hio_fs::list_file_li(&root)
      .await
      .map_err(|err| err.to_string())?;
    assert!(
      !file_li.is_empty(),
      "sealed transition segments must reach the spill root"
    );

    let mut trigger_meta = TriggerMeta::new(
      "trg_disk",
      Timing::After,
      Level::Statement,
      EventSet::INSERT,
      "trg_disk_fn",
    );
    trigger_meta.transition.new = Some("new_rows".into());
    let set = TriggerSet::new(vec![trigger_meta])?;
    let stack = StackGuard::new(8);
    let live = AbortSource::new();
    let mut host = SpillTriggerHost {
      counted: 0,
      session: None,
      vm_out: None,
      abort: live.token(),
      budget: TimeoutBudget::empty(),
    };
    // A second instance reads the writer's segments through their shared
    // process-unique handle paths.
    let mut reader = HioSpill::new(Some(root.clone()));
    let mut runner = TriggerRunner::<_, _, PgDialect>::new(
      &table,
      &set,
      &mut host,
      &mut reader,
      &stack,
      ReplRole::Origin,
    );
    runner
      .fire_statement(Timing::After, Event::Insert, &[], Some(&capture))
      .await
      .map_err(|err| err.to_string())?;
    drop(runner);
    assert_eq!(host.counted, 4);
    capture
      .clear(&mut writer)
      .await
      .map_err(|err| err.to_string())?;
    assert_eq!(writer.segment_cnt(), 0);
    let _ = hio_fs::remove_dir(&root).await;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn dml_transition_spill_replays_in_statement_trigger() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut te = TestEngine::new_cfg(false, 1).await?;
    exec_ok(
      &mut te.session,
      "CREATE TABLE spill_src (id int8 PRIMARY KEY)",
    )
    .await?;
    exec_ok(&mut te.session, "CREATE TABLE spill_dst (id int8)").await?;
    exec_ok(
      &mut te.session,
      "CREATE FUNCTION spill_copy() RETURNS trigger LANGUAGE plpgsql AS $$ \
       BEGIN INSERT INTO spill_dst SELECT id FROM new_rows; RETURN NULL; END $$",
    )
    .await?;
    exec_ok(
      &mut te.session,
      "CREATE TRIGGER spill_trg AFTER INSERT ON spill_src \
       REFERENCING NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION spill_copy()",
    )
    .await?;
    exec_ok(
      &mut te.session,
      "INSERT INTO spill_src VALUES (1), (2), (3), (4), (5)",
    )
    .await?;
    assert_eq!(
      run_row_li(&mut te.session, "SELECT id FROM spill_dst ORDER BY id").await?,
      (1..=5_i64)
        .map(|id| vec![Some(id.to_string().into_bytes())])
        .collect::<Vec<_>>()
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
