use super::*;

#[test]
fn copy_in_stream_batch_through_trigger_default_generated_and_partition() -> TestResult {
  run_test(|| async {
    let mut s = new_work_mem_session(4_096).await?;
    exec_ok(
      &mut s,
      "create table cp_flow (id int primary key, v int default 7, \
       g int generated always as (id * 2) stored) partition by range (id); \
       create table cp_flow_a partition of cp_flow for values from (0) to (250); \
       create table cp_flow_b partition of cp_flow for values from (250) to (500); \
       create table cp_log (n int); \
       create function cp_flow_trg() returns trigger language plpgsql as $$ \
       begin insert into cp_log values (1); return null; end $$; \
       create trigger cp_flow_after after insert on cp_flow \
       for each statement execute function cp_flow_trg(); \
       create trigger cp_flow_before before insert on cp_flow \
       for each statement execute function cp_flow_trg()",
    )
    .await?;
    let payload: String = (0..500).map(|id| format!("{id}\n")).collect();
    assert_eq!(
      run_copy_in(&mut s, "copy cp_flow (id) from stdin", payload.as_bytes()).await?,
      500
    );
    assert_cell(
      &mut s,
      "select count(*) from cp_flow where v=7 and g=id*2",
      "500",
    )
    .await?;
    assert_cell(&mut s, "select count(*) from cp_flow_a", "250").await?;
    assert_cell(&mut s, "select count(*) from cp_flow_b", "250").await?;
    assert_cell(&mut s, "select count(*) from cp_log", "2").await?;
    Ok(())
  })
}

#[test]
fn copy_in_failure_and_abort_roll_back_across_batch() -> TestResult {
  run_test(|| async {
    let mut s = new_work_mem_session(4_096).await?;
    exec_ok(&mut s, "create table cp_fail (id int primary key, v int)").await?;
    let ok_payload: String = (0..300).map(|id| format!("{id}\t1\n")).collect();
    let payload = format!("{ok_payload}299\t2\n");
    exec_ok(&mut s, "copy cp_fail from stdin").await?;
    let token = AbortSource::new().token();
    let err = match s
      .copy_in_data(payload.as_bytes(), TimeoutBudget::empty(), &token)
      .await
    {
      Err(diag) => diag,
      Ok(()) => s
        .copy_in_finish(TimeoutBudget::empty(), &token)
        .await
        .expect_err("a duplicate across a batch boundary must fail"),
    };
    assert_eq!(err.sqlstate, "23505");
    assert_cell(&mut s, "select count(*) from cp_fail", "0").await?;
    let explicit_payload: String = (0..10).map(|id| format!("{id}\t1\n")).collect();
    exec_ok(&mut s, "begin").await?;
    assert_eq!(
      run_copy_in(
        &mut s,
        "copy cp_fail from stdin",
        explicit_payload.as_bytes()
      )
      .await?,
      10
    );
    assert_cell(&mut s, "select count(*) from cp_fail", "10").await?;
    exec_ok(&mut s, "rollback").await?;
    assert_cell(&mut s, "select count(*) from cp_fail", "0").await?;
    exec_ok(&mut s, "copy cp_fail from stdin").await?;
    send_copy_in(&mut s, ok_payload.as_bytes()).await?;
    s.copy_in_abort().await.map_err(diag)?;
    assert_cell(&mut s, "select count(*) from cp_fail", "0").await?;
    Ok(())
  })
}

#[test]
fn copy_in_partition_tail_single_row_duplicate_rolls_back() -> TestResult {
  run_test(|| async {
    let first: String = (0..300).map(|id| format!("{id}\t{id:04}\n")).collect();
    for explicit in [false, true] {
      let work_mem = if explicit { 256 * 1024 } else { 4_096 };
      let mut s = new_work_mem_session(work_mem).await?;
      exec_ok(
        &mut s,
        "create table cp_tail (id int primary key, v text) partition by range (id); \
         create table cp_tail_a partition of cp_tail for values from (0) to (150); \
         create table cp_tail_b partition of cp_tail for values from (150) to (400)",
      )
      .await?;
      if explicit {
        exec_ok(&mut s, "begin").await?;
      }
      exec_ok(&mut s, "copy cp_tail from stdin").await?;
      send_copy_in(&mut s, first.as_bytes()).await?;
      let token = AbortSource::new().token();
      let budget = TimeoutBudget::empty();
      let err = match s.copy_in_data(b"299\tdup\n", budget, &token).await {
        Err(err) => err,
        Ok(()) => s
          .copy_in_finish(budget, &token)
          .await
          .expect_err("tail single-row duplicate must fail"),
      };
      assert_eq!(err.sqlstate, "23505", "explicit={explicit}: {err:?}");
      if explicit {
        exec_err(&mut s, "select 1", "25P02").await?;
        exec_ok(&mut s, "rollback").await?;
      }
      assert_cell(&mut s, "select count(*) from cp_tail", "0").await?;
    }
    Ok(())
  })
}

#[test]
fn copy_in_large_stream_stays_within_batch_budget() -> TestResult {
  run_test(|| async {
    let work_mem = 1024 * 1024;
    let row_cnt = 211_usize;
    for explicit in [false, true] {
      if explicit {
        let err = match run_memory_stream(MemoryStreamCfg {
          gin: false,
          trigger: false,
          work_mem,
          row_cnt,
          tag_len: 64,
          pad_len: 1_000_000,
          explicit: true,
        })
        .await
        {
          Ok(_) => return Err("explicit COPY stream must stay bounded".into()),
          Err(err) => err.to_string(),
        };
        assert!(err.contains("54000"), "explicit COPY error: {err}");
        continue;
      }
      let baseline = run_memory_stream(MemoryStreamCfg {
        gin: false,
        trigger: false,
        work_mem,
        row_cnt,
        tag_len: 64,
        pad_len: 1_000_000,
        explicit,
      })
      .await?;
      let feature = run_memory_stream(MemoryStreamCfg {
        gin: true,
        trigger: true,
        work_mem,
        row_cnt,
        tag_len: 64,
        pad_len: 1_000_000,
        explicit,
      })
      .await?;
      let extra = feature.peak.saturating_sub(baseline.peak);
      assert!(
        feature.byte_cnt >= 200 * 1024 * 1024,
        "explicit={explicit} stream bytes {}",
        feature.byte_cnt
      );
      assert!(
        feature.batch_cnt >= 20,
        "explicit={explicit} expected bounded batches, got {}",
        feature.batch_cnt
      );
      assert!(
        feature.max_batch_byte <= work_mem + 4096,
        "explicit={explicit} batch bytes {} exceeds budget {work_mem}",
        feature.max_batch_byte
      );
      assert!(
        feature.max_batch_row <= 4096,
        "explicit={explicit} batch rows {} exceeds cap",
        feature.max_batch_row
      );
      assert!(
        feature.max_staged <= work_mem + 64 * 1024,
        "explicit={explicit} staged bytes {} exceeds work_mem {work_mem}",
        feature.max_staged
      );
      assert!(
        extra <= work_mem.saturating_mul(8),
        "explicit={explicit} feature peak {} baseline {} extra {} over budget",
        feature.peak,
        baseline.peak,
        extra
      );
      assert!(
        feature.elapsed < Duration::from_secs(300),
        "explicit={explicit} stream elapsed {:?} exceeds guard",
        feature.elapsed
      );
    }
    Ok(())
  })
}

#[test]
fn copy_in_cancel_copy_fail_and_explicit_conflict_roll_back() -> TestResult {
  run_test(|| async {
    let mut s = new_work_mem_session(256 * 1024).await?;
    exec_ok(
      &mut s,
      "create table cp_fail2 (id int primary key, v int, pad text)",
    )
    .await?;
    let pad = "p".repeat(64);
    let ok_payload: String = (0..300).map(|id| format!("{id}\t1\t{pad}\n")).collect();
    let budget = TimeoutBudget::empty();
    let token = AbortSource::new().token();
    exec_ok(&mut s, "begin").await?;
    exec_ok(&mut s, "copy cp_fail2 from stdin").await?;
    send_copy_in(&mut s, ok_payload.as_bytes()).await?;
    let tail = format!("299\t2\t{pad}\n");
    let err = match s.copy_in_data(tail.as_bytes(), budget, &token).await {
      Err(err) => err,
      Ok(()) => s
        .copy_in_finish(budget, &token)
        .await
        .expect_err("explicit duplicate must fail"),
    };
    assert_eq!(err.sqlstate, "23505", "{err:?}");
    exec_err(&mut s, "select 1", "25P02").await?;
    exec_ok(&mut s, "rollback").await?;
    assert_cell(&mut s, "select count(*) from cp_fail2", "0").await?;
    exec_ok(&mut s, "begin").await?;
    exec_ok(&mut s, "copy cp_fail2 from stdin").await?;
    send_copy_in(&mut s, ok_payload.as_bytes()).await?;
    s.copy_in_abort().await.map_err(diag)?;
    exec_ok(&mut s, "rollback").await?;
    assert_cell(&mut s, "select count(*) from cp_fail2", "0").await?;
    exec_ok(&mut s, "copy cp_fail2 from stdin").await?;
    send_copy_in(&mut s, ok_payload.as_bytes()).await?;
    let abort = AbortSource::new();
    abort.abort();
    let extra = format!("300\t1\t{pad}\n");
    let err = match s
      .copy_in_data(extra.as_bytes(), budget, &abort.token())
      .await
    {
      Err(err) => err,
      Ok(()) => s
        .copy_in_finish(budget, &abort.token())
        .await
        .expect_err("cancel must fail"),
    };
    assert_eq!(err.sqlstate, "57014", "{err:?}");
    assert_cell(&mut s, "select count(*) from cp_fail2", "0").await?;
    exec_ok(&mut s, "copy cp_fail2 from stdin").await?;
    let expired = TimeoutBudget::new(Some(Instant::now() - Duration::from_secs(1)), None, None);
    let err = match s.copy_in_data(ok_payload.as_bytes(), expired, &token).await {
      Err(err) => err,
      Ok(()) => s
        .copy_in_finish(expired, &token)
        .await
        .expect_err("timeout must fail"),
    };
    assert_eq!(err.sqlstate, "57014", "{err:?}");
    assert_cell(&mut s, "select count(*) from cp_fail2", "0").await?;
    Ok(())
  })
}

#[test]
fn after_update_trigger_fire_for_copy_host_and_on_conflict() -> TestResult {
  run_test(|| async {
    let mut s = new_work_mem_session(4_096).await?;
    exec_ok(
      &mut s,
      "create table oc_evt (id int primary key, v int); \
       create table oc_evt_log (old_v int, new_v int); \
       create function oc_evt_trg() returns trigger language plpgsql as $$ \
       begin insert into oc_evt_log values (OLD.v, NEW.v); return null; end $$; \
       create trigger oc_evt_upd after update on oc_evt \
       for each row execute function oc_evt_trg()",
    )
    .await?;
    exec_ok(&mut s, "insert into oc_evt values (1, 10)").await?;
    exec_ok(
      &mut s,
      "insert into oc_evt values (1, 20), (2, 30), (3, 40) \
       on conflict (id) do update set v = excluded.v",
    )
    .await?;
    assert_cell(&mut s, "select count(*) from oc_evt_log", "1").await?;
    assert_eq!(
      query_cell_li(&mut s, "select old_v, new_v from oc_evt_log").await?,
      vec![vec![Some("10".into()), Some("20".into())]]
    );

    exec_ok(
      &mut s,
      "create table cp_evt (id int primary key, v int); \
       create table cp_evt_log (kind text); \
       create function cp_evt_ins_trg() returns trigger language plpgsql as $$ \
       begin insert into cp_evt_log values ('ins'); return null; end $$; \
       create function cp_evt_upd_trg() returns trigger language plpgsql as $$ \
       begin insert into cp_evt_log values ('upd'); return null; end $$; \
       create trigger cp_evt_ins after insert on cp_evt \
       for each row execute function cp_evt_ins_trg(); \
       create trigger cp_evt_upd after update on cp_evt \
       for each row execute function cp_evt_upd_trg()",
    )
    .await?;
    let payload: String = (0..300).map(|id| format!("{id}\t{id}\n")).collect();
    assert_eq!(
      run_copy_in(&mut s, "copy cp_evt from stdin", payload.as_bytes()).await?,
      300
    );
    assert_cell(
      &mut s,
      "select count(*) from cp_evt_log where kind = 'ins'",
      "300",
    )
    .await?;
    assert_cell(
      &mut s,
      "select count(*) from cp_evt_log where kind = 'upd'",
      "0",
    )
    .await?;
    Ok(())
  })
}

#[test]
fn copy_trigger_scan_and_update_flushed_row_in_same_transaction() -> TestResult {
  run_test(|| async {
    let pad = "p".repeat(200);
    let payload: String = (0..60).map(|id| format!("{id}\t{pad}\n")).collect();
    for explicit in [false, true] {
      let work_mem = if explicit { 256 * 1024 } else { 4_096 };
      let mut s = new_work_mem_session(work_mem).await?;
      exec_ok(
        &mut s,
        "create table cp_rng (id int primary key, pad text); \
         create table cp_rng_log (n int); \
         create table cp_rng_counter (k int primary key, n int); \
         insert into cp_rng_counter values (0, 0); \
         create function cp_rng_trg() returns trigger language plpgsql as $$ \
         declare c int; \
         begin \
           select count(*) into c from cp_rng; \
           update cp_rng_counter set n = n + 1 where k >= 0; \
           insert into cp_rng_log values (c); \
           return null; \
         end $$; \
         create trigger cp_rng_after after insert on cp_rng \
         for each row execute function cp_rng_trg()",
      )
      .await?;
      if explicit {
        exec_ok(&mut s, "begin").await?;
      }
      assert_eq!(
        run_copy_in(&mut s, "copy cp_rng from stdin", payload.as_bytes()).await?,
        60
      );
      if explicit {
        exec_ok(&mut s, "commit").await?;
      }
      assert_cell(&mut s, "select count(*) from cp_rng_log", "60").await?;
      assert_cell(&mut s, "select min(n) from cp_rng_log", "60").await?;
      assert_cell(&mut s, "select max(n) from cp_rng_log", "60").await?;
      assert_cell(&mut s, "select n from cp_rng_counter where k = 0", "60").await?;
      assert_cell(&mut s, "select count(*) from cp_rng", "60").await?;
    }
    Ok(())
  })
}
