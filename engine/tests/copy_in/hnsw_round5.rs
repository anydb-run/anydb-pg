use anydb_kv_spi::{KeyRange, KvStore};
use ordkey::prefix_end;

use super::{
  probe_kv::{new_probe_fixture, probe_cell, probe_exec},
  *,
};

#[test]
fn copy_in_hnsw_commit_scan_intent_in_bounded_page() -> TestResult {
  run_test(|| async {
    let work_mem = 256 * 1024;
    let cfg = AnyDbConfig {
      work_mem,
      ..AnyDbConfig::default()
    };
    let mut f = new_probe_fixture(cfg, false).await?;
    probe_exec(&mut f.session, "create extension vector").await?;
    probe_exec(
      &mut f.session,
      "create table cp_hnsw_page (id int primary key, emb vector(64))",
    )
    .await?;
    probe_exec(
      &mut f.session,
      "create index cp_hnsw_page_idx on cp_hnsw_page using hnsw (emb vector_l2_ops)",
    )
    .await?;
    let row_cnt = 1024_usize;
    let coord_text = format!("{}0.5", "0.5,".repeat(63));
    let vec_txt = format!("[{coord_text}]");
    let payload: String = (0..row_cnt)
      .map(|id| format!("{id}\t{vec_txt}\n"))
      .collect();
    probe_exec(&mut f.session, "copy cp_hnsw_page from stdin").await?;
    let budget = TimeoutBudget::empty();
    let token = AbortSource::new().token();
    f.session
      .copy_in_data(payload.as_bytes(), budget, &token)
      .await
      .map_err(diag)?;
    let before = f.metric.intent_scan_limit_li.borrow().len();
    track_start();
    let count = f
      .session
      .copy_in_finish(budget, &token)
      .await
      .map_err(diag)?;
    let peak = track_stop();
    assert_eq!(count, row_cnt as u64);
    let limit_li = f.metric.intent_scan_limit_li.borrow()[before..].to_vec();
    assert!(!limit_li.is_empty(), "intent scan must run at commit");
    assert!(
      limit_li.len() > 1,
      "the intent scan must be paged: {limit_li:?}"
    );
    assert!(
      limit_li
        .iter()
        .all(|&limit| limit as usize <= work_mem / 256),
      "page limits {limit_li:?} exceed the work_mem budget"
    );
    let page_byte_li = f.metric.intent_page_byte_li.borrow()[before..].to_vec();
    assert!(
      page_byte_li.iter().all(|&byte| byte <= work_mem),
      "intent page bytes {page_byte_li:?} exceed work_mem {work_mem}"
    );
    // A single all-intent batch of these rows peaks above this bound; paging
    // by `work_mem` keeps the commit below it.
    assert!(
      peak < 9 * 1024 * 1024,
      "commit peak {peak} exceeds the paged budget"
    );
    assert_eq!(
      probe_cell(&mut f.session, "select count(*) from cp_hnsw_page").await?,
      row_cnt.to_string()
    );
    Ok(())
  })
}

#[test]
fn copy_in_hnsw_wide_vector_page_respects_work_mem() -> TestResult {
  run_test(|| async {
    let work_mem = 16 * 1024;
    let cfg = AnyDbConfig {
      work_mem,
      ..AnyDbConfig::default()
    };
    let mut f = new_probe_fixture(cfg, false).await?;
    probe_exec(&mut f.session, "create extension vector").await?;
    probe_exec(
      &mut f.session,
      "create table cp_hnsw_wide (id int primary key, emb vector(2048))",
    )
    .await?;
    probe_exec(
      &mut f.session,
      "create index cp_hnsw_wide_idx on cp_hnsw_wide using hnsw (emb vector_l2_ops)",
    )
    .await?;
    let row_cnt = 64_usize;
    let coord_text = format!("{}0.5", "0.5,".repeat(2047));
    let vec_txt = format!("[{coord_text}]");
    let payload: String = (0..row_cnt)
      .map(|id| format!("{id}\t{vec_txt}\n"))
      .collect();
    probe_exec(&mut f.session, "copy cp_hnsw_wide from stdin").await?;
    let budget = TimeoutBudget::empty();
    let token = AbortSource::new().token();
    f.session
      .copy_in_data(payload.as_bytes(), budget, &token)
      .await
      .map_err(diag)?;
    let before = f.metric.intent_scan_limit_li.borrow().len();
    track_start();
    let count = f
      .session
      .copy_in_finish(budget, &token)
      .await
      .map_err(diag)?;
    let peak = track_stop();
    assert_eq!(count, row_cnt as u64);
    let limit_li = f.metric.intent_scan_limit_li.borrow()[before..].to_vec();
    assert!(
      limit_li.len() > 1,
      "wide intent scan must be paged: {limit_li:?}"
    );
    let page_max = work_mem / 256;
    assert!(
      limit_li.iter().all(|&limit| limit as usize <= page_max),
      "wide page limits {limit_li:?} exceed work_mem {work_mem}"
    );
    assert!(
      peak < 8 * 1024 * 1024,
      "wide vector commit peak {peak} exceeds the budget"
    );
    assert_eq!(
      probe_cell(&mut f.session, "select count(*) from cp_hnsw_wide").await?,
      row_cnt.to_string()
    );
    Ok(())
  })
}

#[test]
fn copy_in_hnsw_cleanup_failure_keeps_commit_successful() -> TestResult {
  run_test(|| async {
    let mut f = new_probe_fixture(AnyDbConfig::default(), true).await?;
    probe_exec(&mut f.session, "create extension vector").await?;
    probe_exec(
      &mut f.session,
      "create table cp_hnsw_clean (id int primary key, emb vector(2))",
    )
    .await?;
    probe_exec(
      &mut f.session,
      "create index cp_hnsw_clean_idx on cp_hnsw_clean using hnsw (emb vector_l2_ops)",
    )
    .await?;
    let payload: String = (0..4).map(|id| format!("{id}\t[{id},1]\n")).collect();
    probe_exec(&mut f.session, "copy cp_hnsw_clean from stdin").await?;
    let budget = TimeoutBudget::empty();
    let token = AbortSource::new().token();
    f.session
      .copy_in_data(payload.as_bytes(), budget, &token)
      .await
      .map_err(diag)?;
    let err = f
      .session
      .copy_in_finish(budget, &token)
      .await
      .expect_err("a failed marker retirement must fail the post-commit sync");
    assert_eq!(err.sqlstate, anydb_pg_err::SQLSTATE_INTERNAL_ERROR);
    assert!(f.metric.cleanup_fail_cnt.get() >= 1);
    assert_eq!(
      probe_cell(&mut f.session, "select count(*) from cp_hnsw_clean").await?,
      "4"
    );
    let prefix = f.metric.intent_prefix.borrow().clone();
    let end = prefix_end(&prefix).ok_or("intent prefix has no successor")?;
    let intent_li = f
      .engine
      .kv_backend()
      .scan(&KeyRange::forward(prefix, end, 1024), None, None)
      .await?;
    assert!(
      !intent_li.is_empty(),
      "a failed retirement must keep the marker rows for replay"
    );
    f.metric.fail_cleanup.set(false);
    f.engine.mark_db_stale(f.org_id, f.db_id, 0, None);
    probe_cell(&mut f.session, "select count(*) from cp_hnsw_clean").await?;
    let nearest = probe_cell(
      &mut f.session,
      "select id from cp_hnsw_clean \
       order by vec_l2_distance(emb, '[0,1]'::vector) limit 1",
    )
    .await?;
    assert!(!nearest.is_empty());
    Ok(())
  })
}

#[test]
fn copy_in_hnsw_mixed_width_page_respects_work_mem() -> TestResult {
  run_test(|| async {
    let work_mem = 32 * 1024;
    let cfg = AnyDbConfig {
      work_mem,
      ..AnyDbConfig::default()
    };
    let mut f = new_probe_fixture(cfg, false).await?;
    probe_exec(&mut f.session, "create extension vector").await?;
    probe_exec(
      &mut f.session,
      "create table cp_hnsw_mixed (id int primary key, narrow vector(2), wide vector(1024))",
    )
    .await?;
    probe_exec(
      &mut f.session,
      "create index cp_hnsw_mixed_narrow_idx on cp_hnsw_mixed using hnsw (narrow vector_l2_ops)",
    )
    .await?;
    probe_exec(
      &mut f.session,
      "create index cp_hnsw_mixed_wide_idx on cp_hnsw_mixed using hnsw (wide vector_l2_ops)",
    )
    .await?;
    let coord_text = format!("{}0.5", "0.5,".repeat(1023));
    let vec_txt = format!("[{coord_text}]");
    let narrow_cnt = 32_usize;
    let wide_cnt = 160_usize;
    let row_cnt = narrow_cnt + wide_cnt;
    let payload: String = (0..row_cnt)
      .map(|id| {
        if id < narrow_cnt {
          format!("{id}\t[{id},1]\t\\N\n")
        } else {
          format!("{id}\t[{id},1]\t{vec_txt}\n")
        }
      })
      .collect();
    probe_exec(&mut f.session, "copy cp_hnsw_mixed from stdin").await?;
    let budget = TimeoutBudget::empty();
    let token = AbortSource::new().token();
    f.session
      .copy_in_data(payload.as_bytes(), budget, &token)
      .await
      .map_err(diag)?;
    let before = f.metric.intent_scan_limit_li.borrow().len();
    track_start();
    let copied = f
      .session
      .copy_in_finish(budget, &token)
      .await
      .map_err(diag)?;
    let peak = track_stop();
    assert_eq!(copied, row_cnt as u64);
    let limit_li = f.metric.intent_scan_limit_li.borrow()[before..].to_vec();
    assert!(
      limit_li.len() > 1,
      "mixed intent scan must be paged: {limit_li:?}"
    );
    let page_max = work_mem / 256;
    assert!(
      limit_li.iter().all(|&limit| limit as usize <= page_max),
      "mixed page limits {limit_li:?} exceed the work_mem bound {page_max}"
    );
    let page_byte_li = f.metric.intent_page_byte_li.borrow()[before..].to_vec();
    assert!(
      page_byte_li.iter().all(|&byte| byte <= work_mem),
      "mixed page bytes {page_byte_li:?} exceed work_mem {work_mem}"
    );
    assert!(
      peak < 8 * 1024 * 1024,
      "mixed paging peak {peak} exceeds the budget"
    );
    assert_eq!(
      probe_cell(&mut f.session, "select count(*) from cp_hnsw_mixed").await?,
      row_cnt.to_string()
    );
    Ok(())
  })
}
