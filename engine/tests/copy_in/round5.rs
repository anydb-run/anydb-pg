use core::{
  future::poll_fn,
  num::NonZeroU32,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_base::{
  Error as BaseError, Result as BaseResult, TimeoutCeiling,
  cpu::{CpuClock, CpuMeter, checkpoint},
};
use anydb_pg_err::PgDiag;

use super::*;

/// Sends one COPY payload and returns the first stream diagnostic.
async fn copy_data_or_finish_err(
  session: &mut Session,
  payload: &[u8],
) -> Result<Box<PgDiag>, TestError> {
  let budget = TimeoutBudget::empty();
  let token = AbortSource::new().token();
  match session.copy_in_data(payload, budget, &token).await {
    Err(err) => Ok(err),
    Ok(()) => match session.copy_in_finish(budget, &token).await {
      Err(err) => Ok(err),
      Ok(_) => Err("COPY stream must fail".into()),
    },
  }
}

#[test]
fn copy_in_tail_frame_probe_pending_assertion() -> TestResult {
  run_test(|| async {
    for (dup_id, dup_u, why) in [(1_i32, "z", "pk"), (9_i32, "a", "unique")] {
      let mut s = new_work_mem_session(4 * 1024).await?;
      exec_ok(
        &mut s,
        "create table cp_tail_assert (id int primary key, u text unique)",
      )
      .await?;
      exec_ok(&mut s, "insert into cp_tail_assert values (1, 'a')").await?;
      exec_ok(&mut s, "copy cp_tail_assert from stdin").await?;
      let first = format!("{dup_id}\t{dup_u}\n");
      send_copy_in(&mut s, first.as_bytes()).await?;
      let err = copy_data_or_finish_err(&mut s, b"2\tc").await?;
      assert_eq!(err.sqlstate, "23505", "{why}: {err:?}");
      assert_cell(&mut s, "select count(*) from cp_tail_assert", "1").await?;
      assert_cell(&mut s, "select u from cp_tail_assert where id = 1", "a").await?;
    }
    Ok(())
  })
}

#[test]
fn copy_in_trigger_unique_assertion_probed_before_flush() -> TestResult {
  run_test(|| async {
    let mut s = new_work_mem_session(4 * 1024).await?;
    exec_ok(
      &mut s,
      "create table cp_trg_src (id int primary key); \
       create table cp_trg_log (id int primary key, u text unique); \
       insert into cp_trg_log values (0, 'dup'); \
       create function cp_trg_fn() returns trigger language plpgsql as $$ \
       begin \
         if NEW.id = 2 then \
           insert into cp_trg_log values (NEW.id, 'dup'); \
         else \
           insert into cp_trg_log values (NEW.id, 'ok'); \
         end if; \
         return NEW; \
       end $$; \
       create trigger cp_trg_before before insert on cp_trg_src \
       for each row execute function cp_trg_fn()",
    )
    .await?;
    exec_ok(&mut s, "copy cp_trg_src from stdin").await?;
    let budget = TimeoutBudget::empty();
    let token = AbortSource::new().token();
    let outcome = match s.copy_in_data(b"1\n2\n", budget, &token).await {
      Err(err) => Err(err),
      Ok(()) => s.copy_in_finish(budget, &token).await.map(|_| ()),
    };
    let err = outcome.expect_err("the trigger's duplicate unique key must fail");
    assert_eq!(err.sqlstate, "23505", "{err:?}");
    assert_cell(&mut s, "select count(*) from cp_trg_src", "0").await?;
    assert_cell(&mut s, "select count(*) from cp_trg_log", "1").await?;
    Ok(())
  })
}

async fn run_snapshot_case() -> TestResult {
  let cfg = AnyDbConfig {
    work_mem: 512 * 1024,
    ..AnyDbConfig::default()
  };
  let engine = Rc::new(support::mock_engine(&cfg)?);
  let (org, database, role) = engine
    .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
    .await?;
  let auth = auth_lookup(org.clone(), database.clone(), role.clone())
    .identity
    .clone();
  let mut copier = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
  let mut writer = EmbedSqlSession::new(Rc::clone(&engine), auth);
  for (label, explicit, isolation, payload_row_cnt) in [
    ("autocommit_batched", false, None, 4096_usize),
    ("autocommit_late", false, None, 1024),
    ("explicit_rc_batched", true, Some("READ COMMITTED"), 4096),
    ("explicit_rc_late", true, Some("READ COMMITTED"), 1024),
    ("explicit_rr_batched", true, Some("REPEATABLE READ"), 4096),
    ("explicit_rr_late", true, Some("REPEATABLE READ"), 1024),
  ] {
    exec_ok(
      &mut copier,
      &format!(
        "create table cp_snap_{label} (v int); \
         insert into cp_snap_{label} values (1); \
         create table cp_t_{label} (id int primary key); \
         create table cp_log_{label} (id int primary key, cnt int); \
         create function cp_fn_{label}() returns trigger language plpgsql as $$ \
         declare n int; begin \
           select count(*) into n from cp_snap_{label}; \
           insert into cp_log_{label} values (NEW.id, n); \
           return NEW; \
         end $$; \
         create trigger cp_trg_{label} before insert on cp_t_{label} \
         for each row execute function cp_fn_{label}()"
      ),
    )
    .await?;
    if let Some(level) = isolation {
      exec_ok(&mut copier, &format!("begin isolation level {level}")).await?;
    }
    exec_ok(&mut copier, &format!("copy cp_t_{label} from stdin")).await?;
    let first: String = (0..payload_row_cnt).map(|id| format!("{id}\n")).collect();
    send_copy_in(&mut copier, first.as_bytes()).await?;
    exec_ok(
      &mut writer,
      &format!("insert into cp_snap_{label} values (2)"),
    )
    .await?;
    let second: String = (100_000..100_000 + 8).map(|id| format!("{id}\n")).collect();
    send_copy_in(&mut copier, second.as_bytes()).await?;
    assert_eq!(
      finish_copy_in(&mut copier).await?,
      payload_row_cnt as u64 + 8
    );
    if explicit {
      exec_ok(&mut copier, "commit").await?;
    }
    assert_cell(
      &mut copier,
      &format!("select count(*) from cp_log_{label} where cnt <> 1"),
      "0",
    )
    .await?;
    assert_cell(
      &mut copier,
      &format!("select count(*) from cp_log_{label}"),
      &(payload_row_cnt + 8).to_string(),
    )
    .await?;
  }
  Ok(())
}

#[test]
fn copy_in_worker_keeps_statement_snapshot_across_batch() -> TestResult {
  run_test(run_snapshot_case)
}

thread_local! {
  static CPU_NOW: Cell<u64> = const { Cell::new(0) };
}

struct StepClock;

impl CpuClock for StepClock {
  fn thread_ns() -> BaseResult<u64> {
    Ok(CPU_NOW.get())
  }
}

#[test]
fn copy_in_cpu_child_shares_group_budget() -> TestResult {
  run_test(|| async {
    CPU_NOW.set(0);
    let mut parent = CpuMeter::with_clock::<StepClock>(NonZeroU32::new(1));
    let mut worker = parent.child();
    worker
      .track(async {
        CPU_NOW.set(600_000);
      })
      .await
      .map_err(|err| -> TestError { format!("{err:?}").into() })?;
    assert_eq!(worker.used_ns(), 600_000);
    assert_eq!(parent.used_ns(), 0);
    parent
      .track(async {
        CPU_NOW.set(900_000);
      })
      .await
      .map_err(|err| -> TestError { format!("{err:?}").into() })?;
    assert_eq!(parent.used_ns(), 300_000);
    let outcome = worker
      .track(async {
        CPU_NOW.set(1_050_000);
        checkpoint()
      })
      .await
      .map_err(|err| -> TestError { format!("{err:?}").into() })?;
    assert!(matches!(outcome, Err(BaseError::CpuLimit)));
    assert!(matches!(parent.check(), Err(BaseError::CpuLimit)));
    assert_eq!(worker.used_ns(), 750_000);
    Ok(())
  })
}

#[test]
fn copy_in_cpu_track_publishes_dropped_utilization() -> TestResult {
  run_test(|| async {
    CPU_NOW.set(0);
    let mut meter = CpuMeter::with_clock::<StepClock>(NonZeroU32::new(5));
    let published = Rc::new(Cell::new(0));
    {
      let mut cx = Context::from_waker(Waker::noop());
      let mut task = pin!(meter.track_observed(
        Rc::clone(&published),
        poll_fn(|_| -> Poll<()> {
          CPU_NOW.set(250_000);
          Poll::Pending
        }),
      ));
      assert!(task.as_mut().poll(&mut cx).is_pending());
    }
    assert_eq!(published.get(), 250_000);
    assert_eq!(meter.used_ns(), 250_000);
    Ok(())
  })
}
