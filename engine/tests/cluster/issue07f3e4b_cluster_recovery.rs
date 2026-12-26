//! Cluster listener recovery after a terminal CDC failure.
//!
//! A cancel or notification stream that dies must be rebuilt from its last
//! consumed checkpoint, so cross-node cancellation and `NOTIFY` keep working
//! for the rest of the process lifetime without a periodic poll timer.

use std::{error, rc::Rc};

use anydb_base::{LeaseOwnerId, TimeoutBudget, TimeoutCeiling, tso_physical_ms};
use anydb_catalog::{CancelAuth, CancelReason, CancelSignal};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_net::{encode_pid, pid_node_id};
use anydb_pg_engine::{
  AnyDbConfig, EmbedSqlSession, EngineCtx,
  auth::try_auth_lookup,
  cluster::{EmbedCancelListener, EmbedNotifyListener},
};
use anydb_pg_proto::SqlSessionSpi;
use anydb_pg_server::cluster::{CancelListenerSpi, NotifyListenerSpi};
use flaky_feed::FlakyFeed;
use hio::MockRuntime;
use simple::try_exec;
use stack::on_test_stack;
use support::SimEngine;

use crate::{flaky_feed, simple, stack, support};
type TestResult = Result<(), Box<dyn error::Error>>;

async fn exec(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  query: &str,
) -> Result<(), Box<dyn error::Error>> {
  simple::exec(session, query).await.map(|_| ())
}

async fn stage_cancel(
  engine: &EngineCtx<ScopedMemKvStore>,
  pid: u32,
) -> Result<(), Box<dyn error::Error>> {
  let ts = engine.probe().tso.tso().await?;
  let signal = CancelSignal {
    origin_id: LeaseOwnerId::default(),
    expire_ts_ms: tso_physical_ms(ts).saturating_add(30_000),
    pid,
    reason: CancelReason::Cancel,
    auth: CancelAuth::Trusted,
  };
  engine
    .probe()
    .kv
    .put_cancel_signal(
      u64::from(pid_node_id(pid)),
      pid,
      &signal,
      TimeoutBudget::empty(),
    )
    .await?;
  Ok(())
}

#[test]
fn cancel_listener_rebuilds_after_terminal_cdc_error() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node_a = Rc::new(support::mock_engine(&cfg)?);
      let node_b = Rc::new(node_a.clone_node(&cfg)?);
      let (org, db, role) = node_a
        .seed(
          "rebuild_t",
          "rebuild_db",
          "rebuild_u",
          TimeoutCeiling::default(),
        )
        .await?;

      let auth = try_auth_lookup(org, db, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity
        .clone();
      let pid = encode_pid(node_b.node_id_wire(), 0, 4244);
      let mut sess = EmbedSqlSession::new(Rc::clone(&node_b), auth);
      sess.set_backend_pid(pid);

      FlakyFeed::fail_next();
      let mut listener = EmbedCancelListener::<_, FlakyFeed>::with_feed(Rc::clone(&node_b)).await?;
      let first = listener.poll().await;
      assert!(first.is_err(), "the terminal feed failure must surface");

      // The signal is committed while the stream is dead; the rebuild must
      // replay it from the checkpoint and abort the target session.
      stage_cancel(&node_a, pid).await?;
      listener.poll().await?;

      let err = try_exec(&mut sess, "SELECT 1")
        .await
        .expect_err("the rebuilt listener must deliver the cancel");
      assert_eq!(err.sqlstate, "57014");
      assert_eq!(
        FlakyFeed::open_count(),
        2,
        "the terminal feed must be reopened exactly once"
      );
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn notify_listener_rebuilds_after_terminal_cdc_error() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node_a = Rc::new(support::mock_engine(&cfg)?);
      let node_b = Rc::new(node_a.clone_node(&cfg)?);
      let (org, db, role) = node_a
        .seed("nrbl_t", "nrbl_db", "nrbl_u", TimeoutCeiling::default())
        .await?;

      let auth = try_auth_lookup(org, db, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity
        .clone();
      let mut listener_sess = EmbedSqlSession::new(Rc::clone(&node_b), auth.clone());
      let mut sender = EmbedSqlSession::new(Rc::clone(&node_a), auth);
      exec(&mut listener_sess, "LISTEN rebuild_chan").await?;

      FlakyFeed::fail_next();
      let mut listener = EmbedNotifyListener::<_, FlakyFeed>::with_feed(Rc::clone(&node_b)).await?;
      assert!(
        listener.poll().await.is_err(),
        "the terminal feed failure must surface"
      );

      exec(&mut sender, "NOTIFY rebuild_chan, 'hello'").await?;
      listener.poll().await?;
      assert_eq!(
        listener_sess.take_notification_li(),
        vec![(String::from("rebuild_chan"), String::from("hello"))]
      );
      assert_eq!(
        FlakyFeed::open_count(),
        2,
        "the terminal feed must be reopened exactly once"
      );
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn healthy_listener_keeps_its_stream_open() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let engine = Rc::new(support::mock_engine(&cfg)?);
      let mut listener = EmbedNotifyListener::<_, FlakyFeed>::with_feed(Rc::clone(&engine)).await?;
      for _ in 0..8 {
        listener.poll().await?;
      }
      assert_eq!(
        FlakyFeed::open_count(),
        1,
        "a healthy listener must never rebuild its stream"
      );
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}
