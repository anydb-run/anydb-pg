//! Advisory-lock, cancel, notification and shutdown behaviour of the cluster
//! session lifecycle.

use std::{error, rc::Rc, time::Duration};

use anydb_base::{LeaseOwnerId, OrgId, TimeoutBudget, TimeoutCeiling, tso_physical_ms};
use anydb_catalog::{CancelAuth, CancelReason, CancelSignal};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_net::{PID_NODE_MASK, pid_node_id};
use anydb_pg_engine::{
  AnyDbConfig, EmbedSqlSession, EngineCtx, QueryOutcome,
  auth::try_auth_lookup,
  cdc_feed::BackgroundCdcFeed,
  cluster::{EmbedCancelListener, EmbedNotifyListener},
};
use anydb_pg_proto::{BindReq, ExecOutput, PgResult, SqlSessionSpi};
use anydb_pg_server::cluster::{CancelListenerSpi, NotifyListenerSpi};
use anydb_spi_tenant::SessionIdentity;
use hio::MockRuntime;
use hio_exec::sleep;
use hio_sync::AbortSource;
use simple::try_exec;
use stack::on_test_stack;
use support::SimEngine;

use crate::{simple, stack, support};

type TestResult = Result<(), Box<dyn error::Error>>;
type TaskResult = Result<(), Box<dyn error::Error>>;

async fn exec(session: &mut EmbedSqlSession<ScopedMemKvStore>, query: &str) -> TaskResult {
  simple::exec(session, query).await.map(|_| ())
}

async fn query_text(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  query: &str,
) -> Result<String, Box<dyn error::Error>> {
  let out = try_exec(session, query)
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
  Ok(cell(&out, 0, 0))
}

fn sql<T>(out: PgResult<T>) -> Result<T, Box<dyn error::Error>> {
  out.map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

fn cell(res: &QueryOutcome, row: usize, col: usize) -> String {
  res
    .row_li
    .get(row)
    .and_then(|line| line.get(col))
    .and_then(|value| value.as_ref())
    .map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned())
}

fn session_for(
  engine: &Rc<EngineCtx<ScopedMemKvStore>>,
  auth: SessionIdentity,
) -> EmbedSqlSession<ScopedMemKvStore> {
  EmbedSqlSession::new(Rc::clone(engine), auth)
}

#[test]
fn multi_call_advisory_expression_holds_every_key() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let engine = Rc::new(support::mock_engine(&cfg)?);
      let (org, db, role) = engine
        .seed("multi_t", "multi_db", "multi_u", TimeoutCeiling::default())
        .await?;
      let auth = try_auth_lookup(org, db, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity;
      let mut sess = session_for(&engine, auth);

      exec(&mut sess, "SELECT pg_advisory_lock(1), pg_advisory_lock(2)").await?;
      assert_eq!(engine.probe().advisory.held_cnt(), 2);
      exec(
        &mut sess,
        "SELECT pg_advisory_unlock(1), pg_advisory_unlock(2)",
      )
      .await?;
      assert_eq!(engine.probe().advisory.held_cnt(), 0);
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn big_and_pair_key_spaces_do_not_collide_end_to_end() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let engine = Rc::new(support::mock_engine(&cfg)?);
      let (org, db, role) = engine
        .seed("space_t", "space_db", "space_u", TimeoutCeiling::default())
        .await?;
      let auth = try_auth_lookup(org, db, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity;
      let mut holder = session_for(&engine, auth.clone());
      let mut probe = session_for(&engine, auth);

      // 0x0000_0001_0000_0002 as a bigint key equals the packed pair (1, 2).
      exec(&mut holder, "SELECT pg_advisory_lock(4294967298)").await?;
      assert_eq!(
        query_text(&mut probe, "SELECT pg_try_advisory_lock(1, 2)").await?,
        "t"
      );
      assert_eq!(
        query_text(&mut probe, "SELECT pg_try_advisory_lock(4294967298)").await?,
        "f"
      );
      exec(&mut probe, "SELECT pg_advisory_unlock(1, 2)").await?;
      exec(&mut holder, "SELECT pg_advisory_unlock(4294967298)").await?;

      // Identical 64-bit encodings in opposite key spaces stay independent even
      // when every bit is set or clear.
      exec(&mut holder, "SELECT pg_advisory_lock(-1)").await?;
      assert_eq!(
        query_text(&mut probe, "SELECT pg_try_advisory_lock(-1, -1)").await?,
        "t"
      );
      assert_eq!(
        query_text(&mut probe, "SELECT pg_try_advisory_lock(-1)").await?,
        "f"
      );
      exec(&mut probe, "SELECT pg_advisory_unlock(-1, -1)").await?;
      exec(&mut holder, "SELECT pg_advisory_unlock(-1)").await?;

      exec(&mut holder, "SELECT pg_advisory_lock(0)").await?;
      assert_eq!(
        query_text(&mut probe, "SELECT pg_try_advisory_lock(0, 0)").await?,
        "t"
      );
      assert_eq!(
        query_text(&mut probe, "SELECT pg_try_advisory_lock(0)").await?,
        "f"
      );
      exec(&mut probe, "SELECT pg_advisory_unlock(0, 0)").await?;
      exec(&mut holder, "SELECT pg_advisory_unlock(0)").await?;
      assert_eq!(engine.probe().advisory.held_cnt(), 0);
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn xact_lock_survives_until_commit_is_durable() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let engine = Rc::new(support::mock_engine(&cfg)?);
      let (org, db, role) = engine
        .seed("xact_t", "xact_db", "xact_u", TimeoutCeiling::default())
        .await?;
      let auth = try_auth_lookup(org, db, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity;
      let mut writer = session_for(&engine, auth.clone());
      let mut waiter = session_for(&engine, auth);

      exec(&mut writer, "CREATE TABLE xact_probe (id int8)").await?;
      exec(&mut writer, "BEGIN").await?;
      exec(&mut writer, "SELECT pg_advisory_xact_lock(77)").await?;
      exec(&mut writer, "INSERT INTO xact_probe VALUES (1)").await?;

      let commit = async {
        exec(&mut writer, "COMMIT").await?;
        Ok::<(), Box<dyn error::Error>>(())
      };
      let observe = async {
        loop {
          if query_text(&mut waiter, "SELECT pg_try_advisory_lock(77)").await? == "t" {
            break;
          }
          sleep(Duration::from_millis(2)).await;
        }
        let cnt = query_text(&mut waiter, "SELECT count(*) FROM xact_probe").await?;
        assert_eq!(
          cnt, "1",
          "a waiter must observe the committed row after acquiring the xact lock"
        );
        exec(&mut waiter, "SELECT pg_advisory_unlock(77)").await?;
        Ok::<(), Box<dyn error::Error>>(())
      };
      let (commit_res, observe_res) = hio::join(commit, observe).await;
      commit_res?;
      observe_res?;
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn xact_lock_is_released_after_rollback() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let engine = Rc::new(support::mock_engine(&cfg)?);
      let (org, db, role) = engine
        .seed("rb_t", "rb_db", "rb_u", TimeoutCeiling::default())
        .await?;
      let auth = try_auth_lookup(org, db, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity;
      let mut writer = session_for(&engine, auth.clone());
      let mut waiter = session_for(&engine, auth);

      exec(&mut writer, "CREATE TABLE rb_probe (id int8)").await?;
      exec(&mut writer, "BEGIN").await?;
      exec(&mut writer, "SELECT pg_advisory_xact_lock(78)").await?;
      exec(&mut writer, "INSERT INTO rb_probe VALUES (1)").await?;

      let rollback = async {
        exec(&mut writer, "ROLLBACK").await?;
        Ok::<(), Box<dyn error::Error>>(())
      };
      let observe = async {
        loop {
          if query_text(&mut waiter, "SELECT pg_try_advisory_lock(78)").await? == "t" {
            break;
          }
          sleep(Duration::from_millis(2)).await;
        }
        let cnt = query_text(&mut waiter, "SELECT count(*) FROM rb_probe").await?;
        assert_eq!(
          cnt, "0",
          "a rolled-back transaction must not leave its writes visible to a waiter"
        );
        exec(&mut waiter, "SELECT pg_advisory_unlock(78)").await?;
        Ok::<(), Box<dyn error::Error>>(())
      };
      let (rollback_res, observe_res) = hio::join(rollback, observe).await;
      rollback_res?;
      observe_res?;
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn blocking_advisory_lock_waits_for_a_remote_node() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node_a = Rc::new(support::mock_engine(&cfg)?);
      let node_b = Rc::new(node_a.clone_core(&cfg)?);
      let (org, db, role) = node_a
        .seed("block_t", "block_db", "block_u", TimeoutCeiling::default())
        .await?;

      let auth = try_auth_lookup(org, db, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity;
      let mut holder = session_for(&node_a, auth.clone());
      let mut waiter = session_for(&node_b, auth);

      exec(&mut holder, "SELECT pg_advisory_lock(11)").await?;
      assert_eq!(
        query_text(&mut waiter, "SELECT pg_try_advisory_lock(11)").await?,
        "f"
      );
      let release = async {
        sleep(Duration::from_millis(10)).await;
        exec(&mut holder, "SELECT pg_advisory_unlock(11)").await?;
        Ok::<(), Box<dyn error::Error>>(())
      };
      let acquire = async {
        exec(&mut waiter, "SELECT pg_advisory_lock(11)").await?;
        exec(&mut waiter, "SELECT pg_advisory_unlock(11)").await?;
        Ok::<(), Box<dyn error::Error>>(())
      };
      let (release_res, acquire_res) = hio::join(release, acquire).await;
      release_res?;
      acquire_res?;
      assert_eq!(node_a.probe().advisory.held_cnt(), 0);
      assert_eq!(node_b.probe().advisory.held_cnt(), 0);
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn disconnecting_a_session_releases_its_advisory_locks() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let engine = Rc::new(support::mock_engine(&cfg)?);
      let (org, db, role) = engine
        .seed("drop_t", "drop_db", "drop_u", TimeoutCeiling::default())
        .await?;
      let auth = try_auth_lookup(org, db, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity;
      let mut holder = session_for(&engine, auth.clone());
      exec(&mut holder, "SELECT pg_advisory_lock(21)").await?;
      drop(holder);

      let mut probe = session_for(&engine, auth);
      assert_eq!(
        query_text(&mut probe, "SELECT pg_try_advisory_lock(21)").await?,
        "t"
      );
      exec(&mut probe, "SELECT pg_advisory_unlock(21)").await?;
      assert_eq!(engine.probe().advisory.held_cnt(), 0);
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn notify_isolated_between_org_and_database() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let engine = Rc::new(support::mock_engine(&cfg)?);
      let (org_a, db_a, role_a) = engine
        .seed("iso_ta", "iso_da", "iso_ua", TimeoutCeiling::default())
        .await?;
      let (org_b, db_b, role_b) = engine
        .seed("iso_tb", "iso_db", "iso_ub", TimeoutCeiling::default())
        .await?;
      let db_a2 = engine
        .ensure_database(OrgId::new(org_a.tenant_id), "iso_da2", role_a.role_id)
        .await?;
      let auth_a = try_auth_lookup(org_a.clone(), db_a, role_a.clone())
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity;
      let auth_a2 = try_auth_lookup(org_a, db_a2, role_a)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity;
      let auth_b = try_auth_lookup(org_b, db_b, role_b)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity;
      let mut listener_a = session_for(&engine, auth_a.clone());
      let mut listener_a2 = session_for(&engine, auth_a2);
      let mut listener_b = session_for(&engine, auth_b);
      let mut sender = session_for(&engine, auth_a);

      exec(&mut listener_a, "LISTEN iso_chan").await?;
      exec(&mut listener_a2, "LISTEN iso_chan").await?;
      exec(&mut listener_b, "LISTEN iso_chan").await?;
      exec(&mut sender, "NOTIFY iso_chan, 'scoped'").await?;

      assert_eq!(listener_a.take_notification_li().len(), 1);
      assert!(listener_a2.take_notification_li().is_empty());
      assert!(listener_b.take_notification_li().is_empty());
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn disconnected_sender_still_suppresses_local_echo() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let engine = Rc::new(support::mock_engine(&cfg)?);
      let (org, db, role) = engine
        .seed("echo_t", "echo_db", "echo_u", TimeoutCeiling::default())
        .await?;
      let auth = try_auth_lookup(org, db, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity;
      let mut listener_sess = session_for(&engine, auth.clone());
      exec(&mut listener_sess, "LISTEN echo_chan").await?;
      let mut listener =
        EmbedNotifyListener::<_, BackgroundCdcFeed>::with_feed(Rc::clone(&engine)).await?;
      listener.poll().await?;

      let mut sender = session_for(&engine, auth);
      exec(&mut sender, "NOTIFY echo_chan, 'once'").await?;
      drop(sender);
      listener.poll().await?;

      let delivered = listener_sess.take_notification_li();
      assert_eq!(
        delivered,
        vec![(String::from("echo_chan"), String::from("once"))],
        "a local sender that disconnected before the poll must not echo back"
      );
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn remote_cancel_aborts_an_in_flight_query() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node_a = Rc::new(support::mock_engine(&cfg)?);
      let node_b = Rc::new(node_a.clone_core(&cfg)?);
      let (org, db, role) = node_a
        .seed(
          "flight_t",
          "flight_db",
          "flight_u",
          TimeoutCeiling::default(),
        )
        .await?;

      let _tid = OrgId::new(org.tenant_id);
      let _did = db.db_id;
      let auth = try_auth_lookup(org, db, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity;
      let mut sess = session_for(&node_b, auth);
      sess.set_backend_pid(4242);

      let query = async {
        let err = try_exec(&mut sess, "SELECT pg_sleep(5)")
          .await
          .expect_err("an in-flight cancel must abort the query");
        (err.sqlstate, sess.is_terminated())
      };
      let cancel = async {
        sleep(Duration::from_millis(30)).await;
        let signal = CancelSignal {
          origin_id: LeaseOwnerId::default(),
          expire_ts_ms: tso_physical_ms(node_a.probe().tso.tso().await?).saturating_add(30_000),
          pid: 4242,
          reason: CancelReason::Cancel,
          auth: CancelAuth::Trusted,
        };
        node_a
          .probe()
          .kv
          .put_cancel_signal(
            node_b.node_id.get() & u64::from(PID_NODE_MASK),
            4242,
            &signal,
            TimeoutBudget::empty(),
          )
          .await?;
        let mut listener =
          EmbedCancelListener::<_, BackgroundCdcFeed>::with_feed(Rc::clone(&node_b)).await?;
        listener.poll().await?;
        Ok::<(), Box<dyn error::Error>>(())
      };
      let (query_res, cancel_res) = hio::join(query, cancel).await;
      cancel_res?;
      let (sqlstate, terminated) = query_res;
      assert_eq!(sqlstate, "57014");
      assert!(!terminated, "a cancel must keep the session alive");
      assert_eq!(query_text(&mut sess, "SELECT 1").await?, "1");
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn remote_terminate_marks_the_session_permanently() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node_a = Rc::new(support::mock_engine(&cfg)?);
      let node_b = Rc::new(node_a.clone_core(&cfg)?);
      let (org, db, role) = node_a
        .seed("term2_t", "term2_db", "term2_u", TimeoutCeiling::default())
        .await?;

      let _tid = OrgId::new(org.tenant_id);
      let _did = db.db_id;
      let auth = try_auth_lookup(org, db, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity;
      let mut sess = session_for(&node_b, auth);
      sess.set_backend_pid(4343);

      let query = async {
        let err = try_exec(&mut sess, "SELECT pg_sleep(5)")
          .await
          .expect_err("an in-flight terminate must abort the query");
        (err.sqlstate, sess.is_terminated())
      };
      let terminate = async {
        sleep(Duration::from_millis(30)).await;
        let signal = CancelSignal {
          origin_id: LeaseOwnerId::default(),
          expire_ts_ms: tso_physical_ms(node_a.probe().tso.tso().await?).saturating_add(30_000),
          pid: 4343,
          reason: CancelReason::Terminate,
          auth: CancelAuth::Trusted,
        };
        node_a
          .probe()
          .kv
          .put_cancel_signal(
            node_b.node_id.get() & u64::from(PID_NODE_MASK),
            4343,
            &signal,
            TimeoutBudget::empty(),
          )
          .await?;
        let mut listener =
          EmbedCancelListener::<_, BackgroundCdcFeed>::with_feed(Rc::clone(&node_b)).await?;
        listener.poll().await?;
        Ok::<(), Box<dyn error::Error>>(())
      };
      let (query_res, terminate_res) = hio::join(query, terminate).await;
      terminate_res?;
      let (sqlstate, terminated) = query_res;
      assert_eq!(sqlstate, "57P01");
      assert!(terminated, "a terminate marks the session permanently");

      let err = try_exec(&mut sess, "SELECT 1")
        .await
        .expect_err("a terminated session keeps rejecting statements");
      assert_eq!(err.sqlstate, "57P01");
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn extended_query_runs_the_cluster_hooks_and_restores_idle() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let engine = Rc::new(support::mock_engine(&cfg)?);
      let (org, db, mut role) = engine
        .seed(
          "portal_t",
          "portal_db",
          "portal_u",
          TimeoutCeiling::default(),
        )
        .await?;
      role.bypass_rls = true;
      let tid = OrgId::new(org.tenant_id);
      let did = db.db_id;
      let mut auth = try_auth_lookup(org, db, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity;
      auth.is_superuser = true;
      let mut sess = session_for(&engine, auth);
      sess.set_backend_pid(9101);
      sql(sess.set_guc("application_name", "portal_probe").await)?;

      let abort = AbortSource::new();
      let token = abort.token();
      let budget = TimeoutBudget::empty();
      sql(sess.parse("s", "SELECT 1", &[], budget, &token).await)?;
      sql(
        sess
          .bind(BindReq {
            portal: "p",
            stmt: "s",
            param_format_li: &[],
            param_val_li: &[],
            result_format_li: &[],
          })
          .await,
      )?;
      let out = sql(sess.execute_portal("p", 0, budget, &token).await)?;
      let ExecOutput::RowSet(batch) = out else {
        return Err("expected an extended row set".into());
      };
      assert_eq!(batch.row_li[0][0].map(<[u8]>::to_vec), Some(b"1".to_vec()));
      drop(batch);

      let rows = engine.cluster_activity_li(tid, did);
      let row = rows
        .iter()
        .find(|row| row.pid == 9101)
        .ok_or("extended session missing from pg_stat_activity")?;
      assert_eq!(row.state, "idle");
      assert_eq!(row.application_name, "portal_probe");
      assert!(row.query.is_empty());

      sql(
        sess
          .parse("s_err", "SELECT 1 / 0", &[], budget, &token)
          .await,
      )?;
      sql(
        sess
          .bind(BindReq {
            portal: "p_err",
            stmt: "s_err",
            param_format_li: &[],
            param_val_li: &[],
            result_format_li: &[],
          })
          .await,
      )?;
      assert!(
        sess
          .execute_portal("p_err", 0, budget, &token)
          .await
          .is_err()
      );
      let rows = engine.cluster_activity_li(tid, did);
      let row = rows
        .iter()
        .find(|row| row.pid == 9101)
        .ok_or("extended session missing after a failed statement")?;
      assert_eq!(
        row.state, "idle",
        "an error must still restore the idle state"
      );

      let peer = Rc::new(engine.clone_core(&cfg)?);
      peer.publish_node_lease(budget).await?;
      engine.refresh_cluster_view(budget).await?;
      let peer_pid = peer.node_pid();
      let cancel_sql = format!("SELECT pg_cancel_backend({peer_pid})");
      sql(
        sess
          .parse("s_cancel", &cancel_sql, &[], budget, &token)
          .await,
      )?;
      sql(
        sess
          .bind(BindReq {
            portal: "p_cancel",
            stmt: "s_cancel",
            param_format_li: &[],
            param_val_li: &[],
            result_format_li: &[],
          })
          .await,
      )?;
      sql(sess.execute_portal("p_cancel", 0, budget, &token).await)?;
      let peer_pid_u32 = u32::try_from(peer_pid).unwrap_or(0);
      let signal = engine
        .probe()
        .kv
        .get_cancel_signal(
          u64::from(pid_node_id(peer_pid_u32)),
          peer_pid_u32,
          TimeoutBudget::empty(),
        )
        .await?;
      assert!(
        signal.is_some(),
        "an extended statement must flush its staged cancel signal"
      );
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn pre_aborted_extended_portal_trips_query_canceled() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let engine = Rc::new(support::mock_engine(&cfg)?);
      let (org, db, role) = engine
        .seed("pre_t", "pre_db", "pre_u", TimeoutCeiling::default())
        .await?;
      let auth = try_auth_lookup(org, db, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity;
      let mut sess = session_for(&engine, auth);
      sess.set_backend_pid(9202);
      let budget = TimeoutBudget::empty();
      let abort = AbortSource::new();
      let token = abort.token();
      sql(sess.parse("s", "SELECT 1", &[], budget, &token).await)?;
      sql(
        sess
          .bind(BindReq {
            portal: "p",
            stmt: "s",
            param_format_li: &[],
            param_val_li: &[],
            result_format_li: &[],
          })
          .await,
      )?;
      abort.abort();
      let Err(err) = sess.execute_portal("p", 0, budget, &token).await else {
        return Err("a pre-aborted portal must not execute".into());
      };
      assert_eq!(err.sqlstate, "57014");
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

include!("../cluster_advisory_test/shared_counts.rs");

#[test]
fn clean_instance_shutdown_releases_the_node_lease() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let instance = support::new_instance(AnyDbConfig::default()).await?;
      let engine = instance.engine_handle();
      let node = engine.node_id.get();
      engine.publish_node_lease(TimeoutBudget::empty()).await?;
      assert!(
        engine
          .probe()
          .kv
          .get_node_lease(node, TimeoutBudget::empty())
          .await?
          .is_some()
      );
      instance.shutdown().await?;
      assert!(
        engine
          .probe()
          .kv
          .get_node_lease(node, TimeoutBudget::empty())
          .await?
          .is_none(),
        "a clean shutdown must delete the node heartbeat"
      );
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}
