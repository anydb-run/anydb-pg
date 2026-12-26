//! Cluster activity, advisory, cancel and notification loop of the embedded engine.

use std::{error, rc::Rc};

use anydb_base::{
  LeaseOwnerId, NodeId, OrgId, TimeoutBudget, TimeoutCeiling, Tso, tso_physical_ms,
};
use anydb_catalog::{
  AdvisoryKind, AdvisoryLockId, CancelAuth, CancelReason, CancelSignal, repl_slot_key,
};
use anydb_cdc::{CdcPipeline, PipelineCfg};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_net::{CancelHub, CancelRegistry, CancelReq, PID_NODE_MASK, encode_pid, pid_node_id};
use anydb_pg_engine::{
  AnyDbConfig, EmbedSqlSession, EngineCtx, QueryOutcome,
  auth::try_auth_lookup,
  cdc_feed::BackgroundCdcFeed,
  cluster::{EmbedCancelListener, EmbedClusterHook, EmbedNotifyListener},
};
use anydb_pg_proto::SqlSessionSpi;
use anydb_pg_repl::SlotState;
use anydb_pg_server::{
  cluster::{CancelListenerSpi, ClusterHookSpi, NotifyListenerSpi},
  notify::notify_scan_bound,
};
use anydb_spi_kv::{KeyRange, KvStore};
use anydb_spi_type::EngineId;
use hio::MockRuntime;
use simple::{exec, try_exec};
use stack::on_test_stack;
use support::SimEngine;

use crate::{simple, stack, support};

type TestResult = Result<(), Box<dyn error::Error>>;

/// Wraps a non-zero raw node id for the tests that pin one explicitly.
fn node_id(raw: u64) -> anydb_base::NodeId {
  NodeId::new(raw).expect("non-zero node id")
}

fn cell(res: &QueryOutcome, row: usize, col: usize) -> String {
  res
    .row_li
    .get(row)
    .and_then(|line| line.get(col))
    .and_then(|value| value.as_ref())
    .map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned())
}

#[test]
fn cluster_views_aggregate_node_leases_and_slots() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node_a = Rc::new(support::mock_engine(&cfg)?);
      let node_b = Rc::new(node_a.clone_core(&cfg)?);
      let (org, db, role) = node_a
        .seed("clu_t", "clu_db", "clu_u", TimeoutCeiling::default())
        .await?;

      let tid = OrgId::new(org.tenant_id);
      let did = db.db_id;
      let mut auth = try_auth_lookup(org, db, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity
        .clone();
      // Compute-node rows carry the reserved system scope, so only a cluster
      // superuser sees them in `pg_stat_activity`.
      auth.is_superuser = true;

      node_a.publish_node_lease(TimeoutBudget::empty()).await?;
      node_b.publish_node_lease(TimeoutBudget::empty()).await?;
      let ts = node_a.probe().tso.tso().await?;
      let now_ms = tso_physical_ms(ts);
      let mut slot = SlotState::try_new("slot_a", "pgoutput", 0x1000)?;
      slot.acquire(7, now_ms, 60_000)?;
      node_a
        .probe()
        .kv
        .put_raw(
          &repl_slot_key(tid.get(), did.get(), &slot.name),
          &slot.encode()?,
          TimeoutBudget::empty(),
        )
        .await?;
      node_a.refresh_cluster_view(TimeoutBudget::empty()).await?;

      let mut sess = EmbedSqlSession::new(Rc::clone(&node_a), auth);
      let out = exec(
        &mut sess,
        "SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'compute node'",
      )
      .await?;
      assert_eq!(cell(&out, 0, 0), "2");

      let out = exec(
        &mut sess,
        "SELECT application_name FROM pg_stat_replication",
      )
      .await?;
      assert_eq!(cell(&out, 0, 0), "slot_a");
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn advisory_leases_are_visible_across_nodes() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node_a = Rc::new(support::mock_engine(&cfg)?);
      let node_b = Rc::new(node_a.clone_core(&cfg)?);
      let (org, db, role) = node_a
        .seed("adv_t", "adv_db", "adv_u", TimeoutCeiling::default())
        .await?;

      let tid = OrgId::new(org.tenant_id);
      let did = db.db_id;
      let auth = try_auth_lookup(org, db, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity
        .clone();
      let mut sess_a = EmbedSqlSession::new(Rc::clone(&node_a), auth.clone());
      let mut sess_b = EmbedSqlSession::new(Rc::clone(&node_b), auth);

      exec(&mut sess_a, "SELECT pg_advisory_lock(42)").await?;
      assert_eq!(node_a.probe().advisory.held_cnt(), 1);
      let lease = node_a
        .probe()
        .kv
        .get_advisory_lock(
          tid.get(),
          did.get(),
          AdvisoryLockId::new(AdvisoryKind::Big, 42),
          TimeoutBudget::empty(),
        )
        .await?;
      assert_eq!(lease.map(|lock| lock.lock_id), Some(42));

      let out = exec(&mut sess_b, "SELECT pg_try_advisory_lock(42)").await?;
      assert_eq!(cell(&out, 0, 0), "f");

      let out = exec(&mut sess_a, "SELECT pg_advisory_unlock(42)").await?;
      assert_eq!(cell(&out, 0, 0), "t");
      let out = exec(&mut sess_b, "SELECT pg_try_advisory_lock(42)").await?;
      assert_eq!(cell(&out, 0, 0), "t");
      exec(&mut sess_b, "SELECT pg_advisory_unlock_all()").await?;
      assert_eq!(node_b.probe().advisory.held_cnt(), 0);
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn cross_node_cancel_signal_aborts_target_backend() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node_a = Rc::new(support::mock_engine(&cfg)?);
      let node_b = Rc::new(node_a.clone_core(&cfg)?);
      let (org, db, role) = node_a
        .seed("can_t", "can_db", "can_u", TimeoutCeiling::default())
        .await?;

      let mut auth = try_auth_lookup(org, db, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity
        .clone();
      auth.is_superuser = true;
      let mut sess_a = EmbedSqlSession::new(Rc::clone(&node_a), auth.clone());
      let mut sess_b = EmbedSqlSession::new(Rc::clone(&node_b), auth);

      node_b.publish_node_lease(TimeoutBudget::empty()).await?;
      node_a.refresh_cluster_view(TimeoutBudget::empty()).await?;
      let target = node_b.node_pid();
      let out = exec(
        &mut sess_a,
        &format!("SELECT pg_cancel_backend({target}::int)"),
      )
      .await?;
      assert_eq!(cell(&out, 0, 0), "t");

      // A broadcast to the node pid records its signal under the owning node
      // field of the frozen wire pid layout.
      let signal = node_a
        .probe()
        .kv
        .get_cancel_signal(
          u64::from(pid_node_id(u32::try_from(target).unwrap_or(0))),
          u32::try_from(target).unwrap_or(0),
          TimeoutBudget::empty(),
        )
        .await?;
      assert!(signal.is_some());

      let mut listener =
        EmbedCancelListener::<_, BackgroundCdcFeed>::with_feed(Rc::clone(&node_b)).await?;
      listener.poll().await?;
      let err = try_exec(&mut sess_b, "SELECT 1")
        .await
        .expect_err("target backend must observe the cancel");
      assert_eq!(err.sqlstate, "57014");
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn cross_node_terminate_marks_the_target_session() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node_a = Rc::new(support::mock_engine(&cfg)?);
      let node_b = Rc::new(node_a.clone_core(&cfg)?);
      let (org, db, role) = node_a
        .seed("term_t", "term_db", "term_u", TimeoutCeiling::default())
        .await?;

      let _tid = OrgId::new(org.tenant_id);
      let _did = db.db_id;
      let auth = try_auth_lookup(org, db, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity
        .clone();
      let mut sess_b = EmbedSqlSession::new(Rc::clone(&node_b), auth);

      // Pin the wire backend pid so the cross-node signal targets this
      // session and its local cancel registration.
      sess_b.set_backend_pid(4242);
      let ts = node_a.probe().tso.tso().await?;
      let signal = CancelSignal {
        origin_id: LeaseOwnerId::default(),
        expire_ts_ms: tso_physical_ms(ts).saturating_add(30_000),
        pid: 4242,
        reason: CancelReason::Terminate,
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
      assert!(sess_b.is_terminated());
      assert_eq!(listener.take_pid_li(), vec![4242]);
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn notify_cdc_listener_delivers_across_nodes() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node_a = Rc::new(support::mock_engine(&cfg)?);
      let node_b = Rc::new(node_a.clone_core(&cfg)?);
      let (org, db, role) = node_a
        .seed("ntf_t", "ntf_db", "ntf_u", TimeoutCeiling::default())
        .await?;

      let tid = OrgId::new(org.tenant_id);
      let did = db.db_id;
      let auth = try_auth_lookup(org, db, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity
        .clone();
      let mut sess_a = EmbedSqlSession::new(Rc::clone(&node_a), auth.clone());
      let mut sess_b = EmbedSqlSession::new(Rc::clone(&node_b), auth);

      exec(&mut sess_a, "LISTEN seal_chan").await?;
      let mut listener =
        EmbedNotifyListener::<_, BackgroundCdcFeed>::with_feed(Rc::clone(&node_a)).await?;
      listener.poll().await?;
      let start = node_a.probe().tso.tso().await?;
      let mut raw = CdcPipeline::new(
        node_a.kv_backend(),
        node_a.probe().keyspace.clone(),
        PipelineCfg::new(EngineId::PG, Tso::new(start)),
      );
      raw.poll().await?;
      exec(&mut sess_b, "NOTIFY seal_chan, 'hello'").await?;
      let batch = raw.poll().await?;
      assert!(!batch.change_li.is_empty(), "raw CDC saw no notify row");
      let (begin, end) = notify_scan_bound(tid, did, 0)?;
      let pair_li = node_b
        .probe()
        .kv
        .backend()
        .scan(&KeyRange::forward(begin, end, 16), None, None)
        .await?;
      assert!(!pair_li.is_empty(), "notify log row was not persisted");
      listener.poll().await?;
      let notification_li = sess_a.take_notification_li();
      assert_eq!(
        notification_li,
        vec![(String::from("seal_chan"), String::from("hello"))]
      );

      exec(&mut sess_b, "BEGIN").await?;
      exec(&mut sess_b, "NOTIFY seal_chan, 'txn'").await?;
      exec(&mut sess_b, "COMMIT").await?;
      listener.poll().await?;
      let notification_li = sess_a.take_notification_li();
      assert_eq!(
        notification_li,
        vec![(String::from("seal_chan"), String::from("txn"))]
      );
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn notify_delivers_across_cores_of_one_node() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let mut core_a = support::mock_engine(&cfg)?;
      core_a.node_id = node_id(0x0000_002a);
      core_a.set_core_id(0)?;
      let core_a = Rc::new(core_a);
      let mut core_b = core_a.clone_core(&cfg)?;
      // Sibling cores of one compute node share the node id but not the core.
      core_b.node_id = node_id(0x0000_002a);
      core_b.set_core_id(1)?;
      let core_b = Rc::new(core_b);
      let (org, db, role) = core_a
        .seed("core_t", "core_db", "core_u", TimeoutCeiling::default())
        .await?;

      let auth = try_auth_lookup(org, db, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity;
      let mut listener_sess = EmbedSqlSession::new(Rc::clone(&core_b), auth.clone());
      let mut sender = EmbedSqlSession::new(Rc::clone(&core_a), auth);

      exec(&mut listener_sess, "LISTEN core_chan").await?;
      let mut listener =
        EmbedNotifyListener::<_, BackgroundCdcFeed>::with_feed(Rc::clone(&core_b)).await?;
      listener.poll().await?;
      exec(&mut sender, "NOTIFY core_chan, 'cross'").await?;
      listener.poll().await?;
      assert_eq!(
        listener_sess.take_notification_li(),
        vec![(String::from("core_chan"), String::from("cross"))],
        "a notice published on another core of the same node must be delivered"
      );
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn notify_ignores_low_pid_bit_collisions_between_full_node_ids() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let mut node_a = support::mock_engine(&cfg)?;
      node_a.node_id = node_id(0x0001_0001);
      let node_a = Rc::new(node_a);
      let mut node_b = node_a.clone_core(&cfg)?;
      // Both ids end in 0x001, the low twelve bits the wire pid can carry.
      node_b.node_id = node_id(0x0002_0001);
      let node_b = Rc::new(node_b);
      let (org, db, role) = node_a
        .seed("coll_t", "coll_db", "coll_u", TimeoutCeiling::default())
        .await?;

      let auth = try_auth_lookup(org, db, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity;
      let mut listener_sess = EmbedSqlSession::new(Rc::clone(&node_b), auth.clone());
      let mut sender = EmbedSqlSession::new(Rc::clone(&node_a), auth);

      exec(&mut listener_sess, "LISTEN coll_chan").await?;
      let mut listener =
        EmbedNotifyListener::<_, BackgroundCdcFeed>::with_feed(Rc::clone(&node_b)).await?;
      listener.poll().await?;
      exec(&mut sender, "NOTIFY coll_chan, 'distinct'").await?;
      listener.poll().await?;
      assert_eq!(
        listener_sess.take_notification_li(),
        vec![(String::from("coll_chan"), String::from("distinct"))],
        "truncating a node id to the low pid bits must not suppress the notice"
      );
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn sibling_hook_shares_one_notify_pipeline_and_wakes_shared_registry() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node_a = Rc::new(support::mock_engine(&cfg)?);
      let node_b = Rc::new(node_a.clone_core(&cfg)?);
      let (org, db, role) = node_a
        .seed("sib_t", "sib_db", "sib_u", TimeoutCeiling::default())
        .await?;

      let auth = try_auth_lookup(org, db, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity;
      let mut listener_sess = EmbedSqlSession::new(Rc::clone(&node_b), auth.clone());
      let mut sender = EmbedSqlSession::new(Rc::clone(&node_a), auth);

      exec(&mut listener_sess, "LISTEN sib_chan").await?;
      let mut primary = EmbedClusterHook::<_, BackgroundCdcFeed>::with_feed(Rc::clone(&node_b));
      let mut sibling =
        EmbedClusterHook::<_, BackgroundCdcFeed>::with_feed(Rc::clone(&node_b)).without_notify();
      let mut notify = primary
        .notify_listener()
        .await
        .expect("primary notify result")
        .expect("primary notify listener");
      assert!(
        sibling
          .notify_listener()
          .await
          .expect("sibling notify result")
          .is_none(),
        "a sibling listener of the same engine must not build a second CDC pipeline"
      );
      // Cancellation stays per listener, so a sibling still routes its own
      // signals even without the notification pipeline.
      assert!(
        primary
          .cancel_listener()
          .await
          .expect("primary cancel")
          .is_some()
      );
      assert!(
        sibling
          .cancel_listener()
          .await
          .expect("sibling cancel")
          .is_some()
      );

      notify.poll().await?;
      exec(&mut sender, "NOTIFY sib_chan, 'once'").await?;
      notify.poll().await?;
      assert_eq!(
        listener_sess.take_notification_li(),
        vec![(String::from("sib_chan"), String::from("once"))],
        "one remote notice must reach the local listener exactly once"
      );

      // Both listeners of the engine share one registry, so a wake sent
      // through either handle reaches a session accepted on the other one.
      let registry = CancelRegistry::new().map_err(|err| err.to_string())?;
      let first = registry.clone();
      let second = registry.clone();
      let first_token = first.register(4101, b"sibc");
      let second_token = second.register(4102, b"sibc");
      assert!(second.abort(4101));
      assert!(first_token.is_aborted());
      assert!(!second_token.is_aborted());
      assert!(first.abort(4102));
      assert!(second_token.is_aborted());
      assert!(registry.contains(4101));
      assert!(registry.contains(4102));
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

/// Stages one trusted cancel signal for a local session pid.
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
fn heterogeneous_core_width_claims_only_the_target_core() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      // Node A runs four listeners; node B runs eight, so the sender width
      // cannot address B's core six through its own hub.
      let node_a = Rc::new(support::mock_engine(&cfg)?);
      let engine_b = node_a.clone_node(&cfg)?;
      engine_b.set_core_id(6)?;
      let node_b = Rc::new(engine_b);
      let node_b_id = node_b.node_id_wire();
      let (org, db, role) = node_a
        .seed(
          "hetero_t",
          "hetero_db",
          "hetero_u",
          TimeoutCeiling::default(),
        )
        .await?;

      let pid = encode_pid(node_b_id, 6, 1);
      let mut auth = try_auth_lookup(org, db, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity
        .clone();
      auth.is_superuser = true;
      let mut sess = EmbedSqlSession::new(Rc::clone(&node_b), auth);
      sess.set_backend_pid(pid);

      let secret = b"hetero-secret";
      let req = CancelReq::new(pid, secret).ok_or("cancel request")?;
      let (hub_a, _port_a) = CancelHub::new(4).map_err(|err| err.to_string())?;
      let (hub_b, _port_b) = CancelHub::new(8).map_err(|err| err.to_string())?;
      assert!(
        !hub_a.route(&req),
        "a four-core node cannot address core six"
      );
      assert!(hub_b.route(&req), "an eight-core node addresses core six");

      let hook = EmbedClusterHook::<_, BackgroundCdcFeed>::with_feed(Rc::clone(&node_a));
      hook.forward_cancel(node_b_id, pid, secret).await?;

      let mut sibling = EmbedCancelListener::<_, BackgroundCdcFeed>::with_feed(Rc::clone(&node_b))
        .await?
        .with_core(5);
      sibling.poll().await?;
      assert!(
        sibling.take_wire_cancel_li().is_empty(),
        "core five must not claim core six's signal"
      );

      let mut target = EmbedCancelListener::<_, BackgroundCdcFeed>::with_feed(Rc::clone(&node_b))
        .await?
        .with_core(6);
      target.poll().await?;
      let wire_li = target.take_wire_cancel_li();
      assert_eq!(wire_li.len(), 1, "core six must claim the signal once");
      let wire = &wire_li[0];
      assert_eq!(wire.pid, pid);
      let secret_li = &wire.secret.bytes[..usize::from(wire.secret.len)];
      assert_eq!(secret_li, secret);

      // The forwarded wire request verifies against the presented secret and
      // aborts exactly the registered session.
      let registry = CancelRegistry::new().map_err(|err| err.to_string())?;
      let token = registry.register(pid, secret);
      let forwarded = CancelReq::new(wire.pid, secret_li).ok_or("forwarded cancel")?;
      assert!(registry.cancel(&forwarded));
      assert!(token.is_aborted());
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn repeated_cancel_rearms_the_abort_source() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node_a = Rc::new(support::mock_engine(&cfg)?);
      let node_b = Rc::new(node_a.clone_node(&cfg)?);
      let (org, db, role) = node_a
        .seed("rearm_t", "rearm_db", "rearm_u", TimeoutCeiling::default())
        .await?;

      let org_id = OrgId::new(org.tenant_id);
      let db_id = db.db_id;
      let auth = try_auth_lookup(org, db, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity
        .clone();
      // The signal prefix is derived from the pid's node field, so the test
      // session must carry node B's id.
      let pid = encode_pid(node_b.node_id_wire(), 0, 4243);
      let mut sess = EmbedSqlSession::new(Rc::clone(&node_b), auth);
      sess.set_backend_pid(pid);
      let mut listener =
        EmbedCancelListener::<_, BackgroundCdcFeed>::with_feed(Rc::clone(&node_b)).await?;

      for round in 0..2 {
        stage_cancel(&node_b, pid).await?;
        listener.poll().await?;
        let err = try_exec(&mut sess, "SELECT 1")
          .await
          .expect_err("every cancel must abort the next statement");
        assert_eq!(err.sqlstate, "57014", "cancel round {round}");
        // The rearm keeps the activity row, so the session is still visible.
        let rows = node_b.cluster_activity_li(org_id, db_id);
        assert!(
          rows.iter().any(|row| row.pid == pid as i32),
          "the activity row must survive the rearm in round {round}"
        );
      }
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn cluster_hook_builds_both_listeners() {
  let rt = MockRuntime::new().expect("runtime");
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg).expect("engine"));
    let mut hook = EmbedClusterHook::<_, BackgroundCdcFeed>::with_feed(Rc::clone(&engine));
    assert!(hook.notify_listener().await.expect("notify").is_some());
    assert!(hook.cancel_listener().await.expect("cancel").is_some());
    let mut sibling = EmbedClusterHook::<_, BackgroundCdcFeed>::with_feed(engine).without_notify();
    assert!(sibling.notify_listener().await.expect("notify").is_none());
    assert!(
      sibling
        .cancel_listener()
        .await
        .expect("sibling cancel")
        .is_some()
    );
  }));
}
