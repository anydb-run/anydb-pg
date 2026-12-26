//! Delayed self-echo CDC invalidations must keep the cloned database's
//! resident auto-id windows instead of forcing an early rebase.

use std::{error, rc::Rc};

use anydb_autoid::AutoIdKey;
use anydb_base::{OrgId, SchemaId, TimeoutBudget, TimeoutCeiling};
use anydb_cdc::InvalidationKey;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, auth::try_auth_lookup};
use cdc::{rt, scalar};
use simple::exec;
use support::SimEngine;
use watch::drain_after_commit;

use crate::{cdc, simple, support, watch};

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn template_clone_delayed_cdc_self_echo_keeps_cloned_db_autoid_window() -> TestResult {
  let rt = rt()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let mut instance = support::new_instance(cfg.clone()).await?;
    let engine = instance.engine_handle();
    let (org, site0_db, role) = engine
      .seed("echo_t", "site0", "admin", TimeoutCeiling::default())
      .await?;
    let tpl_db = engine
      .create_database(OrgId::new(org.tenant_id), "site_tpl", role.role_id)
      .await
      .map_err(|err| err.to_string())?;
    let mut tpl_sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org.clone(), tpl_db, role.clone()).expect("auth lookup requires non-zero tenant and role ids").identity,
    );
    exec(
      &mut tpl_sess,
      "CREATE TABLE public.uid (id int8 GENERATED ALWAYS AS IDENTITY PRIMARY KEY, name text); CREATE SEQUENCE public.u_seq;",
    )
    .await?;
    drain_after_commit(&mut instance).await?;

    let mut site0_sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org.clone(), site0_db, role.clone()).expect("auth lookup requires non-zero tenant and role ids").identity,
    );
    exec(&mut site0_sess, "CREATE DATABASE site_dst TEMPLATE site_tpl").await?;
    let dst_db = engine
      .probe().kv
      .list_database_li(OrgId::new(org.tenant_id), TimeoutBudget::empty())
      .await?
      .into_iter()
      .find(|db| db.name.as_str() == "site_dst")
      .ok_or("missing site_dst")?;
    let mut dst_sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org.clone(), dst_db.clone(), role.clone()).expect("auth lookup requires non-zero tenant and role ids").identity,
    );
    for expected in ["1", "2"] {
      assert_eq!(
        scalar(&exec(&mut dst_sess, "INSERT INTO public.uid (name) VALUES ('a') RETURNING id").await?),
        expected
      );
      assert_eq!(scalar(&exec(&mut dst_sess, "SELECT nextval('u_seq')").await?), expected);
    }

    // Drain delayed CDC invalidations from `CREATE DATABASE site_dst TEMPLATE site_tpl`.
    drain_after_commit(&mut instance).await?;
    assert_eq!(
      scalar(&exec(&mut dst_sess, "INSERT INTO public.uid (name) VALUES ('c') RETURNING id").await?),
      "3"
    );
    assert_eq!(scalar(&exec(&mut dst_sess, "SELECT nextval('u_seq')").await?), "3");

    let node_b = Rc::new(engine.clone_core(&cfg)?);
    let mut node_b_sess = EmbedSqlSession::new(
      Rc::clone(&node_b),
      try_auth_lookup(org.clone(), dst_db.clone(), role).expect("auth lookup requires non-zero tenant and role ids").identity,
    );
    assert_eq!(scalar(&exec(&mut node_b_sess, "SELECT nextval('u_seq')").await?), "9");
    let seq_oid = node_b
      .probe().dir
      .borrow()
      .sequence_in(OrgId::new(org.tenant_id), dst_db.db_id, SchemaId::new(1), "u_seq")
      .ok_or("missing u_seq")?
      .meta
      .pg_oid;
    let seq_key = AutoIdKey::column(org.tenant_id, dst_db.db_id.get(), 0, seq_oid.get());

    drop(dst_sess);
    drop(node_b_sess);
    exec(&mut site0_sess, "DROP DATABASE site_dst").await?;
    let drop_event_li = drain_after_commit(&mut instance).await?;
    assert!(drop_event_li.iter().any(|(_, ev)| matches!(
      ev.invalidation(),
      Some(InvalidationKey::DatabaseDropped { db_id, .. }) if db_id == dst_db.db_id
    )));
    for (_, ev) in drop_event_li {
      node_b.apply_invalidation(ev);
    }
    assert!(node_b.probe().auto_id.0.slot_of(seq_key).is_none());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
