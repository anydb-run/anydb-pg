use std::rc::Rc;

use anydb_base::{KeyspaceId, TimeoutBudget, TimeoutCeiling};
use anydb_kv::KeyspaceCodec;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_pg_proto::SqlSessionSpi;
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use hio_sync::AbortSource;

use super::*;
use crate::{auth::auth_lookup, engine::DEFAULT_SCHEMA_ID};

#[test]
fn discard_all_and_sequences_clear_session_sequence_state() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let cluster = MockCluster::new();
    let ks = cluster.add_keyspace(&cfg.keyspace);
    let keyspace_id = KeyspaceId::new(ks.id.expect("ks id").min(0x00FF_FFFF)).expect("ks");
    let engine = Rc::new(
      EngineCtx::from_backend(
        MockTiKvClient::new(cluster, KeyspaceCodec::new(keyspace_id, &cfg.keyspace)),
        &cfg,
      )
      .expect("engine"),
    );
    let (org, db, role) = engine
      .seed("ds_org", "ds_db", "postgres", TimeoutCeiling::default())
      .await
      .expect("seed");
    let org_id = org.org_id;
    let db_id = db.db_id;
    let auth = auth_lookup(org, db, role).identity;
    let mut sess = EmbedSqlSession::new(Rc::clone(&engine), auth);
    let abort = AbortSource::new();
    let token = abort.token();

    sess
      .execute_simple(
        "CREATE SEQUENCE seq_u; SELECT nextval('seq_u');",
        TimeoutBudget::empty(),
        &token,
      )
      .await
      .expect("nextval");
    assert_eq!(
      sess
        .sequence
        .borrow()
        .last_val(org_id, db_id, DEFAULT_SCHEMA_ID, "seq_u"),
      Some(1)
    );

    sess
      .execute_simple("DISCARD SEQUENCES", TimeoutBudget::empty(), &token)
      .await
      .expect("discard sequences");
    assert_eq!(
      sess
        .sequence
        .borrow()
        .last_val(org_id, db_id, DEFAULT_SCHEMA_ID, "seq_u"),
      None
    );

    sess
      .execute_simple("SELECT nextval('seq_u')", TimeoutBudget::empty(), &token)
      .await
      .expect("nextval 2");
    assert_eq!(
      sess
        .sequence
        .borrow()
        .last_val(org_id, db_id, DEFAULT_SCHEMA_ID, "seq_u"),
      Some(2)
    );

    sess
      .execute_simple("DISCARD ALL", TimeoutBudget::empty(), &token)
      .await
      .expect("discard all");
    assert_eq!(
      sess
        .sequence
        .borrow()
        .last_val(org_id, db_id, DEFAULT_SCHEMA_ID, "seq_u"),
      None
    );
  });
}

#[test]
fn deallocate_all_closes_only_sql_prepared_portals() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let cluster = MockCluster::new();
    let ks = cluster.add_keyspace(&cfg.keyspace);
    let keyspace_id = KeyspaceId::new(ks.id.expect("ks id").min(0x00FF_FFFF)).expect("ks");
    let engine = Rc::new(
      EngineCtx::from_backend(
        MockTiKvClient::new(cluster, KeyspaceCodec::new(keyspace_id, &cfg.keyspace)),
        &cfg,
      )
      .expect("engine"),
    );
    let (org, db, role) = engine
      .seed("da_org", "da_db", "postgres", TimeoutCeiling::default())
      .await
      .expect("seed");
    let auth = auth_lookup(org, db, role).identity;
    let mut sess = EmbedSqlSession::new(Rc::clone(&engine), auth);
    let abort = AbortSource::new();
    let token = abort.token();
    let budget = TimeoutBudget::empty();
    let no_param: &[Option<&[u8]>] = &[];
    sess
      .parse("ext_stmt", "SELECT 1", &[], budget, &token)
      .await
      .expect("parse extended statement");
    sess
      .bind(BindReq {
        portal: "ext_portal",
        stmt: "ext_stmt",
        param_format_li: &[],
        param_val_li: no_param,
        result_format_li: &[],
      })
      .await
      .expect("bind extended portal");
    sess
      .execute_simple("PREPARE sql_stmt AS SELECT 2", budget, &token)
      .await
      .expect("prepare sql statement");
    sess
      .bind(BindReq {
        portal: "sql_portal",
        stmt: "sql_stmt",
        param_format_li: &[],
        param_val_li: no_param,
        result_format_li: &[],
      })
      .await
      .expect("bind sql portal");

    sess
      .execute_simple("DEALLOCATE ALL", budget, &token)
      .await
      .expect("deallocate all");

    assert!(sess.plan.prepared.contains_key("ext_stmt"));
    assert!(sess.plan.portal.contains_key("ext_portal"));
    assert!(!sess.plan.prepared.contains_key("sql_stmt"));
    assert!(!sess.plan.portal.contains_key("sql_portal"));
    sess
      .execute_portal("ext_portal", 0, budget, &token)
      .await
      .expect("extended portal survives DEALLOCATE ALL");
  });
}

#[test]
fn deallocate_named_rejects_protocol_statement_and_keeps_portal() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let cluster = MockCluster::new();
    let ks = cluster.add_keyspace(&cfg.keyspace);
    let keyspace_id = KeyspaceId::new(ks.id.expect("ks id").min(0x00FF_FFFF)).expect("ks");
    let engine = Rc::new(
      EngineCtx::from_backend(
        MockTiKvClient::new(cluster, KeyspaceCodec::new(keyspace_id, &cfg.keyspace)),
        &cfg,
      )
      .expect("engine"),
    );
    let (org, db, role) = engine
      .seed("dn_org", "dn_db", "postgres", TimeoutCeiling::default())
      .await
      .expect("seed");
    let mut sess = EmbedSqlSession::new(Rc::clone(&engine), auth_lookup(org, db, role).identity);
    let abort = AbortSource::new();
    let token = abort.token();
    let budget = TimeoutBudget::empty();
    let no_param: &[Option<&[u8]>] = &[];
    sess
      .parse("ext_stmt", "SELECT 1", &[], budget, &token)
      .await
      .expect("parse extended statement");
    sess
      .bind(BindReq {
        portal: "ext_portal",
        stmt: "ext_stmt",
        param_format_li: &[],
        param_val_li: no_param,
        result_format_li: &[],
      })
      .await
      .expect("bind extended portal");

    let err = sess
      .execute_simple("DEALLOCATE ext_stmt", budget, &token)
      .await
      .expect_err("SQL DEALLOCATE must not see protocol statements");
    assert_eq!(err.sqlstate, "26000");
    assert!(sess.plan.prepared.contains_key("ext_stmt"));
    assert!(sess.plan.portal.contains_key("ext_portal"));
    sess
      .execute_portal("ext_portal", 0, budget, &token)
      .await
      .expect("protocol portal survives DEALLOCATE");

    sess
      .execute_simple("PREPARE sql_stmt AS SELECT 2", budget, &token)
      .await
      .expect("prepare sql statement");
    sess
      .bind(BindReq {
        portal: "sql_portal",
        stmt: "sql_stmt",
        param_format_li: &[],
        param_val_li: no_param,
        result_format_li: &[],
      })
      .await
      .expect("bind sql portal");
    sess
      .execute_simple("DEALLOCATE sql_stmt", budget, &token)
      .await
      .expect("deallocate sql statement");
    assert!(!sess.plan.prepared.contains_key("sql_stmt"));
    assert!(!sess.plan.portal.contains_key("sql_portal"));
  });
}
