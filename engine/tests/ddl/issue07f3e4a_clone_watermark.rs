//! Template cloning must never lower a durable sequence watermark.

use std::rc::Rc;

use anydb_autoid::AutoIdKey;
use anydb_base::{DatabaseId, OrgId, SchemaId, TimeoutBudget, TimeoutCeiling};
use anydb_catalog::autoid_key;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, auth::try_auth_lookup};
use anydb_spi_kv::KvStore;
use hio::MockRuntime;
use pl_sql::{cell_str, exec_all};
use support::SimEngine;

use crate::{probe_store, statement as pl_sql, support};

type TestResult = Result<(), String>;

/// Reads one durable `SYS_AUTOID` watermark without advancing it.
async fn watermark(engine: &EngineCtx<ScopedMemKvStore>, key: AutoIdKey) -> Result<i64, String> {
  let kv = engine.kv_backend();
  let raw_key = autoid_key(
    key.org_id(),
    key.db_id(),
    key.kind(),
    key.object_id(),
    key.sub_id(),
  );
  let value = kv
    .get(&raw_key, None, None)
    .await
    .map_err(|e| e.to_string())?;
  value
    .as_deref()
    .and_then(|raw| raw.try_into().ok().map(i64::from_be_bytes))
    .ok_or_else(|| String::from("missing durable watermark"))
}

fn independent_key(
  engine: &EngineCtx<ScopedMemKvStore>,
  org: OrgId,
  db: DatabaseId,
  name: &str,
) -> Result<AutoIdKey, String> {
  let pg_oid = engine
    .probe()
    .dir
    .borrow()
    .sequence_in(org, db, SchemaId::new(1), name)
    .ok_or_else(|| format!("sequence {name} is not resident"))?
    .meta
    .pg_oid
    .get();
  Ok(AutoIdKey::column(org.get(), db.get(), 0, pg_oid))
}

#[test]
fn hot_core_clone_keeps_the_source_durable_watermark() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let node_a = Rc::new(support::mock_engine(&cfg).map_err(|e| e.to_string())?);
    let (org, site0, role) = node_a
      .seed(
        "rev07f3e4a_hot",
        "site0",
        "admin",
        TimeoutCeiling::default(),
      )
      .await
      .map_err(|e| e.to_string())?;
    let tpl = node_a
      .create_database(OrgId::new(org.tenant_id), "tpl_hot", role.role_id)
      .await
      .map_err(|e| e.to_string())?;
    let tpl_id = tpl.db_id;
    let mut tpl_sess = EmbedSqlSession::new(
      Rc::clone(&node_a),
      try_auth_lookup(org.clone(), tpl.clone(), role.clone())
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    exec_all(&mut tpl_sess, "CREATE SEQUENCE hot_seq").await?;
    assert_eq!(
      cell_str(&mut tpl_sess, "SELECT nextval('hot_seq')")
        .await?
        .as_deref(),
      Some("1")
    );

    // A sibling core advances the shared durable watermark above this core's
    // `current_val`; the cloning core must take the maximum of both.
    let node_b = Rc::new(node_a.clone_core(&cfg).map_err(|e| e.to_string())?);
    let mut b_sess = EmbedSqlSession::new(
      node_b,
      try_auth_lookup(org.clone(), tpl.clone(), role.clone())
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    let from_b: i64 = cell_str(&mut b_sess, "SELECT nextval('hot_seq')")
      .await?
      .ok_or("missing peer nextval")?
      .parse()
      .map_err(|e| format!("bad peer nextval: {e}"))?;
    assert!(from_b > 1);

    let key = independent_key(&node_a, OrgId::new(org.tenant_id), tpl_id, "hot_seq")?;
    let source_wm = watermark(&node_a, key).await?;
    assert!(source_wm >= from_b);

    let mut a_sess = EmbedSqlSession::new(
      Rc::clone(&node_a),
      try_auth_lookup(org.clone(), site0, role.clone())
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    exec_all(&mut a_sess, "CREATE DATABASE dst_hot TEMPLATE tpl_hot").await?;
    let dst = node_a
      .probe()
      .kv
      .list_database_li(OrgId::new(org.tenant_id), TimeoutBudget::empty())
      .await
      .map_err(|e| e.to_string())?
      .into_iter()
      .find(|db| db.name.as_str() == "dst_hot")
      .ok_or("missing cloned dst_hot")?;
    let mut dst_sess = EmbedSqlSession::new(
      Rc::clone(&node_a),
      try_auth_lookup(org, dst, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    let from_dst: i64 = cell_str(&mut dst_sess, "SELECT nextval('hot_seq')")
      .await?
      .ok_or("missing cloned nextval")?
      .parse()
      .map_err(|e| format!("bad cloned nextval: {e}"))?;
    assert!(
      from_dst > source_wm,
      "cloned sequence {from_dst} did not clear the source watermark {source_wm}"
    );
    Ok(())
  })
}

#[test]
fn hot_core_serial_clone_keeps_the_identity_watermark() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let node_a = Rc::new(support::mock_engine(&cfg).map_err(|e| e.to_string())?);
    let (org, site0, role) = node_a
      .seed(
        "rev07f3e4a_ser",
        "site0",
        "admin",
        TimeoutCeiling::default(),
      )
      .await
      .map_err(|e| e.to_string())?;
    let tpl = node_a
      .create_database(OrgId::new(org.tenant_id), "tpl_ser", role.role_id)
      .await
      .map_err(|e| e.to_string())?;
    let tpl_id = tpl.db_id;
    let mut tpl_sess = EmbedSqlSession::new(
      Rc::clone(&node_a),
      try_auth_lookup(org.clone(), tpl.clone(), role.clone())
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    exec_all(
      &mut tpl_sess,
      "CREATE TABLE hot_ser (id int8 GENERATED ALWAYS AS IDENTITY PRIMARY KEY, v int4);\
       INSERT INTO hot_ser (v) VALUES (1), (2);\
       SELECT nextval('hot_ser_id_seq');",
    )
    .await?;

    let node_b = Rc::new(node_a.clone_core(&cfg).map_err(|e| e.to_string())?);
    let mut b_sess = EmbedSqlSession::new(
      node_b,
      try_auth_lookup(org.clone(), tpl.clone(), role.clone())
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    exec_all(&mut b_sess, "INSERT INTO hot_ser (v) VALUES (3), (4), (5);").await?;

    // An identity sequence shares the owning column key, so the durable row
    // uses the table component of the owning column.
    let (table, col_id) = {
      let dir = node_a.probe().dir.borrow();
      let entry = dir
        .sequence_in(
          OrgId::new(org.tenant_id),
          tpl_id,
          SchemaId::new(1),
          "hot_ser_id_seq",
        )
        .cloned()
        .ok_or("hot_ser_id_seq is not resident")?;
      assert!(
        entry.binds_column_auto_id,
        "an identity sequence must bind the column allocator"
      );
      let (table_id, col_id) = entry.owned_by.ok_or("identity sequence lost its owner")?;
      let table = dir
        .table_by_id(OrgId::new(org.tenant_id), tpl_id, table_id)
        .cloned()
        .ok_or("owning table of hot_ser_id_seq is not resident")?;
      (table, col_id)
    };
    let column_key = AutoIdKey::column(
      org.tenant_id,
      tpl_id.get(),
      table.meta.table_id.get(),
      col_id.get(),
    );
    let source_wm = watermark(&node_a, column_key).await?;

    let mut a_sess = EmbedSqlSession::new(
      Rc::clone(&node_a),
      try_auth_lookup(org.clone(), site0, role.clone())
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    exec_all(&mut a_sess, "CREATE DATABASE dst_ser TEMPLATE tpl_ser").await?;
    let dst = node_a
      .probe()
      .kv
      .list_database_li(OrgId::new(org.tenant_id), TimeoutBudget::empty())
      .await
      .map_err(|e| e.to_string())?
      .into_iter()
      .find(|db| db.name.as_str() == "dst_ser")
      .ok_or("missing cloned dst_ser")?;
    let mut dst_sess = EmbedSqlSession::new(
      Rc::clone(&node_a),
      try_auth_lookup(org, dst, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    let cloned_id: i64 = cell_str(
      &mut dst_sess,
      "INSERT INTO hot_ser (v) VALUES (6) RETURNING id",
    )
    .await?
    .ok_or("missing cloned serial id")?
    .parse()
    .map_err(|e| format!("bad cloned serial id: {e}"))?;
    assert!(
      cloned_id > source_wm,
      "cloned serial {cloned_id} did not clear the column watermark {source_wm}"
    );
    Ok(())
  })
}

#[test]
fn cold_core_clone_inherits_the_durable_watermark() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let node_a = Rc::new(support::mock_engine(&cfg).map_err(|e| e.to_string())?);
    let (org, site0, role) = node_a
      .seed(
        "rev07f3e4a_cold",
        "site0",
        "admin",
        TimeoutCeiling::default(),
      )
      .await
      .map_err(|e| e.to_string())?;
    let tpl = node_a
      .create_database(OrgId::new(org.tenant_id), "tpl_cold", role.role_id)
      .await
      .map_err(|e| e.to_string())?;
    let tpl_id = tpl.db_id;
    let mut tpl_sess = EmbedSqlSession::new(
      Rc::clone(&node_a),
      try_auth_lookup(org.clone(), tpl.clone(), role.clone())
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    exec_all(&mut tpl_sess, "CREATE SEQUENCE cold_seq").await?;
    assert_eq!(
      cell_str(&mut tpl_sess, "SELECT nextval('cold_seq')")
        .await?
        .as_deref(),
      Some("1")
    );
    let key = independent_key(&node_a, OrgId::new(org.tenant_id), tpl_id, "cold_seq")?;
    let source_wm = watermark(&node_a, key).await?;

    // A fresh core never observed the source `nextval`, so its `called` flag is
    // still false and the durable watermark is the only cold-start ceiling.
    let node_c = Rc::new(node_a.clone_core(&cfg).map_err(|e| e.to_string())?);
    let mut c_sess = EmbedSqlSession::new(
      Rc::clone(&node_c),
      try_auth_lookup(org.clone(), site0, role.clone())
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    exec_all(&mut c_sess, "CREATE DATABASE dst_cold TEMPLATE tpl_cold").await?;
    let dst = node_c
      .probe()
      .kv
      .list_database_li(OrgId::new(org.tenant_id), TimeoutBudget::empty())
      .await
      .map_err(|e| e.to_string())?
      .into_iter()
      .find(|db| db.name.as_str() == "dst_cold")
      .ok_or("missing cloned dst_cold")?;
    let mut dst_sess = EmbedSqlSession::new(
      node_c,
      try_auth_lookup(org, dst, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    let from_dst: i64 = cell_str(&mut dst_sess, "SELECT nextval('cold_seq')")
      .await?
      .ok_or("missing cold cloned nextval")?
      .parse()
      .map_err(|e| format!("bad cold cloned nextval: {e}"))?;
    assert!(
      from_dst > source_wm,
      "cold cloned sequence {from_dst} did not clear the watermark {source_wm}"
    );
    Ok(())
  })
}

#[test]
fn clone_multi_table_uses_bounded_paged_scan() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let cluster = MockKvCluster::new();
    let codec = support::resolve_keyspace(&cluster, &cfg).map_err(|e| e.to_string())?;
    let (store, metric) = probe_store::ProbeStore::new(cluster.scoped(codec.clone()));
    let node = Rc::new(
      EngineCtx::from_backend_with_keyspace(store, codec, &cfg).map_err(|e| e.to_string())?,
    );
    let (org, site0, role) = node
      .seed("pg3_03_paged", "site0", "admin", TimeoutCeiling::default())
      .await
      .map_err(|e| e.to_string())?;
    let tpl = node
      .create_database(OrgId::new(org.tenant_id), "tpl_paged", role.role_id)
      .await
      .map_err(|e| e.to_string())?;
    let tpl_auth = try_auth_lookup(org.clone(), tpl, role.clone())
      .map_err(|e| e.to_string())?
      .identity;
    let mut tpl_sess = EmbedSqlSession::new(Rc::clone(&node), tpl_auth);
    exec_all(
      &mut tpl_sess,
      "CREATE TABLE big_a (id int4 PRIMARY KEY, pad text);\
       CREATE TABLE big_b (id int4 PRIMARY KEY, tag text);\
       INSERT INTO big_a SELECT g, repeat('x', 220) FROM generate_series(1, 1500) g;\
       INSERT INTO big_b SELECT g, 'ok' FROM generate_series(1, 50) g;",
    )
    .await?;

    metric.reset();
    let admin_auth = try_auth_lookup(org.clone(), site0, role.clone())
      .map_err(|e| e.to_string())?
      .identity;
    let mut admin_sess = EmbedSqlSession::new(Rc::clone(&node), admin_auth);
    exec_all(
      &mut admin_sess,
      "CREATE DATABASE dst_paged TEMPLATE tpl_paged",
    )
    .await?;
    let clone_limits = metric.base_scan_limit_li.borrow().clone();
    assert!(
      clone_limits.len() >= 2,
      "expected paged table scan during template clone, got {clone_limits:?}"
    );
    assert!(
      clone_limits.iter().all(|&lim| lim <= 1024),
      "template clone emitted unbounded scan limit in {clone_limits:?}"
    );

    let dst = node
      .probe()
      .kv
      .list_database_li(OrgId::new(org.tenant_id), TimeoutBudget::empty())
      .await
      .map_err(|e| e.to_string())?
      .into_iter()
      .find(|db| db.name.as_str() == "dst_paged")
      .ok_or("missing cloned dst_paged")?;
    let dst_auth = try_auth_lookup(org, dst, role)
      .map_err(|e| e.to_string())?
      .identity;
    let mut dst_sess = EmbedSqlSession::new(node, dst_auth);
    assert_eq!(
      cell_str(&mut dst_sess, "SELECT count(*) FROM big_a")
        .await?
        .as_deref(),
      Some("1500")
    );
    assert_eq!(
      cell_str(&mut dst_sess, "SELECT sum(id) FROM big_a")
        .await?
        .as_deref(),
      Some("1125750")
    );
    assert_eq!(
      cell_str(&mut dst_sess, "SELECT count(*) FROM big_b")
        .await?
        .as_deref(),
      Some("50")
    );
    assert_eq!(
      cell_str(&mut tpl_sess, "SELECT count(*) FROM big_a")
        .await?
        .as_deref(),
      Some("1500")
    );
    Ok(())
  })
}
