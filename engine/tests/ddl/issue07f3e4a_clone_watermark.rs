//! Template cloning must never lower a durable sequence watermark.

use std::{rc::Rc, time::Instant};

use anydb_autoid::AutoIdKey;
use anydb_base::{DatabaseId, OrgId, SchemaId, TimeoutBudget, TimeoutCeiling};
use anydb_catalog::autoid_key;
use anydb_kv::{GetReq, KvClient, ReadMode};
use anydb_kv_mock::MockTiKvClient;
use anydb_pg_engine::{EmbedSqlSession, EngineCtx, auth::auth_lookup};
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use pl_sql::{cell_str, exec_all};
use support::SimEngine;

use crate::{statement as pl_sql, support};

type TestResult = Result<(), String>;

/// Reads one durable `SYS_AUTOID` watermark without advancing it.
async fn watermark(engine: &EngineCtx<MockTiKvClient>, key: AutoIdKey) -> Result<i64, String> {
  let kv = engine.kv_backend();
  let ts = kv.tso().await.map_err(|e| e.to_string())?;
  let value_li = kv
    .get(GetReq {
      key_li: vec![autoid_key(
        key.org_id(),
        key.db_id(),
        key.kind(),
        key.object_id(),
        key.sub_id(),
      )],
      ts,
      mode: ReadMode::Leader,
      budget: TimeoutBudget::empty(),
      now: Instant::now(),
      request_source: Some("rev07f3e4a_clone".into()),
    })
    .await
    .map_err(|e| e.to_string())?;
  value_li
    .first()
    .and_then(|value| value.as_deref())
    .and_then(|raw| raw.try_into().ok().map(i64::from_be_bytes))
    .ok_or_else(|| String::from("missing durable watermark"))
}

fn independent_key(
  engine: &EngineCtx<MockTiKvClient>,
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
      .create_database(org.org_id, "tpl_hot", role.role_id)
      .await
      .map_err(|e| e.to_string())?;
    let tpl_id = tpl.db_id;
    let mut tpl_sess = EmbedSqlSession::new(
      Rc::clone(&node_a),
      auth_lookup(org.clone(), tpl.clone(), role.clone()).identity,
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
      auth_lookup(org.clone(), tpl.clone(), role.clone()).identity,
    );
    let from_b: i64 = cell_str(&mut b_sess, "SELECT nextval('hot_seq')")
      .await?
      .ok_or("missing peer nextval")?
      .parse()
      .map_err(|e| format!("bad peer nextval: {e}"))?;
    assert!(from_b > 1);

    let key = independent_key(&node_a, org.org_id, tpl_id, "hot_seq")?;
    let source_wm = watermark(&node_a, key).await?;
    assert!(source_wm >= from_b);

    let mut a_sess = EmbedSqlSession::new(
      Rc::clone(&node_a),
      auth_lookup(org.clone(), site0, role.clone()).identity,
    );
    exec_all(&mut a_sess, "CREATE DATABASE dst_hot TEMPLATE tpl_hot").await?;
    let dst = node_a
      .probe()
      .kv
      .list_database_li(org.org_id, TimeoutBudget::empty())
      .await
      .map_err(|e| e.to_string())?
      .into_iter()
      .find(|db| db.name.as_str() == "dst_hot")
      .ok_or("missing cloned dst_hot")?;
    let mut dst_sess =
      EmbedSqlSession::new(Rc::clone(&node_a), auth_lookup(org, dst, role).identity);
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
      .create_database(org.org_id, "tpl_ser", role.role_id)
      .await
      .map_err(|e| e.to_string())?;
    let tpl_id = tpl.db_id;
    let mut tpl_sess = EmbedSqlSession::new(
      Rc::clone(&node_a),
      auth_lookup(org.clone(), tpl.clone(), role.clone()).identity,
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
      auth_lookup(org.clone(), tpl.clone(), role.clone()).identity,
    );
    exec_all(&mut b_sess, "INSERT INTO hot_ser (v) VALUES (3), (4), (5);").await?;

    // An identity sequence shares the owning column key, so the durable row
    // uses the table component of the owning column.
    let (table, col_id) = {
      let dir = node_a.probe().dir.borrow();
      let entry = dir
        .sequence_in(org.org_id, tpl_id, SchemaId::new(1), "hot_ser_id_seq")
        .cloned()
        .ok_or("hot_ser_id_seq is not resident")?;
      assert!(
        entry.binds_column_auto_id,
        "an identity sequence must bind the column allocator"
      );
      let (table_id, col_id) = entry.owned_by.ok_or("identity sequence lost its owner")?;
      let table = dir
        .table_by_id(org.org_id, tpl_id, table_id)
        .cloned()
        .ok_or("owning table of hot_ser_id_seq is not resident")?;
      (table, col_id)
    };
    let column_key = AutoIdKey::column(
      org.org_id.get(),
      tpl_id.get(),
      table.meta.table_id.get(),
      col_id.get(),
    );
    let source_wm = watermark(&node_a, column_key).await?;

    let mut a_sess = EmbedSqlSession::new(
      Rc::clone(&node_a),
      auth_lookup(org.clone(), site0, role.clone()).identity,
    );
    exec_all(&mut a_sess, "CREATE DATABASE dst_ser TEMPLATE tpl_ser").await?;
    let dst = node_a
      .probe()
      .kv
      .list_database_li(org.org_id, TimeoutBudget::empty())
      .await
      .map_err(|e| e.to_string())?
      .into_iter()
      .find(|db| db.name.as_str() == "dst_ser")
      .ok_or("missing cloned dst_ser")?;
    let mut dst_sess =
      EmbedSqlSession::new(Rc::clone(&node_a), auth_lookup(org, dst, role).identity);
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
      .create_database(org.org_id, "tpl_cold", role.role_id)
      .await
      .map_err(|e| e.to_string())?;
    let tpl_id = tpl.db_id;
    let mut tpl_sess = EmbedSqlSession::new(
      Rc::clone(&node_a),
      auth_lookup(org.clone(), tpl.clone(), role.clone()).identity,
    );
    exec_all(&mut tpl_sess, "CREATE SEQUENCE cold_seq").await?;
    assert_eq!(
      cell_str(&mut tpl_sess, "SELECT nextval('cold_seq')")
        .await?
        .as_deref(),
      Some("1")
    );
    let key = independent_key(&node_a, org.org_id, tpl_id, "cold_seq")?;
    let source_wm = watermark(&node_a, key).await?;

    // A fresh core never observed the source `nextval`, so its `called` flag is
    // still false and the durable watermark is the only cold-start ceiling.
    let node_c = Rc::new(node_a.clone_core(&cfg).map_err(|e| e.to_string())?);
    let mut c_sess = EmbedSqlSession::new(
      Rc::clone(&node_c),
      auth_lookup(org.clone(), site0, role.clone()).identity,
    );
    exec_all(&mut c_sess, "CREATE DATABASE dst_cold TEMPLATE tpl_cold").await?;
    let dst = node_c
      .probe()
      .kv
      .list_database_li(org.org_id, TimeoutBudget::empty())
      .await
      .map_err(|e| e.to_string())?
      .into_iter()
      .find(|db| db.name.as_str() == "dst_cold")
      .ok_or("missing cloned dst_cold")?;
    let mut dst_sess = EmbedSqlSession::new(node_c, auth_lookup(org, dst, role).identity);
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
