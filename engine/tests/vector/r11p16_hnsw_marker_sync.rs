//! r11p16 HNSW recovery sync-marker coverage.

use std::{error, rc::Rc};

use anydb_base::{DatabaseId, OrgId, TimeoutCeiling};
use anydb_index::{HANDLE_TAG, Handle, KvHnsw, REVERSE_TAG, decode_vector};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, auth::try_auth_lookup};
use anydb_spi_kv::{KeyRange, KvStore};
use anydb_spi_type::KeyspaceCodec;
use hio::MockRuntime;
use hnsw::{run_sql, scalar_text};
use mapping::{index_spec, raw_delete_li, raw_put_li};
use ordkey::{encode_i64_arr, prefix_end};
use worker::on_worker;

use crate::{hnsw, mapping, support, worker};

type TestResult = Result<(), Box<dyn error::Error>>;
type TestError = Box<dyn error::Error>;
type RawRow = (Vec<u8>, Vec<u8>);
type HandleMapping = (u8, Vec<u8>);

/// Engine, session and KV probe handles of one isolated database.
struct Fx {
  engine: Rc<support::MockEngine>,
  cluster: MockKvCluster,
  codec: KeyspaceCodec,
  session: EmbedSqlSession<ScopedMemKvStore>,
  org_id: OrgId,
  db_id: DatabaseId,
}

async fn fixture(tag: &str) -> Result<Fx, TestError> {
  let cfg = AnyDbConfig::default();
  let (engine, cluster) = support::engine_parts(&cfg).map_err(|err| err.to_string())?;
  let engine = Rc::new(engine);
  let (org, database, role) = engine
    .seed(
      tag,
      &format!("{tag}_db"),
      &format!("{tag}_user"),
      TimeoutCeiling::default(),
    )
    .await
    .map_err(|err| err.to_string())?;
  let org_id = OrgId::new(org.tenant_id);
  let db_id = database.db_id;
  let auth = try_auth_lookup(org, database, role)
    .expect("auth lookup requires non-zero tenant and role ids")
    .identity;
  let codec = support::resolve_keyspace(&cluster, &cfg).map_err(|err| err.to_string())?;
  let session = EmbedSqlSession::new(Rc::clone(&engine), auth);
  Ok(Fx {
    engine,
    cluster,
    codec,
    session,
    org_id,
    db_id,
  })
}

/// Key of one pending sync marker.
fn marker_key(
  org_id: OrgId,
  db_id: DatabaseId,
  table_id: u64,
  index_id: u64,
  handle: &Handle,
) -> Vec<u8> {
  let space = match handle {
    Handle::Int(_) => 0_u8,
    Handle::Common(_) => 1_u8,
  };
  anydb_catalog::hnsw_intent_key(
    org_id.get(),
    db_id.get(),
    table_id,
    index_id,
    space,
    &handle.encode_handle(),
  )
}

/// Every marker row of one database.
async fn marker_li(fx: &Fx) -> Result<Vec<RawRow>, TestError> {
  let begin = anydb_catalog::hnsw_intent_db_prefix(fx.org_id.get(), fx.db_id.get());
  let end = prefix_end(&begin).ok_or("marker prefix has no successor")?;
  Ok(
    fx.engine
      .kv_backend()
      .scan(&KeyRange::forward(begin, end, 100_000), None, None)
      .await
      .map_err(|err| err.to_string())?
      .into_iter()
      .map(|pair| (pair.key, pair.val))
      .collect(),
  )
}

/// Reads one raw row inside the test cluster.
async fn raw_value(fx: &Fx, key: &[u8]) -> Result<Option<Vec<u8>>, TestError> {
  fx.engine
    .kv_backend()
    .get(key, None, None)
    .await
    .map_err(|err| -> TestError { err.to_string().into() })
}

/// Deletes every graph row under `prefix`.
async fn clear_prefix(fx: &Fx, prefix: &[u8]) -> Result<(), TestError> {
  let end = prefix_end(prefix).ok_or("prefix has no successor")?;
  let key_li = fx
    .engine
    .kv_backend()
    .scan(
      &KeyRange::forward(prefix.to_vec(), end, 100_000),
      None,
      None,
    )
    .await
    .map_err(|err| -> TestError { err.to_string().into() })?
    .into_iter()
    .map(|pair| pair.key)
    .collect::<Vec<_>>();
  raw_delete_li(&fx.cluster, &fx.codec, &key_li).await
}

/// Stored vector of one graph node.
async fn node_vector(fx: &Fx, spec: &KvHnsw, node: u64) -> Result<Option<Vec<f32>>, TestError> {
  raw_value(fx, &spec.vector_key(node)?)
    .await?
    .map(|raw| decode_vector(&raw).map_err(|err| -> TestError { err.to_string().into() }))
    .transpose()
}

/// Forward handle mapping of one node: `(space, handle bytes)`.
async fn forward_mapping(
  fx: &Fx,
  spec: &KvHnsw,
  node: u64,
) -> Result<Option<HandleMapping>, TestError> {
  let mut key = spec.base_prefix()?;
  key.push(HANDLE_TAG);
  key.extend_from_slice(&node.to_be_bytes());
  let Some(raw) = raw_value(fx, &key).await? else {
    return Ok(None);
  };
  let (&space, handle) = raw.split_first().ok_or("mapping row has no space byte")?;
  Ok(Some((space, handle.to_vec())))
}

/// Reverse mapping node of one handle.
async fn reverse_node(
  fx: &Fx,
  spec: &KvHnsw,
  space: u8,
  handle: &[u8],
) -> Result<Option<u64>, TestError> {
  let mut key = spec.base_prefix()?;
  key.push(REVERSE_TAG);
  key.push(space);
  key.extend_from_slice(handle);
  let Some(raw) = raw_value(fx, &key).await? else {
    return Ok(None);
  };
  Ok(Some(u64::from_be_bytes(
    raw
      .as_slice()
      .try_into()
      .map_err(|_| "reverse node width")?,
  )))
}

/// Parsed vector text of one SQL row.
async fn main_row_vector(fx: &mut Fx, id: i64) -> Result<Vec<f32>, TestError> {
  let text = scalar_text(
    &mut fx.session,
    &format!("SELECT emb FROM t WHERE id = {id}"),
  )
  .await?;
  let inner = text
    .trim()
    .strip_prefix('[')
    .and_then(|rest| rest.strip_suffix(']'))
    .unwrap_or(text.trim());
  inner
    .split(',')
    .map(|part| {
      part
        .trim()
        .parse::<f32>()
        .map_err(|err| -> TestError { err.into() })
    })
    .collect()
}

/// Creates the shared marker-enabled table and vector index.
async fn setup_table(fx: &mut Fx) -> Result<KvHnsw, TestError> {
  run_sql(&mut fx.session, "CREATE EXTENSION IF NOT EXISTS vector").await?;
  run_sql(
    &mut fx.session,
    "CREATE TABLE t (id int PRIMARY KEY, emb vector(3))",
  )
  .await?;
  run_sql(
    &mut fx.session,
    "CREATE INDEX t_hnsw ON t USING hnsw (emb vector_l2_ops)",
  )
  .await?;
  index_spec(&mut fx.session, "t", "t_hnsw", "i").await
}

/// Resident logical table id of `t`.
fn table_id(fx: &Fx) -> Result<u64, TestError> {
  Ok(
    fx.engine
      .probe()
      .dir
      .borrow()
      .table(fx.org_id, fx.db_id, "t")
      .ok_or("table t is not resident")?
      .meta
      .table_id
      .get(),
  )
}

#[test]
fn old_marker_replays_current_main_row_across_two_cold_loads() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let mut fx = fixture("r11p16a").await?;
      let spec = setup_table(&mut fx).await?;
      run_sql(&mut fx.session, "INSERT INTO t VALUES (1, '[1,0,0]')").await?;
      run_sql(&mut fx.session, "UPDATE t SET emb = '[0,1,0]' WHERE id = 1").await?;
      let table_id = table_id(&fx)?;
      let marker = marker_key(
        fx.org_id,
        fx.db_id,
        table_id,
        spec.index_id.get(),
        &Handle::Int(1),
      );
      raw_put_li(
        &fx.cluster,
        &fx.codec,
        vec![(marker, 777_u64.to_be_bytes().to_vec())],
      )
      .await?;
      for _ in 0..2 {
        fx.engine.mark_db_stale(fx.org_id, fx.db_id, 0, None);
        run_sql(&mut fx.session, "SELECT count(*) FROM t").await?;
        assert!(
          marker_li(&fx).await?.is_empty(),
          "a synchronized marker is retired from storage"
        );
        assert_eq!(node_vector(&fx, &spec, 1).await?, Some(vec![0.0, 1.0, 0.0]));
        let raw = Handle::Int(1).encode_handle();
        assert_eq!(
          forward_mapping(&fx, &spec, 1).await?,
          Some((0, raw.clone()))
        );
        assert_eq!(reverse_node(&fx, &spec, 0, &raw).await?, Some(1));
        assert_eq!(main_row_vector(&mut fx, 1).await?, vec![0.0, 1.0, 0.0]);
      }
      Ok::<(), TestError>(())
    })
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn replay_of_deleted_row_keeps_graph_clean() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let mut fx = fixture("r11p16b").await?;
      let spec = setup_table(&mut fx).await?;
      run_sql(&mut fx.session, "INSERT INTO t VALUES (1, '[1,0,0]')").await?;
      run_sql(&mut fx.session, "DELETE FROM t WHERE id = 1").await?;
      let table_id = table_id(&fx)?;
      let marker = marker_key(
        fx.org_id,
        fx.db_id,
        table_id,
        spec.index_id.get(),
        &Handle::Int(1),
      );
      raw_put_li(
        &fx.cluster,
        &fx.codec,
        vec![(marker, 888_u64.to_be_bytes().to_vec())],
      )
      .await?;
      fx.engine.mark_db_stale(fx.org_id, fx.db_id, 0, None);
      run_sql(&mut fx.session, "SELECT count(*) FROM t").await?;
      assert!(marker_li(&fx).await?.is_empty());
      for key in [spec.vector_key(1)?, spec.delta_key(1)?] {
        assert_eq!(raw_value(&fx, &key).await?, None);
      }
      if let Some(raw) = raw_value(&fx, &spec.adjacency_key(1)?).await? {
        assert!(anydb_index::decode_node_layers(&raw)?.tombstone);
      }
      Ok::<(), TestError>(())
    })
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn primary_key_change_removes_old_handle() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let mut fx = fixture("r11p16c").await?;
      let spec = setup_table(&mut fx).await?;
      run_sql(&mut fx.session, "INSERT INTO t VALUES (1, '[1,0,0]')").await?;
      run_sql(&mut fx.session, "UPDATE t SET id = 2 WHERE id = 1").await?;
      assert_eq!(node_vector(&fx, &spec, 1).await?, None);
      assert_eq!(forward_mapping(&fx, &spec, 1).await?, None);
      assert_eq!(
        reverse_node(&fx, &spec, 0, &Handle::Int(1).encode_handle()).await?,
        None,
        "the old handle node must leave the graph"
      );
      assert_eq!(node_vector(&fx, &spec, 2).await?, Some(vec![1.0, 0.0, 0.0]));
      let raw2 = Handle::Int(2).encode_handle();
      assert_eq!(
        forward_mapping(&fx, &spec, 2).await?,
        Some((0, raw2.clone()))
      );
      assert_eq!(reverse_node(&fx, &spec, 0, &raw2).await?, Some(2));
      Ok::<(), TestError>(())
    })
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn same_name_index_rebuild_drops_old_generation_marker() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let mut fx = fixture("r11p16d").await?;
      run_sql(&mut fx.session, "CREATE EXTENSION IF NOT EXISTS vector").await?;
      run_sql(
        &mut fx.session,
        "CREATE TABLE t (id int PRIMARY KEY, emb vector(3))",
      )
      .await?;
      run_sql(
        &mut fx.session,
        "CREATE INDEX t_hnsw ON t USING hnsw (emb vector_l2_ops)",
      )
      .await?;
      let old = index_spec(&mut fx.session, "t", "t_hnsw", "i").await?;
      run_sql(&mut fx.session, "DROP INDEX t_hnsw").await?;
      run_sql(
        &mut fx.session,
        "CREATE INDEX t_hnsw ON t USING hnsw (emb vector_l2_ops)",
      )
      .await?;
      let new = index_spec(&mut fx.session, "t", "t_hnsw", "i").await?;
      assert_ne!(
        old.index_id, new.index_id,
        "a rebuilt index owns a new generation"
      );
      let table_id = table_id(&fx)?;
      let marker = marker_key(
        fx.org_id,
        fx.db_id,
        table_id,
        old.index_id.get(),
        &Handle::Int(77),
      );
      raw_put_li(
        &fx.cluster,
        &fx.codec,
        vec![(marker, 999_u64.to_be_bytes().to_vec())],
      )
      .await?;
      fx.engine.mark_db_stale(fx.org_id, fx.db_id, 0, None);
      run_sql(&mut fx.session, "SELECT count(*) FROM t").await?;
      assert!(
        marker_li(&fx).await?.is_empty(),
        "the old generation marker is dropped"
      );
      assert_eq!(node_vector(&fx, &new, 77).await?, None);
      Ok::<(), TestError>(())
    })
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn retirement_failure_keeps_marker_until_next_recovery() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let mut fx = fixture("r11p16e").await?;
      let spec = setup_table(&mut fx).await?;
      run_sql(&mut fx.session, "INSERT INTO t VALUES (1, '[1,0,0]')").await?;
      // Empty the graph so recovery has to rebuild the node from the main row.
      clear_prefix(&fx, &spec.base_prefix()?).await?;
      let table_id = table_id(&fx)?;
      let marker = marker_key(
        fx.org_id,
        fx.db_id,
        table_id,
        spec.index_id.get(),
        &Handle::Int(1),
      );
      raw_put_li(
        &fx.cluster,
        &fx.codec,
        vec![(marker.clone(), 555_u64.to_be_bytes().to_vec())],
      )
      .await?;
      // Forge a conflicting forward mapping for node 1 so binding fails.
      let mut forged_key = spec.base_prefix()?;
      forged_key.push(HANDLE_TAG);
      forged_key.extend_from_slice(&1_u64.to_be_bytes());
      let mut forged_value = vec![0_u8];
      forged_value.extend_from_slice(&encode_i64_arr(999));
      raw_put_li(
        &fx.cluster,
        &fx.codec,
        vec![(forged_key.clone(), forged_value)],
      )
      .await?;
      fx.engine.mark_db_stale(fx.org_id, fx.db_id, 0, None);
      run_sql(&mut fx.session, "SELECT count(*) FROM t").await?;
      assert_eq!(
        marker_li(&fx).await?.len(),
        1,
        "a failed sync keeps its marker"
      );
      assert_eq!(node_vector(&fx, &spec, 1).await?, None);
      raw_delete_li(&fx.cluster, &fx.codec, &[forged_key]).await?;
      fx.engine.mark_db_stale(fx.org_id, fx.db_id, 0, None);
      run_sql(&mut fx.session, "SELECT count(*) FROM t").await?;
      assert!(
        marker_li(&fx).await?.is_empty(),
        "the retried sync retires its marker"
      );
      assert_eq!(node_vector(&fx, &spec, 1).await?, Some(vec![1.0, 0.0, 0.0]));
      Ok::<(), TestError>(())
    })
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn marker_scan_rejects_legacy_intent_layout() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let mut fx = fixture("r11p16f").await?;
      let _ = setup_table(&mut fx).await?;
      let legacy =
        anydb_catalog::hnsw_intent_key(fx.org_id.get(), fx.db_id.get(), 1, 2, 0, &[3; 8]);
      // Rewrite the tail into the legacy `(start_ts, seq)` two-field shape.
      let db_prefix = anydb_catalog::hnsw_intent_db_prefix(fx.org_id.get(), fx.db_id.get());
      let mut legacy_key = db_prefix;
      legacy_key.extend_from_slice(&777_u64.to_be_bytes());
      legacy_key.extend_from_slice(&0_u64.to_be_bytes());
      assert_ne!(legacy, legacy_key);
      raw_put_li(
        &fx.cluster,
        &fx.codec,
        vec![(legacy_key, vec![2_u8, 1_u8, 3])],
      )
      .await?;
      fx.engine.mark_db_stale(fx.org_id, fx.db_id, 0, None);
      run_sql(&mut fx.session, "SELECT count(*) FROM t").await?;
      assert_eq!(
        marker_li(&fx).await?.len(),
        1,
        "a legacy intent row is rejected and preserved"
      );
      Ok::<(), TestError>(())
    })
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}
