//! r4c3b2b production wiring: every HNSW graph write allocates its node
//! through the persisted handle mapping, a materialized-view refresh leaves a
//! mapping row per staged row, and a replayed intent keeps its binding while a
//! stale intent layout is rejected.
//!
//! The vector type and the HNSW access method come from the `vector`
//! extension, so the suite shares the `pgvector` feature gate of the other
//! HNSW sessions.

use std::{error, rc::Rc};

use anydb_base::{IndexId, TimeoutBudget, TimeoutCeiling, unbiject64};
use anydb_index::{
  HANDLE_TAG, Handle, KvHnsw, KvHnswIndex, VectorMetric, decode_vector, hnsw_node_id,
};
use anydb_kv::KeyspaceCodec;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_pg_engine::{EmbedSqlSession, auth::auth_lookup};
use anydb_runtime::AnyDbConfig;
use anydb_tuple::decode_i64;
use hio::MockRuntime;
use hnsw::{run_sql, scalar_text};
use mapping::{index_spec, raw_delete_li, raw_put_li, relation_id};
use worker::on_worker;

use crate::{hnsw, mapping, support, worker};

type TestResult = Result<(), Box<dyn error::Error>>;

/// Boxed error used by the raw mapping helpers.
type TestError = Box<dyn error::Error>;
/// `(node, space, handle_raw)` of one forward mapping row.
type MappingPair = (u64, u8, Vec<u8>);

/// `(node, space, handle_raw)` of every forward mapping row of one index.
fn mapping_pair_li(
  cluster: &MockCluster,
  codec: &KeyspaceCodec,
  spec: &KvHnsw,
) -> Result<Vec<MappingPair>, TestError> {
  let base = spec.base_prefix()?;
  let end = anydb_base::strinc(&base).ok_or("index prefix has no upper bound")?;
  let packed = codec.pack_range(&base, &end);
  let pair_li = cluster.scan_range(&packed.start, &packed.end, cluster.tso_one(), 10_000);
  let mut out = Vec::new();
  for (key, value) in pair_li {
    let logical = codec
      .strip_key(&key)
      .map_err(|err| -> Box<dyn error::Error> { err.to_string().into() })?;
    if logical.get(base.len()) != Some(&HANDLE_TAG) {
      continue;
    }
    let raw_node = logical
      .get(base.len() + 1..base.len() + 9)
      .ok_or("mapping row has no node tail")?;
    let node = unbiject64(u64::from_be_bytes(raw_node.try_into()?));
    let (&space, raw) = value.split_first().ok_or("mapping row has no space byte")?;
    out.push((node, space, raw.to_vec()));
  }
  Ok(out)
}

/// Reads and decodes the vector row of one node.
fn vector_of_node(
  cluster: &MockCluster,
  codec: &KeyspaceCodec,
  spec: &KvHnsw,
  node: u64,
) -> Result<Option<Vec<f32>>, TestError> {
  match cluster.get_value(&codec.pack_key(&spec.vector_key(node)?), cluster.tso_one()) {
    Some(raw) => Ok(Some(
      decode_vector(&raw).map_err(|err| -> Box<dyn error::Error> { err.to_string().into() })?,
    )),
    None => Ok(None),
  }
}

/// Whether one node carries a tombstone row.
fn tombstone_exists(
  cluster: &MockCluster,
  codec: &KeyspaceCodec,
  spec: &KvHnsw,
  node: u64,
) -> Result<bool, Box<dyn error::Error>> {
  Ok(
    cluster
      .get_value(
        &codec.pack_key(&spec.tombstone_key(node)?),
        cluster.tso_one(),
      )
      .is_some(),
  )
}

/// Seeds one session over an isolated database of one fresh engine.
async fn bind_session(
  engine: &Rc<support::MockEngine>,
  tag: &str,
) -> Result<EmbedSqlSession<MockTiKvClient>, Box<dyn error::Error>> {
  let (org, database, role) = engine
    .seed(
      tag,
      &format!("{tag}_db"),
      &format!("{tag}_user"),
      TimeoutCeiling::default(),
    )
    .await
    .map_err(|err| err.to_string())?;
  let auth = auth_lookup(org, database, role).identity.clone();
  Ok(EmbedSqlSession::new(Rc::clone(engine), auth))
}

/// Asserts the integer-handle node identity: the primary-key bit pattern is
/// the node id, which is the pivot the direct `row_id as u64` writes relied
/// on.
#[test]
fn int_handle_node_id_matches_the_row_bit_pattern() -> TestResult {
  for row_id in [0_i64, 1, -1, 4_096, i64::MAX] {
    assert_eq!(hnsw_node_id(&Handle::Int(row_id)), row_id as u64);
  }
  Ok(())
}

/// Bound common handles keep their mapping across updates and deletes: every
/// staged row owns one monotonically allocated node, an update reuses that
/// bound node, and a delete tombstones only the node its mapping names.
#[test]
fn common_rows_keep_their_mapping_across_updates_and_deletes() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let (engine, cluster) =
        support::engine_parts(&AnyDbConfig::default()).map_err(|err| err.to_string())?;
      let engine = Rc::new(engine);
      let mut session = bind_session(&engine, "r4c3b2bc").await?;
      run_sql(&mut session, "CREATE EXTENSION IF NOT EXISTS vector").await?;
      run_sql(
        &mut session,
        "CREATE TABLE hv_bind (id text PRIMARY KEY, emb vector(3))",
      )
      .await?;
      run_sql(
        &mut session,
        "CREATE INDEX hv_bind_hnsw ON hv_bind USING hnsw (emb vector_l2_ops)",
      )
      .await?;
      let spec = index_spec(&mut session, "hv_bind", "hv_bind_hnsw", "i").await?;
      let codec = support::resolve_keyspace(&cluster, &AnyDbConfig::default())
        .map_err(|err| err.to_string())?;
      let budget = TimeoutBudget::empty();
      let probe = KvHnswIndex::new(engine.kv_backend(), spec.clone(), VectorMetric::L2, 16)
        .map_err(|err| err.to_string())?;

      run_sql(
        &mut session,
        "INSERT INTO hv_bind VALUES ('r', '[1,0,0]'), ('q', '[3,0,0]')",
      )
      .await?;
      let pair_li = mapping_pair_li(&cluster, &codec, &spec)?;
      assert_eq!(pair_li.len(), 2, "each bound row owns one mapping pair");
      // The staged rows are told apart by their own graph vectors, and each
      // common handle receives its own monotonic node id.
      let mut pair_of: [(u64, Vec<u8>); 2] = [(0, Vec::new()), (0, Vec::new())];
      for (node, space, raw) in &pair_li {
        assert_eq!(*space, 1, "a text primary key binds in the common space");
        assert!(
          (1..=pair_li.len() as u64).contains(node),
          "a clean common bind receives a monotonic node id: {node}"
        );
        let slot = match vector_of_node(&cluster, &codec, &spec, *node)? {
          Some(vector) if vector == [1.0, 0.0, 0.0] => 0,
          Some(vector) if vector == [3.0, 0.0, 0.0] => 1,
          other => return Err(format!("unexpected bound vector {other:?}").into()),
        };
        pair_of[slot] = (*node, raw.clone());
      }
      let (node_r, raw_r) = pair_of[0].clone();
      let (node_q, raw_q) = pair_of[1].clone();
      assert_ne!(node_r, node_q, "distinct handles must own distinct nodes");

      run_sql(
        &mut session,
        "UPDATE hv_bind SET emb = '[2,0,0]' WHERE id = 'r'",
      )
      .await?;
      let rebound = probe
        .node_of_handle(&Handle::Common(raw_r), budget)
        .await
        .map_err(|err| err.to_string())?;
      assert_eq!(rebound, Some(node_r), "the update reused the bound node");
      assert_eq!(
        vector_of_node(&cluster, &codec, &spec, node_r)?,
        Some(vec![2.0, 0.0, 0.0])
      );

      // Deleting q tombstones exactly its own node and leaves r untouched.
      run_sql(&mut session, "DELETE FROM hv_bind WHERE id = 'q'").await?;
      assert!(tombstone_exists(&cluster, &codec, &spec, node_q)?);
      assert!(!tombstone_exists(&cluster, &codec, &spec, node_r)?);
      assert_eq!(
        vector_of_node(&cluster, &codec, &spec, node_r)?,
        Some(vec![2.0, 0.0, 0.0])
      );

      // Deleting r tombstones its bound node as well.
      run_sql(&mut session, "DELETE FROM hv_bind WHERE id = 'r'").await?;
      assert!(tombstone_exists(&cluster, &codec, &spec, node_r)?);
      assert_eq!(
        probe
          .node_of_handle(&Handle::Common(raw_q), budget)
          .await
          .map_err(|err| err.to_string())?,
        Some(node_q)
      );
      Ok::<(), Box<dyn error::Error>>(())
    })
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

/// A materialized-view refresh binds every staged row, so the swapped-in
/// graph carries a mapping pair per vector row instead of bare `row_id`
/// addresses.
#[test]
fn matview_refresh_binds_the_staging_graph() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let (engine, cluster) =
        support::engine_parts(&AnyDbConfig::default()).map_err(|err| err.to_string())?;
      let engine = Rc::new(engine);
      let mut session = bind_session(&engine, "r4c3b2bm").await?;
      run_sql(&mut session, "CREATE EXTENSION IF NOT EXISTS vector").await?;
      run_sql(
        &mut session,
        "CREATE TABLE mv_src (id int PRIMARY KEY, emb vector(3))",
      )
      .await?;
      run_sql(
        &mut session,
        "INSERT INTO mv_src VALUES (1, '[1,0,0]'), (2, '[0,1,0]')",
      )
      .await?;
      run_sql(
        &mut session,
        "CREATE MATERIALIZED VIEW mv_bnd AS SELECT id, emb FROM mv_src",
      )
      .await?;
      run_sql(
        &mut session,
        "CREATE INDEX mv_bnd_hnsw ON mv_bnd USING hnsw (emb vector_l2_ops)",
      )
      .await?;
      run_sql(&mut session, "REFRESH MATERIALIZED VIEW mv_bnd").await?;

      // The backing relation is resolved through a suffix match: an equality
      // predicate on a name with leading underscores scans empty on this
      // virtual relation.
      let phys_table_id = scalar_text(
        &mut session,
        "SELECT relfilenode::text FROM pg_class \
         WHERE relkind = 'r' AND relname LIKE '%mv_bnd'",
      )
      .await?
      .parse::<i64>()
      .map_err(|err| format!("backing relfilenode: {err}"))?;
      let index_id = relation_id(&mut session, "mv_bnd_hnsw", "i", "index oid").await?;
      let spec = KvHnsw {
        phys_table_id,
        index_id: IndexId::new(index_id),
        scope_id: None,
      };
      let codec = support::resolve_keyspace(&cluster, &AnyDbConfig::default())
        .map_err(|err| err.to_string())?;
      let pair_li = mapping_pair_li(&cluster, &codec, &spec)?;
      assert_eq!(pair_li.len(), 2, "one bound mapping pair per staged row");
      for (node, space, raw) in &pair_li {
        assert_eq!(*space, 0, "an allocated row id binds in the int space");
        // An integer forward row stores the bare comparable `i64` of the row
        // id, exactly the form `Handle::encode_handle` writes.
        let value = decode_i64(raw).map_err(|err| err.to_string())?;
        assert_eq!(*node, value as u64);
        assert_eq!(hnsw_node_id(&Handle::Int(value)), *node);
      }
      Ok::<(), Box<dyn error::Error>>(())
    })
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

/// A replayed intent keeps its graph write and its mapping: the current bound
/// layout allocates through the mapping, while a stale or unknown layout is
/// rejected as a format error without cleaning its rows or writing a graph
/// node.
#[test]
fn intent_replay_rejects_stale_layout_and_applies_bound_layout() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let (engine, cluster) =
        support::engine_parts(&AnyDbConfig::default()).map_err(|err| err.to_string())?;
      let (org, database, role) = engine
        .seed(
          "r4c3b2bi",
          "r4c3b2bi_db",
          "r4c3b2bi_user",
          TimeoutCeiling::default(),
        )
        .await
        .map_err(|err| err.to_string())?;
      let auth = auth_lookup(org.clone(), database.clone(), role)
        .identity
        .clone();
      let engine = Rc::new(engine);
      let mut session = EmbedSqlSession::new(engine.clone(), auth);
      run_sql(&mut session, "CREATE EXTENSION IF NOT EXISTS vector").await?;
      run_sql(
        &mut session,
        "CREATE TABLE it_wired (id int PRIMARY KEY, emb vector(3))",
      )
      .await?;
      run_sql(
        &mut session,
        "CREATE INDEX it_wired_hnsw ON it_wired USING hnsw (emb vector_l2_ops)",
      )
      .await?;
      let spec = index_spec(&mut session, "it_wired", "it_wired_hnsw", "i").await?;
      // The intent addresses the index registry by its logical table id,
      // which only the resident directory knows.
      let table_id = engine
        .probe()
        .dir
        .borrow()
        .table(org.org_id, database.db_id, "it_wired")
        .ok_or("table it_wired is not resident")?
        .meta
        .table_id
        .get();
      let index_id = spec.index_id.get();
      let codec = support::resolve_keyspace(&cluster, &AnyDbConfig::default())
        .map_err(|err| err.to_string())?;
      let budget = TimeoutBudget::empty();

      // Stale layout: tag | table | index | node | vector, which starts with
      // the put tag rather than the current layout byte.
      let mut stale = Vec::with_capacity(1 + 8 * 3 + 12);
      stale.push(1_u8);
      stale.extend_from_slice(&table_id.to_be_bytes());
      stale.extend_from_slice(&index_id.to_be_bytes());
      stale.extend_from_slice(&77_u64.to_be_bytes());
      stale.extend_from_slice(&1.0_f32.to_le_bytes());
      stale.extend_from_slice(&0.0_f32.to_le_bytes());
      stale.extend_from_slice(&0.0_f32.to_le_bytes());
      // Bound layout: layout | tag | table | index | f32_n | vector | space |
      // handle.
      let mut bound = Vec::with_capacity(1 + 1 + 8 * 2 + 4 + 12 + 1 + 8);
      bound.push(2_u8);
      bound.push(1_u8);
      bound.extend_from_slice(&table_id.to_be_bytes());
      bound.extend_from_slice(&index_id.to_be_bytes());
      bound.extend_from_slice(&3_u32.to_be_bytes());
      bound.extend_from_slice(&0.0_f32.to_le_bytes());
      bound.extend_from_slice(&1.0_f32.to_le_bytes());
      bound.extend_from_slice(&0.0_f32.to_le_bytes());
      bound.push(0_u8);
      bound.extend_from_slice(&88_i64.to_be_bytes());
      // Unknown layout: a magic byte outside every defined layout.
      let unknown = vec![9_u8, 1, 2, 3, 4];
      let stale_key =
        anydb_catalog::hnsw_intent_key(org.org_id.get(), database.db_id.get(), 101, 0);
      let unknown_key =
        anydb_catalog::hnsw_intent_key(org.org_id.get(), database.db_id.get(), 102, 0);
      let bound_key =
        anydb_catalog::hnsw_intent_key(org.org_id.get(), database.db_id.get(), 103, 0);
      let intent_li = [
        (stale_key.clone(), stale),
        (unknown_key.clone(), unknown),
        (bound_key, bound),
      ];
      raw_put_li(&cluster, &codec, intent_li.to_vec())?;

      // A stale scope makes the next statement reload and replay both bad
      // intents. The load stays usable, but the replay fails on the stale
      // layout before applying the batch, so every intent row survives and no
      // graph or mapping row is written.
      engine.mark_db_stale(org.org_id, database.db_id, 0, None);
      run_sql(&mut session, "SELECT count(*) FROM it_wired").await?;

      let probe = KvHnswIndex::new(engine.kv_backend(), spec.clone(), VectorMetric::L2, 16)
        .map_err(|err| err.to_string())?;
      let intent_begin =
        anydb_catalog::hnsw_intent_db_prefix(org.org_id.get(), database.db_id.get());
      let intent_end = anydb_base::strinc(&intent_begin).ok_or("intent prefix has no end")?;
      let packed = codec.pack_range(&intent_begin, &intent_end);
      assert_eq!(
        cluster
          .scan_range(&packed.start, &packed.end, cluster.tso_one(), 100)
          .len(),
        3,
        "the failed replay must preserve every intent row"
      );
      assert_eq!(vector_of_node(&cluster, &codec, &spec, 77)?, None);
      assert_eq!(vector_of_node(&cluster, &codec, &spec, 88)?, None);
      assert_eq!(probe.node_of_handle(&Handle::Int(77), budget).await?, None);
      assert_eq!(probe.node_of_handle(&Handle::Int(88), budget).await?, None);

      // Removing the bad layouts lets the next reload replay only the bound
      // intent; it applies the graph write and cleans all its rows.
      raw_delete_li(&cluster, &codec, &[stale_key, unknown_key])?;
      engine.mark_db_stale(org.org_id, database.db_id, 0, None);
      run_sql(&mut session, "SELECT count(*) FROM it_wired").await?;
      assert!(
        cluster
          .scan_range(&packed.start, &packed.end, cluster.tso_one(), 100)
          .is_empty(),
        "the replay kept its intent rows"
      );

      // The rejected layouts never wrote a graph row.
      assert_eq!(vector_of_node(&cluster, &codec, &spec, 77)?, None);
      assert_eq!(
        probe
          .node_of_handle(&Handle::Int(77), budget)
          .await
          .map_err(|err| err.to_string())?,
        None
      );
      assert_eq!(probe.handle_of_node(77, budget).await?, None);
      // The bound layout allocated through the mapping during the replay.
      assert_eq!(
        vector_of_node(&cluster, &codec, &spec, 88)?,
        Some(vec![0.0, 1.0, 0.0])
      );
      let raw_88 = Handle::Int(88).encode_handle();
      assert_eq!(
        probe
          .handle_of_node(88, budget)
          .await
          .map_err(|err| err.to_string())?,
        Some(raw_88)
      );
      assert_eq!(hnsw_node_id(&Handle::Int(88)), 88_u64);
      Ok::<(), Box<dyn error::Error>>(())
    })
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}
