//! r4c3b2b production wiring: every HNSW graph write allocates its node
//! through the persisted handle mapping, a materialized-view refresh leaves a
//! mapping row per staged row, and a replayed intent keeps its binding while a
//! stale intent layout is rejected.
//!
//! The vector type and the HNSW access method come from the `vector`
//! extension, so the suite shares the `pgvector` feature gate of the other
//! HNSW sessions.

use std::{error, rc::Rc};

use anydb_base::{IndexId, OrgId, TimeoutBudget, TimeoutCeiling};
use anydb_index::{
  HANDLE_TAG, Handle, KvHnsw, KvHnswIndex, VectorMetric, decode_vector, hnsw_node_id,
};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, auth::try_auth_lookup};
use anydb_spi_kv::{KeyRange, KvStore};
use hio::MockRuntime;
use hnsw::{run_sql, scalar_text};
use mapping::{index_spec, raw_delete_li, raw_put_li, relation_id};
use ordkey::{decode_i64_arr, prefix_end};
use worker::on_worker;

use crate::{hnsw, mapping, support, worker};

type TestResult = Result<(), Box<dyn error::Error>>;

/// Boxed error used by the raw mapping helpers.
type TestError = Box<dyn error::Error>;
/// `(node, space, handle_raw)` of one forward mapping row.
type MappingPair = (u64, u8, Vec<u8>);

/// `(node, space, handle_raw)` of every forward mapping row of one index.
async fn mapping_pair_li(
  store: &ScopedMemKvStore,
  spec: &KvHnsw,
) -> Result<Vec<MappingPair>, TestError> {
  let base = spec.base_prefix()?;
  let end = prefix_end(&base).ok_or("index prefix has no upper bound")?;
  let pair_li = store
    .scan(&KeyRange::forward(base.clone(), end, 10_000), None, None)
    .await
    .map_err(|err| -> Box<dyn error::Error> { err.to_string().into() })?;
  let mut out = Vec::new();
  for pair in pair_li {
    if pair.key.get(base.len()) != Some(&HANDLE_TAG) {
      continue;
    }
    let raw_node = pair
      .key
      .get(base.len() + 1..base.len() + 9)
      .ok_or("mapping row has no node tail")?;
    let node = u64::from_be_bytes(raw_node.try_into()?);
    let (&space, raw) = pair
      .val
      .split_first()
      .ok_or("mapping row has no space byte")?;
    out.push((node, space, raw.to_vec()));
  }
  Ok(out)
}

/// Reads and decodes the vector row of one node.
async fn vector_of_node(
  store: &ScopedMemKvStore,
  spec: &KvHnsw,
  node: u64,
) -> Result<Option<Vec<f32>>, TestError> {
  match store
    .get(&spec.vector_key(node)?, None, None)
    .await
    .map_err(|err| -> Box<dyn error::Error> { err.to_string().into() })?
  {
    Some(raw) => Ok(Some(
      decode_vector(&raw).map_err(|err| -> Box<dyn error::Error> { err.to_string().into() })?,
    )),
    None => Ok(None),
  }
}

/// Whether one node carries a tombstoned adjacency row.
async fn tombstone_exists(
  store: &ScopedMemKvStore,
  spec: &KvHnsw,
  node: u64,
) -> Result<bool, Box<dyn error::Error>> {
  let Some(raw) = store
    .get(&spec.adjacency_key(node)?, None, None)
    .await
    .map_err(|err| -> Box<dyn error::Error> { err.to_string().into() })?
  else {
    return Ok(false);
  };
  Ok(
    anydb_index::decode_node_layers(&raw)
      .map_err(|err| -> Box<dyn error::Error> { err.to_string().into() })?
      .tombstone,
  )
}

/// Seeds one session over an isolated database of one fresh engine.
async fn bind_session(
  engine: &Rc<support::MockEngine>,
  tag: &str,
) -> Result<EmbedSqlSession<ScopedMemKvStore>, Box<dyn error::Error>> {
  let (org, database, role) = engine
    .seed(
      tag,
      &format!("{tag}_db"),
      &format!("{tag}_user"),
      TimeoutCeiling::default(),
    )
    .await
    .map_err(|err| err.to_string())?;
  let auth = try_auth_lookup(org, database, role)
    .expect("auth lookup requires non-zero tenant and role ids")
    .identity
    .clone();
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
      let (engine, _cluster) =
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
      let budget = TimeoutBudget::empty();
      let probe = KvHnswIndex::new(engine.kv_backend(), spec.clone(), VectorMetric::L2, 16)
        .map_err(|err| err.to_string())?;

      run_sql(
        &mut session,
        "INSERT INTO hv_bind VALUES ('r', '[1,0,0]'), ('q', '[3,0,0]')",
      )
      .await?;
      let pair_li = mapping_pair_li(&engine.kv_backend(), &spec).await?;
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
        let slot = match vector_of_node(&engine.kv_backend(), &spec, *node).await? {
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
        .node_of_handle(&Handle::Common(raw_r.clone()), budget)
        .await
        .map_err(|err| err.to_string())?;
      assert_eq!(rebound, Some(node_r), "the update reused the bound node");
      assert_eq!(
        vector_of_node(&engine.kv_backend(), &spec, node_r).await?,
        Some(vec![2.0, 0.0, 0.0])
      );

      // The synchronous merge retires both the deleted vector and its mapping.
      run_sql(&mut session, "DELETE FROM hv_bind WHERE id = 'q'").await?;
      assert!(!tombstone_exists(&engine.kv_backend(), &spec, node_q).await?);
      assert_eq!(
        vector_of_node(&engine.kv_backend(), &spec, node_q).await?,
        None
      );
      assert_eq!(
        mapping_pair_li(&engine.kv_backend(), &spec).await?,
        vec![(node_r, 1, raw_r)]
      );
      assert!(!tombstone_exists(&engine.kv_backend(), &spec, node_r).await?);
      assert_eq!(
        vector_of_node(&engine.kv_backend(), &spec, node_r).await?,
        Some(vec![2.0, 0.0, 0.0])
      );

      // The second deletion leaves neither vectors nor mappings.
      run_sql(&mut session, "DELETE FROM hv_bind WHERE id = 'r'").await?;
      assert!(!tombstone_exists(&engine.kv_backend(), &spec, node_r).await?);
      assert_eq!(
        vector_of_node(&engine.kv_backend(), &spec, node_r).await?,
        None
      );
      assert!(
        mapping_pair_li(&engine.kv_backend(), &spec)
          .await?
          .is_empty()
      );
      assert_eq!(
        probe
          .node_of_handle(&Handle::Common(raw_q), budget)
          .await
          .map_err(|err| err.to_string())?,
        None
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
      let (engine, _cluster) =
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
      };
      let pair_li = mapping_pair_li(&engine.kv_backend(), &spec).await?;
      assert_eq!(pair_li.len(), 2, "one bound mapping pair per staged row");
      for (node, space, raw) in &pair_li {
        assert_eq!(*space, 0, "an allocated row id binds in the int space");
        // An integer forward row stores the bare comparable `i64` of the row
        // id, exactly the form `Handle::encode_handle` writes.
        let raw_bytes: [u8; 8] = raw
          .as_slice()
          .try_into()
          .map_err(|_| format!("invalid hnsw int handle len {}", raw.len()))?;
        let value = decode_i64_arr(raw_bytes);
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
      let auth = try_auth_lookup(org.clone(), database.clone(), role)
        .expect("auth lookup requires non-zero tenant and role ids")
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
        .table(OrgId::new(org.tenant_id), database.db_id, "it_wired")
        .ok_or("table it_wired is not resident")?
        .meta
        .table_id
        .get();
      let index_id = spec.index_id.get();
      let codec = support::resolve_keyspace(&cluster, &AnyDbConfig::default())
        .map_err(|err| err.to_string())?;
      let budget = TimeoutBudget::empty();

      run_sql(&mut session, "INSERT INTO it_wired VALUES (88, '[0,1,0]')").await?;
      let base_prefix = spec.base_prefix()?;
      let base_end = prefix_end(&base_prefix).ok_or("index prefix has no end")?;
      let graph_key_li: Vec<Vec<u8>> = engine
        .kv_backend()
        .scan(
          &KeyRange::forward(base_prefix, base_end, 10_000),
          None,
          None,
        )
        .await
        .map_err(|err| -> Box<dyn error::Error> { err.to_string().into() })?
        .into_iter()
        .map(|pair| pair.key)
        .collect();
      raw_delete_li(&cluster, &codec, &graph_key_li).await?;

      let db_prefix = anydb_catalog::hnsw_intent_db_prefix(org.tenant_id, database.db_id.get());
      // Legacy `(start_ts, seq)` marker key with an old layout payload.
      let mut legacy_key = db_prefix.clone();
      legacy_key.extend_from_slice(&101_u64.to_be_bytes());
      legacy_key.extend_from_slice(&0_u64.to_be_bytes());
      let stale = vec![1_u8, 2, 3, 4];
      // Valid key shape with a malformed version value.
      let unknown_key = anydb_catalog::hnsw_intent_key(
        org.tenant_id,
        database.db_id.get(),
        table_id,
        index_id,
        0,
        &Handle::Int(77).encode_handle(),
      );
      let unknown = vec![9_u8, 1, 2, 3, 4];
      // Valid marker for row 88.
      let bound_key = anydb_catalog::hnsw_intent_key(
        org.tenant_id,
        database.db_id.get(),
        table_id,
        index_id,
        0,
        &Handle::Int(88).encode_handle(),
      );
      let bound = 103_u64.to_be_bytes().to_vec();
      let intent_li = [
        (legacy_key.clone(), stale),
        (unknown_key.clone(), unknown),
        (bound_key, bound),
      ];
      raw_put_li(&cluster, &codec, intent_li.to_vec()).await?;

      // A stale scope makes the next statement reload and replay both bad
      // intents. The load stays usable, but the replay fails on the stale
      // layout before applying the batch, so every intent row survives and no
      // graph or mapping row is written.
      engine.mark_db_stale(OrgId::new(org.tenant_id), database.db_id, 0, None);
      run_sql(&mut session, "SELECT count(*) FROM it_wired").await?;

      let probe = KvHnswIndex::new(engine.kv_backend(), spec.clone(), VectorMetric::L2, 16)
        .map_err(|err| err.to_string())?;
      let intent_begin = anydb_catalog::hnsw_intent_db_prefix(org.tenant_id, database.db_id.get());
      let intent_end = prefix_end(&intent_begin).ok_or("intent prefix has no end")?;
      assert_eq!(
        engine
          .kv_backend()
          .scan(
            &KeyRange::forward(intent_begin.clone(), intent_end.clone(), 100),
            None,
            None,
          )
          .await
          .map_err(|err| -> Box<dyn error::Error> { err.to_string().into() })?
          .len(),
        3,
        "the failed replay must preserve every intent row"
      );
      assert_eq!(vector_of_node(&engine.kv_backend(), &spec, 77).await?, None);
      assert_eq!(vector_of_node(&engine.kv_backend(), &spec, 88).await?, None);
      assert_eq!(probe.node_of_handle(&Handle::Int(77), budget).await?, None);
      assert_eq!(probe.node_of_handle(&Handle::Int(88), budget).await?, None);

      // Removing the bad rows lets the next reload apply the valid marker.
      raw_delete_li(&cluster, &codec, &[legacy_key, unknown_key]).await?;
      engine.mark_db_stale(OrgId::new(org.tenant_id), database.db_id, 0, None);
      run_sql(&mut session, "SELECT count(*) FROM it_wired").await?;
      assert!(
        engine
          .kv_backend()
          .scan(
            &KeyRange::forward(intent_begin, intent_end, 100),
            None,
            None
          )
          .await
          .map_err(|err| -> Box<dyn error::Error> { err.to_string().into() })?
          .is_empty(),
        "the replay kept its intent rows"
      );

      // The rejected layouts never wrote a graph row.
      assert_eq!(vector_of_node(&engine.kv_backend(), &spec, 77).await?, None);
      assert_eq!(
        probe
          .node_of_handle(&Handle::Int(77), budget)
          .await
          .map_err(|err| err.to_string())?,
        None
      );
      assert_eq!(probe.handle_of_node(77, budget).await?, None);
      // The valid marker allocated through the mapping during the replay.
      assert_eq!(
        vector_of_node(&engine.kv_backend(), &spec, 88).await?,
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
