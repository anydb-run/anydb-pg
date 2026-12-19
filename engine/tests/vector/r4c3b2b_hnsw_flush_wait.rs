//! r4c3b2b flush wait and give-up semantics: a failed flush keeps its intent
//! rows for the recovery replay, and an intent addressed to a dropped index
//! pair drops its mutations without hanging the flush or failing the
//! statement.
//!
//! The vector type and the HNSW access method come from the `vector`
//! extension, so the suite shares the `pgvector` feature gate of the other
//! HNSW sessions.

use std::{error, rc::Rc};

use anydb_base::{TimeoutBudget, TimeoutCeiling, biject64};
use anydb_index::{HANDLE_TAG, Handle, KvHnsw, KvHnswIndex, VectorMetric};
use anydb_kv::KeyspaceCodec;
use anydb_kv_mock::MockCluster;
use anydb_pg_engine::{EmbedSqlSession, auth::auth_lookup};
use anydb_pg_proto::SessionExecSpi;
use anydb_runtime::AnyDbConfig;
use anydb_tuple::encode_i64;
use hio::MockRuntime;
use hio_sync::AbortSource;
use hnsw::{run_sql, scalar_text};
use mapping::{index_spec, raw_delete_li, raw_put_li, relation_id};
use worker::on_worker;

use crate::{hnsw, mapping, support, worker};

type TestResult = Result<(), Box<dyn error::Error>>;

/// Boxed error used by the raw mapping helpers.
type TestError = Box<dyn error::Error>;

/// Key `prefix || tag || u64_be(biject64(node))` of one node-scoped row.
fn node_row_key(spec: &KvHnsw, tag: u8, node: u64) -> Result<Vec<u8>, Box<dyn error::Error>> {
  let mut key = spec.base_prefix()?;
  key.push(tag);
  key.extend_from_slice(&biject64(node).to_be_bytes());
  Ok(key)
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
      anydb_index::decode_vector(&raw)
        .map_err(|err| -> Box<dyn error::Error> { err.to_string().into() })?,
    )),
    None => Ok(None),
  }
}

/// A flush failure keeps the intent rows alive for the recovery replay.
///
/// The base-table rows are already committed when the graph write runs, so a
/// failed flush must surface as an error — both commit callers clear the
/// intent rows only behind a flush success — and the replay of the surviving
/// rows must finish the graph write. The failure is injected deterministically
/// through the persisted mapping: a forged forward row owns the node the new
/// integer row must bind, so the bind reports a collision inside the flush,
/// after the base commit.
#[test]
fn flush_error_keeps_intents_for_replay() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let (engine, cluster) =
        support::engine_parts(&AnyDbConfig::default()).map_err(|err| err.to_string())?;
      let (org, database, role) = engine
        .seed(
          "r4c3b2bf",
          "r4c3b2bf_db",
          "r4c3b2bf_user",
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
        "CREATE TABLE it_stuck (id int PRIMARY KEY, emb vector(3))",
      )
      .await?;
      run_sql(
        &mut session,
        "CREATE INDEX it_stuck_hnsw ON it_stuck USING hnsw (emb vector_l2_ops)",
      )
      .await?;
      let spec = index_spec(&mut session, "it_stuck", "it_stuck_hnsw", "i").await?;
      let codec = support::resolve_keyspace(&cluster, &AnyDbConfig::default())
        .map_err(|err| err.to_string())?;

      // A forged mapping row owns node 5 on behalf of another row, so the
      // bind of the real row 5 collides inside the post-commit flush.
      let forged_key = node_row_key(&spec, HANDLE_TAG, 5)?;
      let mut forged_value = vec![0_u8];
      forged_value.extend_from_slice(&encode_i64(9999));
      raw_put_li(&cluster, &codec, vec![(forged_key.clone(), forged_value)])?;

      let err = session
        .execute_simple(
          "INSERT INTO it_stuck VALUES (5, '[1,1,1]')",
          TimeoutBudget::empty(),
          &AbortSource::new().token(),
        )
        .await
        .expect_err("the forged mapping must fail the flush");
      assert_eq!(err.sqlstate, anydb_pg_err::SQLSTATE_INTERNAL_ERROR);

      // The base rows are committed; only the graph write is missing.
      assert_eq!(
        scalar_text(&mut session, "SELECT count(*) FROM it_stuck").await?,
        "1"
      );

      // The failure keeps the single intent row of the insert for the replay.
      let intent_begin =
        anydb_catalog::hnsw_intent_db_prefix(org.org_id.get(), database.db_id.get());
      let intent_end = anydb_base::strinc(&intent_begin).ok_or("intent prefix has no end")?;
      let packed = codec.pack_range(&intent_begin, &intent_end);
      let intent_li = cluster.scan_range(&packed.start, &packed.end, cluster.tso_one(), 100);
      assert_eq!(intent_li.len(), 1, "the failed flush keeps its intent row");
      assert_eq!(
        intent_li[0].1.first(),
        Some(&2_u8),
        "the intent row is bound layout"
      );

      // Recovery: the forged row is gone, so the replay binds normally.
      raw_delete_li(&cluster, &codec, &[forged_key])?;
      engine.mark_db_stale(org.org_id, database.db_id, 0, None);
      run_sql(&mut session, "SELECT count(*) FROM it_stuck").await?;
      let budget = TimeoutBudget::empty();
      let probe = KvHnswIndex::new(engine.kv_backend(), spec.clone(), VectorMetric::L2, 16)
        .map_err(|err| err.to_string())?;
      assert_eq!(
        probe
          .node_of_handle(&Handle::Int(5), budget)
          .await
          .map_err(|err| err.to_string())?,
        Some(5)
      );
      let raw_5 = Handle::Int(5).encode_handle();
      assert_eq!(
        probe
          .handle_of_node(5, budget)
          .await
          .map_err(|err| err.to_string())?,
        Some(raw_5)
      );
      assert_eq!(
        vector_of_node(&cluster, &codec, &spec, 5)?,
        Some(vec![1.0, 1.0, 1.0])
      );
      let packed = codec.pack_range(&intent_begin, &intent_end);
      assert!(
        cluster
          .scan_range(&packed.start, &packed.end, cluster.tso_one(), 100)
          .is_empty(),
        "the replay consumed its intent rows"
      );
      Ok::<(), Box<dyn error::Error>>(())
    })
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

/// An intent whose index the resident directory no longer owns neither hangs
/// the flush nor fails the statement: the committed drop discarded the graph,
/// so the mutations drop with the index and the replay consumes the row.
///
/// The stale identifier is probed while a rebuilt index of the same table is
/// resident, proving the absence check compares the `(table, index)` pair and
/// not just the table.
#[test]
fn dropped_index_intent_skips_without_error() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let (engine, cluster) =
        support::engine_parts(&AnyDbConfig::default()).map_err(|err| err.to_string())?;
      let (org, database, role) = engine
        .seed(
          "r4c3b2bd",
          "r4c3b2bd_db",
          "r4c3b2bd_user",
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
        "CREATE TABLE dp_idx (id int PRIMARY KEY, emb vector(3))",
      )
      .await?;
      run_sql(
        &mut session,
        "CREATE INDEX dp_idx_a ON dp_idx USING hnsw (emb vector_l2_ops)",
      )
      .await?;
      let index_a = relation_id(&mut session, "dp_idx_a", "i", "dropped index oid").await?;
      let table_id = engine
        .probe()
        .dir
        .borrow()
        .table(org.org_id, database.db_id, "dp_idx")
        .ok_or("table dp_idx is not resident")?
        .meta
        .table_id
        .get();
      run_sql(&mut session, "DROP INDEX dp_idx_a").await?;
      run_sql(
        &mut session,
        "CREATE INDEX dp_idx_b ON dp_idx USING hnsw (emb vector_l2_ops)",
      )
      .await?;
      let spec = index_spec(&mut session, "dp_idx", "dp_idx_b", "i").await?;
      let codec = support::resolve_keyspace(&cluster, &AnyDbConfig::default())
        .map_err(|err| err.to_string())?;

      // A bound-layout intent addressed to the dropped identifier: the
      // rebuilt index owns a different pair, so the registry entry the intent
      // needs is absent while the table stays resident.
      let mut intent = Vec::with_capacity(1 + 1 + 8 * 2 + 4 + 12 + 1 + 8);
      intent.push(2_u8);
      intent.push(1_u8);
      intent.extend_from_slice(&table_id.to_be_bytes());
      intent.extend_from_slice(&index_a.to_be_bytes());
      intent.extend_from_slice(&3_u32.to_be_bytes());
      intent.extend_from_slice(&1.0_f32.to_le_bytes());
      intent.extend_from_slice(&0.0_f32.to_le_bytes());
      intent.extend_from_slice(&0.0_f32.to_le_bytes());
      intent.push(0_u8);
      intent.extend_from_slice(&77_i64.to_be_bytes());
      let intent_key =
        anydb_catalog::hnsw_intent_key(org.org_id.get(), database.db_id.get(), 201, 0);
      raw_put_li(&cluster, &codec, vec![(intent_key, intent)])?;

      // The cold load replays the batch: the flush drops the mutations of the
      // dropped pair and stays a success, so the replay clears its row.
      engine.mark_db_stale(org.org_id, database.db_id, 0, None);
      run_sql(&mut session, "SELECT count(*) FROM dp_idx").await?;
      let intent_begin =
        anydb_catalog::hnsw_intent_db_prefix(org.org_id.get(), database.db_id.get());
      let intent_end = anydb_base::strinc(&intent_begin).ok_or("intent prefix has no end")?;
      let packed = codec.pack_range(&intent_begin, &intent_end);
      assert!(
        cluster
          .scan_range(&packed.start, &packed.end, cluster.tso_one(), 100)
          .is_empty(),
        "the replay consumed the intent of the dropped index"
      );
      assert_eq!(vector_of_node(&cluster, &codec, &spec, 77)?, None);
      Ok::<(), Box<dyn error::Error>>(())
    })
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

/// A recovery replay larger than one `work_mem` page commits each page in its
/// own bounded scan and clears every intent row.
#[test]
fn replay_intent_li_pages_beyond_work_mem() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let cfg = AnyDbConfig {
        work_mem: 8 * 1024,
        ..AnyDbConfig::default()
      };
      let (engine, cluster) = support::engine_parts(&cfg).map_err(|err| err.to_string())?;
      let (org, database, role) = engine
        .seed(
          "r10k11replay",
          "r10k11replay_db",
          "r10k11replay_user",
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
        "CREATE TABLE it_paged (id int PRIMARY KEY, emb vector(3))",
      )
      .await?;
      run_sql(
        &mut session,
        "CREATE INDEX it_paged_hnsw ON it_paged USING hnsw (emb vector_l2_ops)",
      )
      .await?;
      let spec = index_spec(&mut session, "it_paged", "it_paged_hnsw", "i").await?;
      let table_id = engine
        .probe()
        .dir
        .borrow()
        .table(org.org_id, database.db_id, "it_paged")
        .ok_or("table it_paged is not resident")?
        .meta
        .table_id
        .get();
      let index_id = spec.index_id.get();
      let codec = support::resolve_keyspace(&cluster, &cfg).map_err(|err| err.to_string())?;

      let row_cnt = 120_i64;
      let mut pair_li = Vec::with_capacity(row_cnt as usize);
      for seq in 0..row_cnt {
        let id = 1_000 + seq;
        let mut intent = Vec::with_capacity(1 + 1 + 8 * 2 + 4 + 12 + 1 + 8);
        intent.push(2_u8);
        intent.push(1_u8);
        intent.extend_from_slice(&table_id.to_be_bytes());
        intent.extend_from_slice(&index_id.to_be_bytes());
        intent.extend_from_slice(&3_u32.to_be_bytes());
        for value in [seq as f32, 0.0_f32, 0.0_f32] {
          intent.extend_from_slice(&value.to_le_bytes());
        }
        intent.push(0_u8);
        intent.extend_from_slice(&id.to_be_bytes());
        let key = anydb_catalog::hnsw_intent_key(
          org.org_id.get(),
          database.db_id.get(),
          301,
          seq as u64,
        );
        pair_li.push((key, intent));
      }
      raw_put_li(&cluster, &codec, pair_li)?;

      let scan_before = cluster.scan_limit_li().len();
      engine.mark_db_stale(org.org_id, database.db_id, 0, None);
      run_sql(&mut session, "SELECT count(*) FROM it_paged").await?;
      let scan_li = cluster.scan_limit_li()[scan_before..].to_vec();
      assert!(
        scan_li.iter().all(|&limit| limit != u32::MAX),
        "replay used an unbounded scan: {scan_li:?}"
      );
      let paged_cnt = scan_li.iter().filter(|&&limit| limit <= 64).count();
      assert!(
        paged_cnt >= 2,
        "replay must page by work_mem, saw {scan_li:?}"
      );

      let intent_begin =
        anydb_catalog::hnsw_intent_db_prefix(org.org_id.get(), database.db_id.get());
      let intent_end = anydb_base::strinc(&intent_begin).ok_or("intent prefix has no end")?;
      let packed = codec.pack_range(&intent_begin, &intent_end);
      assert!(
        cluster
          .scan_range(&packed.start, &packed.end, cluster.tso_one(), 1_000)
          .is_empty(),
        "the paged replay kept its intent rows"
      );
      assert_eq!(
        vector_of_node(&cluster, &codec, &spec, 1_000)?,
        Some(vec![0.0, 0.0, 0.0])
      );
      assert_eq!(
        vector_of_node(&cluster, &codec, &spec, 1_000 + row_cnt as u64 - 1)?,
        Some(vec![119.0, 0.0, 0.0])
      );
      Ok::<(), Box<dyn error::Error>>(())
    })
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}
