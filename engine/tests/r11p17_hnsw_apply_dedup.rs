//! r11p17 HNSW commit-time deduplication and replay coverage.
//!
//! Repro condition of the old implementation: one explicit transaction
//! updates `N` distinct handles of one HNSW index once each. Both
//! `group_pending_li` and `apply_hnsw_group` scanned the growing vector with
//! `iter_mut().find`, so the distinct-handle path performed
//! `N * (N - 1) / 2` full handle comparisons (`N = 64` is 2016 comparisons)
//! even with one index and no duplicate handles. The tests below cover the
//! linear ordered-map path end to end: same-handle interleaved updates,
//! delete then reinsert, multiple indexes, savepoint rollback, and a failed
//! post-commit flush replayed from intent rows, each compared against the
//! base table.

#![cfg(feature = "pgvector")]

use std::{collections::BTreeMap, error, rc::Rc};

use anydb_base::{DatabaseId, OrgId, TimeoutBudget, TimeoutCeiling, biject64, strinc, unbiject64};
use anydb_index::{HANDLE_TAG, KvHnsw, decode_vector};
use anydb_kv::KeyspaceCodec;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_pg_engine::{EmbedSqlSession, auth::auth_lookup};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_runtime::AnyDbConfig;
use anydb_tuple::{decode_i64, encode_i64};
use hio::MockRuntime;
use hio_sync::AbortSource;

mod support;

#[path = "support/hnsw.rs"]
mod hnsw;
#[path = "support/mapping.rs"]
mod mapping;
#[path = "support/worker.rs"]
mod worker;

use hnsw::scalar_text;
use mapping::{index_spec, raw_delete_li, raw_put_li};
use worker::{diag, on_worker};

type TestError = Box<dyn error::Error>;
type TestResult = Result<(), TestError>;

/// One graph mapping row plus the node state it names.
struct GraphEntry {
  node: u64,
  space: u8,
  raw: Vec<u8>,
  vector: Option<Vec<f32>>,
  tombstone: bool,
}

/// Engine, session and simulator handles of one isolated database.
struct Fx {
  engine: Rc<support::MockEngine>,
  cluster: MockCluster,
  codec: KeyspaceCodec,
  session: EmbedSqlSession<MockTiKvClient>,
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
  let org_id = org.org_id;
  let db_id = database.db_id;
  let auth = auth_lookup(org, database, role).identity;
  let session = EmbedSqlSession::new(Rc::clone(&engine), auth);
  let codec = support::resolve_keyspace(&cluster, &cfg).map_err(|err| err.to_string())?;
  Ok(Fx {
    engine,
    cluster,
    codec,
    session,
    org_id,
    db_id,
  })
}

async fn run_sql(fx: &mut Fx, sql: &str) -> TestResult {
  fx
    .session
    .execute_simple(sql, TimeoutBudget::empty(), &AbortSource::new().token())
    .await
    .map_err(diag)?;
  Ok(())
}

async fn query_rows(fx: &mut Fx, sql: &str) -> Result<Vec<Vec<Option<String>>>, TestError> {
  let out = fx
    .session
    .execute_simple(sql, TimeoutBudget::empty(), &AbortSource::new().token())
    .await
    .map_err(diag)?;
  let [ExecOutput::RowSet(batch)] = out.as_slice() else {
    return Err("row set expected".into());
  };
  Ok(
    batch
      .row_li
      .iter()
      .map(|row| {
        row
          .iter()
          .map(|cell| {
            cell
              .as_ref()
              .map(|raw| String::from_utf8_lossy(raw).into_owned())
          })
          .collect()
      })
      .collect(),
  )
}

fn parse_vec(text: &str) -> Result<Vec<f32>, TestError> {
  let inner = text
    .trim()
    .strip_prefix('[')
    .and_then(|rest| rest.strip_suffix(']'))
    .ok_or_else(|| format!("malformed vector text {text:?}"))?;
  inner
    .split(',')
    .map(|part| {
      part
        .trim()
        .parse::<f32>()
        .map_err(|err| format!("malformed vector component {part:?}: {err}").into())
    })
    .collect()
}

/// Every mapping row of one index plus its vector and tombstone state.
fn graph_entries(
  cluster: &MockCluster,
  codec: &KeyspaceCodec,
  spec: &KvHnsw,
) -> Result<Vec<GraphEntry>, TestError> {
  let base = spec.base_prefix()?;
  let end = strinc(&base).ok_or("index prefix has no upper bound")?;
  let packed = codec.pack_range(&base, &end);
  let mut out = Vec::new();
  for (key, value) in cluster.scan_range(&packed.start, &packed.end, cluster.tso_one(), 100_000) {
    let logical = codec.strip_key(&key).map_err(|err| err.to_string())?;
    if logical.get(base.len()).copied() != Some(HANDLE_TAG) {
      continue;
    }
    let raw_node = logical
      .get(base.len() + 1..base.len() + 9)
      .ok_or("mapping row has no node tail")?;
    let node = unbiject64(u64::from_be_bytes(raw_node.try_into()?));
    let (&space, raw) = value.split_first().ok_or("mapping row has no space byte")?;
    let vector = match cluster.get_value(&codec.pack_key(&spec.vector_key(node)?), cluster.tso_one())
    {
      Some(raw) => Some(decode_vector(&raw).map_err(|err| err.to_string())?),
      None => None,
    };
    let tombstone = cluster
      .get_value(
        &codec.pack_key(&spec.tombstone_key(node)?),
        cluster.tso_one(),
      )
      .is_some();
    out.push(GraphEntry {
      node,
      space,
      raw: raw.to_vec(),
      vector,
      tombstone,
    });
  }
  Ok(out)
}

/// Live integer-handle graph entries keyed by the complete integer handle.
fn live_int_graph(
  cluster: &MockCluster,
  codec: &KeyspaceCodec,
  spec: &KvHnsw,
) -> Result<BTreeMap<i64, Vec<f32>>, TestError> {
  let mut out = BTreeMap::new();
  for entry in graph_entries(cluster, codec, spec)? {
    if entry.space != 0 || entry.tombstone {
      continue;
    }
    let Some(vector) = entry.vector else {
      continue;
    };
    let id = decode_i64(&entry.raw).map_err(|err| err.to_string())?;
    if out.insert(id, vector).is_some() {
      return Err(format!("duplicate live graph mapping for id {id}").into());
    }
  }
  Ok(out)
}

/// Expected integer-handle vectors read from the base table.
async fn int_base_map(
  fx: &mut Fx,
  table: &str,
  col: &str,
) -> Result<BTreeMap<i64, Vec<f32>>, TestError> {
  let row_li = query_rows(
    fx,
    &format!("SELECT id, {col} FROM {table} ORDER BY id"),
  )
  .await?;
  let mut out = BTreeMap::new();
  for row in row_li {
    let id = row[0]
      .as_deref()
      .ok_or("base table id is null")?
      .parse::<i64>()
      .map_err(|err| format!("base table id: {err}"))?;
    if let Some(text) = row[1].as_deref() {
      out.insert(id, parse_vec(text)?);
    }
  }
  Ok(out)
}

/// Expected live vectors of a base table column sorted for comparison.
async fn sorted_base_vectors(fx: &mut Fx, table: &str, col: &str) -> Result<Vec<Vec<f32>>, TestError> {
  let row_li = query_rows(fx, &format!("SELECT {col} FROM {table} ORDER BY id")).await?;
  let mut out = Vec::new();
  for row in row_li {
    if let Some(text) = row.first().and_then(Option::as_deref) {
      out.push(parse_vec(text)?);
    }
  }
  sort_vectors(&mut out);
  Ok(out)
}

/// Live graph vectors of every handle space sorted for comparison.
fn sorted_live_vectors(
  cluster: &MockCluster,
  codec: &KeyspaceCodec,
  spec: &KvHnsw,
) -> Result<Vec<Vec<f32>>, TestError> {
  let mut out = Vec::new();
  for entry in graph_entries(cluster, codec, spec)? {
    if let Some(vector) = entry.vector
      && !entry.tombstone
    {
      out.push(vector);
    }
  }
  sort_vectors(&mut out);
  Ok(out)
}

fn sort_vectors(vector_li: &mut Vec<Vec<f32>>) {
  vector_li.sort_by(|left, right| {
    left
      .partial_cmp(right)
      .unwrap_or(core::cmp::Ordering::Equal)
  });
}

fn mapping_row_key(spec: &KvHnsw, node: u64) -> Result<Vec<u8>, TestError> {
  let mut key = spec.base_prefix()?;
  key.push(HANDLE_TAG);
  key.extend_from_slice(&biject64(node).to_be_bytes());
  Ok(key)
}

fn intent_row_li(cluster: &MockCluster, codec: &KeyspaceCodec, org_id: OrgId, db_id: DatabaseId) -> Vec<(Vec<u8>, Vec<u8>)> {
  let begin = anydb_catalog::hnsw_intent_db_prefix(org_id.get(), db_id.get());
  let Some(end) = strinc(&begin) else {
    return Vec::new();
  };
  let packed = codec.pack_range(&begin, &end);
  cluster
    .scan_range(&packed.start, &packed.end, cluster.tso_one(), 10_000)
    .into_iter()
    .filter_map(|(key, value)| {
      codec
        .strip_key(&key)
        .ok()
        .map(|logical| (logical.to_vec(), value))
    })
    .collect()
}

fn values_sql(row_li: &[(i64, [f32; 3])]) -> String {
  row_li
    .iter()
    .map(|(id, vector)| format!("({id}, '[{},{},{}]')", vector[0], vector[1], vector[2]))
    .collect::<Vec<_>>()
    .join(",")
}

#[test]
fn distinct_handle_batch_and_interleaved_updates_match_base_table() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let mut fx = fixture("r11p17batch").await?;
      run_sql(&mut fx, "CREATE EXTENSION IF NOT EXISTS vector").await?;
      run_sql(
        &mut fx,
        "CREATE TABLE r11p17_batch (id int PRIMARY KEY, emb vector(3))",
      )
      .await?;
      run_sql(
        &mut fx,
        "CREATE INDEX r11p17_batch_hnsw ON r11p17_batch USING hnsw (emb vector_l2_ops)",
      )
      .await?;
      let spec = index_spec(&mut fx.session, "r11p17_batch", "r11p17_batch_hnsw", "i").await?;

      let row_cnt = 64_usize;
      let init_li: Vec<(i64, [f32; 3])> = (0..row_cnt as i64)
        .map(|id| (id, [id as f32, 0.0, 0.0]))
        .collect();
      run_sql(
        &mut fx,
        &format!(
          "INSERT INTO r11p17_batch VALUES {}",
          values_sql(&init_li)
        ),
      )
      .await?;
      assert_eq!(
        live_int_graph(&fx.cluster, &fx.codec, &spec)?,
        int_base_map(&mut fx, "r11p17_batch", "emb").await?
      );

      // One explicit transaction updates every distinct handle once in a
      // mixed order, then updates some handles a second time. The old
      // per-handle scan cost N(N-1)/2 comparisons on the distinct path.
      let mut expected = BTreeMap::new();
      for (id, vector) in &init_li {
        expected.insert(*id, vector.to_vec());
      }
      run_sql(&mut fx, "BEGIN").await?;
      for step in 0..row_cnt {
        let id = ((step * 7) % row_cnt) as i64;
        let vector = [id as f32, step as f32, 1.0];
        run_sql(
          &mut fx,
          &format!(
            "UPDATE r11p17_batch SET emb = '[{},{},{}]' WHERE id = {id}",
            vector[0], vector[1], vector[2]
          ),
        )
        .await?;
        expected.insert(id, vector.to_vec());
      }
      for id in [0_i64, 1, 2, 3] {
        let vector = [id as f32, 2.0, 3.0];
        run_sql(
          &mut fx,
          &format!(
            "UPDATE r11p17_batch SET emb = '[{},{},{}]' WHERE id = {id}",
            vector[0], vector[1], vector[2]
          ),
        )
        .await?;
        expected.insert(id, vector.to_vec());
      }
      run_sql(&mut fx, "COMMIT").await?;

      let base = int_base_map(&mut fx, "r11p17_batch", "emb").await?;
      assert_eq!(base, expected, "the base table holds the final vectors");
      assert_eq!(
        live_int_graph(&fx.cluster, &fx.codec, &spec)?,
        expected,
        "the graph keeps one live entry with the last action per distinct handle"
      );
      Ok::<(), TestError>(())
    }).map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn multi_index_savepoint_rollback_and_delete_reinsert_match_base_table() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let mut fx = fixture("r11p17multi").await?;
      run_sql(&mut fx, "CREATE EXTENSION IF NOT EXISTS vector").await?;
      run_sql(
        &mut fx,
        "CREATE TABLE r11p17_multi (id int PRIMARY KEY, a vector(3), b vector(3))",
      )
      .await?;
      run_sql(
        &mut fx,
        "CREATE INDEX r11p17_multi_a ON r11p17_multi USING hnsw (a vector_l2_ops)",
      )
      .await?;
      run_sql(
        &mut fx,
        "CREATE INDEX r11p17_multi_b ON r11p17_multi USING hnsw (b vector_l2_ops)",
      )
      .await?;
      let spec_a = index_spec(&mut fx.session, "r11p17_multi", "r11p17_multi_a", "i").await?;
      let spec_b = index_spec(&mut fx.session, "r11p17_multi", "r11p17_multi_b", "i").await?;
      run_sql(
        &mut fx,
        "INSERT INTO r11p17_multi VALUES \
         (1, '[1,0,0]', '[0,0,1]'), \
         (2, '[0,1,0]', '[0,1,0]'), \
         (3, '[0,0,1]', '[1,0,0]')",
      )
      .await?;

      run_sql(&mut fx, "BEGIN").await?;
      run_sql(
        &mut fx,
        "UPDATE r11p17_multi SET a = '[2,0,0]', b = '[0,0,2]' WHERE id = 1",
      )
      .await?;
      run_sql(
        &mut fx,
        "UPDATE r11p17_multi SET a = '[0,2,0]', b = '[0,2,0]' WHERE id = 2",
      )
      .await?;
      run_sql(&mut fx, "SAVEPOINT sp").await?;
      run_sql(
        &mut fx,
        "UPDATE r11p17_multi SET a = '[9,9,9]', b = '[9,9,9]' WHERE id = 1",
      )
      .await?;
      run_sql(&mut fx, "DELETE FROM r11p17_multi WHERE id = 2").await?;
      run_sql(
        &mut fx,
        "UPDATE r11p17_multi SET a = '[3,0,0]', b = '[0,0,3]' WHERE id = 3",
      )
      .await?;
      run_sql(&mut fx, "ROLLBACK TO SAVEPOINT sp").await?;
      // Same-handle interleaving: delete then reinsert id 1 and update it
      // again, while id 2 keeps the pre-savepoint action.
      run_sql(&mut fx, "DELETE FROM r11p17_multi WHERE id = 1").await?;
      run_sql(
        &mut fx,
        "INSERT INTO r11p17_multi VALUES (1, '[4,0,0]', '[0,0,4]')",
      )
      .await?;
      run_sql(
        &mut fx,
        "UPDATE r11p17_multi SET a = '[5,0,0]', b = '[0,0,5]' WHERE id = 1",
      )
      .await?;
      run_sql(
        &mut fx,
        "UPDATE r11p17_multi SET a = '[0,5,0]', b = '[0,5,0]' WHERE id = 2",
      )
      .await?;
      run_sql(&mut fx, "COMMIT").await?;

      assert_eq!(
        live_int_graph(&fx.cluster, &fx.codec, &spec_a)?,
        int_base_map(&mut fx, "r11p17_multi", "a").await?,
        "index a matches the base column after savepoint rollback and reinsert"
      );
      assert_eq!(
        live_int_graph(&fx.cluster, &fx.codec, &spec_b)?,
        int_base_map(&mut fx, "r11p17_multi", "b").await?,
        "index b matches the base column after savepoint rollback and reinsert"
      );
      // Only the pre-savepoint state of id 2 survives, and id 1 holds the
      // last update after its reinsert.
      let base_a = int_base_map(&mut fx, "r11p17_multi", "a").await?;
      assert_eq!(base_a.get(&1), Some(&vec![5.0, 0.0, 0.0]));
      assert_eq!(base_a.get(&2), Some(&vec![0.0, 5.0, 0.0]));
      assert_eq!(base_a.get(&3), Some(&vec![0.0, 0.0, 1.0]));

      // Delete and reinsert across two committed transactions.
      run_sql(&mut fx, "DELETE FROM r11p17_multi WHERE id = 2").await?;
      run_sql(
        &mut fx,
        "INSERT INTO r11p17_multi VALUES (2, '[6,0,0]', '[0,0,6]')",
      )
      .await?;
      assert_eq!(
        live_int_graph(&fx.cluster, &fx.codec, &spec_a)?,
        int_base_map(&mut fx, "r11p17_multi", "a").await?
      );
      assert_eq!(
        live_int_graph(&fx.cluster, &fx.codec, &spec_b)?,
        int_base_map(&mut fx, "r11p17_multi", "b").await?
      );
      Ok::<(), TestError>(())
    }).map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn full_common_handles_sharing_long_prefix_stay_distinct() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let mut fx = fixture("r11p17common").await?;
      run_sql(&mut fx, "CREATE EXTENSION IF NOT EXISTS vector").await?;
      run_sql(
        &mut fx,
        "CREATE TABLE r11p17_common (id text PRIMARY KEY, emb vector(3))",
      )
      .await?;
      run_sql(
        &mut fx,
        "CREATE INDEX r11p17_common_hnsw ON r11p17_common USING hnsw (emb vector_l2_ops)",
      )
      .await?;
      let spec = index_spec(&mut fx.session, "r11p17_common", "r11p17_common_hnsw", "i").await?;
      let prefix = "k".repeat(256);
      let key_a = format!("{prefix}a");
      let key_b = format!("{prefix}b");
      run_sql(
        &mut fx,
        &format!(
          "INSERT INTO r11p17_common VALUES ('{key_a}', '[1,0,0]'), ('{key_b}', '[2,0,0]')"
        ),
      )
      .await?;
      assert_eq!(
        sorted_live_vectors(&fx.cluster, &fx.codec, &spec)?,
        sorted_base_vectors(&mut fx, "r11p17_common", "emb").await?
      );

      run_sql(&mut fx, "BEGIN").await?;
      run_sql(
        &mut fx,
        &format!(
          "UPDATE r11p17_common SET emb = '[3,0,0]' WHERE id = '{key_a}'; \
           UPDATE r11p17_common SET emb = '[4,0,0]' WHERE id = '{key_b}'; \
           UPDATE r11p17_common SET emb = '[5,0,0]' WHERE id = '{key_a}'"
        ),
      )
      .await?;
      run_sql(&mut fx, "COMMIT").await?;

      let base = sorted_base_vectors(&mut fx, "r11p17_common", "emb").await?;
      assert_eq!(base.len(), 2, "both long-prefix handles remain in the table");
      assert_eq!(
        sorted_live_vectors(&fx.cluster, &fx.codec, &spec)?,
        base,
        "full common handle comparison keeps both nodes live with their final vector"
      );
      Ok::<(), TestError>(())
    }).map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn failed_flush_keeps_intents_and_replay_matches_base_table() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let mut fx = fixture("r11p17replay").await?;
      run_sql(&mut fx, "CREATE EXTENSION IF NOT EXISTS vector").await?;
      run_sql(
        &mut fx,
        "CREATE TABLE r11p17_replay (id int PRIMARY KEY, emb vector(3))",
      )
      .await?;
      run_sql(
        &mut fx,
        "CREATE INDEX r11p17_replay_hnsw ON r11p17_replay USING hnsw (emb vector_l2_ops)",
      )
      .await?;
      let spec = index_spec(&mut fx.session, "r11p17_replay", "r11p17_replay_hnsw", "i").await?;
      run_sql(
        &mut fx,
        "INSERT INTO r11p17_replay VALUES \
         (1, '[1,0,0]'), (2, '[0,1,0]'), (3, '[0,0,1]')",
      )
      .await?;

      // Forge the forward mapping of node 4 so binding the new row 4
      // collides inside the post-commit flush after the base rows are durable.
      let forged_key = mapping_row_key(&spec, 4)?;
      raw_put_li(
        &fx.cluster,
        &fx.codec,
        vec![(forged_key.clone(), encode_i64(9999).to_vec())],
      )?;

      run_sql(&mut fx, "BEGIN").await?;
      run_sql(
        &mut fx,
        "UPDATE r11p17_replay SET emb = '[2,0,0]' WHERE id = 1",
      )
      .await?;
      run_sql(
        &mut fx,
        "UPDATE r11p17_replay SET emb = '[0,2,0]' WHERE id = 2",
      )
      .await?;
      run_sql(
        &mut fx,
        "UPDATE r11p17_replay SET emb = '[3,0,0]' WHERE id = 1",
      )
      .await?;
      run_sql(&mut fx, "DELETE FROM r11p17_replay WHERE id = 3").await?;
      run_sql(
        &mut fx,
        "INSERT INTO r11p17_replay VALUES (4, '[0,0,4]')",
      )
      .await?;
      let err = fx
        .session
        .execute_simple(
          "COMMIT",
          TimeoutBudget::empty(),
          &AbortSource::new().token(),
        )
        .await
        .expect_err("the forged mapping must fail the post-commit flush");
      assert_eq!(err.sqlstate, anydb_pg_err::SQLSTATE_INTERNAL_ERROR);

      // The base commit is durable; the intent rows stay for replay.
      let mut expected = BTreeMap::new();
      expected.insert(1, vec![3.0, 0.0, 0.0]);
      expected.insert(2, vec![0.0, 2.0, 0.0]);
      expected.insert(4, vec![0.0, 0.0, 4.0]);
      assert_eq!(int_base_map(&mut fx, "r11p17_replay", "emb").await?, expected);
      assert!(
        !intent_row_li(&fx.cluster, &fx.codec, fx.org_id, fx.db_id).is_empty(),
        "a failed flush must keep the intent rows"
      );

      // Recovery: remove the forged row, reload the database and replay.
      raw_delete_li(&fx.cluster, &fx.codec, &[forged_key])?;
      fx
        .engine
        .mark_db_stale(fx.org_id, fx.db_id, 0, None);
      run_sql(&mut fx, "SELECT count(*) FROM r11p17_replay").await?;
      assert_eq!(
        scalar_text(&mut fx.session, "SELECT count(*) FROM r11p17_replay").await?,
        "3"
      );
      assert!(
        intent_row_li(&fx.cluster, &fx.codec, fx.org_id, fx.db_id).is_empty(),
        "the replay must consume its intent rows"
      );
      assert_eq!(
        live_int_graph(&fx.cluster, &fx.codec, &spec)?,
        expected,
        "the replayed graph matches the committed base table"
      );
      Ok::<(), TestError>(())
    }).map_err(|err| err.to_string())?;
    Ok(())
  })
}
