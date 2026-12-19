//! r11p17 HNSW commit-time deduplication and replay coverage.
//!
//! Repro condition of the old implementation: one statement stages `N`
//! distinct handles of one HNSW index once each. Both `group_pending_li` and
//! `apply_hnsw_group` scanned the growing vector with `iter_mut().find`, so the
//! distinct-handle path performed `N * (N - 1) / 2` full handle comparisons
//! (`N = 64` is 2016 comparisons) even with one index and no duplicate
//! handles. The end-to-end cases below cover the ordered-map path through
//! multi-row statements, PL/pgSQL batches, multiple indexes, common handles
//! sharing a long prefix, delete then reinsert, and a failed post-commit flush
//! replayed from intent rows, each compared against the base table. Savepoint
//! truncation is covered through a PL/pgSQL exception block because the SQL
//! layer rejects HNSW DML inside an explicit transaction block.

#![cfg(feature = "pgvector")]

use std::{cmp::Ordering, collections::BTreeMap, error, rc::Rc};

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

#[path = "support/mapping.rs"]
mod mapping;
#[path = "support/worker.rs"]
mod worker;

/// Minimal scalar query helper required by `support/mapping.rs`.
mod hnsw {
  use std::error;

  use anydb_base::TimeoutBudget;
  use anydb_kv_mock::MockTiKvClient;
  use anydb_pg_engine::EmbedSqlSession;
  use anydb_pg_proto::{ExecOutput, SessionExecSpi};
  use hio_sync::AbortSource;

  use crate::worker::diag;

  pub(super) async fn scalar_text(
    session: &mut EmbedSqlSession<MockTiKvClient>,
    sql: &str,
  ) -> Result<String, Box<dyn error::Error>> {
    let out = session
      .execute_simple(sql, TimeoutBudget::empty(), &AbortSource::new().token())
      .await
      .map_err(diag)?;
    let [ExecOutput::RowSet(batch)] = out.as_slice() else {
      return Err("row set expected".into());
    };
    let cell = batch
      .row_li
      .first()
      .and_then(|row| row.first())
      .ok_or("scalar query returned no cell")?
      .unwrap_or_default();
    Ok(String::from_utf8_lossy(cell).into_owned())
  }
}

use hnsw::scalar_text;
use mapping::{index_spec, raw_delete_li, raw_put_li};
use worker::{diag, on_worker};

type TestError = Box<dyn error::Error>;
type TestResult = Result<(), TestError>;
type RawRow = (Vec<u8>, Vec<u8>);

/// One graph mapping row plus the node state it names.
struct GraphEntry {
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
  let row_li = query_rows(fx, &format!("SELECT id, {col} FROM {table} ORDER BY id")).await?;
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
async fn sorted_base_vectors(
  fx: &mut Fx,
  table: &str,
  col: &str,
) -> Result<Vec<Vec<f32>>, TestError> {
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

fn sort_vectors(vector_li: &mut [Vec<f32>]) {
  vector_li.sort_by(|left, right| left.partial_cmp(right).unwrap_or(Ordering::Equal));
}

fn mapping_row_key(spec: &KvHnsw, node: u64) -> Result<Vec<u8>, TestError> {
  let mut key = spec.base_prefix()?;
  key.push(HANDLE_TAG);
  key.extend_from_slice(&biject64(node).to_be_bytes());
  Ok(key)
}

fn intent_row_li(
  cluster: &MockCluster,
  codec: &KeyspaceCodec,
  org_id: OrgId,
  db_id: DatabaseId,
) -> Vec<RawRow> {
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
fn distinct_handle_batch_and_duplicate_updates_match_base_table() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt
      .block_on(async {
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
        let spec =
          index_spec(&mut fx.session, "r11p17_batch", "r11p17_batch_hnsw", "i").await?;

        // One statement stages 64 distinct handles into one flush group; the
        // old per-handle scan did 64 * 63 / 2 = 2016 handle comparisons here.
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

        // One multi-row statement updates every distinct handle in a mixed
        // order, staging all 64 puts in one group.
        let mut expected = BTreeMap::new();
        for (id, vector) in &init_li {
          expected.insert(*id, vector.to_vec());
        }
        let mut case_sql = String::new();
        for step in 0..row_cnt {
          let id = ((step * 7) % row_cnt) as i64;
          let vector = [id as f32, step as f32, 1.0];
          case_sql.push_str(&format!(
            " WHEN id = {id} THEN '[{},{},{}]'",
            vector[0], vector[1], vector[2]
          ));
          expected.insert(id, vector.to_vec());
        }
        run_sql(
          &mut fx,
          &format!("UPDATE r11p17_batch SET emb = CASE{case_sql} ELSE emb END"),
        )
        .await?;

        // Repeated handles in one routine call stage several actions for the
        // same handle in one commit; only the last action must survive.
        run_sql(
          &mut fx,
          "CREATE FUNCTION r11p17_batch_touch() RETURNS void LANGUAGE plpgsql AS $$ \
           BEGIN \
             UPDATE r11p17_batch SET emb = '[10,20,30]' WHERE id = 0; \
             UPDATE r11p17_batch SET emb = '[11,21,31]' WHERE id = 1; \
             UPDATE r11p17_batch SET emb = '[12,22,32]' WHERE id = 0; \
             UPDATE r11p17_batch SET emb = '[13,23,33]' WHERE id = 1; \
           END $$",
        )
        .await?;
        run_sql(&mut fx, "SELECT r11p17_batch_touch()").await?;
        expected.insert(0, vec![12.0, 22.0, 32.0]);
        expected.insert(1, vec![13.0, 23.0, 33.0]);

        let base = int_base_map(&mut fx, "r11p17_batch", "emb").await?;
        assert_eq!(base, expected, "the base table holds the final vectors");
        assert_eq!(
          live_int_graph(&fx.cluster, &fx.codec, &spec)?,
          expected,
          "the graph keeps one live entry with the last action per distinct handle"
        );
        Ok::<(), TestError>(())
      })
      .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn multi_index_savepoint_rollback_and_delete_reinsert_match_base_table() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt
      .block_on(async {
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

        // The PL/pgSQL exception block opens a subtransaction: its HNSW
        // mutations must roll back through the savepoint truncation while the
        // pre-savepoint mutations and later reinsert still commit.
        run_sql(
          &mut fx,
          "CREATE FUNCTION r11p17_multi_tx() RETURNS void LANGUAGE plpgsql AS $$ \
           BEGIN \
             UPDATE r11p17_multi SET a = '[2,0,0]', b = '[0,0,2]' WHERE id = 1; \
             UPDATE r11p17_multi SET a = '[0,2,0]', b = '[0,2,0]' WHERE id = 2; \
             BEGIN \
               UPDATE r11p17_multi SET a = '[9,9,9]', b = '[9,9,9]' WHERE id = 1; \
               DELETE FROM r11p17_multi WHERE id = 2; \
               UPDATE r11p17_multi SET a = '[3,0,0]', b = '[0,0,3]' WHERE id = 3; \
               INSERT INTO r11p17_multi VALUES (4, '[8,8,8]', '[8,8,8]'); \
               RAISE EXCEPTION 'r11p17 undo'; \
             EXCEPTION WHEN OTHERS THEN \
               NULL; \
             END; \
             DELETE FROM r11p17_multi WHERE id = 1; \
             INSERT INTO r11p17_multi VALUES (1, '[4,0,0]', '[0,0,4]'); \
             UPDATE r11p17_multi SET a = '[5,0,0]', b = '[0,0,5]' WHERE id = 1; \
             UPDATE r11p17_multi SET a = '[0,5,0]', b = '[0,5,0]' WHERE id = 2; \
           END $$",
        )
        .await?;
        run_sql(&mut fx, "SELECT r11p17_multi_tx()").await?;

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
        let base_a = int_base_map(&mut fx, "r11p17_multi", "a").await?;
        assert_eq!(base_a.len(), 3, "rolled-back insert must not survive");
        assert_eq!(base_a.get(&1), Some(&vec![5.0, 0.0, 0.0]));
        assert_eq!(base_a.get(&2), Some(&vec![0.0, 5.0, 0.0]));
        assert_eq!(base_a.get(&3), Some(&vec![0.0, 0.0, 1.0]));

        // Delete and reinsert across two committed statements.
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
      })
      .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn full_common_handles_sharing_long_prefix_stay_distinct() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt
      .block_on(async {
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
        let spec =
          index_spec(&mut fx.session, "r11p17_common", "r11p17_common_hnsw", "i").await?;
        let prefix = "k".repeat(512);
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

        // Repeated common handles with a 512-byte shared prefix staged in one
        // routine call: full handle comparison keeps both keys distinct and
        // keeps the last action.
        run_sql(
          &mut fx,
          &format!(
            "CREATE FUNCTION r11p17_common_tx() RETURNS void LANGUAGE plpgsql AS $$ \
             BEGIN \
               UPDATE r11p17_common SET emb = '[3,0,0]' WHERE id = '{key_a}'; \
               UPDATE r11p17_common SET emb = '[4,0,0]' WHERE id = '{key_b}'; \
               UPDATE r11p17_common SET emb = '[5,0,0]' WHERE id = '{key_a}'; \
             END $$"
          ),
        )
        .await?;
        run_sql(&mut fx, "SELECT r11p17_common_tx()").await?;

        let base = sorted_base_vectors(&mut fx, "r11p17_common", "emb").await?;
        let expected = vec![vec![4.0, 0.0, 0.0], vec![5.0, 0.0, 0.0]];
        assert_eq!(base, expected, "both long-prefix handles keep their last vector");
        assert_eq!(
          sorted_live_vectors(&fx.cluster, &fx.codec, &spec)?,
          expected,
          "full common handle comparison keeps both nodes live with their final vector"
        );
        Ok::<(), TestError>(())
      })
      .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn failed_flush_keeps_intents_and_replay_matches_base_table() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt
      .block_on(async {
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
        let spec =
          index_spec(&mut fx.session, "r11p17_replay", "r11p17_replay_hnsw", "i").await?;
        run_sql(
          &mut fx,
          "INSERT INTO r11p17_replay VALUES \
           (1, '[1,0,0]'), (2, '[0,1,0]'), (3, '[0,0,1]')",
        )
        .await?;

        // Forge the forward mapping of node 5 so binding the new row 5
        // collides inside the post-commit flush after the base rows are
        // durable.
        let forged_key = mapping_row_key(&spec, 5)?;
        raw_put_li(
          &fx.cluster,
          &fx.codec,
          vec![(forged_key.clone(), encode_i64(9999).to_vec())],
        )?;

        run_sql(
          &mut fx,
          "CREATE FUNCTION r11p17_replay_tx() RETURNS void LANGUAGE plpgsql AS $$ \
           BEGIN \
             UPDATE r11p17_replay SET emb = '[2,0,0]' WHERE id = 1; \
             UPDATE r11p17_replay SET emb = '[0,2,0]' WHERE id = 2; \
             UPDATE r11p17_replay SET emb = '[3,0,0]' WHERE id = 1; \
             DELETE FROM r11p17_replay WHERE id = 3; \
             INSERT INTO r11p17_replay VALUES (4, '[0,0,4]'); \
             INSERT INTO r11p17_replay VALUES (5, '[0,0,5]'); \
           END $$",
        )
        .await?;
        let err = fx
          .session
          .execute_simple(
            "SELECT r11p17_replay_tx()",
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
        expected.insert(5, vec![0.0, 0.0, 5.0]);
        assert_eq!(int_base_map(&mut fx, "r11p17_replay", "emb").await?, expected);
        assert!(
          !intent_row_li(&fx.cluster, &fx.codec, fx.org_id, fx.db_id).is_empty(),
          "a failed flush must keep the intent rows"
        );

        // Recovery: remove the forged row, reload the database and replay.
        raw_delete_li(&fx.cluster, &fx.codec, &[forged_key])?;
        fx.engine.mark_db_stale(fx.org_id, fx.db_id, 0, None);
        run_sql(&mut fx, "SELECT count(*) FROM r11p17_replay").await?;
        assert_eq!(
          scalar_text(&mut fx.session, "SELECT count(*) FROM r11p17_replay").await?,
          "4"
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
      })
      .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn composite_pk_handles_keep_distinct_last_action() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt
      .block_on(async {
        let mut fx = fixture("r13p9comp").await?;
        run_sql(&mut fx, "CREATE EXTENSION IF NOT EXISTS vector").await?;
        run_sql(
          &mut fx,
          "CREATE TABLE r13p9_comp (k1 text NOT NULL, k2 int NOT NULL, emb vector(3), PRIMARY KEY (k1, k2))",
        )
        .await?;
        run_sql(
          &mut fx,
          "CREATE INDEX r13p9_comp_hnsw ON r13p9_comp USING hnsw (emb vector_l2_ops)",
        )
        .await?;
        let spec =
          index_spec(&mut fx.session, "r13p9_comp", "r13p9_comp_hnsw", "i").await?;
        run_sql(
          &mut fx,
          "INSERT INTO r13p9_comp VALUES \
           ('a', 1, '[1,0,0]'), ('a', 2, '[2,0,0]'), ('b', 1, '[3,0,0]')",
        )
        .await?;
        run_sql(
          &mut fx,
          "CREATE FUNCTION r13p9_comp_tx() RETURNS void LANGUAGE plpgsql AS $$ \
           BEGIN \
             UPDATE r13p9_comp SET emb = '[4,0,0]' WHERE k1 = 'a' AND k2 = 1; \
             UPDATE r13p9_comp SET emb = '[5,0,0]' WHERE k1 = 'a' AND k2 = 2; \
             UPDATE r13p9_comp SET emb = '[6,0,0]' WHERE k1 = 'b' AND k2 = 1; \
             UPDATE r13p9_comp SET emb = '[7,0,0]' WHERE k1 = 'a' AND k2 = 1; \
             UPDATE r13p9_comp SET emb = '[8,0,0]' WHERE k1 = 'b' AND k2 = 1; \
           END $$",
        )
        .await?;
        run_sql(&mut fx, "SELECT r13p9_comp_tx()").await?;

        let expected = vec![
          vec![5.0, 0.0, 0.0],
          vec![7.0, 0.0, 0.0],
          vec![8.0, 0.0, 0.0],
        ];
        assert_eq!(
          sorted_live_vectors(&fx.cluster, &fx.codec, &spec)?,
          expected,
          "composite key handles stay distinct and keep only their last action"
        );
        Ok::<(), TestError>(())
      })
      .map_err(|err| err.to_string())?;
    Ok(())
  })
}
