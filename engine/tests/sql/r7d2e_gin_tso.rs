//! Regression coverage for `r7d2e`:
//! - GIN writes and deletes stamp PD TSO generations instead of local wall time
//! - advancing PD TSO across generations keeps insert/delete/compaction ordered
//!   even when the mock cluster's physical time is far behind wall-clock time

use std::{error, rc::Rc};

use anydb_base::{IndexId, TimeoutBudget, TimeoutCeiling, tso_physical_ms};
use anydb_fts::{
  gin::write::{DELTA_GEN_BITS, generation_of},
  key::{GinConfig, GinKeySpace},
};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, auth::try_auth_lookup};
use anydb_pg_proto::SqlSessionSpi;
use anydb_spi_kv::{KeyRange, KvStore};
use anydb_store::index_range;
use hio::MockRuntime;
use hio_sync::AbortSource;
use probe_store::ProbeStore;
use simple::exec;

use crate::{probe_store, simple, support};

type TestResult = Result<(), Box<dyn error::Error>>;

async fn count_gen_delta_keys<B: KvStore + Clone + 'static>(
  backend: &B,
  phys_table_id: i64,
  index_id: i64,
  space: &GinKeySpace,
  expected_gen: u32,
) -> Result<usize, Box<dyn error::Error>> {
  let (begin, end) = index_range(phys_table_id, index_id).to_kv_bounds();
  let pair_li = backend
    .scan(&KeyRange::forward(begin, end, 10_000), None, None)
    .await?;
  Ok(
    pair_li
      .into_iter()
      .filter(
        |pair| matches!(space.parse_delta(&pair.key), Ok((gen_val, ..)) if gen_val == expected_gen),
      )
      .count(),
  )
}

#[test]
fn gin_insert_delete_and_copy_use_pd_tso_generations() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let cluster = MockKvCluster::new();
    let codec = support::resolve_keyspace(&cluster, &cfg)?;
    let (store, metric) = ProbeStore::new(cluster.scoped(codec.clone()));
    let engine = Rc::new(EngineCtx::from_backend_with_keyspace(store, codec, &cfg)?);
    let (org, db, role) = engine
      .seed("gin_tso_org", "gin_tso_db", "gin_user", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org, db, role).expect("auth lookup requires non-zero tenant and role ids").identity.clone();
    let mut sess = EmbedSqlSession::new(Rc::clone(&engine), auth);

    exec(
      &mut sess,
      "CREATE TABLE docs (id int8 PRIMARY KEY, body text);
       CREATE INDEX docs_gin ON docs USING gin (to_tsvector('english', body));",
    )
    .await?;
    let ids = exec(
      &mut sess,
      "SELECT c_tbl.relfilenode::text, c_idx.oid::text
       FROM pg_class c_tbl, pg_class c_idx
       WHERE c_tbl.relname = 'docs' AND c_idx.relname = 'docs_gin';",
    )
    .await?;
    let phys_table_id: i64 = String::from_utf8_lossy(
      ids.row_li[0][0].as_deref().ok_or("missing relfilenode")?,
    )
    .parse()?;
    let index_id: u64 =
      String::from_utf8_lossy(ids.row_li[0][1].as_deref().ok_or("missing index oid")?).parse()?;
    let gin_space = GinKeySpace::new(GinConfig::new(phys_table_id, IndexId::new(index_id)))?;

    let initial_tso = engine.probe().tso.tso().await?;
    let gen0 = generation_of(tso_physical_ms(initial_tso));
    assert_eq!(gen0, 0, "MemKvStore starts at generation 0");

    exec(
      &mut sess,
      "INSERT INTO docs VALUES (1, 'alpha beta'), (2, 'gamma delta');",
    )
    .await?;
    let idx_i64 = i64::try_from(index_id)?;
    assert!(
      count_gen_delta_keys(&engine.kv_backend(), phys_table_id, idx_i64, &gin_space, gen0).await?
        > 0,
      "initial GIN insert must stamp TSO generation {gen0}, not local wall clock"
    );

    // Advance physical TSO by two delta generations without sleeping or changing wall time.
    metric.ts_offset_ms.set(2 << DELTA_GEN_BITS);
    let next_tso = engine.probe().tso.tso().await?;
    let gen2 = generation_of(tso_physical_ms(next_tso));
    assert!(gen2 >= gen0 + 2);

    // Delete doc 1 via SQL and insert doc 3 via COPY FROM STDIN, then commit inside PL/pgSQL.
    exec(&mut sess, "DELETE FROM docs WHERE id = 1;").await?;
    let abort = AbortSource::new();
    let token = abort.token();
    let budget = TimeoutBudget::empty();
    let _ = sess
      .execute_simple("COPY docs FROM STDIN", budget, &token)
      .await
      .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
    sess
      .copy_in_data(b"3\tepsilon zeta\n", budget, &token)
      .await
      .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
    let _ = sess
      .copy_in_finish(budget, &token)
      .await
      .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
    exec(
      &mut sess,
      "DO $$
       BEGIN
         INSERT INTO docs VALUES (4, 'theta iota');
         COMMIT;
       END $$;",
    )
    .await?;

    assert!(
      count_gen_delta_keys(&engine.kv_backend(), phys_table_id, idx_i64, &gin_space, gen2).await?
        > 0,
      "post-advance delete/copy/sp commit must stamp generation {gen2}"
    );

    let deleted_hit = exec(
      &mut sess,
      "SELECT id FROM docs WHERE to_tsvector('english', body) @@ to_tsquery('english', 'alpha') ORDER BY id;",
    )
    .await?;
    assert!(deleted_hit.row_li.is_empty());

    let live_hit = exec(
      &mut sess,
      "SELECT id FROM docs WHERE to_tsvector('english', body) @@ to_tsquery('english', 'epsilon | theta') ORDER BY id;",
    )
    .await?;
    assert_eq!(live_hit.row_li.len(), 2);
    assert_eq!(live_hit.row_li[0][0].as_deref(), Some(b"3".as_slice()));
    assert_eq!(live_hit.row_li[1][0].as_deref(), Some(b"4".as_slice()));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
