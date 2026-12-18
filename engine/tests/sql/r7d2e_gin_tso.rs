//! Regression coverage for `r7d2e`:
//! - GIN writes and deletes stamp PD TSO generations instead of local wall time
//! - advancing PD TSO across generations keeps insert/delete/compaction ordered
//!   even when the mock cluster's physical time is far behind wall-clock time

use std::{error, rc::Rc};

use anydb_base::{IndexId, TimeoutBudget, TimeoutCeiling, tso_physical_ms};
use anydb_fts::{
  GinConfig, GinKeySpace,
  gin::{DELTA_GEN_BITS, generation_of},
};
use anydb_kv::KeyspaceCodec;
use anydb_kv_mock::MockCluster;
use anydb_pg_engine::{EmbedSqlSession, auth::auth_lookup};
use anydb_pg_proto::SqlSessionSpi;
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use hio_sync::AbortSource;
use simple::exec;

use crate::{
  simple,
  support::{self, SimEngine},
};

type TestResult = Result<(), Box<dyn error::Error>>;

fn count_gen_delta_keys(
  cluster: &MockCluster,
  codec: &KeyspaceCodec,
  space: &GinKeySpace,
  expected_gen: u32,
) -> usize {
  let keyspace_prefix = codec.pack_key(&[]);
  cluster
    .key_li()
    .into_iter()
    .filter(|raw| {
      let Some(user_key) = raw.strip_prefix(keyspace_prefix.as_slice()) else {
        return false;
      };
      matches!(space.parse_delta(user_key), Ok((gen_val, ..)) if gen_val == expected_gen)
    })
    .count()
}

#[test]
fn gin_insert_delete_and_copy_use_pd_tso_generations() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg)?);
    let cluster = engine.sim_cluster().ok_or("missing sim cluster")?;
    let codec = support::resolve_keyspace(&cluster, &cfg)?;
    let (org, db, role) = engine
      .seed("gin_tso_org", "gin_tso_db", "gin_user", TimeoutCeiling::default())
      .await?;
    let auth = auth_lookup(org, db, role).identity.clone();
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
    let gin_space = GinKeySpace::new(GinConfig::new(phys_table_id, IndexId::new(index_id), None))?;

    let initial_tso = engine.probe().tso.tso().await?;
    let gen0 = generation_of(tso_physical_ms(initial_tso));
    assert_eq!(gen0, 0, "MockCluster starts near 1_000_000 ms (generation 0)");

    exec(
      &mut sess,
      "INSERT INTO docs VALUES (1, 'alpha beta'), (2, 'gamma delta');",
    )
    .await?;
    assert!(
      count_gen_delta_keys(&cluster, &codec, &gin_space, gen0) > 0,
      "initial GIN insert must stamp PD TSO generation {gen0}, not local wall clock"
    );

    // Advance PD TSO by two delta generations without sleeping or changing wall time.
    cluster.advance_physical_ms(2 << DELTA_GEN_BITS);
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
      count_gen_delta_keys(&cluster, &codec, &gin_space, gen2) > 0,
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
