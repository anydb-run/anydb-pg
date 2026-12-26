//! End-to-end SQL vector DML and HNSW storage usage accounting regression test.

use std::{error::Error, rc::Rc};

use anydb_base::TimeoutCeiling;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, auth::try_auth_lookup};
use hio::MockRuntime;

#[path = "support/pl_sql.rs"]
mod pl_sql;
#[path = "support/mod.rs"]
mod support;

#[cfg(feature = "pgvector")]
#[test]
fn hnsw_usage_delta_tracks_sql_vector_dml_and_index_bytes() -> Result<(), Box<dyn Error>> {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg)?);
    let (org, db, role) = engine
      .seed("vec_org", "vec_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org.clone(), db.clone(), role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    let org_id = anydb_base::OrgId::new(org.tenant_id);
    let db_id = db.db_id;
    let mut sess = EmbedSqlSession::new(Rc::clone(&engine), auth);

    pl_sql::exec_all(
      &mut sess,
      "CREATE EXTENSION IF NOT EXISTS vector;
       CREATE TABLE vecs (id int8 PRIMARY KEY, emb vector(3));
       CREATE INDEX vecs_hnsw ON vecs USING hnsw (emb vector_l2_ops);",
    )
    .await?;
    let after_ddl = engine.committed_usage(org_id, db_id).storage_byte_delta;
    assert!(after_ddl >= 0);

    pl_sql::exec_all(
      &mut sess,
      "INSERT INTO vecs VALUES (1, '[1,0,0]'), (2, '[0,1,0]'), (3, '[0,0,1]');",
    )
    .await?;
    let after_insert = engine.committed_usage(org_id, db_id).storage_byte_delta;
    assert!(
      after_insert > after_ddl,
      "inserting indexed vectors must increase storage_byte_delta ({after_insert} vs {after_ddl})"
    );

    pl_sql::exec_all(
      &mut sess,
      "UPDATE vecs SET emb = '[0.5,0.5,0]' WHERE id = 1;",
    )
    .await?;
    let after_update = engine.committed_usage(org_id, db_id).storage_byte_delta;
    assert!(after_update > 0);

    let top_id = pl_sql::cell_str(
      &mut sess,
      "SELECT id FROM vecs ORDER BY emb <-> '[0,1,0]' LIMIT 1",
    )
    .await?;
    assert_eq!(top_id.as_deref(), Some("2"));

    let bad_dim = pl_sql::exec_err(&mut sess, "INSERT INTO vecs VALUES (4, '[1,0]');").await?;
    assert_eq!(bad_dim, "22000");

    pl_sql::exec_all(&mut sess, "DELETE FROM vecs WHERE id = 3;").await?;
    let after_delete = engine.committed_usage(org_id, db_id).storage_byte_delta;
    assert!(after_delete >= 0);
    Ok::<(), Box<dyn Error>>(())
  }))
}
