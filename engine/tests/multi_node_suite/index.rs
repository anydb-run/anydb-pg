use anydb_base::{DatabaseId, OrgId};
use support::SimEngine;

use super::*;
use crate::support;

#[test]
fn hnsw_index_survives_catalog_reload() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node_a = Rc::new(support::mock_engine(&cfg)?);
      let (org, db, role) = node_a
        .seed("vec_t", "vec_db", "vec_u", TimeoutCeiling::default())
        .await?;
      let node_b = Rc::new(node_a.clone_core(&cfg)?);
      let auth = try_auth_lookup(org.clone(), db.clone(), role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity
        .clone();
      let mut sess_a = EmbedSqlSession::new(Rc::clone(&node_a), auth.clone());
      let mut sess_b = EmbedSqlSession::new(Rc::clone(&node_b), auth.clone());

      exec(&mut sess_a, "CREATE EXTENSION vector").await?;
      exec(
        &mut sess_a,
        "CREATE TABLE vec_docs (id int4 PRIMARY KEY, emb vector(3))",
      )
      .await?;
      exec(
        &mut sess_a,
        "CREATE INDEX vec_docs_hnsw ON vec_docs USING hnsw (emb vector_l2_ops)",
      )
      .await?;
      let table_id = node_a
        .probe()
        .dir
        .borrow()
        .table(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          "vec_docs",
        )
        .map(|embed| embed.meta.table_id.get())
        .ok_or("missing vec_docs")?;
      assert!(node_a.tier2.has_hnsw(table_id));

      node_b.mark_db_stale(OrgId::new(org.tenant_id), db.db_id, 0, None);
      node_b
        .ensure_db_loaded(OrgId::new(org.tenant_id), db.db_id, TimeoutBudget::empty())
        .await?;
      assert!(
        node_b.tier2.has_hnsw(table_id),
        "HNSW definition did not survive reload_catalog"
      );
      exec(&mut sess_a, "DROP INDEX vec_docs_hnsw").await?;

      node_b.mark_db_stale(OrgId::new(org.tenant_id), db.db_id, 0, None);
      node_b
        .ensure_db_loaded(OrgId::new(org.tenant_id), db.db_id, TimeoutBudget::empty())
        .await?;
      assert!(
        !node_b.tier2.has_hnsw(table_id),
        "dropped HNSW definition still restored after reload_catalog"
      );
      assert_eq!(
        scalar(&exec(&mut sess_b, "SELECT count(*) FROM vec_docs").await?),
        "0"
      );
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())
  })
}
