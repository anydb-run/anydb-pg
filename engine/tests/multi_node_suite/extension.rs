use anydb_base::{DatabaseId, OrgId};
use support::SimEngine;

use super::*;
use crate::support;

#[test]
fn multi_database_isolation_for_extensions_and_indexes() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node_a = Rc::new(support::mock_engine(&cfg)?);
      let (org, db, role) = node_a
        .seed("iso_t", "iso_db", "iso_u", TimeoutCeiling::default())
        .await?;
      let db2 = node_a
        .create_database(OrgId::new(org.tenant_id), "iso_db2", role.role_id)
        .await?;
      let auth1 = try_auth_lookup(org.clone(), db.clone(), role.clone())
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity;
      let auth2 = try_auth_lookup(org, db2, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity;
      let mut sess1 = EmbedSqlSession::new(Rc::clone(&node_a), auth1.clone());
      let mut sess2 = EmbedSqlSession::new(Rc::clone(&node_a), auth2.clone());

      // The same extension installs independently in two databases.
      exec(&mut sess1, "CREATE EXTENSION vector").await?;
      exec(&mut sess2, "CREATE EXTENSION vector").await?;
      assert_eq!(
        scalar(&exec(&mut sess1, "SELECT count(*) FROM pg_extension").await?),
        "1"
      );
      assert_eq!(
        scalar(&exec(&mut sess2, "SELECT count(*) FROM pg_extension").await?),
        "1"
      );

      // Same-named SQL routines stay in their own database.
      exec(
        &mut sess1,
        "CREATE FUNCTION iso_fn(x int8) RETURNS int8 LANGUAGE sql AS 'SELECT x + 1'",
      )
      .await?;
      exec(
        &mut sess2,
        "CREATE FUNCTION iso_fn(x int8) RETURNS int8 LANGUAGE sql AS 'SELECT x + 2'",
      )
      .await?;
      assert_eq!(scalar(&exec(&mut sess1, "SELECT iso_fn(1)").await?), "2");
      assert_eq!(scalar(&exec(&mut sess2, "SELECT iso_fn(1)").await?), "3");

      // GIN and HNSW indexes of one database are invisible to DROP INDEX in
      // another database, even when the names match.
      for sess in [&mut sess1, &mut sess2] {
        exec(
          sess,
          "CREATE TABLE iso_docs (id int4 PRIMARY KEY, body text)",
        )
        .await?;
        exec(
          sess,
          "CREATE INDEX iso_gin ON iso_docs USING gin (to_tsvector('simple', body))",
        )
        .await?;
        exec(
          sess,
          "CREATE TABLE iso_vec (id int4 PRIMARY KEY, emb vector(3))",
        )
        .await?;
        exec(
          sess,
          "CREATE INDEX iso_hnsw ON iso_vec USING hnsw (emb vector_l2_ops)",
        )
        .await?;
      }
      let auth1_org = OrgId::new(auth1.tenant_id.get());
      let auth1_db = DatabaseId::new(auth1.db_id.get());
      let auth2_db = DatabaseId::new(auth2.db_id.get());
      let table_id = |db_id| {
        node_a
          .probe()
          .dir
          .borrow()
          .table(auth1_org, db_id, "iso_docs")
          .map(|embed| embed.meta.table_id.get())
      };
      let t1 = table_id(auth1_db).ok_or("missing iso_docs in db1")?;
      let t2 = table_id(auth2_db).ok_or("missing iso_docs in db2")?;
      assert!(node_a.tier2.has_gin(t1) && node_a.tier2.has_gin(t2));
      exec(&mut sess1, "DROP INDEX iso_gin").await?;
      assert!(!node_a.tier2.has_gin(t1));
      assert!(node_a.tier2.has_gin(t2));

      let vec_id = |db_id| {
        node_a
          .probe()
          .dir
          .borrow()
          .table(auth1_org, db_id, "iso_vec")
          .map(|embed| embed.meta.table_id.get())
      };
      let v1 = vec_id(auth1_db).ok_or("missing iso_vec in db1")?;
      let v2 = vec_id(auth2_db).ok_or("missing iso_vec in db2")?;
      assert!(node_a.tier2.has_hnsw(v1) && node_a.tier2.has_hnsw(v2));
      exec(&mut sess1, "DROP INDEX iso_hnsw").await?;
      assert!(!node_a.tier2.has_hnsw(v1));
      assert!(node_a.tier2.has_hnsw(v2));

      // Dropping in one database leaves the other installation intact.
      exec(&mut sess1, "DROP EXTENSION vector").await?;
      assert_eq!(
        scalar(&exec(&mut sess1, "SELECT count(*) FROM pg_extension").await?),
        "0"
      );
      assert_eq!(
        scalar(&exec(&mut sess2, "SELECT count(*) FROM pg_extension").await?),
        "1"
      );
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())
  })
}

#[test]
fn extension_names_are_unique_per_database_across_schemas() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node_a = Rc::new(support::mock_engine(&cfg)?);
      let (org, db, role) = node_a
        .seed("xdb_t", "xdb_db", "xdb_u", TimeoutCeiling::default())
        .await?;
      let db2 = node_a
        .create_database(OrgId::new(org.tenant_id), "xdb_db2", role.role_id)
        .await?;
      let node_b = Rc::new(node_a.clone_core(&cfg)?);
      let auth1 = try_auth_lookup(org.clone(), db.clone(), role.clone())
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity;
      let auth2 = try_auth_lookup(org, db2, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity;
      let mut sess1 = EmbedSqlSession::new(Rc::clone(&node_a), auth1.clone());
      let mut sess2 = EmbedSqlSession::new(Rc::clone(&node_a), auth2);
      let mut sess_b = EmbedSqlSession::new(Rc::clone(&node_b), auth1.clone());

      exec(&mut sess1, "CREATE SCHEMA s1").await?;
      exec(&mut sess1, "CREATE SCHEMA s2").await?;
      // Node B learns the schemas but not the extension installed afterwards.

      exec(&mut sess1, "CREATE EXTENSION vector SCHEMA s1").await?;

      // Extension names are unique per database: the target schema differs
      // but the live scan across every schema must still report a conflict.
      let conflict = try_exec(&mut sess_b, "CREATE EXTENSION vector SCHEMA s2").await;
      assert!(
        conflict
          .as_ref()
          .err()
          .is_some_and(|diag| diag.sqlstate == "42710"),
        "cross-schema extension conflict not detected: {conflict:?}"
      );

      // Another database never installed the extension, so both ALTER forms
      // must fail instead of touching the global registry entry.
      let set_schema = try_exec(&mut sess2, "ALTER EXTENSION vector SET SCHEMA public").await;
      assert!(
        set_schema
          .as_ref()
          .err()
          .is_some_and(|diag| diag.sqlstate == "42704"),
        "alter set schema in another database was not rejected: {set_schema:?}"
      );
      let update = try_exec(&mut sess2, "ALTER EXTENSION vector UPDATE").await;
      assert!(
        update
          .as_ref()
          .err()
          .is_some_and(|diag| diag.sqlstate == "42704"),
        "alter update in another database was not rejected: {update:?}"
      );

      // No stray row was written into the rejected target schema.
      let auth1_org = OrgId::new(auth1.tenant_id.get());
      let auth1_db = DatabaseId::new(auth1.db_id.get());
      let schema_id = |name: &str| {
        node_a
          .probe()
          .dir
          .borrow()
          .schema(auth1_org, auth1_db, name)
          .map(|schema| schema.schema_id)
      };
      let s1_id = schema_id("s1").ok_or("missing schema s1")?;
      let s2_id = schema_id("s2").ok_or("missing schema s2")?;
      let s1_cnt = node_a
        .probe()
        .kv
        .list_extension_li(auth1_org, auth1_db, s1_id, TimeoutBudget::empty())
        .await
        .map_err(|err| err.to_string())?
        .len();
      let s2_cnt = node_a
        .probe()
        .kv
        .list_extension_li(auth1_org, auth1_db, s2_id, TimeoutBudget::empty())
        .await
        .map_err(|err| err.to_string())?
        .len();
      assert_eq!(s1_cnt, 1);
      assert_eq!(s2_cnt, 0);
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())
  })
}

#[test]
fn failed_builtin_extension_install_leaves_no_row() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node = Rc::new(support::mock_engine(&cfg)?);
      let (org, db, role) = node
        .seed(
          "ext_fail_t",
          "ext_fail_db",
          "ext_fail_u",
          TimeoutCeiling::default(),
        )
        .await?;
      let auth = try_auth_lookup(org, db, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity;
      let mut sess = EmbedSqlSession::new(Rc::clone(&node), auth.clone());

      let bad = try_exec(&mut sess, "CREATE EXTENSION hstore VERSION 'bogus'").await;
      assert!(
        bad
          .as_ref()
          .err()
          .is_some_and(|diag| diag.sqlstate == "22000"),
        "invalid builtin version was not rejected: {bad:?}"
      );
      assert!(
        !node.probe().plugin_reg.borrow().is_installed("hstore"),
        "failed install left the registry entry behind"
      );
      let auth_org = OrgId::new(auth.tenant_id.get());
      let auth_db = DatabaseId::new(auth.db_id.get());
      let schema_id = node
        .probe()
        .dir
        .borrow()
        .schema(auth_org, auth_db, "public")
        .map(|schema| schema.schema_id)
        .ok_or("missing public schema")?;
      let ext_cnt = node
        .probe()
        .kv
        .list_extension_li(auth_org, auth_db, schema_id, TimeoutBudget::empty())
        .await
        .map_err(|err| err.to_string())?
        .len();
      assert_eq!(ext_cnt, 0, "failed install wrote a SYS_META_EXT row");
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())
  })
}

#[test]
fn cross_node_plpgsql_function_conflict_and_replace() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node_a = Rc::new(support::mock_engine(&cfg)?);
      let (org, db, role) = node_a
        .seed("plx_t", "plx_db", "plx_u", TimeoutCeiling::default())
        .await?;
      let node_b = Rc::new(node_a.clone_core(&cfg)?);
      let auth = try_auth_lookup(org, db, role).expect("auth lookup requires non-zero tenant and role ids").identity.clone();
      let mut sess_a = EmbedSqlSession::new(Rc::clone(&node_a), auth.clone());
      let mut sess_b = EmbedSqlSession::new(Rc::clone(&node_b), auth.clone());

      exec(
        &mut sess_a,
        "CREATE FUNCTION plx_fn() RETURNS int8 LANGUAGE plpgsql AS $$ BEGIN RETURN 1; END $$",
      )
      .await?;
      let auth_org = OrgId::new(auth.tenant_id.get());
      let auth_db = DatabaseId::new(auth.db_id.get());
      let schema_id = node_a.probe().dir
        .borrow()
        .schema(auth_org, auth_db, "public")
        .map(|schema| schema.schema_id)
        .ok_or("missing public schema")?;
      let before = node_a.probe().kv
        .list_extension_li(
          auth_org,
          auth_db,
          schema_id,
          TimeoutBudget::empty(),
        )
        .await
        .map_err(|err| err.to_string())?
        .into_iter()
        .filter(|obj| obj.name.as_str().contains("plx_fn"))
        .map(|obj| obj.object_id)
        .collect::<Vec<_>>();
      assert_eq!(before.len(), 1, "node A did not persist the routine row");

      // Node B never reloaded, so the conflict is detected through the live
      // `SYS_META_EXT` scan only.
      let conflict = try_exec(
        &mut sess_b,
        "CREATE FUNCTION plx_fn() RETURNS int8 LANGUAGE plpgsql AS $$ BEGIN RETURN 1; END $$",
      )
      .await;
      assert!(
        conflict
          .as_ref()
          .err()
          .is_some_and(|diag| diag.sqlstate == "42723"),
        "cross-node PL/pgSQL conflict not detected: {conflict:?}"
      );

      exec(
        &mut sess_b,
        "CREATE OR REPLACE FUNCTION plx_fn() RETURNS int8 LANGUAGE plpgsql AS $$ BEGIN RETURN 2; END $$",
      )
      .await?;
      let after = node_a.probe().kv
        .list_extension_li(
          auth_org,
          auth_db,
          schema_id,
          TimeoutBudget::empty(),
        )
        .await
        .map_err(|err| err.to_string())?
        .into_iter()
        .filter(|obj| obj.name.as_str().contains("plx_fn"))
        .map(|obj| obj.object_id)
        .collect::<Vec<_>>();
      assert_eq!(after.len(), 1, "OR REPLACE duplicated the routine row");
      assert_eq!(
        after.first(),
        before.first(),
        "OR REPLACE allocated a new object id"
      );
      assert_eq!(
        scalar(&exec(&mut sess_b, "SELECT plx_fn()").await?),
        "2"
      );
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())
  })
}
