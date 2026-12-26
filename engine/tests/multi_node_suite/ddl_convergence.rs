use anydb_base::{DatabaseId, OrgId};
use support::SimEngine;

use super::*;
use crate::support;

#[test]
fn two_nodes_converge_on_ddl_and_respect_rollback() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node_a = Rc::new(support::mock_engine(&cfg)?);
      let (org, db, role) = node_a
        .seed("multi_t", "multi_db", "multi_u", TimeoutCeiling::default())
        .await?;
      // A second independent node over the same MockKvCluster.
      let node_b = Rc::new(node_a.clone_core(&cfg)?);
      assert_ne!(node_a.node_id, node_b.node_id, "node ids must be unique");
      node_b.mark_db_stale(OrgId::new(org.tenant_id), db.db_id, 0, None);
      node_b
        .ensure_db_loaded(OrgId::new(org.tenant_id), db.db_id, TimeoutBudget::empty())
        .await?;

      let auth = try_auth_lookup(org.clone(), db.clone(), role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity
        .clone();
      let mut sess_a = EmbedSqlSession::new(Rc::clone(&node_a), auth.clone());
      let mut sess_b = EmbedSqlSession::new(Rc::clone(&node_b), auth);

      exec(
        &mut sess_a,
        "CREATE TABLE shared_rows (id int8 PRIMARY KEY, label text)",
      )
      .await?;
      // The other node only learns about the DDL through the catalog snapshot.
      node_b.mark_db_stale(OrgId::new(org.tenant_id), db.db_id, 0, None);
      node_b
        .ensure_db_loaded(OrgId::new(org.tenant_id), db.db_id, TimeoutBudget::empty())
        .await?;

      exec(
        &mut sess_b,
        "INSERT INTO shared_rows (id, label) VALUES (1, 'from-b')",
      )
      .await?;
      let cnt = scalar(&exec(&mut sess_a, "SELECT count(*) FROM shared_rows").await?);
      assert_eq!(cnt, "1");

      // An aborted transaction on node B leaves no row visible on node A.
      exec(&mut sess_b, "BEGIN").await?;
      exec(
        &mut sess_b,
        "INSERT INTO shared_rows (id, label) VALUES (2, 'rolled-back')",
      )
      .await?;
      exec(&mut sess_b, "ROLLBACK").await?;
      let cnt = scalar(&exec(&mut sess_a, "SELECT count(*) FROM shared_rows").await?);
      assert_eq!(cnt, "1");

      // A committed row becomes visible to the other node.
      exec(&mut sess_b, "BEGIN").await?;
      exec(
        &mut sess_b,
        "INSERT INTO shared_rows (id, label) VALUES (3, 'committed')",
      )
      .await?;
      exec(&mut sess_b, "COMMIT").await?;
      let cnt = scalar(&exec(&mut sess_a, "SELECT count(*) FROM shared_rows").await?);
      assert_eq!(cnt, "2");

      // Node A creates another table; node B converges and writes into it.
      exec(
        &mut sess_a,
        "CREATE TABLE converged (id int8 PRIMARY KEY, v text)",
      )
      .await?;
      node_b.mark_db_stale(OrgId::new(org.tenant_id), db.db_id, 0, None);
      node_b
        .ensure_db_loaded(OrgId::new(org.tenant_id), db.db_id, TimeoutBudget::empty())
        .await?;
      exec(
        &mut sess_b,
        "INSERT INTO converged (id, v) VALUES (7, 'ok')",
      )
      .await?;
      let cnt = scalar(&exec(&mut sess_a, "SELECT count(*) FROM converged").await?);
      assert_eq!(cnt, "1");
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())
  })
}

#[test]
fn two_node_concurrent_ddl_and_autoid_disjoint() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node_a = Rc::new(support::mock_engine(&cfg)?);
      let (org, db, role) = node_a
        .seed("conc_t", "conc_db", "conc_u", TimeoutCeiling::default())
        .await?;
      let node_b = Rc::new(node_a.clone_core(&cfg)?);
      assert_ne!(node_a.node_id, node_b.node_id, "node ids must be unique");
      node_b.mark_db_stale(OrgId::new(org.tenant_id), db.db_id, 0, None);
      node_b.ensure_db_loaded(OrgId::new(org.tenant_id), db.db_id, TimeoutBudget::empty()).await?;

      let auth = try_auth_lookup(org.clone(), db.clone(), role).expect("auth lookup requires non-zero tenant and role ids").identity.clone();
      let org_id = OrgId::new(auth.tenant_id.get());
      let db_id = DatabaseId::new(auth.db_id.get());
      let mut sess_a = EmbedSqlSession::new(Rc::clone(&node_a), auth.clone());
      let mut sess_b = EmbedSqlSession::new(Rc::clone(&node_b), auth);

      exec(
        &mut sess_a,
        "CREATE TABLE shared_nopk (node text, seq_no int8)",
      )
      .await?;
      node_b.mark_db_stale(OrgId::new(org.tenant_id), db.db_id, 0, None);
      node_b.ensure_db_loaded(OrgId::new(org.tenant_id), db.db_id, TimeoutBudget::empty()).await?;

      // Node A creates its full set of objects before Node B reloads.
      exec(&mut sess_a, "CREATE SCHEMA sa").await?;
      exec(
        &mut sess_a,
        "CREATE TABLE sa.tbl_a (id int8 PRIMARY KEY, val text)",
      )
      .await?;
      exec(&mut sess_a, "CREATE TABLE sa.nopk_a (tag text)").await?;
      exec(&mut sess_a, "CREATE VIEW sa.view_a AS SELECT 10 AS v").await?;
      exec(&mut sess_a, "CREATE SEQUENCE sa.seq_a START 100").await?;
      exec(&mut sess_a, "CREATE TYPE sa.enum_a AS ENUM ('alpha', 'beta')").await?;
      exec(&mut sess_a, "ALTER TABLE sa.tbl_a ENABLE ROW LEVEL SECURITY").await?;
      exec(
        &mut sess_a,
        "CREATE POLICY pol_a ON sa.tbl_a FOR SELECT USING (id > 0)",
      )
      .await?;
      exec(
        &mut sess_a,
        "CREATE FUNCTION fn_sql_a(x int8) RETURNS int8 LANGUAGE sql AS 'SELECT x + 1'",
      )
      .await?;
      exec(
        &mut sess_a,
        "CREATE FUNCTION trg_fn_a() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO sa.nopk_a (tag) VALUES ('from_a'); RETURN NEW; END $$",
      )
      .await?;
      exec(
        &mut sess_a,
        "CREATE TRIGGER trig_a AFTER INSERT ON sa.tbl_a FOR EACH STATEMENT EXECUTE FUNCTION trg_fn_a()",
      )
      .await?;

      // Node B concurrently creates distinct objects without reloading first.
      exec(&mut sess_b, "CREATE SCHEMA sb").await?;
      exec(
        &mut sess_b,
        "CREATE TABLE sb.tbl_b (id int8 PRIMARY KEY, val text)",
      )
      .await?;
      exec(&mut sess_b, "CREATE TABLE sb.nopk_b (tag text)").await?;
      exec(&mut sess_b, "CREATE VIEW sb.view_b AS SELECT 20 AS v").await?;
      exec(&mut sess_b, "CREATE SEQUENCE sb.seq_b START 200").await?;
      exec(&mut sess_b, "CREATE TYPE sb.enum_b AS ENUM ('gamma', 'delta')").await?;
      exec(&mut sess_b, "ALTER TABLE sb.tbl_b ENABLE ROW LEVEL SECURITY").await?;
      exec(
        &mut sess_b,
        "CREATE POLICY pol_b ON sb.tbl_b FOR SELECT USING (id > 0)",
      )
      .await?;
      exec(
        &mut sess_b,
        "CREATE FUNCTION fn_sql_b(x int8) RETURNS int8 LANGUAGE sql AS 'SELECT x + 2'",
      )
      .await?;
      exec(
        &mut sess_b,
        "CREATE FUNCTION trg_fn_b() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO sb.nopk_b (tag) VALUES ('from_b'); RETURN NEW; END $$",
      )
      .await?;
      exec(
        &mut sess_b,
        "CREATE TRIGGER trig_b AFTER INSERT ON sb.tbl_b FOR EACH STATEMENT EXECUTE FUNCTION trg_fn_b()",
      )
      .await?;

      // Both nodes reload from shared catalog tables and must see every object.
      node_a.mark_db_stale(org_id, db_id, 0, None);
      node_a.ensure_db_loaded(org_id, db_id, TimeoutBudget::empty()).await?;
      node_b.mark_db_stale(org_id, db_id, 0, None);
      node_b.ensure_db_loaded(org_id, db_id, TimeoutBudget::empty()).await?;

      {
        let dir_a = node_a.probe().dir.borrow();
        let dir_b = node_b.probe().dir.borrow();
        let sa_a = dir_a.schema(org_id, db_id, "sa").expect("sa on node_a");
        let sb_a = dir_a.schema(org_id, db_id, "sb").expect("sb on node_a");
        let sa_b = dir_b.schema(org_id, db_id, "sa").expect("sa on node_b");
        let sb_b = dir_b.schema(org_id, db_id, "sb").expect("sb on node_b");
        assert_eq!(sa_a.schema_id, sa_b.schema_id);
        assert_eq!(sb_a.schema_id, sb_b.schema_id);
        assert_ne!(sa_a.schema_id, sb_a.schema_id);

        let ta = dir_a
          .table_in(org_id, db_id, sa_a.schema_id, "tbl_a")
          .expect("tbl_a on node_a");
        let tb = dir_a
          .table_in(org_id, db_id, sb_a.schema_id, "tbl_b")
          .expect("tbl_b on node_a");
        assert!(dir_b.table_in(org_id, db_id, sa_a.schema_id, "tbl_a").is_some());
        assert!(dir_b.table_in(org_id, db_id, sb_a.schema_id, "tbl_b").is_some());
        assert_ne!(ta.meta.table_id, tb.meta.table_id);
        assert_ne!(ta.meta.phys_table_id, tb.meta.phys_table_id);
        assert_ne!(ta.meta.pg_oid, tb.meta.pg_oid);

        let np_a = dir_a
          .table_in(org_id, db_id, sa_a.schema_id, "nopk_a")
          .expect("nopk_a on node_a");
        let np_b = dir_a
          .table_in(org_id, db_id, sb_a.schema_id, "nopk_b")
          .expect("nopk_b on node_a");
        assert_ne!(np_a.meta.table_id, np_b.meta.table_id);
        assert_ne!(np_a.meta.phys_table_id, np_b.meta.phys_table_id);
        assert_ne!(np_a.meta.pg_oid, np_b.meta.pg_oid);

        let va = dir_a
          .view_in(org_id, db_id, sa_a.schema_id, "view_a")
          .expect("view_a on node_a");
        let vb = dir_a
          .view_in(org_id, db_id, sb_a.schema_id, "view_b")
          .expect("view_b on node_a");
        assert!(dir_b.view_in(org_id, db_id, sa_a.schema_id, "view_a").is_some());
        assert!(dir_b.view_in(org_id, db_id, sb_a.schema_id, "view_b").is_some());
        assert_ne!(va.meta.view_id, vb.meta.view_id);

        let seq_a = dir_a
          .sequence_in(org_id, db_id, sa_a.schema_id, "seq_a")
          .expect("seq_a on node_a");
        let seq_b = dir_a
          .sequence_in(org_id, db_id, sb_a.schema_id, "seq_b")
          .expect("seq_b on node_a");
        assert!(dir_b.sequence_in(org_id, db_id, sa_a.schema_id, "seq_a").is_some());
        assert!(dir_b.sequence_in(org_id, db_id, sb_a.schema_id, "seq_b").is_some());
        assert_ne!(seq_a.meta.pg_oid, seq_b.meta.pg_oid);

        let enum_a = dir_a
          .enum_in(org_id, db_id, sa_a.schema_id, "enum_a")
          .expect("enum_a on node_a");
        let enum_b = dir_a
          .enum_in(org_id, db_id, sb_a.schema_id, "enum_b")
          .expect("enum_b on node_a");
        assert!(dir_b.enum_in(org_id, db_id, sa_a.schema_id, "enum_a").is_some());
        assert!(dir_b.enum_in(org_id, db_id, sb_a.schema_id, "enum_b").is_some());
        assert_ne!(enum_a.pg_oid, enum_b.pg_oid);

        assert_eq!(ta.policy_li.len(), 1);
        assert_eq!(tb.policy_li.len(), 1);
      }

      // Cross-node query checks for views, SQL functions, and triggers/PL/pgSQL.
      assert_eq!(scalar(&exec(&mut sess_a, "SELECT v FROM sb.view_b").await?), "20");
      assert_eq!(scalar(&exec(&mut sess_b, "SELECT v FROM sa.view_a").await?), "10");
      assert_eq!(scalar(&exec(&mut sess_a, "SELECT fn_sql_b(40)").await?), "42");
      assert_eq!(scalar(&exec(&mut sess_b, "SELECT fn_sql_a(40)").await?), "41");

      exec(
        &mut sess_b,
        "INSERT INTO sa.tbl_a (id, val) VALUES (1, 'hit_a')",
      )
      .await?;
      exec(
        &mut sess_a,
        "INSERT INTO sb.tbl_b (id, val) VALUES (2, 'hit_b')",
      )
      .await?;
      assert_eq!(
        scalar(&exec(&mut sess_a, "SELECT count(*) FROM sa.nopk_a").await?),
        "1"
      );
      assert_eq!(
        scalar(&exec(&mut sess_b, "SELECT count(*) FROM sb.nopk_b").await?),
        "1"
      );

      // Concurrent PK-less inserts from both nodes produce disjoint synthetic row IDs.
      for i in 1..=5 {
        exec(
          &mut sess_a,
          &format!("INSERT INTO shared_nopk (node, seq_no) VALUES ('a', {i})"),
        )
        .await?;
        exec(
          &mut sess_b,
          &format!("INSERT INTO shared_nopk (node, seq_no) VALUES ('b', {i})"),
        )
        .await?;
      }
      assert_eq!(
        scalar(&exec(&mut sess_a, "SELECT count(*) FROM shared_nopk").await?),
        "10"
      );
      assert_eq!(
        scalar(&exec(&mut sess_b, "SELECT count(*) FROM shared_nopk").await?),
        "10"
      );
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())
  })
}

#[test]
fn concurrent_same_name_ddl_is_rejected() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node_a = Rc::new(support::mock_engine(&cfg)?);
      let (org, db, role) = node_a
        .seed("dup_t", "dup_db", "dup_u", TimeoutCeiling::default())
        .await?;
      let node_b = Rc::new(node_a.clone_core(&cfg)?);
      let auth = try_auth_lookup(org.clone(), db.clone(), role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity
        .clone();
      let mut sess_a = EmbedSqlSession::new(Rc::clone(&node_a), auth.clone());
      let mut sess_b = EmbedSqlSession::new(Rc::clone(&node_b), auth);
      exec(&mut sess_a, "CREATE TABLE dup_t (id int8)").await?;
      // Node B has not reloaded; the live catalog scan must still reject it.
      let err = try_exec(&mut sess_b, "CREATE TABLE dup_t (id int8)")
        .await
        .expect_err("duplicate table must be rejected");
      assert_eq!(err.sqlstate, "42P07");
      exec(&mut sess_a, "CREATE SCHEMA dup_s").await?;
      let err = try_exec(&mut sess_b, "CREATE SCHEMA dup_s")
        .await
        .expect_err("duplicate schema must be rejected");
      assert_eq!(err.sqlstate, "42P06");
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())
  })
}

#[test]
fn cross_node_same_name_objects_conflict_and_replace() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node_a = Rc::new(support::mock_engine(&cfg)?);
      let (org, db, role) = node_a
        .seed("dup_t", "dup_db", "dup_u", TimeoutCeiling::default())
        .await?;
      let node_b = Rc::new(node_a.clone_core(&cfg)?);
      let auth = try_auth_lookup(org.clone(), db.clone(), role).expect("auth lookup requires non-zero tenant and role ids").identity.clone();
      let mut sess_a = EmbedSqlSession::new(Rc::clone(&node_a), auth.clone());
      let mut sess_b = EmbedSqlSession::new(Rc::clone(&node_b), auth);

      exec(&mut sess_a, "CREATE TABLE dup_t (id int4 PRIMARY KEY)").await?;
      exec(
        &mut sess_a,
        "CREATE FUNCTION dup_trg() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$",
      )
      .await?;
      node_b.mark_db_stale(OrgId::new(org.tenant_id), db.db_id, 0, None);
      node_b.ensure_db_loaded(OrgId::new(org.tenant_id), db.db_id, TimeoutBudget::empty()).await?;

      // Policy: node B has no local memory of node A's policy yet.
      exec(
        &mut sess_a,
        "CREATE POLICY dup_policy ON dup_t USING (true)",
      )
      .await?;
      let conflict = try_exec(
        &mut sess_b,
        "CREATE POLICY dup_policy ON dup_t USING (true)",
      )
      .await;
      assert!(
        conflict
          .as_ref()
          .err()
          .is_some_and(|diag| diag.sqlstate == "42710"),
        "cross-node policy conflict not detected: {conflict:?}"
      );
      exec(
        &mut sess_b,
        "CREATE OR REPLACE POLICY dup_policy ON dup_t USING (true)",
      )
      .await?;
      node_a.mark_db_stale(OrgId::new(org.tenant_id), db.db_id, 0, None);
      node_a.ensure_db_loaded(OrgId::new(org.tenant_id), db.db_id, TimeoutBudget::empty()).await?;
      assert_eq!(
        scalar(
          &exec(
            &mut sess_a,
            "SELECT count(*) FROM pg_policy WHERE polname = 'dup_policy'"
          )
          .await?
        ),
        "1"
      );

      // Trigger: duplicate names must conflict across nodes.
      exec(
        &mut sess_a,
        "CREATE TRIGGER dup_trigger AFTER INSERT ON dup_t FOR EACH ROW EXECUTE FUNCTION dup_trg()",
      )
      .await?;
      let conflict = try_exec(
        &mut sess_b,
        "CREATE TRIGGER dup_trigger AFTER INSERT ON dup_t FOR EACH ROW EXECUTE FUNCTION dup_trg()",
      )
      .await;
      assert!(
        conflict
          .as_ref()
          .err()
          .is_some_and(|diag| diag.sqlstate == "42710"),
        "cross-node trigger conflict not detected: {conflict:?}"
      );
      exec(
        &mut sess_b,
        "CREATE OR REPLACE TRIGGER dup_trigger AFTER INSERT ON dup_t FOR EACH ROW EXECUTE FUNCTION dup_trg()",
      )
      .await?;
      node_a.mark_db_stale(OrgId::new(org.tenant_id), db.db_id, 0, None);
      node_a.ensure_db_loaded(OrgId::new(org.tenant_id), db.db_id, TimeoutBudget::empty()).await?;
      assert_eq!(
        scalar(
          &exec(
            &mut sess_a,
            "SELECT count(*) FROM pg_trigger WHERE tgname = 'dup_trigger'"
          )
          .await?
        ),
        "1"
      );

      // Function: duplicate signatures conflict, OR REPLACE reuses the row.
      exec(
        &mut sess_a,
        "CREATE FUNCTION dup_fn(x int8) RETURNS int8 LANGUAGE sql AS 'SELECT x'",
      )
      .await?;
      let conflict = try_exec(
        &mut sess_b,
        "CREATE FUNCTION dup_fn(x int8) RETURNS int8 LANGUAGE sql AS 'SELECT x'",
      )
      .await;
      assert!(
        conflict
          .as_ref()
          .err()
          .is_some_and(|diag| diag.sqlstate == "42723"),
        "cross-node function conflict not detected: {conflict:?}"
      );
      exec(
        &mut sess_b,
        "CREATE OR REPLACE FUNCTION dup_fn(x int8) RETURNS int8 LANGUAGE sql AS 'SELECT x + 1'",
      )
      .await?;
      node_a.mark_db_stale(OrgId::new(org.tenant_id), db.db_id, 0, None);
      node_a.ensure_db_loaded(OrgId::new(org.tenant_id), db.db_id, TimeoutBudget::empty()).await?;
      assert_eq!(
        scalar(
          &exec(
            &mut sess_a,
            "SELECT count(*) FROM pg_proc WHERE proname = 'dup_fn'"
          )
          .await?
        ),
        "1"
      );
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())
  })
}
