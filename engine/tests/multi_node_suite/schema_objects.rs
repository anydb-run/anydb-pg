use anydb_base::{DatabaseId, OrgId};
use support::SimEngine;

use super::*;
use crate::support;

#[test]
fn routines_round_trip_into_non_public_schema() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node_a = Rc::new(support::mock_engine(&cfg)?);
      let (org, db, role) = node_a
        .seed("rout_t", "rout_db", "rout_u", TimeoutCeiling::default())
        .await?;
      let node_b = Rc::new(node_a.clone_core(&cfg)?);
      let auth = try_auth_lookup(org.clone(), db.clone(), role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity
        .clone();
      let mut sess_a = EmbedSqlSession::new(Rc::clone(&node_a), auth.clone());
      let mut sess_b = EmbedSqlSession::new(Rc::clone(&node_b), auth);

      exec(&mut sess_a, "CREATE SCHEMA s1").await?;
      exec(&mut sess_a, "SET search_path TO s1, public").await?;
      exec(
        &mut sess_a,
        "CREATE FUNCTION fn_local(x int8) RETURNS int8 LANGUAGE sql AS 'SELECT x + 10'",
      )
      .await?;
      exec(
        &mut sess_a,
        "CREATE FUNCTION pl_local() RETURNS int8 LANGUAGE plpgsql AS $$ BEGIN RETURN 7; END $$",
      )
      .await?;

      node_b.mark_db_stale(OrgId::new(org.tenant_id), db.db_id, 0, None);
      node_b
        .ensure_db_loaded(OrgId::new(org.tenant_id), db.db_id, TimeoutBudget::empty())
        .await?;
      assert_eq!(
        scalar(&exec(&mut sess_b, "SELECT s1.fn_local(1)").await?),
        "11"
      );
      assert_eq!(
        scalar(&exec(&mut sess_b, "SELECT s1.pl_local()").await?),
        "7"
      );
      // The restored SQL routine must not leak into `public`.
      let missing = try_exec(&mut sess_b, "SELECT public.fn_local(1)").await;
      assert!(missing.is_err(), "unqualified routine leaked into public");
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())
  })
}

#[test]
fn alter_table_set_schema_moves_policies_and_triggers() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node_a = Rc::new(support::mock_engine(&cfg)?);
      let (org, db, role) = node_a
        .seed("move_t", "move_db", "move_u", TimeoutCeiling::default())
        .await?;
      let node_b = Rc::new(node_a.clone_core(&cfg)?);
      let auth = try_auth_lookup(org.clone(), db.clone(), role).expect("auth lookup requires non-zero tenant and role ids").identity.clone();
      let org_id = OrgId::new(auth.tenant_id.get());
      let db_id = DatabaseId::new(auth.db_id.get());
      let mut sess_a = EmbedSqlSession::new(Rc::clone(&node_a), auth.clone());
      let mut sess_b = EmbedSqlSession::new(Rc::clone(&node_b), auth);
      exec(&mut sess_a, "CREATE SCHEMA moved").await?;
      exec(&mut sess_a, "CREATE TABLE mv_src (id int8 PRIMARY KEY, v text)").await?;
      exec(&mut sess_a, "CREATE TABLE audit_mv (msg text)").await?;
      exec(
        &mut sess_a,
        "CREATE FUNCTION mv_trg() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO audit_mv (msg) VALUES (NEW.v); RETURN NEW; END $$",
      )
      .await?;
      exec(
        &mut sess_a,
        "CREATE TRIGGER mv_t AFTER INSERT ON mv_src FOR EACH ROW EXECUTE FUNCTION mv_trg()",
      )
      .await?;
      exec(&mut sess_a, "ALTER TABLE mv_src ENABLE ROW LEVEL SECURITY").await?;
      exec(
        &mut sess_a,
        "CREATE POLICY mv_p ON mv_src FOR SELECT USING (id > 0)",
      )
      .await?;
      exec(&mut sess_a, "ALTER TABLE mv_src SET SCHEMA moved").await?;
      let moved_id = node_a.probe().dir
        .borrow()
        .schema(org_id, db_id, "moved")
        .expect("moved schema")
        .schema_id;
      assert_eq!(
        node_a.probe().dir
          .borrow()
          .table_in(org_id, db_id, moved_id, "mv_src")
          .expect("moved table")
          .policy_li
          .len(),
        1
      );

      node_b.mark_db_stale(OrgId::new(org.tenant_id), db.db_id, 0, None);
      node_b.ensure_db_loaded(OrgId::new(org.tenant_id), db.db_id, TimeoutBudget::empty()).await?;
      assert_eq!(
        node_b.probe().dir
          .borrow()
          .table_in(org_id, db_id, moved_id, "mv_src")
          .expect("moved table on node_b")
          .policy_li
          .len(),
        1
      );
      exec(
        &mut sess_b,
        "INSERT INTO moved.mv_src (id, v) VALUES (1, 'moved')",
      )
      .await?;
      assert_eq!(
        scalar(&exec(&mut sess_b, "SELECT count(*) FROM audit_mv").await?),
        "1"
      );
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())
  })
}

#[test]
fn drop_schema_rejects_public_and_cascades_routines_and_partitions() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node_a = Rc::new(support::mock_engine(&cfg)?);
      let (org, db, role) = node_a
        .seed("drop_t", "drop_db", "drop_u", TimeoutCeiling::default())
        .await?;
      let auth = try_auth_lookup(org.clone(), db.clone(), role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity
        .clone();
      let mut sess = EmbedSqlSession::new(Rc::clone(&node_a), auth);
      let err = try_exec(&mut sess, "DROP SCHEMA public")
        .await
        .expect_err("public must not be droppable");
      assert_eq!(err.sqlstate, "42501");
      exec(&mut sess, "CREATE SCHEMA gone").await?;
      exec(
        &mut sess,
        "CREATE FUNCTION gone.gone_fn(x int8) RETURNS int8 LANGUAGE sql AS 'SELECT x'",
      )
      .await?;
      exec(
        &mut sess,
        "CREATE TABLE gone.parts (id int) PARTITION BY HASH (id) PARTITIONS 4",
      )
      .await?;
      exec(&mut sess, "DROP SCHEMA gone CASCADE").await?;
      // Recreating the same names proves the old routines and partition
      // schemes were evicted rather than shadowing the new objects.
      exec(&mut sess, "CREATE SCHEMA gone").await?;
      exec(
        &mut sess,
        "CREATE FUNCTION gone.gone_fn(x int8) RETURNS int8 LANGUAGE sql AS 'SELECT x + 1'",
      )
      .await?;
      exec(
        &mut sess,
        "CREATE TABLE gone.parts (id int) PARTITION BY HASH (id) PARTITIONS 4",
      )
      .await?;
      assert_eq!(
        scalar(&exec(&mut sess, "SELECT gone.gone_fn(1)").await?),
        "2"
      );
      exec(&mut sess, "INSERT INTO gone.parts (id) VALUES (3)").await?;
      assert_eq!(
        scalar(&exec(&mut sess, "SELECT count(*) FROM gone.parts").await?),
        "1"
      );
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())
  })
}

#[test]
fn drop_database_evicts_extension_and_routine_state() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node = Rc::new(support::mock_engine(&cfg)?);
      let (org, db, role) = node
        .seed("evict_t", "evict_db", "evict_u", TimeoutCeiling::default())
        .await?;
      let db2 = node
        .create_database(OrgId::new(org.tenant_id), "evict_db2", role.role_id)
        .await?;
      let tid = OrgId::new(org.tenant_id);
      let db2_id = db2.db_id;
      let auth1 = try_auth_lookup(org.clone(), db.clone(), role.clone())
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity;
      let auth2 = try_auth_lookup(org, db2, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity;
      let mut sess1 = EmbedSqlSession::new(Rc::clone(&node), auth1.clone());
      let mut sess2 = EmbedSqlSession::new(Rc::clone(&node), auth2.clone());

      exec(&mut sess1, "CREATE EXTENSION vector").await?;
      exec(&mut sess2, "CREATE EXTENSION vector").await?;
      exec(
        &mut sess2,
        "CREATE FUNCTION evict_fn() RETURNS int8 LANGUAGE plpgsql AS $$ BEGIN RETURN 1; END $$",
      )
      .await?;
      exec(&mut sess2, "CREATE SEQUENCE evict_seq").await?;
      exec(&mut sess2, "SELECT nextval('evict_seq'::regclass)").await?;
      let db2_schema = node
        .probe()
        .dir
        .borrow()
        .schema(tid, db2_id, "public")
        .map(|schema| schema.schema_id)
        .ok_or("missing db2 public schema")?;
      assert!(
        !node.tier2.pl_function_li(tid, db2_id).is_empty(),
        "db2 routine was not registered"
      );
      assert!(
        node
          .probe()
          .sequence
          .borrow()
          .last_val(tid, db2_id, db2_schema, "evict_seq")
          .is_some(),
        "db2 sequence state was not registered"
      );

      // Another session is attached to the target, so the drop must force it.
      exec(&mut sess1, "DROP DATABASE evict_db2 WITH (FORCE)").await?;
      assert!(
        node.tier2.pl_function_li(tid, db2_id).is_empty(),
        "DROP DATABASE left compiled routines behind"
      );
      assert!(
        node
          .probe()
          .sequence
          .borrow()
          .last_val(tid, db2_id, db2_schema, "evict_seq")
          .is_none(),
        "DROP DATABASE left sequence counters behind"
      );
      // db1 still references the extension, so the shared registry keeps it.
      assert!(node.probe().plugin_reg.borrow().is_installed("vector"));

      exec(&mut sess1, "DROP EXTENSION vector").await?;
      assert!(
        !node.probe().plugin_reg.borrow().is_installed("vector"),
        "the last database drop did not unload the shared extension"
      );
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())
  })
}
