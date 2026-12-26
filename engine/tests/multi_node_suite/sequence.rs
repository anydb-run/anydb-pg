use anydb_base::OrgId;
use support::SimEngine;

use super::*;
use crate::support;

#[test]
fn concurrent_serial_inserts_produce_disjoint_ids() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node_a = Rc::new(support::mock_engine(&cfg)?);
      let (org, db, role) = node_a
        .seed("ser_t", "ser_db", "ser_u", TimeoutCeiling::default())
        .await?;
      let node_b = Rc::new(node_a.clone_core(&cfg)?);
      let auth = try_auth_lookup(org.clone(), db.clone(), role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity
        .clone();
      let mut sess_a = EmbedSqlSession::new(Rc::clone(&node_a), auth.clone());
      let mut sess_b = EmbedSqlSession::new(Rc::clone(&node_b), auth);
      exec(
        &mut sess_a,
        "CREATE TABLE serial_t (id bigserial PRIMARY KEY, node text)",
      )
      .await?;

      node_b.mark_db_stale(OrgId::new(org.tenant_id), db.db_id, 0, None);
      node_b
        .ensure_db_loaded(OrgId::new(org.tenant_id), db.db_id, TimeoutBudget::empty())
        .await?;
      for _ in 0..5 {
        exec(&mut sess_a, "INSERT INTO serial_t (node) VALUES ('a')").await?;
        exec(&mut sess_b, "INSERT INTO serial_t (node) VALUES ('b')").await?;
      }
      assert_eq!(
        scalar(&exec(&mut sess_a, "SELECT count(*) FROM serial_t").await?),
        "10"
      );
      assert_eq!(
        scalar(&exec(&mut sess_a, "SELECT count(DISTINCT id) FROM serial_t").await?),
        "10"
      );
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())
  })
}

#[test]
fn distributed_nextval_sequence_round_trip() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node_a = Rc::new(support::mock_engine(&cfg)?);
      let (org, db, role) = node_a
        .seed("seq_t", "seq_db", "seq_u", TimeoutCeiling::default())
        .await?;
      let node_b = Rc::new(node_a.clone_core(&cfg)?);
      let auth = try_auth_lookup(org.clone(), db.clone(), role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity
        .clone();
      let mut sess_a = EmbedSqlSession::new(Rc::clone(&node_a), auth.clone());
      let mut sess_b = EmbedSqlSession::new(Rc::clone(&node_b), auth);

      // A custom increment must be honoured across nodes.
      exec(&mut sess_a, "CREATE SEQUENCE inc_seq INCREMENT BY 3").await?;
      assert_eq!(
        scalar(&exec(&mut sess_a, "SELECT nextval('inc_seq'::regclass)").await?),
        "1"
      );
      assert_eq!(
        scalar(&exec(&mut sess_a, "SELECT nextval('inc_seq'::regclass)").await?),
        "4"
      );

      node_b.mark_db_stale(OrgId::new(org.tenant_id), db.db_id, 0, None);
      node_b
        .ensure_db_loaded(OrgId::new(org.tenant_id), db.db_id, TimeoutBudget::empty())
        .await?;
      // The second node reserves its own disjoint window, so the exact
      // successor may skip values; it must still advance past the first node.
      let from_b = scalar(&exec(&mut sess_b, "SELECT nextval('inc_seq'::regclass)").await?);
      assert!(
        from_b.parse::<i64>().is_ok_and(|value| value > 4),
        "cross-node increment regressed: {from_b}"
      );

      // ALTER SEQUENCE ... RESTART WITH rebases the durable watermark.
      exec(&mut sess_a, "CREATE SEQUENCE plain_seq").await?;
      assert_eq!(
        scalar(&exec(&mut sess_a, "SELECT nextval('plain_seq'::regclass)").await?),
        "1"
      );
      exec(&mut sess_a, "ALTER SEQUENCE plain_seq RESTART WITH 50").await?;
      assert_eq!(
        scalar(&exec(&mut sess_a, "SELECT nextval('plain_seq'::regclass)").await?),
        "50"
      );

      node_b.mark_db_stale(OrgId::new(org.tenant_id), db.db_id, 0, None);
      node_b
        .ensure_db_loaded(OrgId::new(org.tenant_id), db.db_id, TimeoutBudget::empty())
        .await?;
      // Node A already reserved its own window past 50, so the next node
      // continues above it without ever reusing a value.
      let from_b = scalar(&exec(&mut sess_b, "SELECT nextval('plain_seq'::regclass)").await?);
      assert!(
        from_b.parse::<i64>().is_ok_and(|value| value > 50),
        "restart watermark did not advance: {from_b}"
      );

      // A SERIAL column shares one distributed watermark with explicit
      // `nextval`, so inserts on two nodes never collide.
      exec(
        &mut sess_a,
        "CREATE TABLE seq_rows (id serial PRIMARY KEY, v text)",
      )
      .await?;
      exec(&mut sess_a, "INSERT INTO seq_rows (v) VALUES ('a')").await?;

      node_b.mark_db_stale(OrgId::new(org.tenant_id), db.db_id, 0, None);
      node_b
        .ensure_db_loaded(OrgId::new(org.tenant_id), db.db_id, TimeoutBudget::empty())
        .await?;
      exec(&mut sess_b, "INSERT INTO seq_rows (v) VALUES ('b')").await?;
      exec(&mut sess_a, "INSERT INTO seq_rows (v) VALUES ('c')").await?;
      let mut id_li = Vec::new();
      for idx in 0..3 {
        let out = exec(
          &mut sess_a,
          &format!("SELECT id FROM seq_rows ORDER BY id LIMIT 1 OFFSET {idx}"),
        )
        .await?;
        id_li.push(scalar(&out));
      }
      let unique: BTreeSet<&String> = id_li.iter().collect();
      assert_eq!(unique.len(), 3, "serial ids collided: {id_li:?}");

      exec(
        &mut sess_a,
        "ALTER SEQUENCE seq_rows_id_seq RESTART WITH 100",
      )
      .await?;

      node_b.mark_db_stale(OrgId::new(org.tenant_id), db.db_id, 0, None);
      node_b
        .ensure_db_loaded(OrgId::new(org.tenant_id), db.db_id, TimeoutBudget::empty())
        .await?;
      assert_eq!(
        scalar(&exec(&mut sess_b, "SELECT nextval('seq_rows_id_seq'::regclass)").await?),
        "100"
      );
      let from_a = scalar(&exec(&mut sess_a, "SELECT nextval('seq_rows_id_seq'::regclass)").await?);
      assert!(
        from_a.parse::<i64>().is_ok_and(|value| value > 100),
        "serial restart watermark regressed: {from_a}"
      );
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())
  })
}

#[test]
fn repeated_nextval_in_one_expression_advances_each_call() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node = Rc::new(support::mock_engine(&cfg)?);
      let (org, db, role) = node
        .seed("rep_t", "rep_db", "rep_u", TimeoutCeiling::default())
        .await?;
      let auth = try_auth_lookup(org.clone(), db.clone(), role).expect("auth lookup requires non-zero tenant and role ids").identity;
      let mut sess = EmbedSqlSession::new(Rc::clone(&node), auth);

      exec(&mut sess, "CREATE SEQUENCE pair_seq").await?;
      // Two calls inside one expression must consume two distinct values.
      assert_eq!(
        scalar(&exec(&mut sess, "SELECT nextval('pair_seq'::regclass) + nextval('pair_seq'::regclass)").await?),
        "3"
      );
      assert_eq!(
        row_text(&exec(&mut sess, "SELECT nextval('pair_seq'::regclass), nextval('pair_seq'::regclass)").await?),
        vec![String::from("3"), String::from("4")]
      );

      exec(&mut sess, "CREATE TABLE pair_rows (a int8, b int8)").await?;
      exec(
        &mut sess,
        "INSERT INTO pair_rows VALUES (nextval('pair_seq'::regclass), nextval('pair_seq'::regclass))",
      )
      .await?;
      assert_eq!(
        row_text(&exec(&mut sess, "SELECT a, b FROM pair_rows").await?),
        vec![String::from("5"), String::from("6")]
      );

      exec(
        &mut sess,
        "CREATE TABLE pair_sum (id int8, a int8 DEFAULT (nextval('pair_seq'::regclass) + nextval('pair_seq'::regclass)))",
      )
      .await?;
      exec(&mut sess, "INSERT INTO pair_sum (id) VALUES (1)").await?;
      assert_eq!(
        scalar(&exec(&mut sess, "SELECT a FROM pair_sum").await?),
        "15"
      );
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())
  })
}

#[test]
fn plpgsql_nextval_function_refills_across_nodes() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node_a = Rc::new(support::mock_engine(&cfg)?);
      let (org, db, role) = node_a
        .seed("plseq_t", "plseq_db", "plseq_u", TimeoutCeiling::default())
        .await?;
      let node_b = Rc::new(node_a.clone_core(&cfg)?);
      let auth = try_auth_lookup(org.clone(), db.clone(), role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity
        .clone();
      let mut sess_a = EmbedSqlSession::new(Rc::clone(&node_a), auth.clone());
      let mut sess_b = EmbedSqlSession::new(Rc::clone(&node_b), auth);

      exec(&mut sess_a, "CREATE SEQUENCE my_seq").await?;
      exec(
        &mut sess_a,
        "CREATE FUNCTION next_fn() RETURNS int8 LANGUAGE plpgsql \
         AS $$ BEGIN RETURN nextval('my_seq'::regclass); END $$",
      )
      .await?;
      // A synchronous `nextval` inside PL/pgSQL must cooperatively reserve a
      // value and rerun the function instead of surfacing a 22000 error.
      assert_eq!(scalar(&exec(&mut sess_a, "SELECT next_fn()").await?), "1");
      assert_eq!(scalar(&exec(&mut sess_a, "SELECT next_fn()").await?), "2");

      node_b.mark_db_stale(OrgId::new(org.tenant_id), db.db_id, 0, None);
      node_b
        .ensure_db_loaded(OrgId::new(org.tenant_id), db.db_id, TimeoutBudget::empty())
        .await?;
      let from_b = scalar(&exec(&mut sess_b, "SELECT next_fn()").await?);
      let from_b_value = from_b.parse::<i64>()?;
      assert!(
        from_b_value > 2,
        "cross-node PL/pgSQL nextval did not advance: {from_b}"
      );
      let from_a = scalar(&exec(&mut sess_a, "SELECT next_fn()").await?);
      let from_a_value = from_a.parse::<i64>()?;
      assert!(
        from_a_value > 2,
        "node A did not continue its own sequence: {from_a}"
      );
      // Each node reserves a disjoint window, so a later allocation on one
      // node may start above the other's pending values. Convergence means
      // every observed value is unique, never that calls interleave in order.
      let unique: BTreeSet<i64> = [1, 2, from_b_value, from_a_value].into_iter().collect();
      assert_eq!(
        unique.len(),
        4,
        "cross-node PL/pgSQL nextval reused a value: {from_b}, {from_a}"
      );
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())
  })
}

#[test]
fn trigger_nextval_refills_without_duplicating_writes() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node = Rc::new(support::mock_engine(&cfg)?);
      let (org, db, role) = node
        .seed(
          "trgseq_t",
          "trgseq_db",
          "trgseq_u",
          TimeoutCeiling::default(),
        )
        .await?;
      let auth = try_auth_lookup(org.clone(), db.clone(), role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity;
      let mut sess = EmbedSqlSession::new(Rc::clone(&node), auth);

      exec(&mut sess, "CREATE SEQUENCE trig_seq").await?;
      exec(&mut sess, "CREATE TABLE trig_t (id int8, val int8)").await?;
      exec(&mut sess, "CREATE TABLE trig_log (id int8)").await?;
      exec(
        &mut sess,
        "CREATE FUNCTION trig_seq_fn() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN \
           INSERT INTO trig_log VALUES (NEW.id); \
           NEW.val := nextval('trig_seq'::regclass); \
           RETURN NEW; \
         END $$",
      )
      .await?;
      exec(
        &mut sess,
        "CREATE TRIGGER trig_seq_trg BEFORE INSERT ON trig_t \
         FOR EACH ROW EXECUTE FUNCTION trig_seq_fn()",
      )
      .await?;

      exec(&mut sess, "INSERT INTO trig_t (id) VALUES (1)").await?;
      exec(&mut sess, "INSERT INTO trig_t (id) VALUES (2)").await?;

      // Refilling rewinds the in-memory trigger side effects, so the audit
      // insert written before `nextval` must land exactly once per row.
      assert_eq!(
        scalar(&exec(&mut sess, "SELECT count(*) FROM trig_log").await?),
        "2"
      );
      assert_eq!(
        scalar(&exec(&mut sess, "SELECT count(*) FROM trig_t").await?),
        "2"
      );
      assert_eq!(
        scalar(&exec(&mut sess, "SELECT val FROM trig_t WHERE id = 1").await?),
        "1"
      );
      assert_eq!(
        scalar(&exec(&mut sess, "SELECT val FROM trig_t WHERE id = 2").await?),
        "2"
      );
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())
  })
}

#[test]
fn alter_sequence_without_restart_never_rewinds_shared_watermark() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node_a = Rc::new(support::mock_engine(&cfg)?);
      let (org, db, role) = node_a
        .seed(
          "altrew_t",
          "altrew_db",
          "altrew_u",
          TimeoutCeiling::default(),
        )
        .await?;
      let node_b = Rc::new(node_a.clone_core(&cfg)?);
      let auth = try_auth_lookup(org.clone(), db.clone(), role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity
        .clone();
      let mut sess_a = EmbedSqlSession::new(Rc::clone(&node_a), auth.clone());
      let mut sess_b = EmbedSqlSession::new(Rc::clone(&node_b), auth);

      exec(&mut sess_a, "CREATE SEQUENCE shared_seq").await?;
      assert_eq!(
        scalar(&exec(&mut sess_a, "SELECT nextval('shared_seq'::regclass)").await?),
        "1"
      );
      node_b.mark_db_stale(OrgId::new(org.tenant_id), db.db_id, 0, None);
      node_b
        .ensure_db_loaded(OrgId::new(org.tenant_id), db.db_id, TimeoutBudget::empty())
        .await?;
      let from_b = scalar(&exec(&mut sess_b, "SELECT nextval('shared_seq'::regclass)").await?)
        .parse::<i64>()?;
      assert!(from_b > 1, "second node did not advance: {from_b}");

      // A non-RESTART option change must never rewind the global watermark.
      exec(&mut sess_a, "ALTER SEQUENCE shared_seq MAXVALUE 100000").await?;
      let after_a = scalar(&exec(&mut sess_a, "SELECT nextval('shared_seq'::regclass)").await?)
        .parse::<i64>()?;
      let after_b = scalar(&exec(&mut sess_b, "SELECT nextval('shared_seq'::regclass)").await?)
        .parse::<i64>()?;
      assert!(
        after_a > from_b,
        "ALTER SEQUENCE rewound the global watermark: from_b={from_b}, after_a={after_a}"
      );
      assert!(
        after_b > from_b,
        "peer allocation regressed after ALTER SEQUENCE: from_b={from_b}, after_b={after_b}"
      );
      assert_ne!(after_a, after_b, "both nodes handed out the same value");
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())
  })
}
