//! Regression coverage for card `r7c7`: `TRUNCATE` incoming foreign-key checks,
//! recursive `CASCADE`, explicit-target permissions, `RESTART IDENTITY`,
//! self-referential cycles and `ONLY` on partitioned tables.

use std::rc::Rc;

use anydb_base::{PgDiag, TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, PgOrgAuth, auth::try_auth_lookup};
use anydb_pg_proto::SqlSessionSpi;
use auth::login;
use hio::MockRuntime;
use hio_sync::AbortSource;
use statement::{cell_str, exec_all};
use support::mock_engine;

use crate::{auth, statement, support};

type TestResult = Result<(), String>;

async fn setup(
  org_name: &str,
  db_name: &str,
) -> Result<
  (
    Rc<EngineCtx<ScopedMemKvStore>>,
    EmbedSqlSession<ScopedMemKvStore>,
    PgOrgAuth<ScopedMemKvStore>,
  ),
  String,
> {
  let engine = Rc::new(mock_engine(&AnyDbConfig::default()).map_err(|e| e.to_string())?);
  let (org, db, role) = engine
    .seed(org_name, db_name, "admin", TimeoutCeiling::default())
    .await
    .map_err(|e| e.to_string())?;
  let org_auth = PgOrgAuth::new(Rc::clone(&engine), Some(org_name));
  let admin = EmbedSqlSession::new(
    Rc::clone(&engine),
    try_auth_lookup(org, db, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity,
  );
  Ok((engine, admin, org_auth))
}

async fn expect_diag(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  sql: &str,
) -> Result<PgDiag, String> {
  let abort = AbortSource::new();
  match session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
  {
    Ok(_) => Err(format!("expected an error from {sql}")),
    Err(diag) => Ok(*diag),
  }
}

async fn count(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  table: &str,
) -> Result<String, String> {
  cell_str(session, &format!("SELECT count(*) FROM {table}"))
    .await?
    .ok_or_else(|| format!("missing count for {table}"))
}

#[test]
fn truncate_checks_incoming_fks_and_cascades() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(async {
    let (_engine, mut session, _org_auth) = setup("r7c7_fk_org", "r7c7_fk_db").await?;
    exec_all(
      &mut session,
      r#"
      CREATE TABLE fk_parent (id int PRIMARY KEY);
      CREATE TABLE fk_child (id int PRIMARY KEY, pid int REFERENCES fk_parent(id));
      CREATE TABLE fk_grand (id int PRIMARY KEY, cid int REFERENCES fk_child(id));
      INSERT INTO fk_parent VALUES (1);
      INSERT INTO fk_child VALUES (10, 1);
      INSERT INTO fk_grand VALUES (100, 10);
      CREATE VIEW fk_view AS SELECT id FROM fk_parent;
      "#,
    )
    .await?;

    for sql in ["TRUNCATE fk_parent", "TRUNCATE fk_parent RESTRICT"] {
      let diag = expect_diag(&mut session, sql).await?;
      assert_eq!(diag.sqlstate, "0A000", "{sql}");
      assert_eq!(
        diag.message.as_str(),
        "cannot truncate a table referenced in a foreign key constraint",
        "{sql}"
      );
      assert_eq!(
        diag.detail.as_deref(),
        Some("Table \"fk_child\" references \"fk_parent\"."),
        "{sql}"
      );
      assert_eq!(
        diag.hint.as_deref(),
        Some("Truncate table \"fk_child\" at the same time, or use TRUNCATE ... CASCADE."),
        "{sql}"
      );
      assert_eq!(count(&mut session, "fk_parent").await?, "1", "{sql}");
      assert_eq!(count(&mut session, "fk_child").await?, "1", "{sql}");
      assert_eq!(count(&mut session, "fk_grand").await?, "1", "{sql}");
    }

    let diag = expect_diag(&mut session, "TRUNCATE fk_view").await?;
    assert_eq!(diag.sqlstate, "42809");
    assert_eq!(diag.message.as_str(), "\"fk_view\" is not a table");
    assert_eq!(count(&mut session, "fk_parent").await?, "1");

    exec_all(&mut session, "TRUNCATE fk_parent CASCADE").await?;
    assert_eq!(count(&mut session, "fk_parent").await?, "0");
    assert_eq!(count(&mut session, "fk_child").await?, "0");
    assert_eq!(count(&mut session, "fk_grand").await?, "0");

    exec_all(
      &mut session,
      r#"
      INSERT INTO fk_parent VALUES (2);
      INSERT INTO fk_child VALUES (20, 2);
      INSERT INTO fk_grand VALUES (200, 20);
      CREATE TABLE pair_p (id int PRIMARY KEY);
      CREATE TABLE pair_c (pid int REFERENCES pair_p(id));
      INSERT INTO pair_p VALUES (1);
      INSERT INTO pair_c VALUES (1);
      TRUNCATE pair_p, pair_c;
      "#,
    )
    .await?;
    assert_eq!(count(&mut session, "pair_p").await?, "0");
    assert_eq!(count(&mut session, "pair_c").await?, "0");

    // Explicitly listing every referencing table also satisfies the check.
    exec_all(&mut session, "TRUNCATE fk_parent, fk_grand, fk_child;").await?;
    assert_eq!(count(&mut session, "fk_parent").await?, "0");
    assert_eq!(count(&mut session, "fk_child").await?, "0");
    assert_eq!(count(&mut session, "fk_grand").await?, "0");

    // A self-referential foreign key stays inside the target set.
    exec_all(
      &mut session,
      r#"
      CREATE TABLE self_ref (id int PRIMARY KEY, parent_id int REFERENCES self_ref(id));
      INSERT INTO self_ref VALUES (1, NULL), (2, 1);
      TRUNCATE self_ref;
      "#,
    )
    .await?;
    assert_eq!(count(&mut session, "self_ref").await?, "0");
    Ok::<(), String>(())
  })
}

#[test]
fn truncate_cascade_permission_failure_rolls_back_all_targets() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(async {
    let (engine, mut admin, org_auth) = setup("r7c7_perm_org", "r7c7_perm_db").await?;
    exec_all(
      &mut admin,
      r#"
      CREATE ROLE trunc_u LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
      GRANT CONNECT ON DATABASE r7c7_perm_db TO trunc_u;
      GRANT USAGE ON SCHEMA public TO trunc_u;
      CREATE TABLE perm_p (id int PRIMARY KEY);
      CREATE TABLE perm_c (id int PRIMARY KEY, pid int REFERENCES perm_p(id));
      INSERT INTO perm_p VALUES (1);
      INSERT INTO perm_c VALUES (10, 1);
      CREATE TABLE perm_p2 (id int PRIMARY KEY);
      CREATE TABLE perm_c2 (id int PRIMARY KEY, pid int REFERENCES perm_p2(id));
      INSERT INTO perm_p2 VALUES (1);
      INSERT INTO perm_c2 VALUES (10, 1);
      GRANT TRUNCATE ON perm_p TO trunc_u;
      GRANT TRUNCATE ON perm_p2 TO trunc_u;
      "#,
    )
    .await?;

    let identity = login(&org_auth, "r7c7_perm_org", "trunc_u", "r7c7_perm_db").await?;
    let mut user = EmbedSqlSession::new(Rc::clone(&engine), identity);

    let diag = expect_diag(&mut user, "TRUNCATE perm_p CASCADE").await?;
    assert_eq!(diag.sqlstate, "42501");
    assert!(diag.message.contains("perm_c"), "{}", diag.message);
    assert_eq!(count(&mut admin, "perm_p").await?, "1");
    assert_eq!(count(&mut admin, "perm_c").await?, "1");

    // Every explicit target is validated before any physical truncation, so a
    // failure on the later table leaves the earlier one untouched.
    let diag = expect_diag(&mut user, "TRUNCATE perm_p2, perm_c2").await?;
    assert_eq!(diag.sqlstate, "42501");
    assert!(diag.message.contains("perm_c2"), "{}", diag.message);
    assert_eq!(count(&mut admin, "perm_p2").await?, "1");
    assert_eq!(count(&mut admin, "perm_c2").await?, "1");

    exec_all(&mut admin, "GRANT TRUNCATE ON perm_c TO trunc_u").await?;
    exec_all(&mut user, "TRUNCATE perm_p CASCADE").await?;
    assert_eq!(count(&mut admin, "perm_p").await?, "0");
    assert_eq!(count(&mut admin, "perm_c").await?, "0");
    Ok::<(), String>(())
  })
}

#[test]
fn truncate_only_partitioned_semantics() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(async {
    let (_engine, mut session, _org_auth) = setup("r7c7_part_org", "r7c7_part_db").await?;
    exec_all(
      &mut session,
      r#"
      CREATE TABLE part_t (id int, k int) PARTITION BY LIST (k);
      CREATE TABLE part_t_a PARTITION OF part_t FOR VALUES IN (1);
      CREATE TABLE part_t_b PARTITION OF part_t FOR VALUES IN (2);
      INSERT INTO part_t VALUES (1, 1), (2, 2);
      CREATE TABLE plain_only (id int);
      INSERT INTO plain_only VALUES (1);
      "#,
    )
    .await?;

    let diag = expect_diag(&mut session, "TRUNCATE ONLY part_t").await?;
    assert_eq!(diag.sqlstate, "42809");
    assert_eq!(
      diag.message.as_str(),
      "cannot truncate only a partitioned table"
    );
    assert_eq!(
      diag.hint.as_deref(),
      Some("Do not specify the ONLY keyword, or use TRUNCATE ONLY on the partitions directly.")
    );
    assert_eq!(count(&mut session, "part_t_a").await?, "1");
    assert_eq!(count(&mut session, "part_t_b").await?, "1");

    exec_all(&mut session, "TRUNCATE ONLY part_t_a").await?;
    assert_eq!(count(&mut session, "part_t_a").await?, "0");
    assert_eq!(count(&mut session, "part_t_b").await?, "1");
    assert_eq!(count(&mut session, "part_t").await?, "1");

    exec_all(&mut session, "TRUNCATE ONLY plain_only").await?;
    assert_eq!(count(&mut session, "plain_only").await?, "0");

    exec_all(&mut session, "TRUNCATE part_t").await?;
    assert_eq!(count(&mut session, "part_t_a").await?, "0");
    assert_eq!(count(&mut session, "part_t_b").await?, "0");
    assert_eq!(count(&mut session, "part_t").await?, "0");
    Ok::<(), String>(())
  })
}

#[test]
fn truncate_restart_identity_covers_cascaded_tables() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(async {
    let (_engine, mut session, _org_auth) = setup("r7c7_seq_org", "r7c7_seq_db").await?;
    exec_all(
      &mut session,
      r#"
      CREATE TABLE seq_p (id serial PRIMARY KEY, v text);
      CREATE TABLE seq_c (id serial PRIMARY KEY, pid int REFERENCES seq_p(id), v text);
      INSERT INTO seq_p (v) VALUES ('a'), ('b');
      INSERT INTO seq_c (pid, v) VALUES (1, 'x'), (2, 'y');
      TRUNCATE seq_p RESTART IDENTITY CASCADE;
      INSERT INTO seq_p (v) VALUES ('c');
      INSERT INTO seq_c (pid, v) VALUES (1, 'z');
      "#,
    )
    .await?;
    assert_eq!(
      cell_str(&mut session, "SELECT id FROM seq_p WHERE v = 'c'").await?,
      Some(String::from("1"))
    );
    assert_eq!(
      cell_str(&mut session, "SELECT id FROM seq_c WHERE v = 'z'").await?,
      Some(String::from("1"))
    );
    Ok::<(), String>(())
  })
}

#[test]
fn truncate_cascade_terminates_on_cycles_and_partitioned_children() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(async {
    let (_engine, mut session, _org_auth) = setup("r7c7_cycle_org", "r7c7_cycle_db").await?;
    exec_all(
      &mut session,
      r#"
      CREATE TABLE cyc_a (id int PRIMARY KEY, b_id int REFERENCES cyc_b(id));
      CREATE TABLE cyc_b (id int PRIMARY KEY, a_id int REFERENCES cyc_a(id));
      CREATE TABLE part_p (id int PRIMARY KEY);
      CREATE TABLE part_c (id int PRIMARY KEY, pid int REFERENCES part_p(id)) PARTITION BY RANGE (id);
      CREATE TABLE part_c1 PARTITION OF part_c FOR VALUES FROM (0) TO (10);
      INSERT INTO part_p VALUES (1);
      INSERT INTO part_c VALUES (1, 1);
      "#,
    )
    .await?;

    exec_all(&mut session, "TRUNCATE cyc_a CASCADE").await?;
    assert_eq!(count(&mut session, "cyc_a").await?, "0");
    assert_eq!(count(&mut session, "cyc_b").await?, "0");

    exec_all(&mut session, "TRUNCATE part_p CASCADE").await?;
    assert_eq!(count(&mut session, "part_p").await?, "0");
    assert_eq!(count(&mut session, "part_c1").await?, "0");
    Ok::<(), String>(())
  })
}

#[test]
fn truncate_rejects_corrupt_marker_key_explicitly() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(async {
    let (engine, mut session, _org_auth) = setup("r7c7_marker_org", "r7c7_marker_db").await?;
    exec_all(
      &mut session,
      "CREATE TABLE corrupt_mk (id int PRIMARY KEY);",
    )
    .await?;

    let (org_id, db_id, tid) = {
      let dir = engine.probe().dir.borrow();
      let org_id = dir
        .org("r7c7_marker_org")
        .ok_or_else(|| String::from("r7c7_marker_org missing"))?;
      let db_id = dir
        .database(org_id, "r7c7_marker_db")
        .ok_or_else(|| String::from("r7c7_marker_db missing"))?;
      let entry = dir
        .table(org_id, db_id, "corrupt_mk")
        .ok_or_else(|| String::from("corrupt_mk table missing"))?;
      (org_id.get(), db_id.get(), entry.meta.table_id.get())
    };

    let bad_key = anydb_catalog::repl_snapshot_key(
      org_id,
      db_id,
      &format!("__anydb_truncate__{tid}:not_a_version"),
    );
    engine
      .probe()
      .kv
      .put_raw(&bad_key, &[1, 0], TimeoutBudget::empty())
      .await
      .map_err(|e| e.to_string())?;

    let diag = expect_diag(&mut session, "TRUNCATE corrupt_mk").await?;
    assert_eq!(diag.sqlstate, "XX000");
    assert!(
      diag.message.contains("corrupt truncate marker key"),
      "unexpected message: {}",
      diag.message
    );
    Ok::<(), String>(())
  })
}
