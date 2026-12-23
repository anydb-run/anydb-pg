//! r8p4 primary-key handle regression through the PostgreSQL engine.
//!
//! Single, composite and long-text keys must address the same rows across
//! point lookups, updates, conflict probes, foreign keys and database clones,
//! while NULL or illegal keys fail with PostgreSQL diagnostics.

#[path = "support/mod.rs"]
mod support;

use std::error;

use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{QueryOutcome, SessionHandle};
use anydb_pg_proto::PgResult;
use anydb_pg_engine::AnyDbConfig;
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn sql<T>(out: PgResult<T>) -> Result<T, Box<dyn error::Error>> {
  out.map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

async fn exec(
  session: &mut SessionHandle<ScopedMemKvStore>,
  text: &str,
) -> Result<QueryOutcome, Box<dyn error::Error>> {
  sql(session.execute(text).await)
}

async fn err_state(
  session: &mut SessionHandle<ScopedMemKvStore>,
  text: &str,
) -> Result<String, Box<dyn error::Error>> {
  let err = session
    .execute(text)
    .await
    .expect_err("statement must fail");
  Ok(err.sqlstate.into())
}

fn cell(out: &QueryOutcome, row: usize, col: usize) -> String {
  out.row_li[row][col].as_ref().map_or_else(
    || String::from("NULL"),
    |bytes| String::from_utf8_lossy(bytes).into_owned(),
  )
}

#[test]
fn r8p4_pk_paths_agree_and_invalid_keys_keep_pg_diagnostics() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;
    exec(
      &mut session,
      "CREATE TABLE r8p4_single (id bigint PRIMARY KEY, v text)",
    )
    .await?;
    exec(
      &mut session,
      "CREATE TABLE r8p4_comp (a text, b bigint, v text, PRIMARY KEY (a, b))",
    )
    .await?;
    exec(
      &mut session,
      "CREATE TABLE r8p4_long (k text PRIMARY KEY, v text)",
    )
    .await?;
    exec(
      &mut session,
      "CREATE TABLE r8p4_parent (id bigint PRIMARY KEY, v text)",
    )
    .await?;
    exec(
      &mut session,
      "CREATE TABLE r8p4_child (pid bigint REFERENCES r8p4_parent(id), seq int, v text, PRIMARY KEY (pid, seq))",
    )
    .await?;

    let long_key = "k".repeat(1024);
    exec(
      &mut session,
      &format!(
        "INSERT INTO r8p4_single VALUES (1, 'one'), (2, 'two');\
         INSERT INTO r8p4_comp VALUES ('a', 1, 'ca'), ('b', 2, 'cb');\
         INSERT INTO r8p4_long VALUES ('{long_key}', 'long');\
         INSERT INTO r8p4_parent VALUES (10, 'parent');\
         INSERT INTO r8p4_child VALUES (10, 1, 'child')"
      ),
    )
    .await?;

    // Update and point lookup share the inserted handle.
    exec(
      &mut session,
      "UPDATE r8p4_single SET v = 'uno' WHERE id = 1",
    )
    .await?;
    let point = exec(
      &mut session,
      "SELECT v FROM r8p4_single WHERE id = 1",
    )
    .await?;
    assert_eq!(cell(&point, 0, 0), "uno");
    let comp = exec(
      &mut session,
      "SELECT v FROM r8p4_comp WHERE a = 'b' AND b = 2",
    )
    .await?;
    assert_eq!(cell(&comp, 0, 0), "cb");
    let long = exec(
      &mut session,
      &format!("SELECT v FROM r8p4_long WHERE k = '{long_key}'"),
    )
    .await?;
    assert_eq!(cell(&long, 0, 0), "long");

    // Conflict probe re-encodes the same single and composite keys.
    exec(
      &mut session,
      "INSERT INTO r8p4_single VALUES (1, 'conflict') ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
    )
    .await?;
    let conflict = exec(
      &mut session,
      "SELECT v FROM r8p4_single WHERE id = 1",
    )
    .await?;
    assert_eq!(cell(&conflict, 0, 0), "conflict");
    exec(
      &mut session,
      "INSERT INTO r8p4_comp VALUES ('a', 1, 'new') ON CONFLICT (a, b) DO UPDATE SET v = EXCLUDED.v",
    )
    .await?;
    let comp_conflict = exec(
      &mut session,
      "SELECT v FROM r8p4_comp WHERE a = 'a' AND b = 1",
    )
    .await?;
    assert_eq!(cell(&comp_conflict, 0, 0), "new");

    // Foreign-key lookup and violation retain PG diagnostics.
    let fk = exec(
      &mut session,
      "SELECT c.v FROM r8p4_child c JOIN r8p4_parent p ON p.id = c.pid",
    )
    .await?;
    assert_eq!(cell(&fk, 0, 0), "child");
    assert_eq!(
      err_state(&mut session, "INSERT INTO r8p4_child VALUES (99, 1, 'bad')").await?,
      "23503"
    );

    // NULL and missing primary-key values fail with NOT NULL diagnostics.
    assert_eq!(
      err_state(&mut session, "INSERT INTO r8p4_single VALUES (NULL, 'x')").await?,
      "23502"
    );
    assert_eq!(
      err_state(&mut session, "INSERT INTO r8p4_comp VALUES ('a', NULL, 'x')").await?,
      "23502"
    );
    // The rejected rows left no counter, index or row residue behind.
    let count = exec(&mut session, "SELECT count(*) FROM r8p4_single").await?;
    assert_eq!(cell(&count, 0, 0), "2");
    let count = exec(&mut session, "SELECT count(*) FROM r8p4_comp").await?;
    assert_eq!(cell(&count, 0, 0), "2");

    // Database clone re-encodes every row handle from the target descriptor.
    exec(&mut session, "CREATE DATABASE r8p4_clone TEMPLATE anydb").await?;
    let mut clone = sql(
      instance
        .session_as("default", "r8p4_clone", "anydb")
        .await,
    )?;
    let cloned = exec(
      &mut clone,
      "SELECT v FROM r8p4_single WHERE id = 1",
    )
    .await?;
    assert_eq!(cell(&cloned, 0, 0), "conflict");
    let cloned_long = exec(
      &mut clone,
      &format!("SELECT v FROM r8p4_long WHERE k = '{long_key}'"),
    )
    .await?;
    assert_eq!(cell(&cloned_long, 0, 0), "long");
    let cloned_comp = exec(
      &mut clone,
      "SELECT v FROM r8p4_comp WHERE a = 'a' AND b = 1",
    )
    .await?;
    assert_eq!(cell(&cloned_comp, 0, 0), "new");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
