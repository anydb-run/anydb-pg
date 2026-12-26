//! r15p1: `ADD COLUMN DEFAULT` evaluates non-volatile defaults into the
//! immutable `missing_val` slot instead of leaving raw SQL text in
//! `default_val`, keeps `SET`/`DROP DEFAULT` scoped to future inserts, keeps
//! volatile `nextval` defaults on online backfill, and preserves type
//! alignment across `ALTER COLUMN TYPE`.

use std::{error, rc::Rc};

use anydb_base::{PgDiag, TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, auth::try_auth_lookup};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use hio::MockRuntime;
use hio_sync::AbortSource;

mod support;

type TestResult = Result<(), Box<dyn error::Error>>;
type RowList = Vec<Vec<Option<Vec<u8>>>>;

async fn new_session() -> Result<EmbedSqlSession<ScopedMemKvStore>, Box<dyn error::Error>> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
  let (org, database, role) = engine
    .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
    .await?;
  let auth = try_auth_lookup(org, database, role)
    .expect("auth lookup requires non-zero tenant and role ids")
    .identity
    .clone();
  Ok(EmbedSqlSession::new(engine, auth))
}

async fn exec_sql(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  text: &str,
) -> Result<RowList, Box<PgDiag>> {
  let abort = AbortSource::new();
  let out_li = session
    .execute_simple(text, TimeoutBudget::new(None, None, None), &abort.token())
    .await?;
  let mut row_li = Vec::new();
  for out in out_li {
    if let ExecOutput::RowSet(batch) = out {
      for row in batch.row_li {
        row_li.push(row.iter().map(|cell| cell.map(<[u8]>::to_vec)).collect());
      }
    }
  }
  Ok(row_li)
}

async fn run_sql(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  text: &str,
) -> Result<RowList, Box<dyn error::Error>> {
  exec_sql(session, text)
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

fn cell_text(row: &[Option<Vec<u8>>], col: usize) -> Option<String> {
  row
    .get(col)?
    .as_deref()
    .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
}

#[test]
fn add_column_missing_val_and_alter_default() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut session = new_session().await?;
    run_sql(&mut session, "CREATE TABLE r15p1_t (id int PRIMARY KEY)").await?;
    run_sql(&mut session, "INSERT INTO r15p1_t VALUES (1)").await?;

    run_sql(
      &mut session,
      "ALTER TABLE r15p1_t \
       ADD COLUMN c int DEFAULT 42, \
       ADD COLUMN s text DEFAULT 'hello', \
       ADD COLUMN k int DEFAULT 1 + 2",
    )
    .await?;

    // Old row materializes typed `missing_val` entries without quotes or raw SQL.
    let old_li = run_sql(
      &mut session,
      "SELECT id, c, s, k, c + 1 FROM r15p1_t WHERE id = 1",
    )
    .await?;
    assert_eq!(old_li.len(), 1);
    assert_eq!(cell_text(&old_li[0], 0).as_deref(), Some("1"));
    assert_eq!(cell_text(&old_li[0], 1).as_deref(), Some("42"));
    assert_eq!(cell_text(&old_li[0], 2).as_deref(), Some("hello"));
    assert_eq!(cell_text(&old_li[0], 3).as_deref(), Some("3"));
    assert_eq!(cell_text(&old_li[0], 4).as_deref(), Some("43"));

    // `pg_attribute.atthasmissing` reflects `ColumnMeta::missing_val`.
    let attr_li = run_sql(
      &mut session,
      "SELECT a.attname, a.atthasmissing \
       FROM pg_attribute a \
       JOIN pg_class cl ON cl.oid = a.attrelid \
       WHERE cl.relname = 'r15p1_t' AND a.attnum > 0 \
       ORDER BY a.attnum",
    )
    .await?;
    assert_eq!(attr_li.len(), 4);
    assert_eq!(cell_text(&attr_li[0], 0).as_deref(), Some("id"));
    assert_eq!(cell_text(&attr_li[0], 1).as_deref(), Some("f"));
    for (idx, name) in [(1, "c"), (2, "s"), (3, "k")] {
      assert_eq!(cell_text(&attr_li[idx], 0).as_deref(), Some(name));
      assert_eq!(cell_text(&attr_li[idx], 1).as_deref(), Some("t"));
    }

    // Mutating or dropping defaults affects only newly inserted rows.
    run_sql(
      &mut session,
      "ALTER TABLE r15p1_t ALTER COLUMN c SET DEFAULT 99",
    )
    .await?;
    run_sql(
      &mut session,
      "ALTER TABLE r15p1_t ALTER COLUMN s DROP DEFAULT",
    )
    .await?;
    run_sql(&mut session, "INSERT INTO r15p1_t (id) VALUES (2)").await?;

    let row_li = run_sql(&mut session, "SELECT id, c, s, k FROM r15p1_t ORDER BY id").await?;
    assert_eq!(row_li.len(), 2);
    assert_eq!(cell_text(&row_li[0], 1).as_deref(), Some("42"));
    assert_eq!(cell_text(&row_li[0], 2).as_deref(), Some("hello"));
    assert_eq!(cell_text(&row_li[0], 3).as_deref(), Some("3"));
    assert_eq!(cell_text(&row_li[1], 1).as_deref(), Some("99"));
    assert_eq!(cell_text(&row_li[1], 2), None);
    assert_eq!(cell_text(&row_li[1], 3).as_deref(), Some("3"));

    // Same-encoding type widening keeps `missing_val` aligned with the new type.
    run_sql(
      &mut session,
      "ALTER TABLE r15p1_t ALTER COLUMN c TYPE bigint",
    )
    .await?;
    let widened_li = run_sql(&mut session, "SELECT id, c, c + 1 FROM r15p1_t ORDER BY id").await?;
    assert_eq!(widened_li.len(), 2);
    assert_eq!(cell_text(&widened_li[0], 1).as_deref(), Some("42"));
    assert_eq!(cell_text(&widened_li[0], 2).as_deref(), Some("43"));
    assert_eq!(cell_text(&widened_li[1], 1).as_deref(), Some("99"));
    assert_eq!(cell_text(&widened_li[1], 2).as_deref(), Some("100"));

    // Changing storage encoding with an old row depending on `missing_val` must fail.
    let err = exec_sql(&mut session, "ALTER TABLE r15p1_t ALTER COLUMN c TYPE text")
      .await
      .err()
      .ok_or("encoding-changing ALTER COLUMN TYPE must reject old missing_val row")?;
    assert_eq!(err.sqlstate, "0A000");

    // Volatile `nextval` default continues running online backfill and stays set for new rows.
    run_sql(&mut session, "CREATE SEQUENCE r15p1_seq START 10").await?;
    run_sql(
      &mut session,
      "ALTER TABLE r15p1_t ADD COLUMN seq_col int DEFAULT nextval('r15p1_seq')",
    )
    .await?;
    run_sql(&mut session, "INSERT INTO r15p1_t (id) VALUES (3)").await?;

    let seq_li = run_sql(&mut session, "SELECT id, seq_col FROM r15p1_t ORDER BY id").await?;
    assert_eq!(seq_li.len(), 3);
    let seq_1: i64 = cell_text(&seq_li[0], 1)
      .ok_or("missing seq_col for row 1")?
      .parse()?;
    let seq_2: i64 = cell_text(&seq_li[1], 1)
      .ok_or("missing seq_col for row 2")?
      .parse()?;
    let seq_3: i64 = cell_text(&seq_li[2], 1)
      .ok_or("missing seq_col for row 3")?
      .parse()?;
    assert_ne!(seq_1, seq_2);
    assert_ne!(seq_2, seq_3);
    assert_ne!(seq_1, seq_3);

    let seq_attr_li = run_sql(
      &mut session,
      "SELECT a.atthasmissing \
       FROM pg_attribute a \
       JOIN pg_class cl ON cl.oid = a.attrelid \
       WHERE cl.relname = 'r15p1_t' AND a.attname = 'seq_col'",
    )
    .await?;
    assert_eq!(seq_attr_li.len(), 1);
    assert_eq!(cell_text(&seq_attr_li[0], 0).as_deref(), Some("f"));

    Ok(())
  })
}
