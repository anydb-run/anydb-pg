//! Zero-transaction point select and zero-clone point update fast paths.

use std::{error, rc::Rc};

use anydb_base::{OidMap, SqlType, TimeoutBudget, TimeoutCeiling};
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, QueryOutcome, auth::try_auth_lookup};
use anydb_pg_proto::{BindReq, ExecOutput, FormatCode, PgResult, SqlSessionSpi};
use hio::MockRuntime;
use hio_sync::AbortSource;
use support::MockInstance;

use crate::support;

type TestResult = Result<(), Box<dyn error::Error>>;

fn sql<T>(out: PgResult<T>) -> Result<T, Box<dyn error::Error>> {
  out.map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

fn cell(res: &QueryOutcome, row: usize, col: usize) -> String {
  res.row_li[row][col].as_ref().map_or_else(
    || String::from("NULL"),
    |bytes| String::from_utf8_lossy(bytes).into_owned(),
  )
}

async fn seed_point_table(instance: &MockInstance) -> Result<(), Box<dyn error::Error>> {
  let mut session = instance.session()?;
  sql(
    session
      .execute("CREATE TABLE pt (id int4 PRIMARY KEY, a text, b int8)")
      .await,
  )?;
  sql(
    session
      .execute("INSERT INTO pt VALUES (1, 'x', 7), (2, 'y', 8)")
      .await,
  )?;
  Ok(())
}

#[test]
fn autocommit_point_select_projects_identity_reordered_and_repeated() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    seed_point_table(&instance).await?;
    let mut session = instance.session()?;

    // Identity projection moves the decoded row through unchanged.
    let identity = sql(session.execute("SELECT * FROM pt WHERE id = 1").await)?;
    assert_eq!(identity.col_li, vec!["id", "a", "b"]);
    assert_eq!(cell(&identity, 0, 0), "1");
    assert_eq!(cell(&identity, 0, 1), "x");
    assert_eq!(cell(&identity, 0, 2), "7");

    // Reordered and repeated slots must address the decoded scan row.
    let mixed = sql(
      session
        .execute("SELECT b, id, b, a FROM pt WHERE id = 2")
        .await,
    )?;
    assert_eq!(mixed.col_li, vec!["b", "id", "b", "a"]);
    assert_eq!(cell(&mixed, 0, 0), "8");
    assert_eq!(cell(&mixed, 0, 1), "2");
    assert_eq!(cell(&mixed, 0, 2), "8");
    assert_eq!(cell(&mixed, 0, 3), "y");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn autocommit_point_select_handles_missing_key_and_residual_miss() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    seed_point_table(&instance).await?;
    let mut session = instance.session()?;

    let missing = sql(session.execute("SELECT * FROM pt WHERE id = 99").await)?;
    assert!(missing.row_li.is_empty());

    let residual = sql(
      session
        .execute("SELECT id FROM pt WHERE id = 1 AND a = 'nope'")
        .await,
    )?;
    assert!(residual.row_li.is_empty());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn explicit_transaction_reads_its_own_overlay() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    seed_point_table(&instance).await?;
    let mut session = instance.session()?;

    sql(session.execute("BEGIN").await)?;
    sql(session.execute("INSERT INTO pt VALUES (3, 'z', 9)").await)?;
    // The transaction owns a txn handle, so the point read must come from its
    // overlay rather than the zero-transaction snapshot path.
    let inside = sql(session.execute("SELECT * FROM pt WHERE id = 3").await)?;
    assert_eq!(cell(&inside, 0, 1), "z");
    assert_eq!(cell(&inside, 0, 2), "9");
    sql(session.execute("ROLLBACK").await)?;

    let outside = sql(session.execute("SELECT * FROM pt WHERE id = 3").await)?;
    assert!(outside.row_li.is_empty());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn point_select_reads_a_partitioned_parent_through_the_generic_path() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;
    sql(
      session
        .execute("CREATE TABLE fp (id int8 PRIMARY KEY, body text) PARTITION BY RANGE (id)")
        .await,
    )?;
    sql(
      session
        .execute("CREATE TABLE fp_lo PARTITION OF fp FOR VALUES FROM (0) TO (100)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO fp VALUES (42, 'partitioned')")
        .await,
    )?;

    // The row lives in the child table, so the parent store fast path must not
    // answer this point select.
    let out = sql(
      session
        .execute("SELECT id, body FROM fp WHERE id = 42")
        .await,
    )?;
    assert_eq!(cell(&out, 0, 0), "42");
    assert_eq!(cell(&out, 0, 1), "partitioned");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn point_update_swaps_columns_from_the_original_row() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;
    sql(
      session
        .execute("CREATE TABLE sw (id int4 PRIMARY KEY, a int4, b int4)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO sw VALUES (1, 10, 20), (2, 30, 40)")
        .await,
    )?;

    // PostgreSQL evaluates every SET expression against the original row.
    sql(
      session
        .execute("UPDATE sw SET a = b, b = a WHERE id = 1")
        .await,
    )?;
    let swapped = sql(session.execute("SELECT a, b FROM sw WHERE id = 1").await)?;
    assert_eq!(cell(&swapped, 0, 0), "20");
    assert_eq!(cell(&swapped, 0, 1), "10");

    // An untouched row keeps both columns.
    let untouched = sql(session.execute("SELECT a, b FROM sw WHERE id = 2").await)?;
    assert_eq!(cell(&untouched, 0, 0), "30");
    assert_eq!(cell(&untouched, 0, 1), "40");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn direct_flat_point_select_ycsb_types_defaults_and_contradiction() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;
    sql(
      session
        .execute(
          "CREATE TABLE ycsb_pt (
            k1 int4,
            k2 text,
            f0 varchar(120),
            f1 varchar(120),
            f2 char(6),
            f3 bytea,
            f4 numeric(10, 2),
            f5 int8,
            PRIMARY KEY (k1, k2)
          )",
        )
        .await,
    )?;
    let v0 = "a".repeat(100);
    let v1 = "b".repeat(100);
    sql(
      session
        .execute(&format!(
          "INSERT INTO ycsb_pt VALUES (1, 'p', '{v0}', '{v1}', 'hi', E'\\\\x00abff', 12.30, NULL)"
        ))
        .await,
    )?;
    // ADD COLUMN DEFAULT tests RowCell::Absent fallback inside direct flat streaming.
    sql(
      session
        .execute("ALTER TABLE ycsb_pt ADD COLUMN f6 text DEFAULT 'def-val'")
        .await,
    )?;

    let out = sql(
      session
        .execute(
          "SELECT f1, f0, f1, f2, f3, f4, f5, f6 FROM ycsb_pt WHERE k1 = 1 AND k2 = 'p'",
        )
        .await,
    )?;
    assert_eq!(out.row_li.len(), 1);
    assert_eq!(cell(&out, 0, 0), v1);
    assert_eq!(cell(&out, 0, 1), v0);
    assert_eq!(cell(&out, 0, 2), v1);
    assert_eq!(cell(&out, 0, 3), "hi");
    assert_eq!(cell(&out, 0, 4), "\\x00abff");
    assert_eq!(cell(&out, 0, 5), "12.30");
    assert_eq!(cell(&out, 0, 6), "NULL");
    assert_eq!(cell(&out, 0, 7), "def-val");

    // Binary format code on direct flat path using EmbedSqlSession.
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed("bin_org", "bin_db", "bin_user", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org, db, role).expect("auth lookup requires non-zero tenant and role ids").identity.clone();
    let mut spi = EmbedSqlSession::new(engine, auth);
    let abort = AbortSource::new().token();
    let budget = TimeoutBudget::empty();
    sql(
      spi
        .execute_simple(
          "CREATE TABLE ycsb_bin (k1 int4, k2 text, f0 varchar(120), f5 int8, PRIMARY KEY (k1, k2))",
          budget,
          &abort,
        )
        .await,
    )?;
    sql(
      spi
        .execute_simple(
          &format!("INSERT INTO ycsb_bin VALUES (1, 'p', '{v0}', NULL)"),
          budget,
          &abort,
        )
        .await,
    )?;
    sql(
      spi
        .execute_simple(
          "ALTER TABLE ycsb_bin ADD COLUMN f6 text DEFAULT 'def-val'",
          budget,
          &abort,
        )
        .await,
    )?;
    sql(
      spi
        .parse(
          "ycsb_sel",
          "SELECT f0, f5, f6 FROM ycsb_bin WHERE k1 = $1 AND k2 = $2",
          &[OidMap::oid(SqlType::Int4), OidMap::oid(SqlType::Text)],
          budget,
          &abort,
        )
        .await,
    )?;
    sql(
      spi
        .bind(BindReq {
          portal: "",
          stmt: "ycsb_sel",
          param_format_li: &[FormatCode::Text, FormatCode::Text],
          param_val_li: &[Some(b"1".as_slice()), Some(b"p".as_slice())],
          result_format_li: &[FormatCode::Binary],
        })
        .await,
    )?;
    let bin = sql(spi.execute_portal("", 0, budget, &abort).await)?;
    let ExecOutput::RowSet(batch) = bin else {
      return Err("expected RowSet from binary point select".into());
    };
    assert_eq!(batch.row_li.len(), 1);
    assert_eq!(batch.row_li[0][0], Some(v0.as_bytes()));
    assert_eq!(batch.row_li[0][1], None);
    assert_eq!(batch.row_li[0][2], Some(b"def-val".as_slice()));

    // Contradictory PK equality must NOT skip predicate checks.
    let empty = sql(
      session
        .execute("SELECT f0 FROM ycsb_pt WHERE k1 = 1 AND k1 = 2 AND k2 = 'p'")
        .await,
    )?;
    assert!(empty.row_li.is_empty());

    // Point update across wide VARCHAR columns verifies encode_row_xmin_with_cap round-trip.
    let v0_new = "c".repeat(110);
    sql(
      session
        .execute(&format!(
          "UPDATE ycsb_pt SET f0 = '{v0_new}', f5 = 99 WHERE k1 = 1 AND k2 = 'p'"
        ))
        .await,
    )?;
    let updated = sql(
      session
        .execute("SELECT f0, f5, f6 FROM ycsb_pt WHERE k1 = 1 AND k2 = 'p'")
        .await,
    )?;
    assert_eq!(cell(&updated, 0, 0), v0_new);
    assert_eq!(cell(&updated, 0, 1), "99");
    assert_eq!(cell(&updated, 0, 2), "def-val");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
