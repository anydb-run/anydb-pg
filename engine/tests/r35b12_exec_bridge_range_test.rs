//! Real SQL composite primary-key `IN` predicate bound regression test.

use std::{error::Error, rc::Rc};

use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, auth::try_auth_lookup};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use hio::MockRuntime;
use hio_sync::AbortSource;

#[path = "support/mod.rs"]
mod support;

#[test]
fn composite_in_hits_column_max_and_clamps_within_partition_prefix() -> Result<(), Box<dyn Error>> {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg)?);
    let (org, db, role) = engine
      .seed("rng_org", "rng_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org, db, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    let mut sess = EmbedSqlSession::new(engine, auth);
    let abort = AbortSource::new().token();

    sess
      .execute_simple(
        "CREATE TABLE comp_t (
           p int4 NOT NULL,
           a int4 NOT NULL,
           b int4 NOT NULL,
           PRIMARY KEY (p, a, b)
         );
         INSERT INTO comp_t VALUES
           (1, 10, 1),
           (1, 10, 2),
           (1, 99, 1),
           (1, 2147483647, 7),
           (2, -2147483648, 1),
           (2, 10, 1);",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .map_err(|diag| format!("{}: {}", diag.sqlstate, diag.message))?;

    let out = sess
      .execute_simple(
        "SELECT p, a, b FROM comp_t WHERE p = 1 AND a IN (10, 2147483647) ORDER BY p, a, b",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .map_err(|diag| format!("{}: {}", diag.sqlstate, diag.message))?;
    let rows: Vec<Vec<String>> = match out.into_iter().next() {
      Some(ExecOutput::RowSet(batch)) => batch
        .row_li
        .iter()
        .map(|row| {
          row
            .iter()
            .map(|cell| {
              cell
                .as_deref()
                .map(|raw| String::from_utf8_lossy(raw).into_owned())
                .unwrap_or_default()
            })
            .collect()
        })
        .collect(),
      other => panic!("expected rowset, got {other:?}"),
    };
    assert_eq!(
      rows,
      vec![
        vec![String::from("1"), String::from("10"), String::from("1")],
        vec![String::from("1"), String::from("10"), String::from("2")],
        vec![
          String::from("1"),
          String::from("2147483647"),
          String::from("7"),
        ],
      ]
    );
    Ok::<(), Box<dyn Error>>(())
  }))
}
