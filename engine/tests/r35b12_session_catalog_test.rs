//! End-to-end SQL query regression for case-insensitive `PG_CATALOG.pg_replication_slots`.

use std::{error::Error, rc::Rc};

use anydb_base::TimeoutCeiling;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, auth::try_auth_lookup};
use anydb_pg_err::SQLSTATE_UNDEFINED_TABLE;
use hio::MockRuntime;

#[path = "support/pl_sql.rs"]
mod pl_sql;
#[path = "support/mod.rs"]
mod support;

#[test]
fn pg_replication_slots_query_is_case_insensitive_and_rejects_typo() -> Result<(), Box<dyn Error>> {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg)?);
    let (org, db, role) = engine
      .seed("slot_org", "slot_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org, db, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    let mut sess = EmbedSqlSession::new(engine, auth);

    let count = pl_sql::cell_str(
      &mut sess,
      "SELECT count(*) FROM PG_CATALOG.pg_replication_slots",
    )
    .await?
    .ok_or("expected count row")?;
    assert!(count.parse::<u64>()? < 10_000);

    let missing_err = pl_sql::exec_err(&mut sess, "SELECT * FROM pg_replication_slot").await?;
    assert_eq!(missing_err, SQLSTATE_UNDEFINED_TABLE);
    Ok::<(), Box<dyn Error>>(())
  }))
}
