//! Two-session lock conflict tests for `DROP INDEX` and `DROP MATERIALIZED VIEW`.

use std::{error::Error, rc::Rc};

use anydb_base::TimeoutCeiling;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, auth::try_auth_lookup};
use anydb_pg_err::{SQLSTATE_LOCK_NOT_AVAILABLE, SQLSTATE_UNDEFINED_TABLE};
use anydb_pg_proto::SqlSessionSpi;
use hio::MockRuntime;

#[path = "support/pl_sql.rs"]
mod pl_sql;
#[path = "support/mod.rs"]
mod support;

#[test]
fn drop_index_and_materialized_view_honor_concurrent_table_locks() -> Result<(), Box<dyn Error>> {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg)?);
    let (org, db, role) = engine
      .seed("lck_org", "lck_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org, db, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    let mut holder = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
    holder.set_backend_pid(5001);
    let mut dropper = EmbedSqlSession::new(engine, auth);
    dropper.set_backend_pid(5002);

    pl_sql::exec_all(
      &mut holder,
      "CREATE TABLE lock_base (id int4 PRIMARY KEY, val int4);
       CREATE INDEX lock_base_val_idx ON lock_base (val);
       CREATE MATERIALIZED VIEW lock_mv AS SELECT id, val FROM lock_base;",
    )
    .await?;

    // Holder takes ACCESS SHARE on `lock_base`; concurrent `DROP INDEX` requires
    // ACCESS EXCLUSIVE on the parent table and must fail with 55P03.
    pl_sql::exec_all(
      &mut holder,
      "BEGIN; LOCK TABLE lock_base IN ACCESS SHARE MODE;",
    )
    .await?;
    pl_sql::exec_all(&mut dropper, "SET lock_timeout = '40ms';").await?;
    let idx_err = pl_sql::exec_err(&mut dropper, "DROP INDEX lock_base_val_idx;").await?;
    assert_eq!(idx_err, SQLSTATE_LOCK_NOT_AVAILABLE);
    pl_sql::exec_all(&mut holder, "COMMIT;").await?;
    pl_sql::exec_all(&mut dropper, "DROP INDEX lock_base_val_idx;").await?;

    // Holder takes ACCESS SHARE on `lock_mv`; concurrent `DROP MATERIALIZED VIEW`
    // must conflict on 55P03 and succeed once the holder commits.
    pl_sql::exec_all(
      &mut holder,
      "BEGIN; LOCK TABLE lock_mv IN ACCESS SHARE MODE;",
    )
    .await?;
    let mv_err = pl_sql::exec_err(&mut dropper, "DROP MATERIALIZED VIEW lock_mv;").await?;
    assert_eq!(mv_err, SQLSTATE_LOCK_NOT_AVAILABLE);
    pl_sql::exec_all(&mut holder, "COMMIT;").await?;
    pl_sql::exec_all(&mut dropper, "DROP MATERIALIZED VIEW lock_mv;").await?;

    let gone_err = pl_sql::exec_err(&mut dropper, "SELECT * FROM lock_mv;").await?;
    assert_eq!(gone_err, SQLSTATE_UNDEFINED_TABLE);
    assert_eq!(
      pl_sql::cell_str(&mut dropper, "SELECT count(*) FROM lock_base").await?,
      Some(String::from("0"))
    );
    Ok::<(), Box<dyn Error>>(())
  }))
}
