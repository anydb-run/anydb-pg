//! Savepoint and C-handler rollback cases.

use super::*;
use crate::support;

/// `ROLLBACK TO` must discard nested savepoint marks and keep outer saves.
#[cfg(feature = "builtin_all")]
#[test]
fn nested_savepoint_rollback_truncates_child_plugin_marks() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(session.execute("BEGIN").await)?;
    sql(session.execute("SAVEPOINT sp1").await)?;
    sql(session.execute("CREATE EXTENSION hstore").await)?;
    sql(session.execute("SAVEPOINT sp2").await)?;
    sql(session.execute("CREATE EXTENSION pg_trgm").await)?;
    sql(session.execute("ROLLBACK TO SAVEPOINT sp1").await)?;
    assert_eq!(session_ext_count(&mut session, "hstore").await?, 0);
    assert_eq!(session_ext_count(&mut session, "pg_trgm").await?, 0);

    // The rolled-back child name may be reused at the surviving depth.
    sql(session.execute("SAVEPOINT sp2").await)?;
    sql(session.execute("CREATE EXTENSION pg_trgm").await)?;
    sql(session.execute("ROLLBACK TO SAVEPOINT sp2").await)?;
    assert_eq!(session_ext_count(&mut session, "pg_trgm").await?, 0);

    sql(session.execute("SAVEPOINT sp2").await)?;
    sql(session.execute("CREATE EXTENSION pg_trgm").await)?;
    sql(session.execute("ROLLBACK TO SAVEPOINT sp1").await)?;
    assert_eq!(session_ext_count(&mut session, "pg_trgm").await?, 0);

    // A nested `BEGIN` is a no-op and must not discard `sp1`.
    sql(session.execute("CREATE EXTENSION hstore").await)?;
    sql(session.execute("BEGIN").await)?;
    sql(session.execute("ROLLBACK TO SAVEPOINT sp1").await)?;
    assert_eq!(session_ext_count(&mut session, "hstore").await?, 0);
    sql(session.execute("ROLLBACK").await)?;
    Ok(())
  })
}

/// A rolled-back `DROP FUNCTION` must restore the persisted C-function row so
/// a later catalog reload still exposes the function.
#[cfg(feature = "pg_abi")]
#[test]
fn rollback_restores_dropped_c_func_catalog_row() -> TestResult {
  let (so_path, fixture_dir) = fixture_paths()?;
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::BuildMock::build_mock(
      AnyDbInstance::builder(AnyDbConfig::default()).with_native_dir(fixture_dir),
    )
    .await?;
    let mut session = instance.session()?;
    sql(
      session
        .execute(&format!(
          "CREATE FUNCTION txn_direct_add(int4, int4) RETURNS int4 AS '{so_path}', 'add_mul' LANGUAGE C STRICT"
        ))
        .await,
    )?;
    assert_eq!(
      cell_text(
        &sql(session.execute("SELECT txn_direct_add(2, 3)").await)?,
        0,
        0
      ),
      "50"
    );

    sql(session.execute("BEGIN").await)?;
    sql(
      session
        .execute("DROP FUNCTION txn_direct_add(int4, int4)")
        .await,
    )?;
    assert!(
      session.execute("SELECT txn_direct_add(2, 3)").await.is_err(),
      "the function must be gone inside the transaction"
    );
    sql(session.execute("ROLLBACK").await)?;
    assert_eq!(
      cell_text(
        &sql(session.execute("SELECT txn_direct_add(2, 3)").await)?,
        0,
        0
      ),
      "50"
    );

    assert_eq!(
      cell_text(
        &sql(session.execute("SELECT txn_direct_add(2, 3)").await)?,
        0,
        0
      ),
      "50",
      "the restored row must survive a catalog reload"
    );
    let proc = sql(
      session
        .execute("SELECT count(*) FROM pg_proc WHERE proname = 'txn_direct_add'")
        .await,
    )?;
    assert_eq!(cell_text(&proc, 0, 0), "1");
    Ok(())
  })
}

/// Rolling back `CREATE OR REPLACE FUNCTION ... LANGUAGE C` must restore the
/// previous handler instead of leaving the signature unregistered.
#[cfg(feature = "pg_abi")]
#[test]
fn rollback_restores_replaced_c_func_handler() -> TestResult {
  let (so_path, fixture_dir) = fixture_paths()?;
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::BuildMock::build_mock(
      AnyDbInstance::builder(AnyDbConfig::default()).with_native_dir(fixture_dir),
    )
    .await?;
    let mut session = instance.session()?;
    sql(
      session
        .execute(&format!(
          "CREATE FUNCTION txn_replace_add(int4, int4) RETURNS int4 AS '{so_path}', 'add_mul' LANGUAGE C STRICT"
        ))
        .await,
    )?;
    assert_eq!(
      cell_text(
        &sql(session.execute("SELECT txn_replace_add(2, 3)").await)?,
        0,
        0
      ),
      "50"
    );

    sql(session.execute("BEGIN").await)?;
    sql(
      session
        .execute(&format!(
          "CREATE OR REPLACE FUNCTION txn_replace_add(int4, int4) RETURNS int4 AS '{so_path}', 'add_mul' LANGUAGE C STRICT"
        ))
        .await,
    )?;
    sql(session.execute("ROLLBACK").await)?;
    assert_eq!(
      cell_text(
        &sql(session.execute("SELECT txn_replace_add(2, 3)").await)?,
        0,
        0
      ),
      "50",
      "rollback left the previous C handler unregistered"
    );
    Ok(())
  })
}
