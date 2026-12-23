//! Multi-database catalog routing: `CREATE`/`DROP DATABASE`, the seeded
//! compatibility `test` database and superuser session routing.

use std::error;

use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::QueryOutcome;
use anydb_pg_proto::PgResult;
use anydb_pg_engine::AnyDbConfig;
use hio::MockRuntime;

use crate::support;

type TestResult = Result<(), Box<dyn error::Error>>;

fn sql<T>(out: PgResult<T>) -> Result<T, Box<dyn error::Error>> {
  out.map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

async fn exec(
  session: &mut anydb_pg_engine::SessionHandle<ScopedMemKvStore>,
  statement: &str,
) -> Result<QueryOutcome, Box<dyn error::Error>> {
  sql(session.execute(statement).await)
}

#[test]
fn create_and_drop_database_route_superuser_sessions() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut instance = support::new_instance(AnyDbConfig::default()).await?;

    // The compatibility database SQLancer enters through must already exist.
    {
      let mut test = sql(instance.session_as("default", "test", "anydb").await)?;
      assert_eq!(
        exec(&mut test, "SELECT current_database()").await?.row_li,
        vec![vec![Some(b"test".to_vec())]]
      );
    }

    {
      let mut admin = instance.session().map_err(|err| err.to_string())?;
      exec(&mut admin, "CREATE DATABASE extra").await?;
      let diag = admin
        .execute("CREATE DATABASE extra")
        .await
        .err()
        .ok_or("duplicate CREATE DATABASE must fail")?;
      assert_eq!(diag.sqlstate, "42P04");
    }

    {
      let mut extra = sql(instance.session_as("default", "extra", "anydb").await)?;
      exec(&mut extra, "CREATE TABLE routed (id int8)").await?;
      exec(&mut extra, "INSERT INTO routed VALUES (7)").await?;
      assert_eq!(
        exec(&mut extra, "SELECT id FROM routed").await?.row_li,
        vec![vec![Some(b"7".to_vec())]]
      );
      // The session's own database cannot be dropped.
      let diag = extra
        .execute("DROP DATABASE extra")
        .await
        .err()
        .ok_or("dropping the current database must fail")?;
      assert_eq!(diag.sqlstate, "55006");
    }

    {
      let mut admin = instance.session().map_err(|err| err.to_string())?;
      exec(&mut admin, "DROP DATABASE extra").await?;
      let diag = admin
        .execute("DROP DATABASE extra")
        .await
        .err()
        .ok_or("a missing database must fail without IF EXISTS")?;
      assert_eq!(diag.sqlstate, "3D000");
      // `IF EXISTS` must stay a silent no-op.
      exec(&mut admin, "DROP DATABASE IF EXISTS extra").await?;
    }

    assert!(
      instance
        .session_as("default", "extra", "anydb")
        .await
        .is_err(),
      "a dropped database must no longer accept logins"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
