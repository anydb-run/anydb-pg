//! Session GUC isolation, `SET LOCAL`, `RESET ALL` and `DISCARD ALL`.

use std::{error, rc::Rc};

use anydb_base::TimeoutCeiling;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, QueryOutcome, auth::try_auth_lookup};
use hio::MockRuntime;
use simple::exec;
use stack::on_test_stack;

use crate::{simple, stack, support};

type TestResult = Result<(), Box<dyn error::Error>>;

fn scalar(res: &QueryOutcome) -> String {
  res
    .row_li
    .first()
    .and_then(|row| row.first())
    .and_then(|cell| cell.as_deref())
    .map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned())
}

#[test]
fn custom_gucs_are_session_scoped_and_local_changes_roll_back() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
      let (org, db, role) = engine
        .seed("guc_t", "guc_db", "guc_u", TimeoutCeiling::default())
        .await?;
      let auth = try_auth_lookup(org, db, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity
        .clone();
      let mut a = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
      let mut b = EmbedSqlSession::new(engine, auth);

      // A dotted custom GUC must never leak into another session on the same
      // core (multi-org RLS depends on this isolation).
      exec(&mut a, "SET app.org_id = 'alice'").await?;
      assert_eq!(scalar(&exec(&mut a, "SHOW app.org_id").await?), "alice");
      assert_eq!(scalar(&exec(&mut b, "SHOW app.org_id").await?), "");

      // `SET LOCAL` applies until the transaction ends.
      exec(&mut b, "SET app.mode = 'session'").await?;
      exec(&mut b, "BEGIN").await?;
      exec(&mut b, "SET LOCAL app.mode = 'local'").await?;
      assert_eq!(scalar(&exec(&mut b, "SHOW app.mode").await?), "local");
      exec(&mut b, "COMMIT").await?;
      assert_eq!(scalar(&exec(&mut b, "SHOW app.mode").await?), "session");

      // An aborted transaction also reverts its local assignment.
      exec(&mut b, "BEGIN").await?;
      exec(&mut b, "SET LOCAL app.mode = 'rolled'").await?;
      exec(&mut b, "ROLLBACK").await?;
      assert_eq!(scalar(&exec(&mut b, "SHOW app.mode").await?), "session");

      // `RESET ALL` and `DISCARD ALL` drop every session-level value.
      exec(&mut a, "RESET ALL").await?;
      assert_eq!(scalar(&exec(&mut a, "SHOW app.org_id").await?), "");
      exec(&mut b, "DISCARD ALL").await?;
      assert_eq!(scalar(&exec(&mut b, "SHOW app.mode").await?), "");

      // A read-only transaction rejects writes with SQLSTATE 25006.
      exec(&mut b, "BEGIN").await?;
      exec(&mut b, "SET TRANSACTION READ ONLY").await?;
      let err = exec(&mut b, "CREATE TABLE nope (id int8)").await;
      assert!(err.is_err());
      exec(&mut b, "ROLLBACK").await?;
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())
  })
}
