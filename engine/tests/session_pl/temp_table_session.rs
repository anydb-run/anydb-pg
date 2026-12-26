//! Session isolation and reclamation of `CREATE TEMP TABLE`.

use std::{error, rc::Rc};

use anydb_base::{OrgId, TimeoutCeiling};
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, QueryOutcome, auth::try_auth_lookup};
use hio::MockRuntime;
use simple::{exec, try_exec};
use stack::on_test_stack;

use crate::{simple, stack, support};

type TestResult = Result<(), Box<dyn error::Error>>;

fn cell(res: &QueryOutcome, row: usize, col: usize) -> String {
  res.row_li[row][col].as_ref().map_or_else(
    || String::from("NULL"),
    |raw| String::from_utf8_lossy(raw).into_owned(),
  )
}

#[test]
fn temporary_table_is_private_and_reclaimed_on_disconnect() -> TestResult {
  on_test_stack(|| {
    (|| -> TestResult {
      let rt = MockRuntime::new()?;
      rt.block_on(Box::pin(async {
        let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
        let (org, db, role) = engine
          .seed(
            "temp_org",
            "temp_db",
            "temp_user",
            TimeoutCeiling::default(),
          )
          .await?;
        let auth = try_auth_lookup(org.clone(), db.clone(), role)
          .expect("auth lookup requires non-zero tenant and role ids")
          .identity
          .clone();
        let mut owner = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
        let mut peer = EmbedSqlSession::new(Rc::clone(&engine), auth);

        exec(
          &mut owner,
          "CREATE TEMP TABLE scratch (id int8 PRIMARY KEY, body text)",
        )
        .await?;
        exec(&mut owner, "INSERT INTO scratch VALUES (1, 'mine')").await?;
        let res = exec(&mut owner, "SELECT count(*) FROM scratch").await?;
        assert_eq!(cell(&res, 0, 0), "1");

        let denied = try_exec(&mut peer, "SELECT count(*) FROM scratch").await;
        let diag = denied.expect_err("another session must not resolve the temp table");
        assert_eq!(diag.sqlstate, "42P01");

        // A peer may reuse the same name in its own temporary namespace.
        exec(
          &mut peer,
          "CREATE TEMP TABLE scratch (id int8 PRIMARY KEY, body text)",
        )
        .await?;
        exec(&mut peer, "INSERT INTO scratch VALUES (1, 'theirs')").await?;
        let res = exec(&mut peer, "SELECT body FROM scratch").await?;
        assert_eq!(cell(&res, 0, 0), "theirs");

        drop(owner);
        // The disconnect cleanup runs on the local reactor.
        let mut live_temp = 2;
        for _ in 0..512 {
          hio::yield_now().await;
          live_temp = engine
            .probe()
            .dir
            .borrow()
            .table_li(OrgId::new(org.tenant_id), db.db_id)
            .filter(|(_, table)| table.temp_owner.is_some())
            .count();
          if live_temp == 1 {
            break;
          }
        }
        // Only the peer's temp table survives.
        assert_eq!(live_temp, 1);
        Ok::<(), Box<dyn error::Error>>(())
      }))?;
      Ok(())
    })()
    .map_err(|err| err.to_string())
  })
}
