//! End-to-end tests for the built-in `anydb_pgext` extension.

use anydb_base::OrgId;
#[path = "support/simple.rs"]
mod simple;
#[path = "support/stack.rs"]
mod stack;
mod support;

use std::{error, rc::Rc};

use anydb_base::TimeoutCeiling;
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, QueryOutcome, auth::try_auth_lookup};
use hio::MockRuntime;
use simple::{exec, try_exec};
use stack::on_test_stack;
use support::SimEngine;

type TestResult = Result<(), Box<dyn error::Error>>;

fn cell_text(out: &QueryOutcome, row: usize, col: usize) -> String {
  out.row_li[row][col]
    .as_deref()
    .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
    .unwrap_or_default()
}

fn scalar(out: &QueryOutcome) -> String {
  cell_text(out, 0, 0)
}

async fn err_sqlstate(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  sql: &str,
) -> Result<String, Box<dyn error::Error>> {
  match try_exec(session, sql).await {
    Ok(_) => Err(format!("expected SQL error for: {sql}").into()),
    Err(diag) => Ok(diag.sqlstate.to_string()),
  }
}

#[test]
fn install_catalog_schema_types_and_restart() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let engine = Rc::new(support::mock_engine(&cfg)?);
      let (org, db, role) = engine
        .seed("pgext_t", "pgext_db", "pgext_u", TimeoutCeiling::default())
        .await?;
      let auth = try_auth_lookup(org.clone(), db.clone(), role.clone())
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity;
      let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());

      exec(
        &mut session,
        "CREATE EXTENSION IF NOT EXISTS anydb_pgext SCHEMA public",
      )
      .await?;
      // A repeated IF NOT EXISTS install is a no-op, while a plain duplicate fails.
      exec(
        &mut session,
        "CREATE EXTENSION IF NOT EXISTS anydb_pgext SCHEMA public",
      )
      .await?;
      assert_eq!(
        err_sqlstate(&mut session, "CREATE EXTENSION anydb_pgext").await?,
        "42710"
      );

      let ext = exec(
        &mut session,
        "SELECT e.extname, e.extversion, n.nspname \
         FROM pg_extension e JOIN pg_namespace n ON n.oid = e.extnamespace \
         WHERE e.extname = 'anydb_pgext'",
      )
      .await?;
      assert_eq!(ext.row_li.len(), 1);
      assert_eq!(cell_text(&ext, 0, 0), "anydb_pgext");
      assert_eq!(cell_text(&ext, 0, 1), "0.1.0");
      assert_eq!(cell_text(&ext, 0, 2), "public");

      let types = exec(
        &mut session,
        "SELECT count(*) FROM pg_type \
         WHERE typname IN ('i8','u8','u16','u32','u64','i128','u128')",
      )
      .await?;
      assert_eq!(scalar(&types), "7");
      let funcs = exec(
        &mut session,
        "SELECT count(*) FROM pg_proc WHERE proname IN ('u8_in','u8_u8_pl','u8_to_u128')",
      )
      .await?;
      assert_eq!(scalar(&funcs), "3");

      for (sql, expected) in [
        ("SELECT '0'::u32::text", "0"),
        ("SELECT '0'::u64::text", "0"),
        ("SELECT '0'::u128::text", "0"),
        ("SELECT '0'::u8::text", "0"),
        ("SELECT '255'::u8::text", "255"),
        ("SELECT '4294967295'::u32::text", "4294967295"),
        (
          "SELECT '18446744073709551615'::u64::text",
          "18446744073709551615",
        ),
        (
          "SELECT '340282366920938463463374607431768211455'::u128::text",
          "340282366920938463463374607431768211455",
        ),
        ("SELECT '-128'::i8::text", "-128"),
        ("SELECT '127'::i8::text", "127"),
        (
          "SELECT '-170141183460469231731687303715884105728'::i128::text",
          "-170141183460469231731687303715884105728",
        ),
        (
          "SELECT '170141183460469231731687303715884105727'::i128::text",
          "170141183460469231731687303715884105727",
        ),
        ("SELECT u8_u8_pl('200'::u8, '55'::u8)::text", "255"),
        ("SELECT u128_to_u8('255'::u128)::text", "255"),
      ] {
        let out = exec(&mut session, sql).await?;
        assert_eq!(scalar(&out), expected, "{sql}");
      }
      for (sql, sqlstate) in [
        ("SELECT '-1'::u8", "22P02"),
        ("SELECT '-1'::u32", "22P02"),
        ("SELECT '-1'::u64", "22P02"),
        ("SELECT '-1'::u128", "22P02"),
        ("SELECT '256'::u8", "22003"),
        ("SELECT '128'::i8", "22003"),
        ("SELECT '-129'::i8", "22003"),
        ("SELECT '4294967296'::u32", "22003"),
        ("SELECT '18446744073709551616'::u64", "22003"),
        (
          "SELECT '340282366920938463463374607431768211456'::u128",
          "22003",
        ),
        (
          "SELECT '170141183460469231731687303715884105728'::i128",
          "22003",
        ),
        (
          "SELECT '-170141183460469231731687303715884105729'::i128",
          "22003",
        ),
        ("SELECT u8_u8_pl('250'::u8, '10'::u8)", "22003"),
        ("SELECT u128_to_u8('256'::u128)", "22003"),
      ] {
        assert_eq!(err_sqlstate(&mut session, sql).await?, sqlstate, "{sql}");
      }

      // A second core reloads the persisted extension catalog and types.
      let node_b = Rc::new(engine.clone_core(&cfg)?);
      let mut restarted = EmbedSqlSession::new(Rc::clone(&node_b), auth.clone());
      let ext = exec(
        &mut restarted,
        "SELECT e.extname, e.extversion, n.nspname \
         FROM pg_extension e JOIN pg_namespace n ON n.oid = e.extnamespace \
         WHERE e.extname = 'anydb_pgext'",
      )
      .await?;
      assert_eq!(ext.row_li.len(), 1);
      assert_eq!(cell_text(&ext, 0, 1), "0.1.0");
      assert_eq!(cell_text(&ext, 0, 2), "public");
      assert_eq!(
        scalar(&exec(&mut restarted, "SELECT u8_u8_pl('1'::u8, '2'::u8)::text").await?),
        "3"
      );
      assert_eq!(
        scalar(&exec(&mut restarted, "SELECT '65535'::u16::text").await?),
        "65535"
      );

      // Another database installs independently; dropping one leaves the other.
      let db2 = engine
        .create_database(OrgId::new(org.tenant_id), "pgext_db2", role.role_id)
        .await?;
      let auth2 = try_auth_lookup(org, db2, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity;
      let mut other = EmbedSqlSession::new(Rc::clone(&engine), auth2);
      assert_eq!(
        scalar(
          &exec(
            &mut other,
            "SELECT count(*) FROM pg_extension WHERE extname = 'anydb_pgext'",
          )
          .await?
        ),
        "0"
      );
      exec(&mut other, "CREATE EXTENSION anydb_pgext").await?;
      exec(&mut session, "DROP EXTENSION anydb_pgext").await?;
      assert_eq!(
        scalar(
          &exec(
            &mut session,
            "SELECT count(*) FROM pg_extension WHERE extname = 'anydb_pgext'",
          )
          .await?
        ),
        "0"
      );
      assert_eq!(
        scalar(
          &exec(
            &mut other,
            "SELECT count(*) FROM pg_extension WHERE extname = 'anydb_pgext'",
          )
          .await?
        ),
        "1"
      );
      assert_eq!(
        scalar(&exec(&mut other, "SELECT u64_u64_pl('1'::u64, '2'::u64)::text").await?),
        "3"
      );
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())
  })
}

#[test]
fn index_ordering_uniqueness_and_aggregates() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let engine = Rc::new(support::mock_engine(&cfg)?);
      let (org, db, role) = engine
        .seed(
          "pgext_idx_t",
          "pgext_idx_db",
          "pgext_idx_u",
          TimeoutCeiling::default(),
        )
        .await?;
      let auth = try_auth_lookup(org, db, role).expect("auth lookup requires non-zero tenant and role ids").identity;
      let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
      exec(&mut session, "CREATE EXTENSION anydb_pgext").await?;

      exec(
        &mut session,
        "CREATE TABLE pgext_idx (\
           k u64 PRIMARY KEY, \
           wide u128 UNIQUE, \
           small u32 NOT NULL UNIQUE, \
           tiny u8 UNIQUE\
         )",
      )
      .await?;
      exec(
        &mut session,
        "INSERT INTO pgext_idx VALUES \
         ('18446744073709551615'::u64, '340282366920938463463374607431768211455'::u128, '4294967295'::u32, '255'::u8), \
         ('0'::u64, '0'::u128, '0'::u32, '0'::u8), \
         ('1'::u64, '1'::u128, '1'::u32, '1'::u8)",
      )
      .await?;
      let ordered = exec(&mut session, "SELECT k::text FROM pgext_idx ORDER BY k").await?;
      assert_eq!(cell_text(&ordered, 0, 0), "0");
      assert_eq!(cell_text(&ordered, 1, 0), "1");
      assert_eq!(cell_text(&ordered, 2, 0), "18446744073709551615");
      let wide = exec(&mut session, "SELECT wide::text FROM pgext_idx ORDER BY wide DESC").await?;
      assert_eq!(
        cell_text(&wide, 0, 0),
        "340282366920938463463374607431768211455"
      );
      assert_eq!(cell_text(&wide, 1, 0), "1");
      assert_eq!(cell_text(&wide, 2, 0), "0");
      let small = exec(&mut session, "SELECT small::text FROM pgext_idx ORDER BY small").await?;
      assert_eq!(cell_text(&small, 0, 0), "0");
      assert_eq!(cell_text(&small, 1, 0), "1");
      assert_eq!(cell_text(&small, 2, 0), "4294967295");
      let tiny = exec(&mut session, "SELECT tiny::text FROM pgext_idx ORDER BY tiny").await?;
      assert_eq!(cell_text(&tiny, 0, 0), "0");
      assert_eq!(cell_text(&tiny, 1, 0), "1");
      assert_eq!(cell_text(&tiny, 2, 0), "255");

      for (index, duplicate) in [
        "INSERT INTO pgext_idx VALUES ('0'::u64, '7'::u128, '7'::u32, '7'::u8)",
        "INSERT INTO pgext_idx VALUES ('7'::u64, '1'::u128, '7'::u32, '7'::u8)",
        "INSERT INTO pgext_idx VALUES ('7'::u64, '8'::u128, '1'::u32, '7'::u8)",
        "INSERT INTO pgext_idx VALUES ('7'::u64, '8'::u128, '9'::u32, '1'::u8)",
      ]
      .into_iter()
      .enumerate()
      {
        assert_eq!(
          err_sqlstate(&mut session, duplicate).await?,
          "23505",
          "case {index}: {duplicate}"
        );
      }

      exec(
        &mut session,
        "CREATE TABLE pgext_agg (v u8); \
         INSERT INTO pgext_agg VALUES ('3'::u8), ('5'::u8), ('6'::u8)",
      )
      .await?;
      let agg = exec(
        &mut session,
        "SELECT sum(v)::text, min(v)::text, max(v)::text, \
                bit_and(v)::text, bit_or(v)::text, bit_xor(v)::text, \
                (avg(v) > 4.66 AND avg(v) < 4.67)::text \
         FROM pgext_agg",
      )
      .await?;
      assert_eq!(cell_text(&agg, 0, 0), "14");
      assert_eq!(cell_text(&agg, 0, 1), "3");
      assert_eq!(cell_text(&agg, 0, 2), "6");
      assert_eq!(cell_text(&agg, 0, 3), "0");
      assert_eq!(cell_text(&agg, 0, 4), "7");
      assert_eq!(cell_text(&agg, 0, 5), "0");
      assert_eq!(cell_text(&agg, 0, 6), "true");
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())
  })
}

#[test]
fn trigger_extension_function_commit_failure_and_rollback() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let engine = Rc::new(support::mock_engine(&cfg)?);
      let (org, db, role) = engine
        .seed(
          "pgext_trg_t",
          "pgext_trg_db",
          "pgext_trg_u",
          TimeoutCeiling::default(),
        )
        .await?;
      let auth = try_auth_lookup(org, db, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity;
      let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
      exec(&mut session, "CREATE EXTENSION anydb_pgext").await?;
      exec(
        &mut session,
        "CREATE TABLE pgext_main (id int4 PRIMARY KEY, v u8); \
         CREATE TABLE pgext_audit (id int4 PRIMARY KEY, total u8); \
         CREATE FUNCTION pgext_trg() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN \
           INSERT INTO pgext_audit VALUES (NEW.id, u8_u8_mul(NEW.v, '2'::u8)); \
           RETURN NEW; \
         END $$; \
         CREATE TRIGGER pgext_t BEFORE INSERT ON pgext_main \
           FOR EACH ROW EXECUTE FUNCTION pgext_trg()",
      )
      .await?;

      exec(&mut session, "INSERT INTO pgext_main VALUES (1, '10'::u8)").await?;
      assert_eq!(
        scalar(&exec(&mut session, "SELECT count(*) FROM pgext_main").await?),
        "1"
      );
      assert_eq!(
        scalar(
          &exec(
            &mut session,
            "SELECT total::text FROM pgext_audit WHERE id = 1"
          )
          .await?
        ),
        "20"
      );

      // The trigger overflow aborts the row and its audit write together.
      assert_eq!(
        err_sqlstate(&mut session, "INSERT INTO pgext_main VALUES (2, '200'::u8)",).await?,
        "22003"
      );
      assert_eq!(
        scalar(&exec(&mut session, "SELECT count(*) FROM pgext_main").await?),
        "1"
      );
      assert_eq!(
        scalar(&exec(&mut session, "SELECT count(*) FROM pgext_audit").await?),
        "1"
      );

      // An explicit rollback leaves neither table changed.
      exec(&mut session, "BEGIN").await?;
      exec(&mut session, "INSERT INTO pgext_main VALUES (3, '7'::u8)").await?;
      exec(&mut session, "ROLLBACK").await?;
      assert_eq!(
        scalar(&exec(&mut session, "SELECT count(*) FROM pgext_main").await?),
        "1"
      );
      assert_eq!(
        scalar(&exec(&mut session, "SELECT count(*) FROM pgext_audit").await?),
        "1"
      );
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())
  })
}
