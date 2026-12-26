//! End-to-end coverage for trigger context variables, replication role
//! filtering, multi-event statement triggers and TRUNCATE triggers (`r7c14`).

use std::{error, future::Future, rc::Rc};

use anydb_base::TimeoutCeiling;
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, QueryOutcome, auth::try_auth_lookup};
use hio::MockRuntime;
use simple::{exec, try_exec};
use stack::on_test_stack;

use crate::{simple, stack, support};

type TestResult = Result<(), Box<dyn error::Error>>;

fn scalar_text(out: &QueryOutcome) -> String {
  out
    .row_li
    .first()
    .and_then(|row| row.first())
    .and_then(|cell| cell.as_deref())
    .map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned())
}

fn run_on_stack<F, Fut>(body: F) -> TestResult
where
  F: FnOnce() -> Fut + Send + 'static,
  Fut: Future<Output = TestResult>,
{
  on_test_stack(move || {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(Box::pin(body())).map_err(|err| err.to_string())
  })
}

async fn open_session(
  tag: &str,
) -> Result<EmbedSqlSession<ScopedMemKvStore>, Box<dyn error::Error>> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
  let (org, db, role) = engine
    .seed(
      &format!("t_{tag}"),
      &format!("db_{tag}"),
      &format!("u_{tag}"),
      TimeoutCeiling::default(),
    )
    .await?;
  let auth = try_auth_lookup(org, db, role)
    .expect("auth lookup requires non-zero tenant and role ids")
    .identity
    .clone();
  Ok(EmbedSqlSession::new(Rc::clone(&engine), auth))
}

#[test]
fn trigger_context_variables_expose_metadata_and_args() -> TestResult {
  run_on_stack(|| async {
    let mut sess = open_session("tgctx").await?;
    exec(&mut sess, "CREATE TABLE t (id int8 PRIMARY KEY, v int8)").await?;
    exec(&mut sess, "CREATE TABLE ctx_log (msg text)").await?;
    exec(
      &mut sess,
      "CREATE FUNCTION ctx_trg() RETURNS trigger LANGUAGE plpgsql AS $$ \
       BEGIN \
         INSERT INTO ctx_log VALUES ( \
           TG_NAME || '|' || TG_WHEN || '|' || TG_LEVEL || '|' || TG_OP || '|' \
           || TG_TABLE_SCHEMA || '.' || TG_TABLE_NAME || '|' || TG_NARGS::text \
           || '|' || TG_ARGV[0] || '|' || TG_ARGV[1] || '|' || (TG_RELID > 0)::text); \
         RETURN NEW; \
       END $$",
    )
    .await?;
    exec(
      &mut sess,
      "CREATE TRIGGER multi_rw BEFORE INSERT OR UPDATE ON t \
       FOR EACH ROW EXECUTE FUNCTION ctx_trg('alpha', 'beta')",
    )
    .await?;
    exec(&mut sess, "INSERT INTO t VALUES (1, 10)").await?;
    exec(&mut sess, "UPDATE t SET v = 20 WHERE id = 1").await?;

    assert_eq!(
      scalar_text(&exec(&mut sess, "SELECT count(*)::text FROM t").await?),
      "1"
    );
    let msgs = exec(&mut sess, "SELECT msg FROM ctx_log ORDER BY msg").await?;
    let text_li: Vec<String> = msgs
      .row_li
      .iter()
      .filter_map(|row| row.first())
      .filter_map(|cell| cell.as_deref())
      .map(|raw| String::from_utf8_lossy(raw).into_owned())
      .collect();
    assert_eq!(text_li.len(), 2, "{text_li:?}");
    assert!(
      text_li[0].starts_with("multi_rw|BEFORE|ROW|INSERT|public.t|2|alpha|beta|true"),
      "{text_li:?}"
    );
    assert!(
      text_li[1].starts_with("multi_rw|BEFORE|ROW|UPDATE|public.t|2|alpha|beta|true"),
      "{text_li:?}"
    );
    Ok(())
  })
}

#[test]
fn on_conflict_statement_triggers_follow_pg_order() -> TestResult {
  run_on_stack(|| async {
    let mut sess = open_session("oc").await?;
    exec(&mut sess, "CREATE TABLE t (id int8 PRIMARY KEY, v int8)").await?;
    exec(
      &mut sess,
      "CREATE TABLE trace (id int8 PRIMARY KEY, msg text)",
    )
    .await?;
    exec(&mut sess, "INSERT INTO trace VALUES (1, '')").await?;
    exec(
      &mut sess,
      "CREATE FUNCTION stmt_rec() RETURNS trigger LANGUAGE plpgsql AS $$ \
       BEGIN \
         UPDATE trace SET msg = msg || TG_WHEN || ':' || TG_OP || ';' WHERE id = 1; \
         RETURN NULL; \
       END $$",
    )
    .await?;
    exec(
      &mut sess,
      "CREATE TRIGGER stmt_events BEFORE INSERT OR UPDATE OR DELETE ON t \
       FOR EACH STATEMENT EXECUTE FUNCTION stmt_rec()",
    )
    .await?;
    exec(
      &mut sess,
      "CREATE TRIGGER stmt_after AFTER INSERT OR UPDATE OR DELETE ON t \
       FOR EACH STATEMENT EXECUTE FUNCTION stmt_rec()",
    )
    .await?;

    exec(&mut sess, "INSERT INTO t VALUES (1, 1)").await?;
    assert_eq!(
      scalar_text(&exec(&mut sess, "SELECT msg FROM trace WHERE id = 1").await?),
      "BEFORE:INSERT;AFTER:INSERT;"
    );

    exec(&mut sess, "UPDATE trace SET msg = '' WHERE id = 1").await?;
    exec(
      &mut sess,
      "INSERT INTO t VALUES (1, 2) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
    )
    .await?;
    assert_eq!(
      scalar_text(&exec(&mut sess, "SELECT msg FROM trace WHERE id = 1").await?),
      "BEFORE:INSERT;BEFORE:UPDATE;AFTER:UPDATE;AFTER:INSERT;"
    );
    Ok(())
  })
}

#[test]
fn update_of_column_filter_and_replication_role_filter() -> TestResult {
  run_on_stack(|| async {
    let mut sess = open_session("repl").await?;
    exec(
      &mut sess,
      "CREATE TABLE t (id int8 PRIMARY KEY, a int8, b int8)",
    )
    .await?;
    exec(
      &mut sess,
      "CREATE TABLE trace (id int8 PRIMARY KEY, msg text)",
    )
    .await?;
    exec(&mut sess, "INSERT INTO trace VALUES (1, '')").await?;
    exec(
      &mut sess,
      "CREATE FUNCTION col_rec() RETURNS trigger LANGUAGE plpgsql AS $$ \
       BEGIN \
         UPDATE trace SET msg = msg || TG_NAME || ';' WHERE id = 1; \
         RETURN NEW; \
       END $$",
    )
    .await?;
    exec(
      &mut sess,
      "CREATE TRIGGER only_a BEFORE UPDATE OF a ON t \
       FOR EACH ROW EXECUTE FUNCTION col_rec()",
    )
    .await?;
    exec(&mut sess, "INSERT INTO t VALUES (1, 1, 1)").await?;
    exec(&mut sess, "UPDATE t SET b = 2 WHERE id = 1").await?;
    assert_eq!(
      scalar_text(&exec(&mut sess, "SELECT msg FROM trace WHERE id = 1").await?),
      ""
    );
    exec(&mut sess, "UPDATE t SET a = 2 WHERE id = 1").await?;
    assert_eq!(
      scalar_text(&exec(&mut sess, "SELECT msg FROM trace WHERE id = 1").await?),
      "only_a;"
    );

    exec(&mut sess, "CREATE TABLE rt (id int8 PRIMARY KEY, who text)").await?;
    exec(&mut sess, "CREATE TABLE rlog (msg text)").await?;
    exec(
      &mut sess,
      "CREATE FUNCTION role_rec() RETURNS trigger LANGUAGE plpgsql AS $$ \
       BEGIN \
         INSERT INTO rlog VALUES (TG_NAME); \
         RETURN NEW; \
       END $$",
    )
    .await?;
    exec(
      &mut sess,
      "CREATE TRIGGER origin_trg BEFORE INSERT ON rt \
       FOR EACH ROW EXECUTE FUNCTION role_rec()",
    )
    .await?;
    exec(
      &mut sess,
      "CREATE TRIGGER replica_trg BEFORE INSERT ON rt \
       FOR EACH ROW EXECUTE FUNCTION role_rec()",
    )
    .await?;
    exec(
      &mut sess,
      "ALTER TABLE rt ENABLE REPLICA TRIGGER replica_trg",
    )
    .await?;
    exec(
      &mut sess,
      "CREATE TRIGGER always_trg BEFORE INSERT ON rt \
       FOR EACH ROW EXECUTE FUNCTION role_rec()",
    )
    .await?;
    exec(&mut sess, "ALTER TABLE rt ENABLE ALWAYS TRIGGER always_trg").await?;

    exec(&mut sess, "SET session_replication_role = 'replica'").await?;
    exec(&mut sess, "INSERT INTO rt VALUES (1, 'x')").await?;
    assert_eq!(
      scalar_text(&exec(&mut sess, "SELECT count(*)::text FROM rlog").await?),
      "2"
    );
    assert_eq!(
      scalar_text(
        &exec(
          &mut sess,
          "SELECT string_agg(msg, ',' ORDER BY msg) FROM rlog",
        )
        .await?,
      ),
      "always_trg,replica_trg"
    );

    exec(&mut sess, "SET session_replication_role = 'origin'").await?;
    exec(&mut sess, "INSERT INTO rt VALUES (2, 'y')").await?;
    assert_eq!(
      scalar_text(
        &exec(
          &mut sess,
          "SELECT string_agg(msg, ',' ORDER BY msg) FROM rlog \
           WHERE msg IN ('origin_trg', 'always_trg')",
        )
        .await?,
      ),
      "always_trg,always_trg,origin_trg"
    );
    assert_eq!(
      err_sqlstate(&mut sess, "SET session_replication_role = 'bogus'").await?,
      "22023"
    );
    Ok(())
  })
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
fn merge_and_truncate_fire_statement_triggers() -> TestResult {
  run_on_stack(|| async {
    let mut sess = open_session("merge").await?;
    exec(&mut sess, "CREATE TABLE t (id int8 PRIMARY KEY, v int8)").await?;
    exec(&mut sess, "CREATE TABLE src (id int8 PRIMARY KEY, v int8)").await?;
    exec(
      &mut sess,
      "CREATE TABLE trace (id int8 PRIMARY KEY, msg text)",
    )
    .await?;
    exec(&mut sess, "INSERT INTO trace VALUES (1, '')").await?;
    exec(
      &mut sess,
      "CREATE FUNCTION rec() RETURNS trigger LANGUAGE plpgsql AS $$ \
       BEGIN \
         UPDATE trace SET msg = msg || TG_WHEN || ':' || TG_OP || ';' WHERE id = 1; \
         RETURN NULL; \
       END $$",
    )
    .await?;
    exec(
      &mut sess,
      "CREATE TRIGGER tr_b BEFORE INSERT OR UPDATE OR DELETE ON t \
       FOR EACH STATEMENT EXECUTE FUNCTION rec()",
    )
    .await?;
    exec(
      &mut sess,
      "CREATE TRIGGER tr_a AFTER INSERT OR UPDATE OR DELETE ON t \
       FOR EACH STATEMENT EXECUTE FUNCTION rec()",
    )
    .await?;
    exec(&mut sess, "INSERT INTO t VALUES (1, 1), (2, 2)").await?;
    exec(&mut sess, "UPDATE trace SET msg = '' WHERE id = 1").await?;
    exec(&mut sess, "INSERT INTO src VALUES (2, 20), (3, 30)").await?;
    exec(
      &mut sess,
      "MERGE INTO t USING src ON t.id = src.id \
       WHEN MATCHED THEN UPDATE SET v = src.v \
       WHEN NOT MATCHED THEN INSERT (id, v) VALUES (src.id, src.v)",
    )
    .await?;
    assert_eq!(
      scalar_text(&exec(&mut sess, "SELECT msg FROM trace WHERE id = 1").await?),
      "BEFORE:INSERT;BEFORE:UPDATE;AFTER:INSERT;AFTER:UPDATE;"
    );

    // TRUNCATE statement triggers fire BEFORE before truncation and AFTER after it.
    exec(&mut sess, "UPDATE trace SET msg = '' WHERE id = 1").await?;
    exec(&mut sess, "CREATE TABLE tt (id int8 PRIMARY KEY)").await?;
    exec(&mut sess, "INSERT INTO tt VALUES (1), (2)").await?;
    exec(
      &mut sess,
      "CREATE TRIGGER tt_b BEFORE TRUNCATE ON tt \
       FOR EACH STATEMENT EXECUTE FUNCTION rec()",
    )
    .await?;
    exec(
      &mut sess,
      "CREATE TRIGGER tt_a AFTER TRUNCATE ON tt \
       FOR EACH STATEMENT EXECUTE FUNCTION rec()",
    )
    .await?;
    exec(&mut sess, "TRUNCATE tt").await?;
    assert_eq!(
      scalar_text(&exec(&mut sess, "SELECT msg FROM trace WHERE id = 1").await?),
      "BEFORE:TRUNCATE;AFTER:TRUNCATE;"
    );
    assert_eq!(
      scalar_text(&exec(&mut sess, "SELECT count(*)::text FROM tt").await?),
      "0"
    );
    Ok(())
  })
}

#[test]
fn view_instead_of_triggers_handle_insert_update_delete_and_returning() -> TestResult {
  run_on_stack(|| async {
    let mut sess = open_session("view_io").await?;
    exec(
      &mut sess,
      "CREATE TABLE base_t (id int8 PRIMARY KEY, v int8)",
    )
    .await?;
    exec(&mut sess, "CREATE VIEW v AS SELECT id, v FROM base_t").await?;
    exec(
      &mut sess,
      "CREATE FUNCTION v_trg() RETURNS trigger LANGUAGE plpgsql AS $$ \
       BEGIN \
         IF TG_OP = 'INSERT' THEN \
           IF NEW.id = 2 THEN RETURN NULL; END IF; \
           INSERT INTO base_t VALUES (NEW.id, NEW.v); \
           RETURN NEW; \
         ELSIF TG_OP = 'UPDATE' THEN \
           UPDATE base_t SET v = NEW.v WHERE id = OLD.id; \
           RETURN NEW; \
         ELSE \
           DELETE FROM base_t WHERE id = OLD.id; \
           RETURN OLD; \
         END IF; \
       END $$",
    )
    .await?;
    exec(
      &mut sess,
      "CREATE TRIGGER v_io INSTEAD OF INSERT OR UPDATE OR DELETE ON v \
       FOR EACH ROW EXECUTE FUNCTION v_trg()",
    )
    .await?;

    let ins = exec(&mut sess, "INSERT INTO v VALUES (1, 10) RETURNING id, v").await?;
    assert_eq!(ins.row_li.len(), 1);
    assert_eq!(
      scalar_text(&exec(&mut sess, "SELECT v::text FROM base_t WHERE id = 1").await?),
      "10"
    );

    let skipped = exec(&mut sess, "INSERT INTO v VALUES (2, 0) RETURNING id").await?;
    assert!(skipped.row_li.is_empty(), "{:?}", skipped.row_li);
    assert_eq!(
      scalar_text(&exec(&mut sess, "SELECT count(*)::text FROM base_t").await?),
      "1"
    );

    let upd = exec(
      &mut sess,
      "UPDATE v SET v = 20 WHERE id = 1 RETURNING id, v",
    )
    .await?;
    assert_eq!(upd.row_li.len(), 1);
    assert_eq!(upd.row_li[0].len(), 2);
    assert_eq!(
      scalar_text(&exec(&mut sess, "SELECT v::text FROM base_t WHERE id = 1").await?),
      "20"
    );

    let del = exec(&mut sess, "DELETE FROM v WHERE id = 1 RETURNING id, v").await?;
    assert_eq!(del.row_li.len(), 1);
    assert_eq!(
      scalar_text(&exec(&mut sess, "SELECT count(*)::text FROM base_t").await?),
      "0"
    );
    Ok(())
  })
}
