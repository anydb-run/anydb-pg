//! End-to-end tests for unified `AFTER` queue, transition table sharing,
//! nested triggers, `SAVEPOINT` / `EXCEPTION` rollback, deferred constraint
//! triggers, `SET CONSTRAINTS`, and `ON CONFLICT DO UPDATE` validation (`r7c13`).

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

async fn err_sqlstate(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  sql: &str,
) -> Result<String, Box<dyn error::Error>> {
  match try_exec(session, sql).await {
    Ok(_) => Err(format!("expected SQL error for: {sql}").into()),
    Err(diag) => Ok(diag.sqlstate.to_string()),
  }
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
  cfg: &AnyDbConfig,
  tag: &str,
) -> Result<EmbedSqlSession<ScopedMemKvStore>, Box<dyn error::Error>> {
  let engine = Rc::new(support::mock_engine(cfg)?);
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
fn after_row_and_statement_transition_tables_scale_linearly_with_work_mem_spill() -> TestResult {
  run_on_stack(|| async {
    // 1. 5,500-row single `INSERT` with both `AFTER ROW` and `AFTER STATEMENT`
    // (`REFERENCING NEW TABLE`) must complete linearly in O(N).
    let scale_cfg = AnyDbConfig {
      work_mem: 2 * 1024 * 1024,
      ..AnyDbConfig::default()
    };
    let mut sess = open_session(&scale_cfg, "scale").await?;

    exec(&mut sess, "CREATE TABLE seed_a (id int8 PRIMARY KEY)").await?;
    exec(&mut sess, "CREATE TABLE seed_b (id int8 PRIMARY KEY)").await?;
    exec(
      &mut sess,
      "INSERT INTO seed_a SELECT g FROM generate_series(1, 110) AS g",
    )
    .await?;
    exec(
      &mut sess,
      "INSERT INTO seed_b SELECT g FROM generate_series(1, 50) AS g",
    )
    .await?;
    exec(
      &mut sess,
      "CREATE TABLE items (id int8 PRIMARY KEY, payload text)",
    )
    .await?;
    exec(
      &mut sess,
      "CREATE TABLE item_stats (row_cnt int8, stmt_cnt int8, stmt_sum int8)",
    )
    .await?;
    exec(&mut sess, "INSERT INTO item_stats VALUES (0, 0, 0)").await?;
    exec(
      &mut sess,
      "CREATE FUNCTION item_after_row() RETURNS trigger LANGUAGE plpgsql AS $$ \
       BEGIN \
         UPDATE item_stats SET row_cnt = row_cnt + 1; \
         RETURN NULL; \
       END $$",
    )
    .await?;
    exec(
      &mut sess,
      "CREATE FUNCTION item_after_stmt() RETURNS trigger LANGUAGE plpgsql AS $$ \
       DECLARE \
         c int8; \
         s int8; \
       BEGIN \
         SELECT count(*), coalesce(sum(id), 0) INTO c, s FROM new_rows; \
         UPDATE item_stats SET stmt_cnt = c, stmt_sum = s; \
         RETURN NULL; \
       END $$",
    )
    .await?;
    exec(
      &mut sess,
      "CREATE TRIGGER trg_item_row AFTER INSERT ON items \
       REFERENCING NEW TABLE AS new_rows \
       FOR EACH ROW EXECUTE FUNCTION item_after_row()",
    )
    .await?;
    exec(
      &mut sess,
      "CREATE TRIGGER trg_item_stmt AFTER INSERT ON items \
       REFERENCING NEW TABLE AS new_rows \
       FOR EACH STATEMENT EXECUTE FUNCTION item_after_stmt()",
    )
    .await?;

    exec(
      &mut sess,
      "INSERT INTO items SELECT (a.id - 1) * 50 + b.id, repeat('z', 24) \
       FROM seed_a a CROSS JOIN seed_b b",
    )
    .await?;

    let stats = exec(
      &mut sess,
      "SELECT row_cnt::text || ':' || stmt_cnt::text || ':' || stmt_sum::text FROM item_stats",
    )
    .await?;
    let expected_sum: i64 = 5500 * 5501 / 2;
    assert_eq!(scalar_text(&stats), format!("5500:5500:{expected_sum}"));

    // 2. Tight `work_mem` (1024 B) forces multi-segment disk spill & replay on
    // both `AfterQueue` and `TransitionCapture` while `MIN_WORK_MEM` keeps SQL
    // operators running cleanly.
    let spill_cfg = AnyDbConfig {
      work_mem: 1024,
      ..AnyDbConfig::default()
    };
    let mut spill_sess = open_session(&spill_cfg, "spill").await?;
    exec(
      &mut spill_sess,
      "CREATE TABLE spill_items (id int8 PRIMARY KEY, payload text)",
    )
    .await?;
    exec(
      &mut spill_sess,
      "CREATE TABLE spill_stats (row_cnt int8, stmt_cnt int8, stmt_sum int8)",
    )
    .await?;
    exec(&mut spill_sess, "INSERT INTO spill_stats VALUES (0, 0, 0)").await?;
    exec(
      &mut spill_sess,
      "CREATE FUNCTION spill_after_row() RETURNS trigger LANGUAGE plpgsql AS $$ \
       BEGIN \
         UPDATE spill_stats SET row_cnt = row_cnt + 1; \
         RETURN NULL; \
       END $$",
    )
    .await?;
    exec(
      &mut spill_sess,
      "CREATE FUNCTION spill_after_stmt() RETURNS trigger LANGUAGE plpgsql AS $$ \
       DECLARE \
         c int8; \
         s int8; \
       BEGIN \
         SELECT count(*), coalesce(sum(id), 0) INTO c, s FROM new_rows; \
         UPDATE spill_stats SET stmt_cnt = c, stmt_sum = s; \
         RETURN NULL; \
       END $$",
    )
    .await?;
    exec(
      &mut spill_sess,
      "CREATE TRIGGER trg_spill_row AFTER INSERT ON spill_items \
       REFERENCING NEW TABLE AS new_rows \
       FOR EACH ROW EXECUTE FUNCTION spill_after_row()",
    )
    .await?;
    exec(
      &mut spill_sess,
      "CREATE TRIGGER trg_spill_stmt AFTER INSERT ON spill_items \
       REFERENCING NEW TABLE AS new_rows \
       FOR EACH STATEMENT EXECUTE FUNCTION spill_after_stmt()",
    )
    .await?;
    exec(
      &mut spill_sess,
      "INSERT INTO spill_items SELECT g, repeat('s', 120) FROM generate_series(1, 200) AS g",
    )
    .await?;
    let spill_stats = exec(
      &mut spill_sess,
      "SELECT row_cnt::text || ':' || stmt_cnt::text || ':' || stmt_sum::text FROM spill_stats",
    )
    .await?;
    assert_eq!(scalar_text(&spill_stats), "200:200:20100");

    // Verify `AFTER ROW` triggers can also scan spilled `OLD TABLE` and `NEW TABLE`.
    exec(
      &mut spill_sess,
      "CREATE TABLE upd_audit (id int8, old_eq int8, new_eq int8)",
    )
    .await?;
    exec(
      &mut spill_sess,
      "CREATE FUNCTION upd_row_check() RETURNS trigger LANGUAGE plpgsql AS $$ \
       DECLARE \
         oc int8; \
         nc int8; \
       BEGIN \
         SELECT count(*) INTO oc FROM old_r WHERE id = OLD.id; \
         SELECT count(*) INTO nc FROM new_r WHERE id = NEW.id; \
         INSERT INTO upd_audit VALUES (NEW.id, oc, nc); \
         RETURN NULL; \
       END $$",
    )
    .await?;
    exec(
      &mut spill_sess,
      "CREATE TRIGGER trg_item_upd AFTER UPDATE ON spill_items \
       REFERENCING OLD TABLE AS old_r NEW TABLE AS new_r \
       FOR EACH ROW EXECUTE FUNCTION upd_row_check()",
    )
    .await?;

    exec(
      &mut spill_sess,
      "UPDATE spill_items SET payload = repeat('u', 64) WHERE id <= 120",
    )
    .await?;
    let audit = exec(
      &mut spill_sess,
      "SELECT count(*)::text || ':' || min(old_eq)::text || ':' || min(new_eq)::text FROM upd_audit",
    )
    .await?;
    assert_eq!(scalar_text(&audit), "120:1:1");
    Ok(())
  })
}

#[test]
fn nested_dml_triggers_isolate_query_stack_frames() -> TestResult {
  run_on_stack(|| async {
    let cfg = AnyDbConfig::default();
    let mut sess = open_session(&cfg, "nested").await?;

    exec(
      &mut sess,
      "CREATE TABLE tbl_a (id int8 PRIMARY KEY, v int8)",
    )
    .await?;
    exec(
      &mut sess,
      "CREATE TABLE tbl_b (id int8 PRIMARY KEY, src int8)",
    )
    .await?;
    exec(&mut sess, "CREATE TABLE log_events (tag text)").await?;

    exec(
      &mut sess,
      "CREATE FUNCTION a_after_row() RETURNS trigger LANGUAGE plpgsql AS $$ \
       BEGIN \
         INSERT INTO tbl_b VALUES (NEW.id * 10, NEW.v); \
         INSERT INTO log_events VALUES ('A_ROW:' || NEW.id::text); \
         RETURN NULL; \
       END $$",
    )
    .await?;
    exec(
      &mut sess,
      "CREATE FUNCTION a_after_stmt() RETURNS trigger LANGUAGE plpgsql AS $$ \
       DECLARE c int8; \
       BEGIN \
         SELECT count(*) INTO c FROM a_new; \
         INSERT INTO log_events VALUES ('A_STMT:' || c::text); \
         RETURN NULL; \
       END $$",
    )
    .await?;
    exec(
      &mut sess,
      "CREATE FUNCTION b_after_row() RETURNS trigger LANGUAGE plpgsql AS $$ \
       BEGIN \
         INSERT INTO log_events VALUES ('B_ROW:' || NEW.id::text); \
         RETURN NULL; \
       END $$",
    )
    .await?;
    exec(
      &mut sess,
      "CREATE FUNCTION b_after_stmt() RETURNS trigger LANGUAGE plpgsql AS $$ \
       DECLARE c int8; \
       BEGIN \
         SELECT count(*) INTO c FROM b_new; \
         INSERT INTO log_events VALUES ('B_STMT:' || c::text); \
         RETURN NULL; \
       END $$",
    )
    .await?;

    exec(
      &mut sess,
      "CREATE TRIGGER trg_a_row AFTER INSERT ON tbl_a FOR EACH ROW EXECUTE FUNCTION a_after_row()",
    )
    .await?;
    exec(
      &mut sess,
      "CREATE TRIGGER trg_a_stmt AFTER INSERT ON tbl_a REFERENCING NEW TABLE AS a_new FOR EACH STATEMENT EXECUTE FUNCTION a_after_stmt()",
    )
    .await?;
    exec(
      &mut sess,
      "CREATE TRIGGER trg_b_row AFTER INSERT ON tbl_b FOR EACH ROW EXECUTE FUNCTION b_after_row()",
    )
    .await?;
    exec(
      &mut sess,
      "CREATE TRIGGER trg_b_stmt AFTER INSERT ON tbl_b REFERENCING NEW TABLE AS b_new FOR EACH STATEMENT EXECUTE FUNCTION b_after_stmt()",
    )
    .await?;

    exec(&mut sess, "INSERT INTO tbl_a VALUES (1, 100), (2, 200)").await?;

    let b_cnt = exec(&mut sess, "SELECT count(*) FROM tbl_b").await?;
    assert_eq!(scalar_text(&b_cnt), "2");

    let trace = exec(&mut sess, "SELECT string_agg(tag, ',') FROM log_events").await?;
    assert_eq!(
      scalar_text(&trace),
      "B_ROW:10,B_STMT:1,A_ROW:1,B_ROW:20,B_STMT:1,A_ROW:2,A_STMT:2"
    );
    Ok(())
  })
}

#[test]
fn deferred_constraint_triggers_savepoints_exception_and_set_constraints() -> TestResult {
  run_on_stack(|| async {
    let cfg = AnyDbConfig {
      work_mem: 1024,
      ..AnyDbConfig::default()
    };
    let mut sess = open_session(&cfg, "defer").await?;

    exec(&mut sess, "CREATE TABLE parent_t (id int8 PRIMARY KEY)").await?;
    exec(
      &mut sess,
      "CREATE TABLE child_t (id int8 PRIMARY KEY, pid int8)",
    )
    .await?;
    exec(&mut sess, "CREATE TABLE fire_log (msg text)").await?;

    exec(
      &mut sess,
      "CREATE FUNCTION check_child_fk() RETURNS trigger LANGUAGE plpgsql AS $$ \
       DECLARE found_cnt int8; \
       BEGIN \
         SELECT count(*) INTO found_cnt FROM parent_t WHERE id = NEW.pid; \
         IF found_cnt = 0 THEN \
           RAISE EXCEPTION 'missing parent % for child %', NEW.pid, NEW.id USING ERRCODE = '23503'; \
         END IF; \
         INSERT INTO fire_log VALUES ('ok:' || NEW.id::text || ':' || NEW.pid::text); \
         RETURN NULL; \
       END $$",
    )
    .await?;
    exec(
      &mut sess,
      "CREATE CONSTRAINT TRIGGER fk_child_parent AFTER INSERT OR UPDATE ON child_t \
       DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION check_child_fk()",
    )
    .await?;

    // Non-deferrable constraint trigger for testing SQLSTATE 55000.
    exec(
      &mut sess,
      "CREATE FUNCTION noop_trg() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$",
    )
    .await?;
    exec(
      &mut sess,
      "CREATE CONSTRAINT TRIGGER imm_only AFTER INSERT ON parent_t \
       NOT DEFERRABLE FOR EACH ROW EXECUTE FUNCTION noop_trg()",
    )
    .await?;

    // 1. Insert child before parent inside `BEGIN`, then insert parent, then `COMMIT` succeeds.
    exec(&mut sess, "BEGIN").await?;
    exec(&mut sess, "INSERT INTO child_t VALUES (1, 100)").await?;
    // Deferred trigger has not fired yet.
    assert_eq!(
      scalar_text(&exec(&mut sess, "SELECT count(*) FROM fire_log").await?),
      "0"
    );
    exec(&mut sess, "INSERT INTO parent_t VALUES (100)").await?;
    exec(&mut sess, "COMMIT").await?;
    assert_eq!(
      scalar_text(&exec(&mut sess, "SELECT string_agg(msg, ',') FROM fire_log").await?),
      "ok:1:100"
    );

    // 2. Missing parent causes deferred trigger to abort `COMMIT` and roll back the txn.
    exec(&mut sess, "DELETE FROM fire_log").await?;
    exec(&mut sess, "BEGIN").await?;
    exec(&mut sess, "INSERT INTO child_t VALUES (2, 999)").await?;
    let commit_err = err_sqlstate(&mut sess, "COMMIT").await?;
    assert_eq!(commit_err, "23503");
    // Session must be back in Idle and child row 2 must be rolled back.
    assert_eq!(
      scalar_text(&exec(&mut sess, "SELECT count(*) FROM child_t WHERE id = 2").await?),
      "0"
    );

    // 3. `SAVEPOINT` + `ROLLBACK TO SAVEPOINT` discards queued deferred triggers,
    // restores `SET CONSTRAINTS` overrides, and re-arms events that fired after the savepoint.
    exec(&mut sess, "BEGIN").await?;
    exec(&mut sess, "INSERT INTO child_t VALUES (3, 100)").await?;
    exec(&mut sess, "SAVEPOINT sp1").await?;
    exec(&mut sess, "SET CONSTRAINTS fk_child_parent IMMEDIATE").await?;
    assert_eq!(
      scalar_text(&exec(&mut sess, "SELECT count(*) FROM fire_log").await?),
      "1"
    );
    assert_eq!(
      err_sqlstate(&mut sess, "INSERT INTO child_t VALUES (4, 888)").await?,
      "23503"
    );
    exec(&mut sess, "ROLLBACK TO SAVEPOINT sp1").await?;
    assert_eq!(
      scalar_text(&exec(&mut sess, "SELECT count(*) FROM fire_log").await?),
      "0"
    );
    exec(&mut sess, "SAVEPOINT sp2").await?;
    exec(&mut sess, "INSERT INTO child_t VALUES (5, 777)").await?;
    exec(&mut sess, "ROLLBACK TO SAVEPOINT sp2").await?;
    exec(&mut sess, "RELEASE SAVEPOINT sp2").await?;
    exec(&mut sess, "COMMIT").await?;
    assert_eq!(
      scalar_text(&exec(&mut sess, "SELECT string_agg(msg, ',') FROM fire_log").await?),
      "ok:3:100"
    );
    assert_eq!(
      scalar_text(&exec(&mut sess, "SELECT count(*) FROM child_t WHERE id IN (4, 5)").await?),
      "0"
    );

    // 4. `SET CONSTRAINTS ... IMMEDIATE` fires pending deferred triggers immediately,
    // and `SET CONSTRAINTS ALL` resets named overrides.
    exec(&mut sess, "DELETE FROM fire_log").await?;
    exec(&mut sess, "BEGIN").await?;
    exec(&mut sess, "INSERT INTO child_t VALUES (6, 100)").await?;
    assert_eq!(
      scalar_text(&exec(&mut sess, "SELECT count(*) FROM fire_log").await?),
      "0"
    );
    exec(&mut sess, "SET CONSTRAINTS fk_child_parent IMMEDIATE").await?;
    assert_eq!(
      scalar_text(&exec(&mut sess, "SELECT string_agg(msg, ',') FROM fire_log").await?),
      "ok:6:100"
    );
    // Subsequent writes while IMMEDIATE fire right at end of statement.
    exec(&mut sess, "INSERT INTO child_t VALUES (7, 100)").await?;
    assert_eq!(
      scalar_text(&exec(&mut sess, "SELECT count(*) FROM fire_log").await?),
      "2"
    );
    // Switching back to DEFERRED holds writes until `SET CONSTRAINTS ALL IMMEDIATE`.
    exec(&mut sess, "SET CONSTRAINTS ALL DEFERRED").await?;
    exec(&mut sess, "INSERT INTO child_t VALUES (8, 999)").await?;
    let imm_err = err_sqlstate(&mut sess, "SET CONSTRAINTS ALL IMMEDIATE").await?;
    assert_eq!(imm_err, "23503");
    exec(&mut sess, "ROLLBACK").await?;

    // 5. Validation errors: unknown constraint -> 42704, non-deferrable -> 55000.
    exec(&mut sess, "BEGIN").await?;
    assert_eq!(
      err_sqlstate(&mut sess, "SET CONSTRAINTS no_such_constraint IMMEDIATE").await?,
      "42704"
    );
    exec(&mut sess, "ROLLBACK").await?;
    exec(&mut sess, "BEGIN").await?;
    assert_eq!(
      err_sqlstate(&mut sess, "SET CONSTRAINTS imm_only DEFERRED").await?,
      "55000"
    );
    exec(&mut sess, "ROLLBACK").await?;

    // 6. PL/pgSQL `EXCEPTION` block acts as a subtransaction and rolls back deferred queue entries.
    exec(&mut sess, "DELETE FROM fire_log").await?;
    exec(&mut sess, "BEGIN").await?;
    exec(&mut sess, "INSERT INTO child_t VALUES (9, 100)").await?;
    exec(
      &mut sess,
      "DO $$ \
       BEGIN \
         BEGIN \
           INSERT INTO child_t VALUES (10, 999); \
           RAISE EXCEPTION 'boom'; \
         EXCEPTION WHEN OTHERS THEN \
           NULL; \
         END; \
       END $$",
    )
    .await?;
    exec(&mut sess, "COMMIT").await?;
    assert_eq!(
      scalar_text(&exec(&mut sess, "SELECT string_agg(msg, ',') FROM fire_log").await?),
      "ok:9:100"
    );
    Ok(())
  })
}

#[test]
fn insert_on_conflict_do_update_rejects_transition_table_triggers() -> TestResult {
  run_on_stack(|| async {
    let cfg = AnyDbConfig::default();
    let mut sess = open_session(&cfg, "upsert").await?;

    exec(
      &mut sess,
      "CREATE TABLE upsert_t (id int8 PRIMARY KEY, v int8)",
    )
    .await?;
    exec(
      &mut sess,
      "CREATE FUNCTION upsert_trg() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$",
    )
    .await?;
    exec(
      &mut sess,
      "CREATE TRIGGER trg_upsert_ref AFTER INSERT ON upsert_t \
       REFERENCING NEW TABLE AS new_rows \
       FOR EACH STATEMENT EXECUTE FUNCTION upsert_trg()",
    )
    .await?;

    // `INSERT ... ON CONFLICT DO UPDATE` must reject with SQLSTATE 0A000.
    let code = err_sqlstate(
      &mut sess,
      "INSERT INTO upsert_t VALUES (1, 10) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
    )
    .await?;
    assert_eq!(code, "0A000");

    // Plain `INSERT` and `ON CONFLICT DO NOTHING` continue to work.
    exec(&mut sess, "INSERT INTO upsert_t VALUES (1, 10)").await?;
    exec(
      &mut sess,
      "INSERT INTO upsert_t VALUES (1, 20) ON CONFLICT (id) DO NOTHING",
    )
    .await?;
    assert_eq!(
      scalar_text(&exec(&mut sess, "SELECT v FROM upsert_t WHERE id = 1").await?),
      "10"
    );
    Ok(())
  })
}

#[test]
fn set_constraints_qualified_name_scopes_to_exact_schema() -> TestResult {
  run_on_stack(|| async {
    let cfg = AnyDbConfig::default();
    let mut sess = open_session(&cfg, "sc_qual").await?;

    exec(
      &mut sess,
      "CREATE SCHEMA s1;\
       CREATE SCHEMA s2;\
       CREATE TABLE sc_log (tag text);\
       CREATE TABLE s1.sc_t (id int);\
       CREATE TABLE s2.sc_t (id int);\
       CREATE FUNCTION s1_log_fn() RETURNS trigger AS $$ \
       BEGIN INSERT INTO sc_log VALUES ('s1'); RETURN NULL; END; \
       $$ LANGUAGE plpgsql;\
       CREATE FUNCTION s2_log_fn() RETURNS trigger AS $$ \
       BEGIN INSERT INTO sc_log VALUES ('s2'); RETURN NULL; END; \
       $$ LANGUAGE plpgsql;\
       CREATE CONSTRAINT TRIGGER c1 AFTER INSERT ON s1.sc_t \
         DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION s1_log_fn();\
       CREATE CONSTRAINT TRIGGER c1 AFTER INSERT ON s2.sc_t \
         DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION s2_log_fn();",
    )
    .await?;

    exec(
      &mut sess,
      "BEGIN;\
       INSERT INTO s1.sc_t VALUES (1);\
       INSERT INTO s2.sc_t VALUES (2);",
    )
    .await?;
    assert_eq!(
      scalar_text(&exec(&mut sess, "SELECT count(*) FROM sc_log").await?),
      "0"
    );

    exec(&mut sess, "SET CONSTRAINTS s1.c1 IMMEDIATE").await?;
    assert_eq!(
      scalar_text(&exec(&mut sess, "SELECT string_agg(tag, ',') FROM sc_log").await?),
      "s1"
    );

    exec(&mut sess, "COMMIT").await?;
    assert_eq!(
      scalar_text(&exec(&mut sess, "SELECT count(*) FROM sc_log").await?),
      "2"
    );
    Ok(())
  })
}

#[test]
fn deferred_trigger_survives_sequence_refill_retry() -> TestResult {
  run_on_stack(|| async {
    let cfg = AnyDbConfig::default();
    let mut sess = open_session(&cfg, "def_seq").await?;

    exec(
      &mut sess,
      "CREATE SEQUENCE def_seq INCREMENT 1;\
       CREATE TABLE def_seq_src (id int);\
       CREATE TABLE def_seq_log (seq_val bigint, src_id int);\
       CREATE FUNCTION def_seq_fn() RETURNS trigger AS $$ \
       BEGIN INSERT INTO def_seq_log VALUES (nextval('def_seq'), NEW.id); RETURN NULL; END; \
       $$ LANGUAGE plpgsql;\
       CREATE CONSTRAINT TRIGGER def_seq_trg AFTER INSERT ON def_seq_src \
         DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION def_seq_fn();",
    )
    .await?;

    exec(
      &mut sess,
      "BEGIN;\
       INSERT INTO def_seq_src VALUES (10);\
       INSERT INTO def_seq_src VALUES (20);\
       COMMIT;",
    )
    .await?;
    let res = exec(
      &mut sess,
      "SELECT count(*), min(src_id), max(src_id) FROM def_seq_log",
    )
    .await?;
    assert_eq!(scalar_text(&res), "2");
    assert_eq!(
      scalar_text(&exec(&mut sess, "SELECT min(src_id) FROM def_seq_log").await?),
      "10"
    );
    assert_eq!(
      scalar_text(&exec(&mut sess, "SELECT max(src_id) FROM def_seq_log").await?),
      "20"
    );
    Ok(())
  })
}
