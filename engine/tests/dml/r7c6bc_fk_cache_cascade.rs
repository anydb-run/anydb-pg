//! Regression coverage for `r7c6b` (FK reference cache & batch KeyShare locking)
//! and `r7c6c` (`ON DELETE`/`ON UPDATE` cascade actions & DML host reuse).

use core::fmt::Write as _;
use std::{error, rc::Rc, thread};

use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, QueryOutcome, auth::try_auth_lookup};
use anydb_pg_proto::SqlSessionSpi;
use hio::MockRuntime;
use hio_sync::AbortSource;
use simple::{exec, try_exec};

use crate::{
  simple,
  support::{self, SimEngine as _},
};

type TestResult = Result<(), Box<dyn error::Error>>;

async fn setup_cluster_session(
  tag: &str,
) -> Result<(MockKvCluster, EmbedSqlSession<ScopedMemKvStore>), Box<dyn error::Error>> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
  let cluster = engine.sim_cluster().ok_or("mock cluster is unavailable")?;
  let (org, db, role) = engine
    .seed(
      &format!("fk_org_{tag}"),
      &format!("fk_db_{tag}"),
      &format!("fk_user_{tag}"),
      TimeoutCeiling::default(),
    )
    .await?;
  let auth = try_auth_lookup(org, db, role)
    .expect("auth lookup requires non-zero tenant and role ids")
    .identity
    .clone();
  Ok((cluster, EmbedSqlSession::new(engine, auth)))
}

fn cell_text(out: &QueryOutcome, row: usize, col: usize) -> String {
  out
    .row_li
    .get(row)
    .and_then(|line| line.get(col))
    .and_then(|cell| cell.as_deref())
    .map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned())
}

#[test]
fn r7c6b_batch_keyshare_and_txn_cache_for_insert_update_copy() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (cluster, mut sess) = setup_cluster_session("batch").await?;
    exec(
      &mut sess,
      "CREATE TABLE parent (id int8 PRIMARY KEY, u int8 UNIQUE, label text);
       INSERT INTO parent SELECT g, g * 10, 'p' FROM generate_series(1, 1000) AS g;
       CREATE TABLE child_pk (id int8 PRIMARY KEY, pid int8 REFERENCES parent(id));
       CREATE TABLE child_uk (id int8 PRIMARY KEY, pu int8 REFERENCES parent(u));
       CREATE TABLE child_ser_nofk (id serial PRIMARY KEY, pid int8, tag text DEFAULT 'ok');
       CREATE TABLE child_ser (id serial PRIMARY KEY, pid int8 REFERENCES parent(id), tag text DEFAULT 'ok');",
    )
    .await?;

    // 1. Multi-row INSERT of 1,000 rows referencing 1,000 distinct parents:
    // batched KeyShare locks must keep lock_call_cnt << 1,000.
    let before_pk = cluster.lock_call_cnt();
    exec(
      &mut sess,
      "INSERT INTO child_pk SELECT g, g FROM generate_series(1, 1000) AS g;",
    )
    .await?;
    let pk_lock_cnt = cluster.lock_call_cnt().saturating_sub(before_pk);
    assert!(
      pk_lock_cnt <= 30,
      "expected batched KeyShare locking for 1000 PK FK inserts, got {pk_lock_cnt} lock calls"
    );

    // 2. Multi-row INSERT of 1,000 rows referencing a UNIQUE non-PK parent column:
    let before_uk = cluster.lock_call_cnt();
    exec(
      &mut sess,
      "INSERT INTO child_uk SELECT g, g * 10 FROM generate_series(1, 1000) AS g;",
    )
    .await?;
    let uk_lock_cnt = cluster.lock_call_cnt().saturating_sub(before_uk);
    assert!(
      uk_lock_cnt <= 30,
      "expected batched KeyShare locking for 1000 UNIQUE FK inserts, got {uk_lock_cnt} lock calls"
    );

    // 3. Multi-row INSERT with SERIAL/DEFAULT must also prefetch FK batches:
    // take a KeyShare lock first in an explicit transaction so both the non-FK
    // baseline and the FK insert run under `can_pipeline() == false`, then
    // verify both cold FK batching (~4 RPCs) and warm FkRefCache reuse (0 RPCs).
    exec(&mut sess, "BEGIN; SELECT id FROM parent WHERE id = 1 FOR KEY SHARE;").await?;
    let before_nofk = cluster.lock_call_cnt();
    exec(
      &mut sess,
      "INSERT INTO child_ser_nofk (pid) SELECT g FROM generate_series(1, 500) AS g;",
    )
    .await?;
    let nofk_lock_cnt = cluster.lock_call_cnt().saturating_sub(before_nofk);
    let before_ser = cluster.lock_call_cnt();
    exec(
      &mut sess,
      "INSERT INTO child_ser (pid) SELECT g FROM generate_series(1, 500) AS g;",
    )
    .await?;
    let ser_lock_cnt = cluster.lock_call_cnt().saturating_sub(before_ser);
    let ser_fk_delta = ser_lock_cnt.saturating_sub(nofk_lock_cnt);
    assert!(
      ser_fk_delta <= 10,
      "expected batched KeyShare locking for 500 SERIAL FK inserts, got delta {ser_fk_delta} ({ser_lock_cnt} vs {nofk_lock_cnt})"
    );
    let before_ser_warm = cluster.lock_call_cnt();
    exec(
      &mut sess,
      "INSERT INTO child_ser (pid) SELECT g FROM generate_series(1, 500) AS g;",
    )
    .await?;
    let ser_warm_cnt = cluster.lock_call_cnt().saturating_sub(before_ser_warm);
    assert_eq!(
      ser_warm_cnt, nofk_lock_cnt,
      "expected 0 extra FK lock calls when FkRefCache already holds all 500 parents"
    );
    exec(&mut sess, "COMMIT;").await?;

    // 4. Multi-row pure UPDATE referencing distinct parents:
    let before_upd = cluster.lock_call_cnt();
    exec(
      &mut sess,
      "UPDATE child_pk SET pid = CASE WHEN id < 1000 THEN id + 1 ELSE 1 END;",
    )
    .await?;
    let upd_lock_cnt = cluster.lock_call_cnt().saturating_sub(before_upd);
    assert!(
      upd_lock_cnt <= 35,
      "expected batched KeyShare locking for 1000 FK updates, got {upd_lock_cnt} lock calls"
    );

    // 5. COPY FROM STDIN with 500 rows referencing FK parents:
    exec(&mut sess, "CREATE TABLE child_copy (id int8 PRIMARY KEY, pid int8 REFERENCES parent(id));").await?;
    let before_copy = cluster.lock_call_cnt();
    exec(&mut sess, "COPY child_copy FROM STDIN;").await?;
    let mut payload = String::new();
    for i in 1..=500 {
      writeln!(payload, "{i}\t{i}")?;
    }
    let abort = AbortSource::new();
    let token = abort.token();
    sess
      .copy_in_data(payload.as_bytes(), TimeoutBudget::empty(), &token)
      .await
      .map_err(|err| format!("{err:?}"))?;
    let _ = sess
      .copy_in_finish(TimeoutBudget::empty(), &token)
      .await
      .map_err(|err| format!("{err:?}"))?;
    let copy_lock_cnt = cluster.lock_call_cnt().saturating_sub(before_copy);
    assert!(
      copy_lock_cnt <= 20,
      "expected batched KeyShare locking for 500 COPY FK rows, got {copy_lock_cnt} lock calls"
    );
    let cnt = exec(&mut sess, "SELECT count(*) FROM child_copy;").await?;
    assert_eq!(cell_text(&cnt, 0, 0), "500");

    // 6. Transaction-scoped cache hit across statements: second insert referencing
    // already-cached parent keys issues zero new lock RPCs.
    exec(&mut sess, "BEGIN;").await?;
    exec(&mut sess, "INSERT INTO child_pk VALUES (2001, 42);").await?;
    let before_hit = cluster.lock_call_cnt();
    exec(
      &mut sess,
      "INSERT INTO child_pk VALUES (2002, 42), (2003, 42), (2004, 42);",
    )
    .await?;
    let hit_lock_cnt = cluster.lock_call_cnt().saturating_sub(before_hit);
    assert!(
      hit_lock_cnt <= 1,
      "expected cached parent key 42 to avoid FK lock RPCs, got {hit_lock_cnt}"
    );
    exec(&mut sess, "ROLLBACK;").await?;

    // 7. prefetch_fk_batch must not allow a later row's missing FK or coercion
    // error to mask an earlier row's CHECK/NOT NULL constraint error.
    exec(
      &mut sess,
      "CREATE TABLE p_i2 (id int2 PRIMARY KEY);
       INSERT INTO p_i2 VALUES (1), (2);
       CREATE TABLE src_i2 (id int8 PRIMARY KEY, pid int2);
       INSERT INTO src_i2 VALUES (1, -5), (2, 999);
       CREATE TABLE c_i2 (id int8 PRIMARY KEY, pid int2 CHECK (pid > 0) REFERENCES p_i2(id));",
    )
    .await?;
    let order_err = try_exec(&mut sess, "INSERT INTO c_i2 SELECT id, pid FROM src_i2 ORDER BY id;")
      .await
      .expect_err("row 1 CHECK violation must run before row 2 missing FK parent");
    assert_eq!(order_err.sqlstate, "23514");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r7c6b_cache_invalidation_on_savepoint_and_parent_mutation() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_cluster, mut sess) = setup_cluster_session("inv").await?;
    exec(
      &mut sess,
      "CREATE TABLE parent (id int8 PRIMARY KEY, label text);
       CREATE TABLE child (id int8 PRIMARY KEY, pid int8 REFERENCES parent(id));
       INSERT INTO parent VALUES (1, 'one'), (2, 'two');",
    )
    .await?;

    // Savepoint rollback must invalidate parent keys cached after the savepoint.
    exec(&mut sess, "BEGIN;").await?;
    exec(&mut sess, "INSERT INTO child VALUES (1, 1);").await?;
    exec(&mut sess, "SAVEPOINT sp1;").await?;
    exec(&mut sess, "INSERT INTO parent VALUES (100, 'hundred');").await?;
    exec(&mut sess, "INSERT INTO child VALUES (2, 100);").await?;
    exec(&mut sess, "SAVEPOINT sp2;").await?;
    exec(&mut sess, "INSERT INTO parent VALUES (200, 'twohundred');").await?;
    exec(&mut sess, "INSERT INTO child VALUES (3, 200);").await?;
    exec(&mut sess, "ROLLBACK TO SAVEPOINT sp1;").await?;

    // Parent 100 and 200 were rolled back: inserting child referencing them must fail with 23503!
    let err_100 = try_exec(&mut sess, "INSERT INTO child VALUES (4, 100);")
      .await
      .expect_err("rolled-back parent 100 must not hit FK cache");
    assert_eq!(err_100.sqlstate, "23503");

    // In explicit txn, an error transitions to FailedTransaction unless we have a savepoint.
    exec(&mut sess, "ROLLBACK TO SAVEPOINT sp1;").await?;
    let err_200 = try_exec(&mut sess, "INSERT INTO child VALUES (5, 200);")
      .await
      .expect_err("rolled-back parent 200 must not hit FK cache");
    assert_eq!(err_200.sqlstate, "23503");

    // Parent 1 existed before sp1 and was not rolled back.
    exec(&mut sess, "ROLLBACK TO SAVEPOINT sp1;").await?;
    exec(&mut sess, "INSERT INTO child VALUES (6, 1);").await?;

    // Deleting parent 2 after caching it must invalidate 2 from cache.
    exec(&mut sess, "INSERT INTO child VALUES (7, 2);").await?;
    exec(&mut sess, "DELETE FROM child WHERE id = 7;").await?;
    exec(&mut sess, "DELETE FROM parent WHERE id = 2;").await?;
    let err_del = try_exec(&mut sess, "INSERT INTO child VALUES (8, 2);")
      .await
      .expect_err("deleted parent 2 must not hit FK cache");
    assert_eq!(err_del.sqlstate, "23503");
    exec(&mut sess, "ROLLBACK;").await?;

    // Re-keying parent 1 via UPDATE must invalidate old key 1 from cache.
    exec(&mut sess, "BEGIN;").await?;
    exec(&mut sess, "INSERT INTO child VALUES (10, 1);").await?;
    exec(&mut sess, "DELETE FROM child WHERE id = 10;").await?;
    exec(&mut sess, "UPDATE parent SET id = 10 WHERE id = 1;").await?;
    let err_rekey = try_exec(&mut sess, "INSERT INTO child VALUES (11, 1);")
      .await
      .expect_err("old parent key 1 after UPDATE must not hit FK cache");
    assert_eq!(err_rekey.sqlstate, "23503");
    exec(&mut sess, "ROLLBACK;").await?;

    // Non-key UPDATE on parent 1 keeps key 1 valid; self-referencing batch insert works.
    exec(
      &mut sess,
      "CREATE TABLE emp (id int8 PRIMARY KEY, mgr_id int8 REFERENCES emp(id));
       INSERT INTO emp VALUES (1, NULL), (2, 1), (3, 2);
       INSERT INTO emp VALUES (10, 10);",
    )
    .await?;
    let emp_cnt = exec(&mut sess, "SELECT count(*) FROM emp;").await?;
    assert_eq!(cell_text(&emp_cnt, 0, 0), "4");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r7c6c_on_delete_and_on_update_all_five_actions() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_cluster, mut sess) = setup_cluster_session("actions").await?;
    exec(
      &mut sess,
      "CREATE SEQUENCE def_seq START 100;
       CREATE TABLE p (id int8 PRIMARY KEY, val text);
       INSERT INTO p VALUES (0, 'zero'), (1, 'one'), (2, 'two'), (3, 'three'), (4, 'four'), (5, 'five');
       CREATE TABLE c_cas (id int8 PRIMARY KEY, pid int8 REFERENCES p(id) ON DELETE CASCADE ON UPDATE CASCADE);
       CREATE TABLE c_nul (id int8 PRIMARY KEY, pid int8 REFERENCES p(id) ON DELETE SET NULL ON UPDATE SET NULL);
       CREATE TABLE c_def (id int8 PRIMARY KEY, pid int8 DEFAULT 0 REFERENCES p(id) ON DELETE SET DEFAULT ON UPDATE SET DEFAULT);
       CREATE TABLE c_seq (id int8 PRIMARY KEY, pid int8 DEFAULT nextval('def_seq') REFERENCES p(id) ON DELETE SET DEFAULT);
       CREATE TABLE c_res (id int8 PRIMARY KEY, pid int8 REFERENCES p(id) ON DELETE RESTRICT ON UPDATE RESTRICT);
       CREATE TABLE c_noa (id int8 PRIMARY KEY, pid int8 REFERENCES p(id) ON DELETE NO ACTION ON UPDATE NO ACTION);
       CREATE TABLE c_nn  (id int8 PRIMARY KEY, pid int8 NOT NULL REFERENCES p(id) ON DELETE SET NULL);",
    )
    .await?;

    // ON DELETE CASCADE
    exec(&mut sess, "INSERT INTO c_cas VALUES (10, 1), (11, 1), (12, 2);").await?;
    let del_cas = exec(&mut sess, "DELETE FROM p WHERE id = 1;").await?;
    assert_eq!(del_cas.tag, "DELETE 1");
    let rem_cas = exec(&mut sess, "SELECT id, pid FROM c_cas ORDER BY id;").await?;
    assert_eq!(rem_cas.row_li.len(), 1);
    assert_eq!(cell_text(&rem_cas, 0, 0), "12");

    // ON DELETE SET NULL
    exec(&mut sess, "INSERT INTO c_nul VALUES (10, 2), (11, 3);").await?;
    exec(&mut sess, "DELETE FROM p WHERE id = 2;").await?;
    let rem_nul = exec(&mut sess, "SELECT id, pid FROM c_nul ORDER BY id;").await?;
    assert_eq!(cell_text(&rem_nul, 0, 1), "");
    assert_eq!(cell_text(&rem_nul, 1, 1), "3");

    // ON DELETE SET DEFAULT (literal default 0)
    exec(&mut sess, "INSERT INTO c_def VALUES (10, 3);").await?;
    exec(&mut sess, "DELETE FROM p WHERE id = 3;").await?;
    let rem_def = exec(&mut sess, "SELECT pid FROM c_def WHERE id = 10;").await?;
    assert_eq!(cell_text(&rem_def, 0, 0), "0");

    // ON DELETE SET DEFAULT (nextval default when target exists vs missing)
    exec(&mut sess, "INSERT INTO p VALUES (100, 'hundred');").await?;
    exec(&mut sess, "INSERT INTO c_seq VALUES (1, 4);").await?;
    exec(&mut sess, "DELETE FROM p WHERE id = 4;").await?;
    let rem_seq = exec(&mut sess, "SELECT pid FROM c_seq WHERE id = 1;").await?;
    assert_eq!(cell_text(&rem_seq, 0, 0), "100");
    // Next nextval is 101 which is not in p -> fails with 23503 and rolls back parent delete!
    exec(&mut sess, "INSERT INTO c_seq VALUES (2, 5);").await?;
    let err_seq = try_exec(&mut sess, "DELETE FROM p WHERE id = 5;")
      .await
      .expect_err("SET DEFAULT to missing parent 101 must fail with 23503");
    assert_eq!(err_seq.sqlstate, "23503");
    let p5 = exec(&mut sess, "SELECT id FROM p WHERE id = 5;").await?;
    assert_eq!(p5.row_li.len(), 1);

    // ON DELETE SET NULL into NOT NULL column -> 23502 and parent preserved
    exec(&mut sess, "INSERT INTO p VALUES (6, 'six');").await?;
    exec(&mut sess, "INSERT INTO c_nn VALUES (1, 6);").await?;
    let err_nn = try_exec(&mut sess, "DELETE FROM p WHERE id = 6;")
      .await
      .expect_err("SET NULL on NOT NULL column must fail with 23502");
    assert_eq!(err_nn.sqlstate, "23502");
    let p6_after = exec(&mut sess, "SELECT id FROM p WHERE id = 6;").await?;
    assert_eq!(p6_after.row_li.len(), 1);

    // ON UPDATE CASCADE, SET NULL, SET DEFAULT, RESTRICT, NO ACTION
    exec(&mut sess, "INSERT INTO p VALUES (10, 'ten'), (20, 'twenty'), (30, 'thirty'), (40, 'forty'), (50, 'fifty');").await?;
    exec(&mut sess, "INSERT INTO c_cas VALUES (20, 10);").await?;
    exec(&mut sess, "INSERT INTO c_nul VALUES (20, 20);").await?;
    exec(&mut sess, "INSERT INTO c_def VALUES (20, 30);").await?;
    exec(&mut sess, "INSERT INTO c_res VALUES (20, 40);").await?;
    exec(&mut sess, "INSERT INTO c_noa VALUES (20, 50);").await?;

    exec(&mut sess, "UPDATE p SET id = 11 WHERE id = 10;").await?;
    let cas_upd = exec(&mut sess, "SELECT pid FROM c_cas WHERE id = 20;").await?;
    assert_eq!(cell_text(&cas_upd, 0, 0), "11");

    exec(&mut sess, "UPDATE p SET id = 21 WHERE id = 20;").await?;
    let nul_upd = exec(&mut sess, "SELECT pid FROM c_nul WHERE id = 20;").await?;
    assert_eq!(cell_text(&nul_upd, 0, 0), "");

    exec(&mut sess, "UPDATE p SET id = 31 WHERE id = 30;").await?;
    let def_upd = exec(&mut sess, "SELECT pid FROM c_def WHERE id = 20;").await?;
    assert_eq!(cell_text(&def_upd, 0, 0), "0");

    let err_res_upd = try_exec(&mut sess, "UPDATE p SET id = 41 WHERE id = 40;")
      .await
      .expect_err("ON UPDATE RESTRICT must reject with 23503");
    assert_eq!(err_res_upd.sqlstate, "23503");

    let err_noa_upd = try_exec(&mut sess, "UPDATE p SET id = 51 WHERE id = 50;")
      .await
      .expect_err("ON UPDATE NO ACTION must reject with 23503");
    assert_eq!(err_noa_upd.sqlstate, "23503");

    // Sibling FKs: CASCADE + NO ACTION vs CASCADE + RESTRICT on same parent
    exec(
      &mut sess,
      "CREATE TABLE p2 (id int8 PRIMARY KEY);
       INSERT INTO p2 VALUES (1), (2);
       CREATE TABLE c_both_noa (
         id int8 PRIMARY KEY,
         p_cas int8 REFERENCES p2(id) ON DELETE CASCADE,
         p_noa int8 REFERENCES p2(id) ON DELETE NO ACTION
       );
       INSERT INTO c_both_noa VALUES (1, 1, 1);
       CREATE TABLE c_both_res (
         id int8 PRIMARY KEY,
         p_cas int8 REFERENCES p2(id) ON DELETE CASCADE,
         p_res int8 REFERENCES p2(id) ON DELETE RESTRICT
       );
       INSERT INTO c_both_res VALUES (1, 2, 2);",
    )
    .await?;
    // CASCADE deletes the row first, so NO ACTION passes!
    exec(&mut sess, "DELETE FROM p2 WHERE id = 1;").await?;
    let left_noa = exec(&mut sess, "SELECT count(*) FROM c_both_noa;").await?;
    assert_eq!(cell_text(&left_noa, 0, 0), "0");
    // RESTRICT runs immediately before CASCADE, so it rejects!
    let err_res_del = try_exec(&mut sess, "DELETE FROM p2 WHERE id = 2;")
      .await
      .expect_err("RESTRICT sibling must reject before CASCADE");
    assert_eq!(err_res_del.sqlstate, "23503");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r7c6c_multilevel_selfref_partition_index_generated_and_triggers() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_cluster, mut sess) = setup_cluster_session("complex").await?;
    // 1. Multi-level cascade + secondary index + generated column + triggers + unique check rollback
    exec(
      &mut sess,
      "CREATE TABLE gp (id int8 PRIMARY KEY);
       CREATE TABLE pa (
         id int8 PRIMARY KEY,
         gp_id int8 REFERENCES gp(id) ON DELETE CASCADE ON UPDATE CASCADE
       );
       CREATE TABLE ch (
         id int8 PRIMARY KEY,
         pa_id int8 REFERENCES pa(id) ON DELETE CASCADE ON UPDATE CASCADE,
         doubled int8 GENERATED ALWAYS AS (pa_id * 2) STORED
       );
       CREATE INDEX ch_pa_idx ON ch (pa_id);
       CREATE TABLE trig_log (msg text);
       CREATE FUNCTION log_ch_del() RETURNS trigger LANGUAGE plpgsql AS $$
       BEGIN
         INSERT INTO trig_log VALUES ('del:' || OLD.id::text || ':' || OLD.doubled::text);
         RETURN OLD;
       END $$;
       CREATE FUNCTION log_ch_upd() RETURNS trigger LANGUAGE plpgsql AS $$
       BEGIN
         INSERT INTO trig_log VALUES ('upd:' || OLD.pa_id::text || '->' || NEW.pa_id::text || ':' || NEW.doubled::text);
         RETURN NEW;
       END $$;
       CREATE TRIGGER trg_ch_del AFTER DELETE ON ch FOR EACH ROW EXECUTE FUNCTION log_ch_del();
       CREATE TRIGGER trg_ch_upd AFTER UPDATE ON ch FOR EACH ROW EXECUTE FUNCTION log_ch_upd();
       INSERT INTO gp VALUES (1);
       INSERT INTO pa VALUES (10, 1);
       INSERT INTO ch (id, pa_id) VALUES (100, 10);",
    )
    .await?;

    // ON UPDATE CASCADE on pa.id updates ch.pa_id, recomputes generated column `doubled`,
    // updates secondary index `ch_pa_idx`, and fires `trg_ch_upd`.
    exec(&mut sess, "UPDATE pa SET id = 20 WHERE id = 10;").await?;
    let ch_row = exec(&mut sess, "SELECT pa_id, doubled FROM ch WHERE id = 100;").await?;
    assert_eq!(cell_text(&ch_row, 0, 0), "20");
    assert_eq!(cell_text(&ch_row, 0, 1), "40");
    let ch_by_idx = exec(&mut sess, "SELECT id FROM ch WHERE pa_id = 20;").await?;
    assert_eq!(cell_text(&ch_by_idx, 0, 0), "100");
    let log_upd = exec(&mut sess, "SELECT msg FROM trig_log;").await?;
    assert_eq!(cell_text(&log_upd, 0, 0), "upd:10->20:40");

    // Multi-level ON DELETE CASCADE gp -> pa -> ch fires `trg_ch_del` and clears index.
    exec(&mut sess, "DELETE FROM gp WHERE id = 1;").await?;
    let pa_left = exec(&mut sess, "SELECT count(*) FROM pa;").await?;
    let ch_left = exec(&mut sess, "SELECT count(*) FROM ch;").await?;
    assert_eq!(cell_text(&pa_left, 0, 0), "0");
    assert_eq!(cell_text(&ch_left, 0, 0), "0");
    let log_all = exec(&mut sess, "SELECT msg FROM trig_log ORDER BY msg;").await?;
    assert_eq!(log_all.row_li.len(), 2);
    assert_eq!(cell_text(&log_all, 0, 0), "del:100:40");

    // 2. Partitioned child table with cross-partition move on ON UPDATE CASCADE:
    exec(
      &mut sess,
      "CREATE TABLE p_part (id int4 PRIMARY KEY);
       INSERT INTO p_part VALUES (1), (15);
       CREATE TABLE c_part (
         id int4,
         pid int4 REFERENCES p_part(id) ON DELETE CASCADE ON UPDATE CASCADE,
         PRIMARY KEY (id, pid)
       ) PARTITION BY RANGE (pid);
       CREATE TABLE c_part_lo PARTITION OF c_part FOR VALUES FROM (0) TO (10);
       CREATE TABLE c_part_hi PARTITION OF c_part FOR VALUES FROM (10) TO (100);
       INSERT INTO c_part VALUES (1, 1);",
    )
    .await?;
    // Updating p_part(1) -> 20 cascades to c_part(1, 1) -> (1, 20), moving it from c_part_lo to c_part_hi!
    exec(&mut sess, "UPDATE p_part SET id = 20 WHERE id = 1;").await?;
    let lo_cnt = exec(&mut sess, "SELECT count(*) FROM c_part_lo;").await?;
    let hi_cnt = exec(&mut sess, "SELECT count(*) FROM c_part_hi;").await?;
    assert_eq!(cell_text(&lo_cnt, 0, 0), "0");
    assert_eq!(cell_text(&hi_cnt, 0, 0), "1");
    exec(&mut sess, "DELETE FROM p_part WHERE id = 20;").await?;
    let tot_cnt = exec(&mut sess, "SELECT count(*) FROM c_part;").await?;
    assert_eq!(cell_text(&tot_cnt, 0, 0), "0");

    // 3. Self-referencing FK cascades (tree, self-loop, 2-cycle, multi-row UPDATE/DELETE)
    exec(
      &mut sess,
      "CREATE TABLE emp (
         id int8 PRIMARY KEY,
         mgr_id int8 REFERENCES emp(id) ON DELETE CASCADE ON UPDATE CASCADE
       );
       INSERT INTO emp VALUES (1, NULL), (2, 1), (3, 2), (4, 4);
       INSERT INTO emp VALUES (5, NULL), (6, 5);",
    )
    .await?;
    // Self-loop delete (4, 4)
    exec(&mut sess, "DELETE FROM emp WHERE id = 4;").await?;
    // Multi-level tree delete (1 -> 2 -> 3)
    exec(&mut sess, "DELETE FROM emp WHERE id = 1;").await?;
    let emp_left = exec(&mut sess, "SELECT id, mgr_id FROM emp ORDER BY id;").await?;
    assert_eq!(emp_left.row_li.len(), 2);
    assert_eq!(cell_text(&emp_left, 0, 0), "5");
    assert_eq!(cell_text(&emp_left, 1, 0), "6");

    // Multi-row self-referencing ON UPDATE CASCADE
    exec(&mut sess, "UPDATE emp SET id = id + 100;").await?;
    let emp_upd = exec(&mut sess, "SELECT id, mgr_id FROM emp ORDER BY id;").await?;
    assert_eq!(cell_text(&emp_upd, 0, 0), "105");
    assert_eq!(cell_text(&emp_upd, 0, 1), "");
    assert_eq!(cell_text(&emp_upd, 1, 0), "106");
    assert_eq!(cell_text(&emp_upd, 1, 1), "105");

    // 4. Unique constraint failure inside ON UPDATE CASCADE rolls back parent too:
    exec(
      &mut sess,
      "CREATE TABLE p_u (id int8 PRIMARY KEY);
       INSERT INTO p_u VALUES (1), (2);
       CREATE TABLE c_u (id int8 PRIMARY KEY, pid int8 UNIQUE REFERENCES p_u(id) ON UPDATE CASCADE);
       INSERT INTO c_u VALUES (1, 1), (2, 2);",
    )
    .await?;
    let err_uniq = try_exec(&mut sess, "UPDATE p_u SET id = 2 WHERE id = 1;")
      .await
      .expect_err("duplicate PK/UNIQUE must fail");
    assert_eq!(err_uniq.sqlstate, "23505");
    // Verify SAVEPOINT rollback around cascade failure:
    exec(&mut sess, "BEGIN; SAVEPOINT sp;").await?;
    exec(&mut sess, "INSERT INTO p_u VALUES (3);").await?;
    exec(&mut sess, "INSERT INTO c_u VALUES (3, 3);").await?;
    // Force unique violation via CHECK on c_u2:
    exec(
      &mut sess,
      "CREATE TABLE c_chk (id int8 PRIMARY KEY, pid int8 REFERENCES p_u(id) ON UPDATE CASCADE CHECK (pid < 10));
       INSERT INTO c_chk VALUES (1, 3);",
    )
    .await?;
    let err_chk = try_exec(&mut sess, "UPDATE p_u SET id = 99 WHERE id = 3;")
      .await
      .expect_err("cascaded CHECK violation must fail with 23514");
    assert_eq!(err_chk.sqlstate, "23514");
    exec(&mut sess, "ROLLBACK TO SAVEPOINT sp;").await?;
    let pu_3 = exec(&mut sess, "SELECT id FROM p_u WHERE id = 3;").await?;
    assert_eq!(pu_3.row_li.len(), 0);
    exec(&mut sess, "COMMIT;").await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r7c6c_deep_cascade_chain_and_depth_guard_on_2mib_stack() -> TestResult {
  // Run explicitly on a 2 MiB OS thread stack to match default `env -u RUST_MIN_STACK`.
  let handle = thread::Builder::new()
    .name(String::from("fk_cascade_2mib"))
    .stack_size(2 * 1024 * 1024)
    .spawn(|| -> Result<(), String> {
      let rt = MockRuntime::new().map_err(|err| err.to_string())?;
      rt.block_on(async {
        let (_cluster, mut sess) = setup_cluster_session("deep2m")
          .await
          .map_err(|err| err.to_string())?;
        exec(
          &mut sess,
          "CREATE TABLE chain (id int8 PRIMARY KEY, parent_id int8 REFERENCES chain(id) ON DELETE CASCADE);",
        )
        .await
        .map_err(|err| err.to_string())?;

        // 80-deep self-referencing chain must complete cleanly on 2 MiB stack.
        exec(&mut sess, "INSERT INTO chain VALUES (1, NULL);")
          .await
          .map_err(|err| err.to_string())?;
        for id in 2..=80 {
          exec(
            &mut sess,
            &format!("INSERT INTO chain VALUES ({id}, {});", id - 1),
          )
          .await
          .map_err(|err| err.to_string())?;
        }
        exec(&mut sess, "DELETE FROM chain WHERE id = 1;")
          .await
          .map_err(|err| err.to_string())?;
        let left = exec(&mut sess, "SELECT count(*) FROM chain;")
          .await
          .map_err(|err| err.to_string())?;
        if cell_text(&left, 0, 0) != "0" {
          return Err(format!("expected 0 rows left, got {}", cell_text(&left, 0, 0)));
        }

        // > 256-deep chain must fail cleanly with 54001 instead of stack overflow!
        exec(&mut sess, "INSERT INTO chain VALUES (1, NULL);")
          .await
          .map_err(|err| err.to_string())?;
        for id in 2..=270 {
          exec(
            &mut sess,
            &format!("INSERT INTO chain VALUES ({id}, {});", id - 1),
          )
          .await
          .map_err(|err| err.to_string())?;
        }
        let err = try_exec(&mut sess, "DELETE FROM chain WHERE id = 1;")
          .await
          .expect_err("cascade depth > 256 must return 54001");
        if err.sqlstate != "54001" {
          return Err(format!("expected SQLSTATE 54001, got {}", err.sqlstate));
        }
        // Statement failure rolled back atomically: all 270 rows must still exist.
        let after_err = exec(&mut sess, "SELECT count(*) FROM chain;")
          .await
          .map_err(|err| err.to_string())?;
        if cell_text(&after_err, 0, 0) != "270" {
          return Err(format!(
            "expected rollback to preserve 270 rows, got {}",
            cell_text(&after_err, 0, 0)
          ));
        }
        Ok(())
      })
    })
    .map_err(|err| err.to_string())?;
  handle
    .join()
    .map_err(|_| String::from("2 MiB stack test thread panicked"))?
    .map_err(Into::into)
}
