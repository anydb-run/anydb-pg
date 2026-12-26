//! End-to-end tests for trigger DDL, validation, catalog persistence, and `pg_trigger` / `pg_get_triggerdef`.

use std::{error, future::Future, rc::Rc};

use anydb_base::{OrgId, TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, QueryOutcome, auth::try_auth_lookup};
use hio::MockRuntime;
use simple::{exec, try_exec};
use stack::on_test_stack;
use support::SimEngine;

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

#[test]
fn trigger_ddl_validation_and_view_rules() -> TestResult {
  run_on_stack(|| async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg)?);
    let (org, db, role) = engine
      .seed(
        "trg_val_t",
        "trg_val_db",
        "trg_val_u",
        TimeoutCeiling::default(),
      )
      .await?;
    let auth = try_auth_lookup(org, db, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity
      .clone();
    let mut sess = EmbedSqlSession::new(Rc::clone(&engine), auth);

    exec(
      &mut sess,
      "CREATE TABLE base_tbl (id int8 PRIMARY KEY, a int, b text)",
    )
    .await?;
    exec(
      &mut sess,
      "CREATE VIEW base_view AS SELECT id, a FROM base_tbl",
    )
    .await?;
    exec(
      &mut sess,
      "CREATE TABLE part_tbl (id int8, k int) PARTITION BY HASH (id)",
    )
    .await?;
    exec(
      &mut sess,
      "CREATE FUNCTION ok_trg() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$",
    )
    .await?;
    exec(
      &mut sess,
      "CREATE FUNCTION bad_ret() RETURNS int LANGUAGE plpgsql AS $$ BEGIN RETURN 1; END $$",
    )
    .await?;

    // Missing function -> 42883; non-trigger return -> 42P17.
    assert_eq!(
      err_sqlstate(
        &mut sess,
        "CREATE TRIGGER m_fn BEFORE INSERT ON base_tbl FOR EACH ROW EXECUTE FUNCTION no_such_fn()",
      )
      .await?,
      "42883"
    );
    assert_eq!(
      err_sqlstate(
        &mut sess,
        "CREATE TRIGGER b_fn BEFORE INSERT ON base_tbl FOR EACH ROW EXECUTE FUNCTION bad_ret()",
      )
      .await?,
      "42P17"
    );

    // UPDATE OF column resolution: missing -> 42703; duplicate -> 42701.
    assert_eq!(
        err_sqlstate(
          &mut sess,
          "CREATE TRIGGER bad_col BEFORE UPDATE OF missing_col ON base_tbl FOR EACH ROW EXECUTE FUNCTION ok_trg()",
        )
        .await?,
        "42703"
      );
    assert_eq!(
        err_sqlstate(
          &mut sess,
          "CREATE TRIGGER dup_col BEFORE UPDATE OF a, a ON base_tbl FOR EACH ROW EXECUTE FUNCTION ok_trg()",
        )
        .await?,
        "42701"
      );

    // INSTEAD OF vs BEFORE/AFTER on tables and views.
    assert_eq!(
        err_sqlstate(
          &mut sess,
          "CREATE TRIGGER tbl_instead INSTEAD OF INSERT ON base_tbl FOR EACH ROW EXECUTE FUNCTION ok_trg()",
        )
        .await?,
        "42809"
      );
    assert_eq!(
        err_sqlstate(
          &mut sess,
          "CREATE TRIGGER vw_before BEFORE INSERT ON base_view FOR EACH ROW EXECUTE FUNCTION ok_trg()",
        )
        .await?,
        "42809"
      );
    assert_eq!(
        err_sqlstate(
          &mut sess,
          "CREATE TRIGGER vw_stmt INSTEAD OF INSERT ON base_view FOR EACH STATEMENT EXECUTE FUNCTION ok_trg()",
        )
        .await?,
        "42P17"
      );

    // Partitioned tables reject REFERENCING transition tables -> 0A000.
    assert_eq!(
        err_sqlstate(
          &mut sess,
          "CREATE TRIGGER part_ref AFTER INSERT ON part_tbl REFERENCING NEW TABLE AS n FOR EACH STATEMENT EXECUTE FUNCTION ok_trg()",
        )
        .await?,
        "0A000"
      );

    // CONSTRAINT TRIGGER requires AFTER and FOR EACH ROW -> 42P17.
    assert_eq!(
        err_sqlstate(
          &mut sess,
          "CREATE CONSTRAINT TRIGGER c_before BEFORE INSERT ON base_tbl FOR EACH ROW EXECUTE FUNCTION ok_trg()",
        )
        .await?,
        "42P17"
      );
    assert_eq!(
        err_sqlstate(
          &mut sess,
          "CREATE CONSTRAINT TRIGGER c_stmt AFTER INSERT ON base_tbl FOR EACH STATEMENT EXECUTE FUNCTION ok_trg()",
        )
        .await?,
        "42P17"
      );

    // Valid view INSTEAD OF trigger + rename + disable + drop view cleanup.
    exec(
      &mut sess,
      "CREATE TRIGGER vw_ok INSTEAD OF INSERT ON base_view FOR EACH ROW EXECUTE FUNCTION ok_trg()",
    )
    .await?;
    exec(&mut sess, "ALTER TABLE base_view DISABLE TRIGGER vw_ok").await?;
    exec(
      &mut sess,
      "ALTER TRIGGER vw_ok ON base_view RENAME TO vw_renamed",
    )
    .await?;
    let vw_def = scalar_text(
        &exec(
          &mut sess,
          "SELECT pg_catalog.pg_get_triggerdef(oid) FROM pg_catalog.pg_trigger WHERE tgname = 'vw_renamed'",
        )
        .await?,
      );
    assert!(
      vw_def.contains("INSTEAD OF INSERT ON public.base_view"),
      "{vw_def}"
    );
    exec(&mut sess, "DROP VIEW base_view").await?;
    let cnt = scalar_text(
      &exec(
        &mut sess,
        "SELECT count(*) FROM pg_catalog.pg_trigger WHERE tgname = 'vw_renamed'",
      )
      .await?,
    );
    assert_eq!(cnt, "0");

    Ok(())
  })
}

#[test]
fn trigger_ddl_roundtrip_enable_rename_and_catalog_reload() -> TestResult {
  run_on_stack(|| async {
    let cfg = AnyDbConfig::default();
    let node_a = Rc::new(support::mock_engine(&cfg)?);
    let (org, db, role) = node_a
      .seed(
        "trg_rt_t",
        "trg_rt_db",
        "trg_rt_u",
        TimeoutCeiling::default(),
      )
      .await?;
    let auth = try_auth_lookup(org.clone(), db.clone(), role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity
      .clone();
    let mut sess_a = EmbedSqlSession::new(Rc::clone(&node_a), auth.clone());

    exec(&mut sess_a, "CREATE TABLE parent_tbl (id int8 PRIMARY KEY)").await?;
    exec(
      &mut sess_a,
      "CREATE TABLE orders (id int8 PRIMARY KEY, amount int, status text)",
    )
    .await?;
    exec(&mut sess_a, "CREATE TABLE audit_log (tag text)").await?;
    exec(
        &mut sess_a,
        "CREATE FUNCTION record_trg() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO audit_log VALUES ('fired'); RETURN NEW; END $$",
      )
      .await?;
    exec(
      &mut sess_a,
      "CREATE FUNCTION ref_trg() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$",
    )
    .await?;

    // 1. Trigger with UPDATE OF and CREATE OR REPLACE.
    exec(
        &mut sess_a,
        "CREATE TRIGGER upd_cols AFTER UPDATE OF amount, status ON orders FOR EACH ROW EXECUTE FUNCTION record_trg()",
      )
      .await?;
    exec(
        &mut sess_a,
        "CREATE OR REPLACE TRIGGER upd_cols BEFORE INSERT ON orders FOR EACH ROW EXECUTE FUNCTION record_trg()",
      )
      .await?;

    // 2. Statement trigger with REFERENCING OLD/NEW TABLE.
    exec(
        &mut sess_a,
        "CREATE TRIGGER ref_stmt AFTER UPDATE ON orders REFERENCING OLD TABLE AS old_r NEW TABLE AS new_r FOR EACH STATEMENT EXECUTE FUNCTION ref_trg()",
      )
      .await?;

    // 3. Constraint trigger with FROM, DEFERRABLE INITIALLY DEFERRED, and args.
    exec(
        &mut sess_a,
        "CREATE CONSTRAINT TRIGGER c_orders AFTER INSERT ON orders FROM parent_tbl DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION record_trg('arg1', 'arg2')",
      )
      .await?;

    // Verify DISABLE / ENABLE REPLICA / ENABLE ALWAYS / ENABLE firing semantics on orders.
    exec(
      &mut sess_a,
      "CREATE TRIGGER fire_chk BEFORE INSERT ON orders FOR EACH ROW EXECUTE FUNCTION record_trg()",
    )
    .await?;
    exec(&mut sess_a, "ALTER TABLE orders DISABLE TRIGGER upd_cols").await?;
    exec(&mut sess_a, "ALTER TABLE orders DISABLE TRIGGER c_orders").await?;
    exec(&mut sess_a, "INSERT INTO orders VALUES (1, 10, 'open')").await?;
    assert_eq!(
      scalar_text(&exec(&mut sess_a, "SELECT count(*) FROM audit_log").await?),
      "1"
    );

    exec(
      &mut sess_a,
      "ALTER TABLE orders ENABLE REPLICA TRIGGER fire_chk",
    )
    .await?;
    exec(&mut sess_a, "INSERT INTO orders VALUES (2, 20, 'open')").await?;
    // Replica trigger does not fire under origin DML.
    assert_eq!(
      scalar_text(&exec(&mut sess_a, "SELECT count(*) FROM audit_log").await?),
      "1"
    );

    exec(
      &mut sess_a,
      "ALTER TABLE orders ENABLE ALWAYS TRIGGER fire_chk",
    )
    .await?;
    exec(&mut sess_a, "INSERT INTO orders VALUES (3, 30, 'open')").await?;
    assert_eq!(
      scalar_text(&exec(&mut sess_a, "SELECT count(*) FROM audit_log").await?),
      "2"
    );

    exec(&mut sess_a, "ALTER TABLE orders DISABLE TRIGGER ALL").await?;
    exec(&mut sess_a, "INSERT INTO orders VALUES (4, 40, 'open')").await?;
    assert_eq!(
      scalar_text(&exec(&mut sess_a, "SELECT count(*) FROM audit_log").await?),
      "2"
    );

    exec(&mut sess_a, "ALTER TABLE orders ENABLE TRIGGER fire_chk").await?;
    exec(
      &mut sess_a,
      "ALTER TRIGGER fire_chk ON orders RENAME TO fire_chk_v2",
    )
    .await?;
    assert_eq!(
      err_sqlstate(
        &mut sess_a,
        "ALTER TRIGGER fire_chk ON orders RENAME TO fire_chk_other",
      )
      .await?,
      "42704"
    );
    assert_eq!(
      err_sqlstate(
        &mut sess_a,
        "ALTER TRIGGER fire_chk_v2 ON orders RENAME TO c_orders",
      )
      .await?,
      "42710"
    );

    // Restore UPDATE OF trigger so pg_trigger inspects update_col_li as well.
    exec(
        &mut sess_a,
        "CREATE OR REPLACE TRIGGER upd_cols AFTER UPDATE OF amount, status ON orders FOR EACH ROW EXECUTE FUNCTION record_trg()",
      )
      .await?;

    // Reload catalog cleanly on an independent second node sharing the cluster.
    let node_b = Rc::new(node_a.clone_core(&cfg)?);
    node_b.mark_db_stale(OrgId::new(org.tenant_id), db.db_id, 0, None);
    node_b
      .ensure_db_loaded(OrgId::new(org.tenant_id), db.db_id, TimeoutBudget::empty())
      .await?;
    let mut sess_b = EmbedSqlSession::new(Rc::clone(&node_b), auth);

    let c_def = scalar_text(
        &exec(
          &mut sess_b,
          "SELECT pg_catalog.pg_get_triggerdef(oid) FROM pg_catalog.pg_trigger WHERE tgname = 'c_orders'",
        )
        .await?,
      );
    assert!(
      c_def.starts_with("CREATE CONSTRAINT TRIGGER c_orders"),
      "{c_def}"
    );
    assert!(c_def.contains("FROM public.parent_tbl"), "{c_def}");
    assert!(c_def.contains("DEFERRABLE INITIALLY DEFERRED"), "{c_def}");
    assert!(c_def.contains("'arg1', 'arg2'"), "{c_def}");

    let upd_def = scalar_text(
        &exec(
          &mut sess_b,
          "SELECT pg_catalog.pg_get_triggerdef(oid) FROM pg_catalog.pg_trigger WHERE tgname = 'upd_cols'",
        )
        .await?,
      );
    assert!(upd_def.contains("UPDATE OF amount, status"), "{upd_def}");

    let ref_row = exec(
        &mut sess_b,
        "SELECT tgoldtable, tgnewtable, pg_catalog.pg_get_triggerdef(oid) FROM pg_catalog.pg_trigger WHERE tgname = 'ref_stmt'",
      )
      .await?;
    assert_eq!(ref_row.row_li[0][0].as_deref(), Some(b"old_r".as_slice()));
    assert_eq!(ref_row.row_li[0][1].as_deref(), Some(b"new_r".as_slice()));

    let renamed_enabled = scalar_text(
      &exec(
        &mut sess_b,
        "SELECT tgenabled FROM pg_catalog.pg_trigger WHERE tgname = 'fire_chk_v2'",
      )
      .await?,
    );
    assert_eq!(renamed_enabled, "O");

    let c_meta_row = exec(
        &mut sess_b,
        "SELECT tgdeferrable, tginitdeferred, tgenabled, octet_length(tgargs) FROM pg_catalog.pg_trigger WHERE tgname = 'c_orders'",
      )
      .await?;
    assert_eq!(c_meta_row.row_li[0][0].as_deref(), Some(b"t".as_slice()));
    assert_eq!(c_meta_row.row_li[0][1].as_deref(), Some(b"t".as_slice()));
    assert_eq!(c_meta_row.row_li[0][2].as_deref(), Some(b"D".as_slice()));
    // "arg1\0arg2\0" = 10 bytes
    assert_eq!(c_meta_row.row_li[0][3].as_deref(), Some(b"10".as_slice()));

    Ok(())
  })
}
