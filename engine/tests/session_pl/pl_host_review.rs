//! Regression tests for PL/pgSQL transaction control, host effects, DO recovery, and trigger SQLSTATE.

use std::error;

use anydb_pg_engine::AnyDbConfig;
use anydb_pg_proto::PgResult;
use hio::MockRuntime;

use crate::support;

type TestResult = Result<(), Box<dyn error::Error>>;

fn sql<T>(out: PgResult<T>) -> Result<T, Box<dyn error::Error>> {
  out.map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

#[test]
fn pl_proc_rollback_then_insert_and_commit_gin_persist() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(session.execute("CREATE TABLE p_t (v int)").await)?;
    sql(session.execute("CREATE TABLE p_fts (id int, body text)").await)?;
    sql(
      session
        .execute("CREATE INDEX p_fts_idx ON p_fts USING gin (to_tsvector('english', body))")
        .await,
    )?;
    sql(
      session
        .execute(
          r#"
          CREATE PROCEDURE mix_txn() LANGUAGE plpgsql AS $$
          BEGIN
            INSERT INTO p_t VALUES (1);
            ROLLBACK;
            INSERT INTO p_t VALUES (2);
            INSERT INTO p_fts VALUES (1, 'distributed transaction');
            COMMIT;
          END
          $$;
          "#,
        )
        .await,
    )?;
    sql(session.execute("CALL mix_txn()").await)?;

    let out = sql(session.execute("SELECT v FROM p_t ORDER BY v").await)?;
    assert_eq!(out.row_li.len(), 1);
    assert_eq!(out.row_li[0][0].as_deref(), Some(b"2".as_slice()));

    let fts_out = sql(
      session
        .execute(
          "SELECT id FROM p_fts WHERE to_tsvector('english', body) @@ to_tsquery('english', 'distributed')",
        )
        .await,
    )?;
    assert_eq!(fts_out.row_li.len(), 1);
    assert_eq!(fts_out.row_li[0][0].as_deref(), Some(b"1".as_slice()));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn pl_and_sql_routines_apply_effects_and_do_recovers() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(session.execute("LISTEN ch_pl_eff").await)?;
    sql(session.execute("LISTEN ch_sql_eff").await)?;
    sql(session.execute("CREATE SEQUENCE sql_eff_seq").await)?;

    sql(
      session
        .execute(
          r#"
          CREATE PROCEDURE apply_eff() LANGUAGE plpgsql AS $$
          BEGIN
            PERFORM set_config('TimeZone', 'Asia/Tokyo', false);
            PERFORM pg_notify('ch_pl_eff', 'ok');
          END
          $$;
          "#,
        )
        .await,
    )?;
    sql(session.execute("CALL apply_eff()").await)?;
    let tz = sql(session.execute("SHOW TimeZone").await)?;
    assert_eq!(
      tz.row_li.first().and_then(|r| r.first()).and_then(|c| c.as_deref()),
      Some(b"Asia/Tokyo".as_slice())
    );
    assert_eq!(
      session.take_notification_li(),
      vec![(String::from("ch_pl_eff"), String::from("ok"))]
    );

    sql(
      session
        .execute(
          r#"
          CREATE FUNCTION sql_notify_seq() RETURNS int8 LANGUAGE sql AS $$
            SELECT CASE WHEN pg_notify('ch_sql_eff', 'seq') IS NULL THEN nextval('sql_eff_seq') ELSE -1 END;
          $$;
          "#,
        )
        .await,
    )?;
    let seq_res = sql(session.execute("SELECT sql_notify_seq()").await)?;
    assert_eq!(
      seq_res.row_li.first().and_then(|r| r.first()).and_then(|c| c.as_deref()),
      Some(b"1".as_slice())
    );
    assert_eq!(
      session.take_notification_li(),
      vec![(String::from("ch_sql_eff"), String::from("seq"))]
    );

    // Failed autocommit DO block must leave session Idle, not stuck in 25P02.
    let err = session
      .execute("DO $$ BEGIN INSERT INTO missing_do_tbl VALUES (1); END $$;")
      .await
      .err()
      .ok_or("expected undefined_table error in DO block")?;
    assert_eq!(err.sqlstate, "42P01");
    let ok = sql(session.execute("SELECT 1").await)?;
    assert_eq!(
      ok.row_li.first().and_then(|r| r.first()).and_then(|c| c.as_deref()),
      Some(b"1".as_slice())
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn dml_trigger_preserves_custom_sqlstate() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(session.execute("CREATE TABLE tr_err_t (id int)").await)?;
    sql(
      session
        .execute(
          r#"
          CREATE FUNCTION deny_insert() RETURNS trigger LANGUAGE plpgsql AS $$
          BEGIN
            RAISE EXCEPTION 'denied' USING ERRCODE = '42501';
          END
          $$;
          "#,
        )
        .await,
    )?;
    sql(
      session
        .execute(
          "CREATE TRIGGER tr_deny BEFORE INSERT ON tr_err_t FOR EACH ROW EXECUTE FUNCTION deny_insert()",
        )
        .await,
    )?;
    let err = session
      .execute("INSERT INTO tr_err_t VALUES (1)")
      .await
      .err()
      .ok_or("expected trigger 42501 error")?;
    assert_eq!(err.sqlstate, "42501");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn pl_exception_loop_releases_live_savepoints() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;
    sql(
      session
        .execute(
          r#"
          CREATE PROCEDURE sp_loop_exception() LANGUAGE plpgsql AS $$
          DECLARE
            n int := 0;
          BEGIN
            FOR i IN 1..70000 LOOP
              BEGIN
                RAISE EXCEPTION 'err';
              EXCEPTION WHEN OTHERS THEN
                n := n + 1;
              END;
            END LOOP;
          END
          $$;
          "#,
        )
        .await,
    )?;
    sql(session.execute("CALL sp_loop_exception()").await)?;
    let out = sql(session.execute("SELECT 1").await)?;
    assert_eq!(out.row_li.len(), 1);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn pl_exception_rollback_discards_notify_and_local_guc() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;
    sql(session.execute("LISTEN ch_rollback").await)?;
    sql(
      session
        .execute(
          r#"
          CREATE PROCEDURE sp_tx_effects() LANGUAGE plpgsql AS $$
          BEGIN
            BEGIN
              PERFORM pg_notify('ch_rollback', 'should_rollback');
              PERFORM set_config('search_path', 'other_schema', true);
              RAISE EXCEPTION 'abort';
            EXCEPTION WHEN OTHERS THEN
              NULL;
            END;
          END
          $$;
          "#,
        )
        .await,
    )?;
    let before = sql(session.execute("SHOW search_path").await)?.row_li[0][0].clone();
    sql(session.execute("BEGIN").await)?;
    sql(session.execute("CALL sp_tx_effects()").await)?;
    let during = sql(session.execute("SHOW search_path").await)?;
    assert_eq!(during.row_li[0][0], before);
    sql(session.execute("COMMIT").await)?;
    assert!(session.take_notification_li().is_empty());
    let after = sql(session.execute("SHOW search_path").await)?;
    assert_eq!(after.row_li[0][0], before);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn ar73_02_nested_pl_cursor_and_multichunk_insert_select_on_default_stack() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(session.execute("CREATE TABLE ar73_src (id int)").await)?;
    sql(session.execute("CREATE TABLE ar73_dst (id int)").await)?;
    sql(
      session
        .execute("INSERT INTO ar73_src SELECT g FROM generate_series(1, 1600) AS g")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO ar73_dst SELECT id FROM ar73_src WHERE id > 0")
        .await,
    )?;

    sql(
      session
        .execute(
          r#"
          CREATE FUNCTION ar73_leaf_count(lim int) RETURNS int LANGUAGE plpgsql AS $$
          DECLARE
            rec record;
            total int := 0;
          BEGIN
            FOR rec IN SELECT id FROM ar73_dst WHERE id <= lim ORDER BY id LOOP
              total := total + 1;
            END LOOP;
            RETURN total;
          END
          $$;
          "#,
        )
        .await,
    )?;
    sql(
      session
        .execute(
          r#"
          CREATE FUNCTION ar73_outer_sum(lim int) RETURNS int LANGUAGE plpgsql AS $$
          DECLARE
            rec record;
            acc int := 0;
          BEGIN
            acc := ar73_leaf_count(lim);
            FOR rec IN SELECT count(*) AS cnt FROM ar73_dst LOOP
              acc := acc + rec.cnt::int;
            END LOOP;
            RETURN acc;
          END
          $$;
          "#,
        )
        .await,
    )?;

    let out = sql(session.execute("SELECT ar73_outer_sum(1200)").await)?;
    assert_eq!(out.row_li.len(), 1);
    assert_eq!(out.row_li[0][0].as_deref(), Some(b"2800".as_slice()));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn ar73_02_cold_stack_layout_and_2mib_stack_trigger_pl_roundtrip() -> TestResult {
  use core::{future::Ready, mem::size_of, pin::Pin};

  #[cfg(debug_assertions)]
  assert_eq!(
    size_of::<hio_exec::ColdStack<Ready<u64>>>(),
    size_of::<Pin<Box<Ready<u64>>>>()
  );
  #[cfg(not(debug_assertions))]
  assert_eq!(
    size_of::<hio_exec::ColdStack<Ready<u64>>>(),
    size_of::<Ready<u64>>()
  );

  let handle = std::thread::Builder::new()
    .name(String::from("ar73_02_2mib"))
    .stack_size(2 * 1024 * 1024)
    .spawn(|| -> Result<(), String> {
      let rt = MockRuntime::new().map_err(|err| err.to_string())?;
      rt.block_on(async {
        let instance = support::new_instance(AnyDbConfig::default())
          .await
          .map_err(|err| err.to_string())?;
        let mut session = instance.session().map_err(|err| err.to_string())?;

        sql(session.execute("CREATE TABLE ar73_trig_src (v int)").await)
          .map_err(|err| err.to_string())?;
        sql(
          session
            .execute("CREATE TABLE ar73_trig_audit (v int)")
            .await,
        )
        .map_err(|err| err.to_string())?;
        sql(
          session
            .execute(
              r#"
              CREATE FUNCTION ar73_audit_ins() RETURNS trigger LANGUAGE plpgsql AS $$
              BEGIN
                INSERT INTO ar73_trig_audit VALUES (NEW.v + 1);
                RETURN NEW;
              END
              $$;
              "#,
            )
            .await,
        )
        .map_err(|err| err.to_string())?;
        sql(
          session
            .execute(
              "CREATE TRIGGER ar73_audit_tr AFTER INSERT ON ar73_trig_src FOR EACH ROW EXECUTE FUNCTION ar73_audit_ins()",
            )
            .await,
        )
        .map_err(|err| err.to_string())?;
        sql(
          session
            .execute("INSERT INTO ar73_trig_src SELECT g FROM generate_series(1, 200) AS g")
            .await,
        )
        .map_err(|err| err.to_string())?;

        let out = sql(session.execute("SELECT sum(v) FROM ar73_trig_audit").await)
          .map_err(|err| err.to_string())?;
        if out.row_li.first().and_then(|row| row.first()).and_then(Option::as_deref)
          != Some(b"20300".as_slice())
        {
          return Err(format!("unexpected trigger audit sum: {:?}", out.row_li));
        }
        Ok(())
      })
      .map_err(|err| err.to_string())??;
      Ok(())
    })?;
  match handle.join() {
    Ok(res) => res.map_err(Into::into),
    Err(_) => Err("2 MiB stack test thread panicked".into()),
  }
}
