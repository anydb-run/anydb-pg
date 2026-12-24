//! Regression coverage for routine identity, single evaluation and SQLSTATE
//! pass-through under Issue 07f3e4c:
//! - a definer trigger and an invoker trigger sharing one SQL text never reuse
//!   each other's row-security plan
//! - a scalar `SECURITY DEFINER` `LANGUAGE sql` routine runs as its owner in
//!   top-level, nested, `FROM` and `CHECK`/index positions
//! - a builtin wrapping an extension call evaluates the extension exactly once
//! - a routine-level failure reaches the client with its original SQLSTATE

use core::cell::Cell;
use std::rc::Rc;

use anydb_plugin_core::PluginFuncDef;
use anydb_spi_plugin::{PluginScope, PluginVolatility};
use anydb_spi_type::{DatabaseId, OwnedDatum, SqlType, TenantId};
use hio::MockRuntime;
use identity::{fixture, make_role, session};
use pl_sql::{cell_str, exec_all, exec_err};

use crate::{identity, pl_sql};

type TestResult = Result<(), String>;

#[test]
fn definer_and_invoker_trigger_keep_distinct_rls_plan() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let (f, mut admin) = fixture("id_rls").await?;
    make_role(&f, "def_u").await?;
    let call_role = make_role(&f, "call_u").await?;
    let mut caller = session(&f, &call_role);
    for stmt in [
      "CREATE TABLE rls_src (id int4, owner_name text);",
      "INSERT INTO rls_src VALUES (1, 'def_u'), (2, 'def_u'), (3, 'call_u');",
      "ALTER TABLE rls_src ENABLE ROW LEVEL SECURITY;",
      "CREATE POLICY p_def ON rls_src TO def_u USING (id <= 2);",
      "CREATE POLICY p_call ON rls_src TO call_u USING (id = 3);",
      "CREATE TABLE audit (origin text, n int8);",
      "CREATE TABLE trg_t (id int4);",
      "GRANT USAGE ON SCHEMA public TO def_u, call_u;",
      "GRANT SELECT ON rls_src TO def_u, call_u;",
      "GRANT INSERT ON audit TO def_u, call_u;",
      "GRANT INSERT ON trg_t TO call_u;",
      r#"
      CREATE FUNCTION def_tf() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER AS $$
      BEGIN
        INSERT INTO audit(origin, n)
          VALUES (current_user, (SELECT count(*) FROM rls_src));
        RETURN NEW;
      END
      $$;
      "#,
      r#"
      CREATE FUNCTION inv_tf() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN
        INSERT INTO audit(origin, n)
          VALUES (current_user, (SELECT count(*) FROM rls_src));
        RETURN NEW;
      END
      $$;
      "#,
      "ALTER FUNCTION def_tf() OWNER TO def_u;",
      "CREATE TRIGGER a_def BEFORE INSERT ON trg_t FOR EACH ROW EXECUTE FUNCTION def_tf();",
      "CREATE TRIGGER b_inv BEFORE INSERT ON trg_t FOR EACH ROW EXECUTE FUNCTION inv_tf();",
    ] {
      exec_all(&mut admin, stmt)
        .await
        .map_err(|err| format!("setup `{stmt}`: {err}"))?;
    }

    exec_all(&mut caller, "INSERT INTO trg_t VALUES (1);")
      .await
      .map_err(|err| format!("trigger insert: {err}"))?;

    assert_eq!(
      cell_str(&mut admin, "SELECT n FROM audit WHERE origin = 'def_u';").await?,
      Some(String::from("2")),
      "the definer trigger must see the definer policy"
    );
    assert_eq!(
      cell_str(&mut admin, "SELECT n FROM audit WHERE origin = 'call_u';").await?,
      Some(String::from("1")),
      "the invoker trigger must rebind under the caller policy"
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn definer_sql_routine_keeps_its_owner_in_every_position() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let (f, mut admin) = fixture("id_definer").await?;
    let call_role = make_role(&f, "call_u").await?;
    let mut caller = session(&f, &call_role);
    for stmt in [
      "CREATE TABLE vals (a int4);",
      "INSERT INTO vals VALUES (1), (2);",
      "GRANT USAGE ON SCHEMA public TO call_u;",
      "GRANT SELECT ON vals TO call_u;",
      r#"
      CREATE FUNCTION owner_who(x int4) RETURNS text
      LANGUAGE sql SECURITY DEFINER AS $$ SELECT current_user $$;
      "#,
      "CREATE TABLE chk_t (v text CHECK (owner_who(1) = 'admin'));",
      "GRANT INSERT ON chk_t TO call_u;",
    ] {
      exec_all(&mut admin, stmt)
        .await
        .map_err(|err| format!("setup `{stmt}`: {err}"))?;
    }

    assert_eq!(
      cell_str(&mut caller, "SELECT owner_who(1);").await?,
      Some(String::from("admin")),
      "a top-level call must run as the owner"
    );
    assert_eq!(
      cell_str(&mut caller, "SELECT owner_who(1) || '';").await?,
      Some(String::from("admin")),
      "a nested expression must run as the owner"
    );
    assert_eq!(
      cell_str(&mut caller, "SELECT owner_who(a) FROM vals ORDER BY a;").await?,
      Some(String::from("admin")),
      "a FROM projection must run as the owner"
    );
    exec_all(&mut caller, "INSERT INTO chk_t VALUES ('ok');")
      .await
      .map_err(|err| format!("CHECK/index evaluation must run as the owner: {err}"))?;
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn builtin_wrapping_an_extension_call_evaluates_it_once() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let (f, mut admin) = fixture("id_once").await?;
    thread_local! {
      static HIT_CNT: Cell<u32> = const { Cell::new(0) };
    }
    fn count_ping_fn(
      _arg_li: &[anydb_spi_type::Datum<'_>],
      _ctx: &mut dyn anydb_spi_plugin::PluginHost,
    ) -> anydb_spi_plugin::PluginResult<OwnedDatum> {
      HIT_CNT.with(|c| c.set(c.get().saturating_add(1)));
      Ok(OwnedDatum::Int4(1))
    }
    HIT_CNT.with(|c| c.set(0));
    let scope_tid = TenantId::new(f.org_id.get()).ok_or("zero tenant")?;
    let scope_did = DatabaseId::new(f.db_id.get());
    f.engine.probe().plugin_reg.borrow_mut().register_func_in(
      PluginScope::new(scope_tid, scope_did),
      PluginFuncDef::scalar(
        "count_ping",
        Vec::new(),
        SqlType::Int4,
        Rc::new(count_ping_fn),
      )
      .with_volatility(PluginVolatility::Volatile),
    );
    exec_all(
      &mut admin,
      "CREATE FUNCTION outer_ping() RETURNS int4 LANGUAGE sql AS $$ SELECT abs(count_ping()) $$;",
    )
    .await?;
    assert_eq!(
      cell_str(&mut admin, "SELECT outer_ping() + 0;").await?,
      Some(String::from("1"))
    );
    assert_eq!(
      HIT_CNT.with(Cell::get),
      1,
      "the wrapped extension call must run exactly once"
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn routine_top_level_error_keeps_its_sqlstate() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let (_, mut admin) = fixture("id_state").await?;
    for stmt in [
      r#"
      CREATE FUNCTION bad_text() RETURNS int4 LANGUAGE plpgsql AS $$
      BEGIN PERFORM 'abc'::int4; RETURN 0; END
      $$;
      "#,
      r#"
      CREATE FUNCTION bad_range() RETURNS int4 LANGUAGE plpgsql AS $$
      BEGIN PERFORM 1e400::int4; RETURN 0; END
      $$;
      "#,
      r#"
      CREATE FUNCTION custom_code() RETURNS int4 LANGUAGE plpgsql AS $$
      BEGIN RAISE EXCEPTION 'custom' USING ERRCODE = 'P0004'; RETURN 0; END
      $$;
      "#,
    ] {
      exec_all(&mut admin, stmt)
        .await
        .map_err(|err| format!("setup `{stmt}`: {err}"))?;
    }
    assert_eq!(exec_err(&mut admin, "SELECT bad_text();").await?, "22P02");
    assert_eq!(exec_err(&mut admin, "SELECT bad_range();").await?, "22003");
    assert_eq!(
      exec_err(&mut admin, "SELECT custom_code();").await?,
      "P0004"
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}
