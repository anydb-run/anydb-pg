//! Regression coverage for the two `07f3d` review passes.

use std::rc::Rc;

use anydb_autoid::AutoIdKey;
use anydb_base::{EngineKind, RoleScope, SchemaId, TimeoutBudget, TimeoutCeiling};
use anydb_pg_engine::EmbedSqlSession;
use hio::MockRuntime;

use super::{
  TestResult,
  auth::login,
  build,
  pl_sql::{cell_str, exec_all, exec_err},
};

#[test]
fn nested_array_constructor_builds_real_multidimensional_array() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut f = build().await?;
    exec_all(
      &mut f.admin,
      r#"
      CREATE FUNCTION nested_bracket() RETURNS int[] LANGUAGE plpgsql AS $$
      BEGIN
        RETURN ARRAY[[1, 2], [3, 4]];
      END
      $$;
      CREATE FUNCTION nested_explicit() RETURNS int[] LANGUAGE plpgsql AS $$
      BEGIN
        RETURN ARRAY[ARRAY[1, 2], ARRAY[3, 4]];
      END
      $$;
      "#,
    )
    .await?;
    for query in ["SELECT nested_bracket();", "SELECT nested_explicit();"] {
      let value = cell_str(&mut f.admin, query).await?;
      assert_eq!(
        value.as_deref(),
        Some("{{1,2},{3,4}}"),
        "unexpected multidimensional array text for {query}"
      );
    }
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn template_clone_clears_the_reserved_sequence_watermark() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut f = build().await?;
    exec_all(&mut f.admin, "CREATE DATABASE seq_tpl;").await?;
    let tpl = login(&f.auth, "review", "admin", "seq_tpl").await?;
    let tpl_db = tpl.db_id;
    let mut tpl_session = EmbedSqlSession::new(Rc::clone(&f.engine), tpl);
    exec_all(&mut tpl_session, "CREATE SEQUENCE seq;").await?;
    assert_eq!(
      cell_str(&mut tpl_session, "SELECT nextval('seq');")
        .await?
        .as_deref(),
      Some("1")
    );
    assert_eq!(
      cell_str(&mut tpl_session, "SELECT nextval('seq');")
        .await?
        .as_deref(),
      Some("2")
    );
    let pg_oid = f
      .engine
      .probe()
      .dir
      .borrow()
      .sequence_in(f.org_id, tpl_db, SchemaId::new(1), "seq")
      .map(|entry| entry.meta.pg_oid.get())
      .ok_or("template sequence is not resident")?;
    let key = AutoIdKey::column(f.org_id.get(), tpl_db.get(), 0, pg_oid);
    let reserved = f
      .engine
      .probe()
      .auto_id
      .0
      .slot_of(key)
      .map_or(0, |slot| slot.end);
    assert!(reserved >= 2);

    exec_all(&mut f.admin, "CREATE DATABASE seq_clone TEMPLATE seq_tpl;").await?;
    let clone = login(&f.auth, "review", "admin", "seq_clone").await?;
    let mut clone_session = EmbedSqlSession::new(Rc::clone(&f.engine), clone);
    let cloned: i64 = cell_str(&mut clone_session, "SELECT nextval('seq');")
      .await?
      .ok_or("missing cloned nextval")?
      .parse()
      .map_err(|e| format!("bad cloned sequence value: {e}"))?;
    assert!(
      cloned > reserved,
      "cloned sequence {cloned} must clear the reserved watermark {reserved}"
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn do_block_rolls_back_every_statement_when_a_later_ddl_fails() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut f = build().await?;
    exec_all(&mut f.admin, "CREATE TABLE do_dml_target (id int);").await?;
    let state = exec_err(
      &mut f.admin,
      r#"
      DO $$
      DECLARE
        dummy int;
      BEGIN
        dummy := 1;
        INSERT INTO do_dml_target VALUES (7);
        CREATE TABLE do_first_ddl (id int);
        CREATE TABLE do_first_ddl (id int);
      END
      $$;
      "#,
    )
    .await?;
    assert_eq!(state, "42P07", "the duplicate DDL must fail");
    let cnt = cell_str(&mut f.admin, "SELECT count(*) FROM do_dml_target;").await?;
    assert_eq!(
      cnt.as_deref(),
      Some("0"),
      "the preceding INSERT must roll back with the failed DDL"
    );
    assert_eq!(
      exec_err(&mut f.admin, "SELECT count(*) FROM do_first_ddl;").await?,
      "42P01",
      "the first DDL must roll back with the failed routine"
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn alter_function_owner_strips_schema_and_rejects_missing_target() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut f = build().await?;
    exec_all(
      &mut f.admin,
      r#"
      CREATE ROLE fn_owner NOLOGIN;
      CREATE FUNCTION my_fn() RETURNS int LANGUAGE plpgsql AS $$
      BEGIN
        RETURN 1;
      END
      $$;
      "#,
    )
    .await?;
    exec_all(
      &mut f.admin,
      "ALTER FUNCTION public.my_fn() OWNER TO fn_owner;",
    )
    .await?;
    assert_eq!(
      exec_err(
        &mut f.admin,
        "ALTER FUNCTION public.no_such_fn() OWNER TO fn_owner;"
      )
      .await?,
      "42883"
    );
    assert_eq!(
      exec_err(
        &mut f.admin,
        "ALTER FUNCTION wrong_schema.my_fn() OWNER TO fn_owner;"
      )
      .await?,
      "42883"
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn alter_role_ignores_literals_and_role_name_substrings() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut f = build().await?;
    exec_all(
      &mut f.admin,
      r#"
      CREATE ROLE my_superuser LOGIN PASSWORD 'first' NOSUPERUSER NOBYPASSRLS;
      "#,
    )
    .await?;
    exec_all(
      &mut f.admin,
      "ALTER ROLE my_superuser PASSWORD 'statement_timeout = 1ms';",
    )
    .await?;
    let store = f.engine.org_store().map_err(|e| e.to_string())?;
    let role = store
      .get_role_by_name(
        f.org_id,
        EngineKind::Pg,
        "my_superuser",
        TimeoutBudget::empty(),
      )
      .await
      .map_err(|e| e.to_string())?
      .ok_or_else(|| String::from("my_superuser role missing"))?;
    assert_eq!(role.scope, RoleScope::DatabaseScoped);
    assert!(!role.bypass_rls);
    assert_eq!(role.timeout_ceiling, TimeoutCeiling::default());
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn grant_on_all_in_missing_schema_is_rejected() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut f = build().await?;
    exec_all(&mut f.admin, "CREATE ROLE schema_grantee;").await?;
    assert_eq!(
      exec_err(
        &mut f.admin,
        "GRANT SELECT ON ALL TABLES IN SCHEMA ghost_schema TO schema_grantee;"
      )
      .await?,
      "3F000"
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn missing_role_and_database_report_precise_sqlstates() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut f = build().await?;
    assert_eq!(
      exec_err(&mut f.admin, "ALTER ROLE ghost PASSWORD 'x';").await?,
      "42704"
    );
    assert_eq!(
      exec_err(&mut f.admin, "ALTER DATABASE ghost IS_TEMPLATE = true;").await?,
      "3D000"
    );
    assert_eq!(
      exec_err(&mut f.admin, "DROP DATABASE ghost;").await?,
      "3D000"
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn qualified_names_resolve_independently_in_functions_and_preflight() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut f = build().await?;
    exec_all(
      &mut f.admin,
      r#"
      CREATE ROLE fn_owner2 NOLOGIN;
      CREATE SCHEMA s1; CREATE SCHEMA s2;
      CREATE FUNCTION s1.dup_fn() RETURNS int LANGUAGE plpgsql AS $$ BEGIN RETURN 1; END $$;
      CREATE FUNCTION s2.dup_fn() RETURNS int LANGUAGE plpgsql AS $$ BEGIN RETURN 2; END $$;
      ALTER FUNCTION s2.dup_fn() OWNER TO fn_owner2;
      ALTER FUNCTION s1.dup_fn() OWNER TO fn_owner2;
      DO $$ DECLARE dummy int; BEGIN
        dummy := 1;
        CREATE TABLE s1.same_tbl (id int);
        CREATE TABLE s2.same_tbl (id int);
      END $$;
      "#,
    )
    .await?;
    for query in [
      "SELECT count(*) FROM s1.same_tbl;",
      "SELECT count(*) FROM s2.same_tbl;",
    ] {
      assert_eq!(cell_str(&mut f.admin, query).await?.as_deref(), Some("0"));
    }
    let state = exec_err(
      &mut f.admin,
      "DO $$ DECLARE dummy int; BEGIN dummy := 1; CREATE TABLE pf_created (id int); ALTER TABLE missing_tbl ADD COLUMN x int; END $$;",
    )
    .await?;
    assert_eq!(state, "42P01");
    assert_eq!(exec_err(&mut f.admin, "SELECT count(*) FROM pf_created;").await?, "42P01");
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn operator_class_requires_schema_ownership() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut f = build().await?;
    exec_all(
      &mut f.admin,
      r#"
      CREATE ROLE op_outsider LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
      CREATE SCHEMA guarded_schema;
      GRANT CONNECT ON DATABASE main_db TO op_outsider;
      "#,
    )
    .await?;
    let outsider = login(&f.auth, "review", "op_outsider", "main_db").await?;
    let mut session = EmbedSqlSession::new(Rc::clone(&f.engine), outsider);
    let state = exec_err(
      &mut session,
      "CREATE OPERATOR CLASS guarded_schema.guarded_ops FOR TYPE int USING btree AS STORAGE int;",
    )
    .await?;
    assert_eq!(state, "42501");
    Ok::<(), String>(())
  })?;
  Ok(())
}
