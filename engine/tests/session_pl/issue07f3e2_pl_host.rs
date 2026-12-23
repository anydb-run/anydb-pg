//! Regression coverage for Issue 07f3e2:
//! - Table-level ACL enforcement inside `PlSessionHost` (`DO`, PL/pgSQL, `LANGUAGE sql` UDF)
//! - Persisted routine `owner_role_id`, schema `CREATE` gate, and non-escalating `SECURITY DEFINER`
//! - Modifying CTE nested `Slot::Subquery` & chained DML CTE scheduling
//! - Correlated `CteRef` per-outer-row re-evaluation
//! - Overloaded PL/pgSQL routines, `search_path` dispatch, and `TEMPLATE` cloning
//! - `GENERATED ALWAYS` update rejection (`428C9`) and recomputation inside `PlSessionHost`

use std::rc::Rc;

use anydb_base::{Oid, OrgId, TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, PgOrgAuth};
use anydb_pg_proto::{BindReq, ExecOutput, FormatCode, SqlSessionSpi};
use auth::login;
use hio::MockRuntime;
use hio_sync::AbortSource;
use pl_sql::{cell_str, exec_all, exec_err, sql};
use support::SimEngine;

use crate::{auth, pl_sql, support};

type TestResult = Result<(), String>;

struct Fixture {
  engine: Rc<EngineCtx<ScopedMemKvStore>>,
  auth: PgOrgAuth<ScopedMemKvStore>,
  admin: EmbedSqlSession<ScopedMemKvStore>,
  db_id: anydb_base::DatabaseId,
  org_id: anydb_base::OrgId,
}

async fn build() -> Result<Fixture, String> {
  let cfg = AnyDbConfig::default();
  let engine = Rc::new(support::mock_engine(&cfg).map_err(|e| e.to_string())?);
  let (org, db, ..) = engine
    .seed(
      "review07f3e2",
      "main_db",
      "admin",
      TimeoutCeiling::default(),
    )
    .await
    .map_err(|e| e.to_string())?;
  let auth =
    PgOrgAuth::new(Rc::clone(&engine), 0, Some("review07f3e2")).map_err(|e| e.to_string())?;
  let admin_id = login(&auth, "review07f3e2", "admin", "main_db").await?;
  Ok(Fixture {
    engine: Rc::clone(&engine),
    auth,
    admin: EmbedSqlSession::new(engine, admin_id),
    db_id: db.db_id,
    org_id: OrgId::new(org.tenant_id),
  })
}

#[test]
fn pl_host_enforces_table_acl_for_do_proc_and_sql_udf() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut f = build().await?;
    exec_all(
      &mut f.admin,
      r#"
      CREATE ROLE ro_user LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
      GRANT CONNECT ON DATABASE main_db TO ro_user;
      CREATE TABLE t_secret (id int8 PRIMARY KEY, val text);
      INSERT INTO t_secret VALUES (1, 'init');
      GRANT USAGE ON SCHEMA public TO ro_user;
      GRANT SELECT ON TABLE t_secret TO ro_user;

      CREATE PROCEDURE public.bump_secret() LANGUAGE plpgsql AS $$
      BEGIN
        INSERT INTO public.t_secret VALUES (2, 'pwn');
      END
      $$;
      CREATE FUNCTION public.del_secret() RETURNS int8 LANGUAGE plpgsql AS $$
      BEGIN
        DELETE FROM public.t_secret WHERE id = 1;
        RETURN 1;
      END
      $$;
      CREATE FUNCTION public.ins_sql_udf() RETURNS text LANGUAGE sql AS $$
        INSERT INTO public.t_secret VALUES (9, 'udf') RETURNING val;
      $$;
      CREATE FUNCTION public.read_sql_udf() RETURNS text LANGUAGE sql AS $$
        SELECT val FROM public.t_secret WHERE id = 1;
      $$;
      "#,
    )
    .await?;

    let ro_id = login(&f.auth, "review07f3e2", "ro_user", "main_db").await?;
    let mut ro = EmbedSqlSession::new(Rc::clone(&f.engine), ro_id);

    for bad_sql in [
      "DO $$ BEGIN INSERT INTO public.t_secret VALUES (2, 'bad'); END $$;",
      "DO $$ BEGIN UPDATE public.t_secret SET val = 'hack' WHERE id = 1; END $$;",
      "DO $$ BEGIN DELETE FROM public.t_secret WHERE id = 1; END $$;",
      "CALL public.bump_secret();",
      "SELECT public.del_secret();",
      "SELECT public.ins_sql_udf();",
    ] {
      assert_eq!(exec_err(&mut ro, bad_sql).await?, "42501", "sql: {bad_sql}");
    }

    assert_eq!(
      cell_str(&mut ro, "SELECT public.read_sql_udf();")
        .await?
        .as_deref(),
      Some("init")
    );
    assert_eq!(
      cell_str(&mut f.admin, "SELECT count(*) FROM public.t_secret;")
        .await?
        .as_deref(),
      Some("1")
    );
    assert_eq!(
      cell_str(
        &mut f.admin,
        "SELECT val FROM public.t_secret WHERE id = 1;"
      )
      .await?
      .as_deref(),
      Some("init")
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn security_definer_persists_real_owner_and_blocks_schema_create() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let f = build().await?;
    let mut admin = f.admin;
    exec_all(
      &mut admin,
      r#"
      CREATE ROLE alice LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
      CREATE ROLE bob LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
      GRANT CONNECT ON DATABASE main_db TO alice, bob;
      CREATE TABLE priv_vault (id int8 PRIMARY KEY, secret text);
      INSERT INTO priv_vault VALUES (1, 'top-secret');
      GRANT SELECT ON TABLE priv_vault TO admin;
      CREATE SCHEMA alice_s;
      ALTER SCHEMA alice_s OWNER TO alice;
      CREATE SCHEMA admin_s;
      "#,
    )
    .await?;

    let alice_id = login(&f.auth, "review07f3e2", "alice", "main_db").await?;
    let bob_id = login(&f.auth, "review07f3e2", "bob", "main_db").await?;
    let mut alice = EmbedSqlSession::new(Rc::clone(&f.engine), alice_id);
    let mut bob = EmbedSqlSession::new(Rc::clone(&f.engine), bob_id.clone());

    for denied_create in [
      "CREATE FUNCTION public.esc_pl() RETURNS text LANGUAGE plpgsql SECURITY DEFINER AS $$ BEGIN RETURN 'x'; END $$;",
      "CREATE FUNCTION admin_s.esc_pl() RETURNS text LANGUAGE plpgsql SECURITY DEFINER AS $$ BEGIN RETURN 'x'; END $$;",
      "CREATE FUNCTION public.esc_sql() RETURNS text LANGUAGE sql AS $$ SELECT 'x'; $$;",
    ] {
      assert_eq!(
        exec_err(&mut alice, denied_create).await?,
        "42501",
        "sql: {denied_create}"
      );
    }

    exec_all(
      &mut alice,
      r#"
      CREATE TABLE alice_s.alice_box (id int8 PRIMARY KEY, val text);
      INSERT INTO alice_s.alice_box VALUES (1, 'from-alice');
      CREATE FUNCTION alice_s.read_alice_box() RETURNS text LANGUAGE plpgsql SECURITY DEFINER AS $$
      DECLARE
        out_v text;
      BEGIN
        SELECT val INTO out_v FROM alice_s.alice_box WHERE id = 1;
        RETURN out_v;
      END
      $$;
      CREATE FUNCTION alice_s.probe_admin() RETURNS text LANGUAGE plpgsql SECURITY DEFINER AS $$
      DECLARE
        out_v text;
      BEGIN
        SELECT secret INTO out_v FROM public.priv_vault WHERE id = 1;
        RETURN out_v;
      END
      $$;
      "#,
    )
    .await?;

    assert_eq!(
      exec_err(
        &mut bob,
        "CREATE OR REPLACE FUNCTION alice_s.read_alice_box() RETURNS text LANGUAGE plpgsql AS $$ BEGIN RETURN 'hijack'; END $$;",
      )
      .await?,
      "42501"
    );
    assert_eq!(
      cell_str(&mut bob, "SELECT alice_s.read_alice_box();")
        .await?
        .as_deref(),
      Some("from-alice")
    );
    assert_eq!(
      exec_err(&mut bob, "SELECT alice_s.probe_admin();").await?,
      "42501"
    );

    // Second independent node reloads from `SYS_META_EXT` and keeps creator `owner_role_id`
    // even if schema ownership later transfers to `admin`.
    exec_all(&mut admin, "ALTER SCHEMA alice_s OWNER TO admin;").await?;
    let node_b = Rc::new(f.engine.clone_core(&cfg).map_err(|e| e.to_string())?);
    node_b.mark_db_stale(f.org_id, f.db_id, 0, None);
    node_b.ensure_db_loaded(f.org_id, f.db_id, TimeoutBudget::empty()).await
      .map_err(|e| e.to_string())?;
    let mut bob_b = EmbedSqlSession::new(node_b, bob_id);
    assert_eq!(
      cell_str(&mut bob_b, "SELECT alice_s.read_alice_box();")
        .await?
        .as_deref(),
      Some("from-alice")
    );
    assert_eq!(
      exec_err(&mut bob_b, "SELECT alice_s.probe_admin();").await?,
      "42501"
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn modifying_cte_nested_subquery_and_chained_dml_cte() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut f = build().await?;
    exec_all(
      &mut f.admin,
      r#"
      CREATE TABLE public.src_item (id int8 PRIMARY KEY, val int8);
      CREATE TABLE public.dst_log (id int8 PRIMARY KEY, total int8);

      DO $$
      DECLARE
        v_id int8;
        v_total int8;
        v_step int8;
      BEGIN
        WITH ins AS (
          INSERT INTO public.src_item VALUES (1, 10), (2, 20)
          RETURNING id, val
        )
        SELECT
          (SELECT max(id) FROM ins),
          (SELECT (SELECT sum(val) FROM ins))
        INTO v_id, v_total;
        INSERT INTO public.dst_log VALUES (v_id, v_total);

        WITH
          c1 AS (
            INSERT INTO public.src_item VALUES (3, 40)
            RETURNING val
          ),
          c2 AS (
            INSERT INTO public.dst_log VALUES (3, (SELECT sum(val) + 5 FROM c1))
            RETURNING total
          )
        SELECT sum(total) INTO v_step FROM c2;
        INSERT INTO public.dst_log VALUES (4, v_step);
      END
      $$;
      "#,
    )
    .await?;

    assert_eq!(
      cell_str(
        &mut f.admin,
        "SELECT total FROM public.dst_log WHERE id = 2;"
      )
      .await?
      .as_deref(),
      Some("30")
    );
    assert_eq!(
      cell_str(
        &mut f.admin,
        "SELECT total FROM public.dst_log WHERE id = 3;"
      )
      .await?
      .as_deref(),
      Some("45")
    );
    assert_eq!(
      cell_str(
        &mut f.admin,
        "SELECT total FROM public.dst_log WHERE id = 4;"
      )
      .await?
      .as_deref(),
      Some("45")
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn correlated_cte_inside_pl_host_reevaluates_per_outer_row() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut f = build().await?;
    exec_all(
      &mut f.admin,
      r#"
      CREATE TABLE public.outer_item (id int8 PRIMARY KEY, weight int8);
      CREATE TABLE public.cor_out (id int8 PRIMARY KEY, scaled int8);
      INSERT INTO public.outer_item VALUES (1, 5), (2, 12), (3, 25);

      DO $$
      BEGIN
        INSERT INTO public.cor_out
        SELECT
          o.id,
          (WITH c AS (SELECT o.weight * 10 AS w) SELECT w FROM c)
        FROM public.outer_item o
        ORDER BY o.id;
      END
      $$;
      "#,
    )
    .await?;

    for (id, expected) in [(1, "50"), (2, "120"), (3, "250")] {
      let query = format!("SELECT scaled FROM public.cor_out WHERE id = {id};");
      assert_eq!(
        cell_str(&mut f.admin, &query).await?.as_deref(),
        Some(expected)
      );
    }
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn overloaded_pl_functions_search_path_and_template_clone() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut f = build().await?;
    exec_all(
      &mut f.admin,
      r#"
      CREATE SCHEMA custom_s;
      SET search_path = custom_s, public;

      CREATE FUNCTION over_fn(x int8) RETURNS text LANGUAGE plpgsql AS $$
      BEGIN
        RETURN 'int:' || x::text;
      END
      $$;

      CREATE FUNCTION over_fn(x text) RETURNS text LANGUAGE plpgsql AS $$
      BEGIN
        RETURN 'text:' || x;
      END
      $$;
      "#,
    )
    .await?;

    assert_eq!(
      cell_str(&mut f.admin, "SELECT over_fn(7);").await?.as_deref(),
      Some("int:7")
    );
    assert_eq!(
      cell_str(&mut f.admin, "SELECT over_fn('hi');")
        .await?
        .as_deref(),
      Some("text:hi")
    );
    assert_eq!(
      cell_str(&mut f.admin, "SELECT custom_s.over_fn(9);")
        .await?
        .as_deref(),
      Some("int:9")
    );
    assert_eq!(
      cell_str(&mut f.admin, "SELECT custom_s.over_fn('ok');")
        .await?
        .as_deref(),
      Some("text:ok")
    );
    assert_eq!(
      cell_str(
        &mut f.admin,
        "SELECT count(*) FROM pg_catalog.pg_proc p JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace WHERE n.nspname = 'custom_s' AND p.proname = 'over_fn';"
      )
      .await?
      .as_deref(),
      Some("2")
    );

    exec_all(&mut f.admin, "CREATE DATABASE cloned_db TEMPLATE main_db;").await?;
    let cloned_auth = login(&f.auth, "review07f3e2", "admin", "cloned_db").await?;
    let mut cloned = EmbedSqlSession::new(Rc::clone(&f.engine), cloned_auth);
    assert_eq!(
      cell_str(&mut cloned, "SELECT custom_s.over_fn(7);")
        .await?
        .as_deref(),
      Some("int:7")
    );
    assert_eq!(
      cell_str(&mut cloned, "SELECT custom_s.over_fn('hi');")
        .await?
        .as_deref(),
      Some("text:hi")
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn pl_host_update_generated_always_rejects_and_recomputes() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut f = build().await?;
    exec_all(
      &mut f.admin,
      r#"
      CREATE TABLE public.gen_tbl (
        id int8 PRIMARY KEY,
        base int8,
        doubled int8 GENERATED ALWAYS AS (base * 2) STORED NOT NULL
      );
      INSERT INTO public.gen_tbl (id, base) VALUES (1, 10);
      "#,
    )
    .await?;

    assert_eq!(
      exec_err(
        &mut f.admin,
        "DO $$ BEGIN UPDATE public.gen_tbl SET doubled = 99 WHERE id = 1; END $$;",
      )
      .await?,
      "428C9"
    );
    assert_eq!(
      exec_err(
        &mut f.admin,
        "DO $$ BEGIN INSERT INTO public.gen_tbl (id, base, doubled) VALUES (2, 10, 99); END $$;",
      )
      .await?,
      "428C9"
    );
    assert_eq!(
      exec_err(
        &mut f.admin,
        "DO $$ BEGIN INSERT INTO public.gen_tbl (id, base) VALUES (1, 5) ON CONFLICT (id) DO UPDATE SET doubled = 99; END $$;",
      )
      .await?,
      "428C9"
    );

    exec_all(
      &mut f.admin,
      r#"
      CREATE TABLE public.gen_ret (doubled int8);
      DO $$
      DECLARE
        v_doubled int8;
      BEGIN
        WITH u AS (
          UPDATE public.gen_tbl SET base = 25 WHERE id = 1 RETURNING doubled
        )
        SELECT doubled INTO v_doubled FROM u;
        INSERT INTO public.gen_ret VALUES (v_doubled);
      END
      $$;
      "#,
    )
    .await?;
    assert_eq!(
      cell_str(&mut f.admin, "SELECT doubled FROM public.gen_ret;")
        .await?
        .as_deref(),
      Some("50")
    );
    assert_eq!(
      cell_str(&mut f.admin, "SELECT doubled FROM public.gen_tbl WHERE id = 1;")
        .await?
        .as_deref(),
      Some("50")
    );

    exec_all(
      &mut f.admin,
      "DO $$ BEGIN INSERT INTO public.gen_tbl (id, base) VALUES (1, 30) ON CONFLICT (id) DO UPDATE SET base = 40; END $$;",
    )
    .await?;
    assert_eq!(
      cell_str(&mut f.admin, "SELECT doubled FROM public.gen_tbl WHERE id = 1;")
        .await?
        .as_deref(),
      Some("80")
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

async fn ext_rowset(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  sql_text: &str,
  param_oid_li: &[Oid],
  param_fmt_li: &[FormatCode],
  param_val_li: &[Option<&[u8]>],
  result_fmt_li: &[FormatCode],
) -> Result<(Vec<u32>, Vec<Vec<Option<Vec<u8>>>>), String> {
  let abort = AbortSource::new();
  sql(
    session
      .parse(
        "s_ext",
        sql_text,
        param_oid_li,
        TimeoutBudget::empty(),
        &abort.token(),
      )
      .await,
  )?;
  sql(
    session
      .bind(BindReq {
        portal: "p_ext",
        stmt: "s_ext",
        param_format_li: param_fmt_li,
        param_val_li,
        result_format_li: result_fmt_li,
      })
      .await,
  )?;
  let desc = sql(session.describe_portal("p_ext").await)?;
  let oid_li = desc.iter().map(|c| c.type_oid.0).collect();
  let out = sql(
    session
      .execute_portal("p_ext", 0, TimeoutBudget::empty(), &abort.token())
      .await,
  )?;
  let ExecOutput::RowSet(batch) = out else {
    return Err(format!("expected RowSet for `{sql_text}`"));
  };
  let row_li = batch
    .row_li
    .iter()
    .map(|row| row.iter().map(|c| c.map(<[u8]>::to_vec)).collect())
    .collect();
  Ok((oid_li, row_li))
}

#[test]
fn extended_query_sql_routine_params_binary_and_table_srf() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(async {
    let mut f = build().await?;
    exec_all(
      &mut f.admin,
      r#"
      CREATE TABLE public.ext_item (id int8 PRIMARY KEY GENERATED BY DEFAULT AS IDENTITY, tag text NOT NULL);
      CREATE FUNCTION public.ins_item(p_id int8, p_tag text) RETURNS int8 LANGUAGE sql AS $$
        INSERT INTO public.ext_item (id, tag) VALUES ($1, $2) RETURNING id;
      $$;
      CREATE FUNCTION public.pl_add(p_val int8) RETURNS int8 LANGUAGE plpgsql AS $$
      BEGIN
        RETURN p_val + 7;
      END
      $$;
      CREATE FUNCTION public.get_item(p_id int8) RETURNS TABLE(id int8, tag text) LANGUAGE sql AS $$
        SELECT id, tag FROM public.ext_item WHERE id = $1;
      $$;
      CREATE FUNCTION public.list_items() RETURNS TABLE(id int8, tag text) LANGUAGE sql AS $$
        SELECT id, tag FROM public.ext_item ORDER BY id;
      $$;
      CREATE FUNCTION public.null_item(p_id int8) RETURNS int4 LANGUAGE sql AS $$
        SELECT p_id::int4 FROM public.ext_item WHERE id = $1 AND false;
      $$;
      "#,
    )
    .await?;

    // 1. DML LANGUAGE sql scalar via extended query with binary param and binary output.
    let item_id = 11_i64.to_be_bytes();
    let (oid_li, rows) = ext_rowset(
      &mut f.admin,
      "SELECT public.ins_item($1, $2)",
      &[Oid::new(20), Oid::new(25)],
      &[FormatCode::Binary, FormatCode::Text],
      &[Some(item_id.as_slice()), Some(b"alpha".as_slice())],
      &[FormatCode::Binary],
    )
    .await?;
    assert_eq!(oid_li, vec![20]);
    assert_eq!(
      rows,
      vec![vec![Some(11_i64.to_be_bytes().to_vec())]]
    );

    // 2. PL/pgSQL scalar via extended query with binary param and binary output.
    let add_arg = 35_i64.to_be_bytes();
    let (oid_li, rows) = ext_rowset(
      &mut f.admin,
      "SELECT public.pl_add($1)",
      &[Oid::new(20)],
      &[FormatCode::Binary],
      &[Some(add_arg.as_slice())],
      &[FormatCode::Binary],
    )
    .await?;
    assert_eq!(oid_li, vec![705]);
    assert_eq!(
      rows,
      vec![vec![Some(42_i64.to_be_bytes().to_vec())]]
    );
    let simple_add = sql(
      f.admin
        .execute_simple("SELECT public.pl_add(35)", TimeoutBudget::empty(), &AbortSource::new().token())
        .await,
    )?;
    match simple_add.as_slice() {
      [ExecOutput::RowSet(batch)] => {
        let simple_oids: Vec<u32> = batch.col_li.iter().map(|c| c.type_oid.0).collect();
        assert_eq!(simple_oids, vec![20]);
      }
      other => return Err(format!("expected RowSet for pl_add simple query, got {other:?}")),
    }

    // 3. Live table-reading LANGUAGE sql RETURNS TABLE SRF (simple + extended binary).
    assert_eq!(
      cell_str(&mut f.admin, "SELECT tag FROM public.get_item(11);")
        .await?
        .as_deref(),
      Some("alpha")
    );
    let get_id = 11_i64.to_be_bytes();
    let (oid_li, rows) = ext_rowset(
      &mut f.admin,
      "SELECT id, tag FROM public.get_item($1)",
      &[Oid::new(20)],
      &[FormatCode::Binary],
      &[Some(get_id.as_slice())],
      &[FormatCode::Binary, FormatCode::Text],
    )
    .await?;
    assert_eq!(oid_li, vec![20, 25]);
    assert_eq!(
      rows,
      vec![vec![
        Some(11_i64.to_be_bytes().to_vec()),
        Some(b"alpha".to_vec()),
      ]]
    );
    let (oid_li, rows) = ext_rowset(
      &mut f.admin,
      "SELECT * FROM public.list_items()",
      &[],
      &[],
      &[],
      &[FormatCode::Binary, FormatCode::Text],
    )
    .await?;
    assert_eq!(oid_li, vec![20, 25]);
    assert_eq!(rows.len(), 1);

    // 4. NULL-returning DML/table LANGUAGE sql scalar preserves declared type OID.
    let null_id = 11_i64.to_be_bytes();
    let (oid_li, rows) = ext_rowset(
      &mut f.admin,
      "SELECT public.null_item($1)",
      &[Oid::new(20)],
      &[FormatCode::Binary],
      &[Some(null_id.as_slice())],
      &[FormatCode::Binary],
    )
    .await?;
    assert_eq!(oid_li, vec![23]);
    assert_eq!(rows, vec![vec![None]]);

    // 5. Modifying-CTE EXISTS scalar `LANGUAGE sql` must evaluate `false`, never `NULL`.
    exec_all(&mut f.admin, r#"
      CREATE FUNCTION public.del_item(p_id int8) RETURNS bool LANGUAGE sql AS $$
        WITH r AS (DELETE FROM public.ext_item WHERE id = $1 RETURNING 1)
        SELECT EXISTS(SELECT 1 FROM r);
      $$;
      CREATE FUNCTION public.mixed_log(p_id u64, p_zero u64, p_tag text, p_ip inet, p_val bytea) RETURNS int8 LANGUAGE sql AS $$
        INSERT INTO public.ext_item (id, tag) VALUES ((p_id + p_zero)::int8, p_tag || ':' || p_ip::text || ':' || octet_length(p_val)::text) RETURNING id;
      $$;
    "#).await?;
    let missing_id = 999_i64.to_be_bytes();
    let (oid_li, rows) = ext_rowset(
      &mut f.admin,
      "SELECT public.del_item($1)",
      &[Oid::new(20)],
      &[FormatCode::Binary],
      &[Some(missing_id.as_slice())],
      &[FormatCode::Binary],
    )
    .await?;
    assert_eq!((oid_li, rows), (vec![16], vec![vec![Some(vec![0])]]));
    let present_id = 11_i64.to_be_bytes();
    let (oid_li, rows) = ext_rowset(
      &mut f.admin,
      "SELECT public.del_item($1)",
      &[Oid::new(20)],
      &[FormatCode::Binary],
      &[Some(present_id.as_slice())],
      &[FormatCode::Binary],
    )
    .await?;
    assert_eq!((oid_li, rows), (vec![16], vec![vec![Some(vec![1])]]));
    // 6. Mixed bare `$1` + typed casts (`::u64`, `::inet`, `::bytea`) must preserve `$1`'s type.
    let mixed_id = 77_i64.to_be_bytes();
    let (oid_li, rows) = ext_rowset(
      &mut f.admin,
      "SELECT public.mixed_log($1, 0::u64, 'smoke', '203.0.113.1'::inet, 'ok'::bytea)",
      &[Oid::new(20)],
      &[FormatCode::Binary],
      &[Some(mixed_id.as_slice())],
      &[FormatCode::Binary],
    )
    .await?;
    assert_eq!((oid_li, rows), (vec![20], vec![vec![Some(77_i64.to_be_bytes().to_vec())]]));
    Ok::<(), String>(())
  })?;
  Ok(())
}
