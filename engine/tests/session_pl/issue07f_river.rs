//! Regression tests for the River job queue compatibility surface.

use std::{
  error,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, auth::try_auth_lookup};
use anydb_pg_proto::{ExecOutput, RowBatch, SqlSessionSpi};
use hio::MockRuntime;
use hio_sync::AbortSource;

use crate::support;

type TestResult = Result<(), Box<dyn error::Error>>;

async fn new_session() -> Result<
  (
    Rc<EngineCtx<ScopedMemKvStore>>,
    EmbedSqlSession<ScopedMemKvStore>,
  ),
  Box<dyn error::Error>,
> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
  let (org, database, role) = engine
    .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
    .await?;
  let auth = try_auth_lookup(org, database, role)
    .expect("auth lookup requires non-zero tenant and role ids")
    .identity
    .clone();
  let session = EmbedSqlSession::new(Rc::clone(&engine), auth);
  Ok((engine, session))
}

async fn run_sql<'a>(
  session: &'a mut EmbedSqlSession<ScopedMemKvStore>,
  text: &str,
) -> Result<RowBatch<'a>, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let mut out = session
    .execute_simple(text, TimeoutBudget::new(None, None, None), &abort.token())
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
  let output = out
    .pop()
    .ok_or_else(|| Box::<dyn error::Error>::from("statement produced no output"))?;
  match output {
    ExecOutput::RowSet(batch) => Ok(batch),
    ExecOutput::Command { cmd_tag } => Ok(RowBatch {
      col_li: Vec::new(),
      row_li: Vec::new(),
      cmd_tag,
      suspended: false,
    }),
    _ => Err(Box::<dyn error::Error>::from("unexpected COPY output")),
  }
}

fn cell_text(out: &RowBatch<'_>, row: usize, col: usize) -> String {
  let bytes = out.row_li[row][col].unwrap_or_default();
  String::from_utf8_lossy(bytes).into_owned()
}

#[test]
fn do_block_quoted_language_and_scalar_subquery() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session) = new_session().await?;
    run_sql(&mut session, "CREATE TABLE river_do_probe (id int8 PRIMARY KEY)").await?;
    run_sql(
      &mut session,
      "DO\n$body$\nBEGIN\n  IF (SELECT to_regclass('public.river_do_probe') IS NOT NULL) THEN\n    ALTER TABLE public.river_do_probe RENAME TO river_do_probe_old;\n  END IF;\nEND;\n$body$\nLANGUAGE 'plpgsql';",
    )
    .await?;
    let renamed = run_sql(
      &mut session,
      "SELECT to_regclass('public.river_do_probe_old')",
    )
    .await?;
    assert_eq!(renamed.row_li.len(), 1);
    assert!(renamed.row_li[0][0].is_some(), "DO body did not rename");
    Ok(())
  })
}

#[test]
fn do_block_creates_and_drops_tables() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session) = new_session().await?;
    run_sql(
      &mut session,
      "DO $body$ BEGIN CREATE TABLE river_ddl_probe (id int8 PRIMARY KEY); INSERT INTO river_ddl_probe VALUES (1); DROP TABLE river_ddl_probe; END $body$ LANGUAGE 'plpgsql';",
    )
    .await?;
    let gone = run_sql(&mut session, "SELECT to_regclass('public.river_ddl_probe')").await?;
    assert!(
      gone.row_li[0][0].is_none(),
      "DO body did not drop the table"
    );
    Ok(())
  })
}

#[test]
fn unnest_projects_one_row_per_element() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session) = new_session().await?;
    let out = run_sql(
      &mut session,
      "SELECT unnest(ARRAY[10, 20, 30]::int4[]) AS value",
    )
    .await?;
    let value_li: Vec<String> = (0..out.row_li.len())
      .map(|row| cell_text(&out, row, 0))
      .collect();
    assert_eq!(value_li, vec!["10", "20", "30"]);
    Ok(())
  })
}

#[test]
fn array_columns_round_trip_concrete_types() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session) = new_session().await?;
    run_sql(
      &mut session,
      "CREATE TABLE river_array_probe (tags varchar(255)[], errors jsonb[])",
    )
    .await?;
    run_sql(
      &mut session,
      "INSERT INTO river_array_probe VALUES (ARRAY['a','b']::varchar(255)[], ARRAY['{}'::jsonb])",
    )
    .await?;
    let out = run_sql(
      &mut session,
      "SELECT tags::text, array_length(errors, 1) FROM river_array_probe",
    )
    .await?;
    assert_eq!(cell_text(&out, 0, 0), "{a,b}");
    assert_eq!(cell_text(&out, 0, 1), "1");
    let appended = run_sql(
      &mut session,
      "SELECT array_append(errors, '{\"e\":1}'::jsonb)::text FROM river_array_probe",
    )
    .await?;
    assert_eq!(cell_text(&appended, 0, 0), "{\"{}\",\"{\\\"e\\\":1}\"}");
    Ok(())
  })
}

#[test]
fn alter_column_default_applies_to_omitted_columns() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session) = new_session().await?;
    run_sql(
      &mut session,
      "CREATE TABLE river_default_probe (id int8, name text)",
    )
    .await?;
    run_sql(
      &mut session,
      "ALTER TABLE river_default_probe ALTER COLUMN name SET DEFAULT 'default'",
    )
    .await?;
    run_sql(
      &mut session,
      "INSERT INTO river_default_probe (id) VALUES (1)",
    )
    .await?;
    let out = run_sql(&mut session, "SELECT name FROM river_default_probe").await?;
    assert_eq!(cell_text(&out, 0, 0), "default");
    Ok(())
  })
}

#[test]
fn make_interval_nextval_and_bits() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session) = new_session().await?;
    run_sql(
      &mut session,
      "CREATE TABLE river_seq_probe (id bigserial PRIMARY KEY)",
    )
    .await?;
    let out = run_sql(
      &mut session,
      "SELECT nextval('public.river_seq_probe_id_seq'::regclass), 1::bit(8)::text, get_bit(1::bit(8), 7), (now() + make_interval(secs => 60)) > now()",
    )
    .await?;
    assert_eq!(cell_text(&out, 0, 0), "1");
    assert_eq!(cell_text(&out, 0, 1), "00000001");
    assert_eq!(cell_text(&out, 0, 2), "1");
    assert_eq!(cell_text(&out, 0, 3), "t");
    Ok(())
  })
}

#[test]
fn unresolved_column_reports_undefined_column() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session) = new_session().await?;
    run_sql(&mut session, "CREATE TABLE river_undefined_probe (id int8)").await?;
    let err = run_sql(
      &mut session,
      "SELECT missing_column FROM river_undefined_probe",
    )
    .await
    .expect_err("unresolved column must not bind");
    assert!(err.to_string().contains("42703"), "unexpected error: {err}");
    Ok(())
  })
}

#[test]
fn system_columns_persist_xmin_and_returning_xmax() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session) = new_session().await?;
    run_sql(
      &mut session,
      "CREATE TABLE river_sys_probe (id int8 PRIMARY KEY, v int8)",
    )
    .await?;
    run_sql(&mut session, "INSERT INTO river_sys_probe VALUES (1, 10)").await?;
    run_sql(&mut session, "INSERT INTO river_sys_probe VALUES (2, 20)").await?;
    let xmin = run_sql(
      &mut session,
      "SELECT count(DISTINCT xmin::text) FROM river_sys_probe",
    )
    .await?;
    assert_eq!(cell_text(&xmin, 0, 0), "2");
    // A table alias must keep the relation identity for qualified system columns.
    let aliased = run_sql(
      &mut session,
      "SELECT count(t.xmin::text) FROM river_sys_probe t",
    )
    .await?;
    assert_eq!(cell_text(&aliased, 0, 0), "2");
    let fresh = run_sql(
      &mut session,
      "INSERT INTO river_sys_probe VALUES (3, 30) ON CONFLICT (id) DO UPDATE SET v = 30 RETURNING (xmax != 0)",
    )
    .await?;
    assert_eq!(cell_text(&fresh, 0, 0), "f");
    let updated = run_sql(
      &mut session,
      "INSERT INTO river_sys_probe VALUES (3, 30) ON CONFLICT (id) DO UPDATE SET v = 31 RETURNING (xmax != 0)",
    )
    .await?;
    assert_eq!(cell_text(&updated, 0, 0), "t");
    Ok(())
  })
}

#[test]
fn bit_width_json_oid_and_wire_typmod() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session) = new_session().await?;
    run_sql(&mut session, "CREATE TABLE river_bit_probe (mask bit(8))").await?;
    run_sql(&mut session, "INSERT INTO river_bit_probe VALUES (255)").await?;
    let typ = run_sql(&mut session, "SELECT mask FROM river_bit_probe")
      .await
      .map_err(|err| format!("select mask: {err}"))?;
    assert_eq!(typ.col_li[0].type_mod, 8);
    let out = run_sql(
      &mut session,
      "SELECT mask::text, mask::int, 5::bit(1)::text FROM river_bit_probe",
    )
    .await
    .map_err(|err| format!("bit casts: {err}"))?;
    assert_eq!(cell_text(&out, 0, 0), "11111111");
    assert_eq!(cell_text(&out, 0, 1), "255");
    assert_eq!(cell_text(&out, 0, 2), "1");
    let json = run_sql(
      &mut session,
      "SELECT json_build_object('a', 1, 'a', 2), to_json(1), to_json('{\"b\":1,\"a\":2}'::json)::text",
    )
    .await
    .map_err(|err| format!("json oids: {err}"))?;
    assert_eq!(cell_text(&json, 0, 0), "{\"a\":1,\"a\":2}");
    assert_eq!(json.col_li[0].type_oid.0, 114);
    assert_eq!(json.col_li[1].type_oid.0, 114);
    assert_eq!(cell_text(&json, 0, 2), "{\"b\":1,\"a\":2}");
    Ok(())
  })
}

#[test]
fn jsonb_exists_and_concat() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session) = new_session().await?;
    let out = run_sql(
      &mut session,
      "SELECT '{\"a\":1}'::jsonb ? 'a', ('{\"a\":1}'::jsonb || '{\"b\":2}'::jsonb)::text",
    )
    .await?;
    assert_eq!(cell_text(&out, 0, 0), "t");
    assert_eq!(cell_text(&out, 0, 1), "{\"a\":1,\"b\":2}");
    Ok(())
  })
}

#[test]
fn polymorphic_array_builtins_accept_concrete_columns() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session) = new_session().await?;
    run_sql(
      &mut session,
      "CREATE TABLE river_array_poly (id int8, attempted_by text[])",
    )
    .await?;
    run_sql(
      &mut session,
      "INSERT INTO river_array_poly VALUES (1, ARRAY['a', 'b', 'c'])",
    )
    .await?;
    let out = run_sql(
      &mut session,
      "SELECT array_length(attempted_by, 1), \
         array_append(CASE WHEN array_length(attempted_by, 1) >= 2 \
           THEN attempted_by[array_length(attempted_by, 1) + 2 - 2:] \
           ELSE attempted_by END, 'x')::text \
       FROM river_array_poly",
    )
    .await?;
    assert_eq!(cell_text(&out, 0, 0), "3");
    // A slice keeps the element type, so `array_append` accepts a text value.
    assert_eq!(cell_text(&out, 0, 1), "{c,x}");
    Ok(())
  })
}

#[test]
fn update_from_returning_reads_joined_and_system_columns() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session) = new_session().await?;
    run_sql(
      &mut session,
      "CREATE TABLE river_upd_target (id int8 PRIMARY KEY, v int8)",
    )
    .await?;
    run_sql(
      &mut session,
      "CREATE TABLE river_upd_source (id int8 PRIMARY KEY, v int8)",
    )
    .await?;
    run_sql(&mut session, "INSERT INTO river_upd_target VALUES (1, 10)").await?;
    run_sql(&mut session, "INSERT INTO river_upd_source VALUES (1, 20)").await?;
    let out = run_sql(
      &mut session,
      "UPDATE river_upd_target SET v = river_upd_source.v \
       FROM river_upd_source \
       WHERE river_upd_target.id = river_upd_source.id \
       RETURNING river_upd_target.id, river_upd_target.xmax != 0, river_upd_source.v",
    )
    .await?;
    assert_eq!(out.row_li.len(), 1);
    assert_eq!(cell_text(&out, 0, 0), "1");
    assert_eq!(cell_text(&out, 0, 1), "t");
    assert_eq!(cell_text(&out, 0, 2), "20");
    Ok(())
  })
}

#[test]
fn delete_using_returning_reads_joined_and_system_columns() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session) = new_session().await?;
    run_sql(
      &mut session,
      "CREATE TABLE river_del_target (id int8 PRIMARY KEY, v int8)",
    )
    .await?;
    run_sql(
      &mut session,
      "CREATE TABLE river_del_source (id int8 PRIMARY KEY, v int8)",
    )
    .await?;
    run_sql(&mut session, "INSERT INTO river_del_target VALUES (1, 10)").await?;
    run_sql(&mut session, "INSERT INTO river_del_source VALUES (1, 20)").await?;
    let out = run_sql(
      &mut session,
      "DELETE FROM river_del_target USING river_del_source \
       WHERE river_del_target.id = river_del_source.id \
       RETURNING river_del_target.id, river_del_target.xmax != 0, river_del_source.v",
    )
    .await?;
    assert_eq!(out.row_li.len(), 1);
    assert_eq!(cell_text(&out, 0, 0), "1");
    assert_eq!(cell_text(&out, 0, 1), "t");
    assert_eq!(cell_text(&out, 0, 2), "20");
    Ok(())
  })
}

#[test]
fn advisory_lock_honours_local_lock_timeout() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (engine, mut holder) = new_session().await?;
    let mut waiter = EmbedSqlSession::new(Rc::clone(&engine), holder.auth().clone());
    run_sql(&mut holder, "SELECT pg_advisory_lock(9911)").await?;
    run_sql(&mut waiter, "BEGIN").await?;
    run_sql(&mut waiter, "SET LOCAL lock_timeout = '100ms'").await?;
    let started = Instant::now();
    let err = run_sql(&mut waiter, "SELECT pg_advisory_xact_lock(9911)")
      .await
      .expect_err("a blocked advisory lock must time out");
    let elapsed = started.elapsed();
    assert!(
      err.to_string().contains("55P03"),
      "unexpected advisory lock error: {err}"
    );
    assert!(
      elapsed < Duration::from_millis(500),
      "lock_timeout fired too late: {elapsed:?}"
    );
    run_sql(&mut waiter, "ROLLBACK").await?;
    run_sql(&mut holder, "SELECT pg_advisory_unlock(9911)").await?;
    Ok(())
  })
}

#[test]
fn partial_unique_index_absorbs_active_river_job_conflict() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session) = new_session().await?;
    run_sql(
      &mut session,
      "CREATE TYPE river_job_state AS ENUM ('available', 'completed')",
    )
    .await?;
    run_sql(
      &mut session,
      "CREATE FUNCTION river_job_state_in_bitmask(bitmask bit(8), state river_job_state) \
       RETURNS boolean AS $$ SELECT state = 'available' AND get_bit(bitmask, 7) = 1 $$ \
       LANGUAGE sql IMMUTABLE",
    )
    .await?;
    run_sql(
      &mut session,
      "CREATE TABLE river_job (id int8 PRIMARY KEY, unique_key text, \
       unique_states bit(8), state river_job_state, kind text, active bool)",
    )
    .await?;
    // The binary arbiter layout only holds built-in expressions, so the
    // partial predicate uses the boolean activity flag directly.
    run_sql(
      &mut session,
      "CREATE UNIQUE INDEX river_job_unique_idx ON river_job (unique_key) \
       WHERE unique_key IS NOT NULL AND unique_states IS NOT NULL AND active",
    )
    .await?;
    // A partial predicate that calls a user-defined function cannot be stored
    // as the binary arbiter layout, so it must be rejected explicitly.
    let udf_predicate = run_sql(
      &mut session,
      "CREATE UNIQUE INDEX river_job_udf_idx ON river_job (unique_key) \
       WHERE river_job_state_in_bitmask(unique_states, state)",
    )
    .await
    .expect_err("a UDF partial predicate must be rejected");
    assert!(
      udf_predicate.to_string().contains("0A000"),
      "unexpected UDF predicate error: {udf_predicate}"
    );
    run_sql(
      &mut session,
      "INSERT INTO river_job (id, unique_key, unique_states, state, kind, active) \
       VALUES (1, 'k1', 1::bit(8), 'available', 'a', true)",
    )
    .await?;

    let conflict = run_sql(
      &mut session,
      "INSERT INTO river_job (id, unique_key, unique_states, state, kind, active) \
       VALUES (2, 'k1', 1::bit(8), 'available', 'b', true) \
       ON CONFLICT (unique_key) \
       WHERE unique_key IS NOT NULL AND unique_states IS NOT NULL AND active \
       DO UPDATE SET kind = river_job.kind \
       RETURNING id, kind, (xmax != 0)",
    )
    .await?;
    assert_eq!(conflict.row_li.len(), 1);
    assert_eq!(cell_text(&conflict, 0, 0), "1");
    assert_eq!(cell_text(&conflict, 0, 1), "a");
    assert_eq!(cell_text(&conflict, 0, 2), "t");

    // Leaving the active predicate lets the same key be inserted again.
    run_sql(
      &mut session,
      "UPDATE river_job SET active = false WHERE id = 1",
    )
    .await?;
    let fresh = run_sql(
      &mut session,
      "INSERT INTO river_job (id, unique_key, unique_states, state, kind, active) \
       VALUES (3, 'k1', 1::bit(8), 'available', 'c', true) \
       ON CONFLICT (unique_key) \
       WHERE unique_key IS NOT NULL AND unique_states IS NOT NULL AND active \
       DO UPDATE SET kind = river_job.kind \
       RETURNING id, kind, (xmax != 0)",
    )
    .await?;
    assert_eq!(fresh.row_li.len(), 1);
    assert_eq!(cell_text(&fresh, 0, 0), "3");
    assert_eq!(cell_text(&fresh, 0, 1), "c");
    assert_eq!(cell_text(&fresh, 0, 2), "f");

    // Reactivating the first row collides with the fresh one through the same
    // partial index, and `UPDATE` must report the unique violation.
    let err = run_sql(
      &mut session,
      "UPDATE river_job SET active = true WHERE id = 1",
    )
    .await
    .expect_err("reactivating a duplicate job must fail");
    assert!(
      err.to_string().contains("23505"),
      "unexpected update error: {err}"
    );
    Ok(())
  })
}

#[test]
fn river_migration_add_bit_column_keeps_typmod_and_conflict() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session) = new_session().await?;
    run_sql(
      &mut session,
      "CREATE TYPE river_mig_state AS ENUM ('available', 'completed', 'running', 'scheduled')",
    )
    .await?;
    run_sql(
      &mut session,
      "CREATE TABLE river_mig_job (id int8 PRIMARY KEY, unique_key text, \
       state river_mig_state, payload text, active bool DEFAULT true)",
    )
    .await?;
    // River adds the bitmask column after the table already exists.
    run_sql(
      &mut session,
      "ALTER TABLE river_mig_job ADD COLUMN IF NOT EXISTS unique_states BIT(8)",
    )
    .await?;
    run_sql(
      &mut session,
      "CREATE FUNCTION river_mig_state_in_bitmask(bitmask bit(8), state river_mig_state) \
       RETURNS boolean LANGUAGE sql IMMUTABLE AS $$ \
         SELECT CASE state \
           WHEN 'available' THEN get_bit(bitmask, 7) \
           WHEN 'completed' THEN get_bit(bitmask, 6) \
           ELSE 0 END = 1 $$",
    )
    .await?;
    run_sql(
      &mut session,
      "CREATE UNIQUE INDEX river_mig_unique_idx ON river_mig_job (unique_key) \
       WHERE unique_key IS NOT NULL AND unique_states IS NOT NULL AND active",
    )
    .await?;
    // A NULL bitmask must stay NULL instead of reading past the bit string.
    let null_mask = run_sql(
      &mut session,
      "SELECT river_mig_state_in_bitmask(NULL::bit(8), 'available')",
    )
    .await?;
    assert!(
      null_mask.row_li[0][0].is_none(),
      "NULL bitmask must stay NULL"
    );

    run_sql(
      &mut session,
      "INSERT INTO river_mig_job (id, unique_key, unique_states, state, payload) \
       VALUES (1, 'k1', nullif(1::integer, 0)::bit(8), 'available', 'a')",
    )
    .await?;

    // The added column keeps its declared width on the wire and in storage.
    let stored = run_sql(&mut session, "SELECT unique_states FROM river_mig_job").await?;
    assert_eq!(stored.col_li[0].type_mod, 8);
    assert_eq!(cell_text(&stored, 0, 0), "00000001");

    // The partial unique index sees the second active job as a conflict.
    let conflict = run_sql(
      &mut session,
      "INSERT INTO river_mig_job (id, unique_key, unique_states, state, payload) \
       VALUES (2, 'k1', nullif(1::integer, 0)::bit(8), 'available', 'b') \
       ON CONFLICT (unique_key) \
       WHERE unique_key IS NOT NULL AND unique_states IS NOT NULL AND active \
       DO UPDATE SET payload = 'updated' \
       RETURNING id, payload, (xmax != 0)",
    )
    .await?;
    assert_eq!(conflict.row_li.len(), 1);
    assert_eq!(cell_text(&conflict, 0, 0), "1");
    assert_eq!(cell_text(&conflict, 0, 1), "updated");
    assert_eq!(cell_text(&conflict, 0, 2), "t");

    // `ALTER COLUMN TYPE` must carry the new modifier as well.
    run_sql(
      &mut session,
      "ALTER TABLE river_mig_job ALTER COLUMN unique_states TYPE BIT(16)",
    )
    .await?;
    let widened = run_sql(&mut session, "SELECT unique_states FROM river_mig_job").await?;
    assert_eq!(widened.col_li[0].type_mod, 16);

    // A schema-qualified type name keeps its width on the ADD COLUMN path too.
    run_sql(
      &mut session,
      "ALTER TABLE river_mig_job ADD COLUMN IF NOT EXISTS qualified_mask pg_catalog.bit(4)",
    )
    .await?;
    let qualified = run_sql(&mut session, "SELECT qualified_mask FROM river_mig_job").await?;
    assert_eq!(qualified.col_li[0].type_mod, 4);
    Ok(())
  })
}

#[test]
fn data_modifying_cte_update_from_cte_returning() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session) = new_session().await?;
    run_sql(
      &mut session,
      "CREATE TABLE river_cte_target (id int8 PRIMARY KEY, v int8)",
    )
    .await?;
    run_sql(&mut session, "INSERT INTO river_cte_target VALUES (1, 10)").await?;
    let out = run_sql(
      &mut session,
      "WITH cte AS (SELECT id, 99::int8 AS label FROM river_cte_target WHERE id = 1), \
       upd AS (UPDATE river_cte_target SET v = cte.label FROM cte \
         WHERE river_cte_target.id = cte.id \
         RETURNING river_cte_target.id, cte.label) \
       SELECT * FROM upd",
    )
    .await?;
    assert_eq!(out.row_li.len(), 1);
    assert_eq!(cell_text(&out, 0, 0), "1");
    assert_eq!(cell_text(&out, 0, 1), "99");
    Ok(())
  })
}
