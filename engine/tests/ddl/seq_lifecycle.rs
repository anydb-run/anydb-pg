//! Sequence ownership across `DROP COLUMN`, rename, `TRUNCATE`, `OWNED BY` and
//! `CREATE TABLE` name collisions.

use std::rc::Rc;

use anydb_base::{DatabaseId, OrgId, SchemaId, TimeoutBudget, TimeoutCeiling};
use anydb_catalog::MetaKind;
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, PgOrgAuth};
use anydb_spi_tenant::{EngineAuthSpi, EngineLoginReq, SessionIdentity};
use anydb_spi_type::EngineId;
use hio::MockRuntime;
use hio_sync::AbortSource;
use pl_sql::{cell_str, exec_all, exec_err};

use crate::{pl_sql, support};

type TestResult = Result<(), String>;

const ORG: &str = "rev07f3e3_seq_life";

struct Fixture {
  engine: Rc<EngineCtx<ScopedMemKvStore>>,
  admin: EmbedSqlSession<ScopedMemKvStore>,
  org_id: OrgId,
  db_id: DatabaseId,
}

async fn login(auth: &PgOrgAuth<ScopedMemKvStore>, role: &str) -> Result<SessionIdentity, String> {
  let abort = AbortSource::new();
  let req = EngineLoginReq {
    engine_id: EngineId::PG,
    principal_name: role,
    database_name: "main_db",
    tenant_hint: Some(ORG),
    sni_host: None,
    is_tls: false,
    default_tenant: Some(ORG),
  };
  auth
    .resolve_auth(&req, None, &abort.token())
    .await
    .map(|lookup| lookup.identity)
    .map_err(|err| format!("{err:?}"))
}

async fn build() -> Result<Fixture, String> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default()).map_err(|e| e.to_string())?);
  let (org, db, ..) = engine
    .seed(ORG, "main_db", "admin", TimeoutCeiling::default())
    .await
    .map_err(|e| e.to_string())?;
  let auth = PgOrgAuth::new(Rc::clone(&engine), 0, Some(ORG)).map_err(|e| e.to_string())?;
  let admin_id = login(&auth, "admin").await?;
  Ok(Fixture {
    admin: EmbedSqlSession::new(Rc::clone(&engine), admin_id),
    engine,
    org_id: OrgId::new(org.tenant_id),
    db_id: db.db_id,
  })
}

#[test]
fn drop_column_cascades_the_owned_serial_sequence() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut f = build().await?;
    exec_all(
      &mut f.admin,
      "CREATE TABLE dc_t (id serial PRIMARY KEY, v text);\
       INSERT INTO dc_t (v) VALUES ('a');\
       ALTER TABLE dc_t DROP COLUMN id;",
    )
    .await?;
    let schema_id = SchemaId::new(1);
    {
      let dir = f.engine.probe().dir.borrow();
      assert!(
        dir
          .sequence_in(f.org_id, f.db_id, schema_id, "dc_t_id_seq")
          .is_none(),
        "DROP COLUMN must remove the sequence owned by the dropped column"
      );
      let table = dir
        .table_in(f.org_id, f.db_id, schema_id, "dc_t")
        .ok_or("dc_t disappeared")?;
      assert!(
        table.identity_col.is_none(),
        "the identity column must be cleared"
      );
    }
    let obj_li = f
      .engine
      .probe()
      .kv
      .list_meta_object_db_li(
        MetaKind::Sequence,
        f.org_id,
        f.db_id,
        TimeoutBudget::empty(),
      )
      .await
      .map_err(|e| e.to_string())?;
    assert!(
      obj_li.is_empty(),
      "the persisted sequence row must be deleted with the column"
    );
    Ok(())
  })
}

#[test]
fn truncate_restart_identity_follows_ownership_after_rename() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut f = build().await?;
    exec_all(
      &mut f.admin,
      "CREATE TABLE tr_t (id serial PRIMARY KEY, v text);\
       INSERT INTO tr_t (v) VALUES ('a');\
       ALTER TABLE tr_t RENAME TO tr_r;\
       INSERT INTO tr_r (v) VALUES ('b');\
       TRUNCATE tr_r RESTART IDENTITY;\
       INSERT INTO tr_r (v) VALUES ('c');",
    )
    .await?;
    assert_eq!(
      cell_str(&mut f.admin, "SELECT id FROM tr_r WHERE v = 'c'")
        .await?
        .as_deref(),
      Some("1"),
      "RESTART IDENTITY must reset the sequence owned by the renamed table"
    );
    Ok(())
  })
}

#[test]
fn create_table_suffixes_an_existing_same_named_sequence() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut f = build().await?;
    exec_all(
      &mut f.admin,
      "CREATE SEQUENCE iso_t_id_seq START 100;\
       CREATE TABLE iso_t (id serial PRIMARY KEY);",
    )
    .await?;
    let schema_id = SchemaId::new(1);
    let table_id = f
      .engine
      .probe()
      .dir
      .borrow()
      .table_in(f.org_id, f.db_id, schema_id, "iso_t")
      .ok_or("iso_t missing")?
      .meta
      .table_id;
    {
      let dir = f.engine.probe().dir.borrow();
      let independent = dir
        .sequence_in(f.org_id, f.db_id, schema_id, "iso_t_id_seq")
        .ok_or("independent sequence missing")?;
      assert!(
        independent.owned_by.is_none(),
        "the same-named independent sequence must stay independent"
      );
      let owned = dir
        .sequence_in(f.org_id, f.db_id, schema_id, "iso_t_id_seq1")
        .ok_or("the identity sequence must receive a numeric suffix")?;
      assert_eq!(owned.owned_by.map(|(tid, _)| tid), Some(table_id));
    }
    assert_eq!(
      cell_str(&mut f.admin, "SELECT nextval('iso_t_id_seq')")
        .await?
        .as_deref(),
      Some("100"),
      "the independent sequence must keep its own cursor"
    );
    Ok(())
  })
}

#[test]
fn alter_sequence_owned_by_validates_and_drop_requires_cascade() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut f = build().await?;
    exec_all(
      &mut f.admin,
      "CREATE TABLE ds_t (id serial PRIMARY KEY);\
       CREATE SEQUENCE free_seq;",
    )
    .await?;
    let schema_id = SchemaId::new(1);
    exec_all(&mut f.admin, "ALTER SEQUENCE free_seq OWNED BY ds_t.id").await?;
    let table_id = f
      .engine
      .probe()
      .dir
      .borrow()
      .table_in(f.org_id, f.db_id, schema_id, "ds_t")
      .ok_or("ds_t missing")?
      .meta
      .table_id;
    let owned = f
      .engine
      .probe()
      .dir
      .borrow()
      .sequence_in(f.org_id, f.db_id, schema_id, "free_seq")
      .and_then(|entry| entry.owned_by);
    assert_eq!(owned.map(|(tid, _)| tid), Some(table_id));

    assert_eq!(
      exec_err(&mut f.admin, "DROP SEQUENCE free_seq").await?,
      "2BP01"
    );
    assert_eq!(
      exec_err(&mut f.admin, "ALTER SEQUENCE free_seq OWNED BY ds_t.nope").await?,
      "42703"
    );
    assert_eq!(
      exec_err(&mut f.admin, "ALTER SEQUENCE free_seq OWNED BY no_such.id").await?,
      "42P01"
    );

    exec_all(&mut f.admin, "ALTER SEQUENCE free_seq OWNED BY NONE").await?;
    assert!(
      f.engine
        .probe()
        .dir
        .borrow()
        .sequence_in(f.org_id, f.db_id, schema_id, "free_seq")
        .is_some_and(|entry| entry.owned_by.is_none()),
      "OWNED BY NONE must clear the owner"
    );
    exec_all(&mut f.admin, "DROP SEQUENCE free_seq").await?;

    exec_all(
      &mut f.admin,
      "CREATE SEQUENCE free_seq;\
       ALTER SEQUENCE free_seq OWNED BY ds_t.id;\
       DROP SEQUENCE free_seq CASCADE;",
    )
    .await?;
    assert!(
      f.engine
        .probe()
        .dir
        .borrow()
        .sequence_in(f.org_id, f.db_id, schema_id, "free_seq")
        .is_none(),
      "CASCADE must drop an owned sequence"
    );
    Ok(())
  })
}

#[test]
fn identity_sequence_name_avoids_relations_of_the_same_name() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut f = build().await?;
    exec_all(
      &mut f.admin,
      "CREATE TABLE vt_id_seq (x int8);\
       CREATE VIEW vt_id_seq1 AS SELECT 1 AS id;\
       CREATE TABLE vt (id serial PRIMARY KEY);",
    )
    .await?;
    let schema_id = SchemaId::new(1);
    let dir = f.engine.probe().dir.borrow();
    assert!(
      dir
        .sequence_in(f.org_id, f.db_id, schema_id, "vt_id_seq")
        .is_none(),
      "a table holding the base name must force a numeric suffix"
    );
    assert!(
      dir
        .sequence_in(f.org_id, f.db_id, schema_id, "vt_id_seq1")
        .is_none(),
      "a view holding the first suffix must force the next one"
    );
    let entry = dir
      .sequence_in(f.org_id, f.db_id, schema_id, "vt_id_seq2")
      .ok_or("the identity sequence must land on the first free name")?;
    assert!(
      entry.binds_column_auto_id,
      "the identity sequence must stay bound to its column allocator"
    );
    Ok(())
  })
}

#[test]
fn owned_by_attachment_keeps_the_target_column_watermark() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut f = build().await?;
    // The whole-row `DEFAULT VALUES` form produces no row in the current
    // binder, so the equivalent column-level `DEFAULT` drives the serial
    // allocator and exercises the same watermark.
    exec_all(
      &mut f.admin,
      "CREATE TABLE ds_t (id serial PRIMARY KEY);\
       INSERT INTO ds_t (id) VALUES (DEFAULT);\
       CREATE SEQUENCE free_seq;\
       ALTER SEQUENCE free_seq OWNED BY ds_t.id;\
       INSERT INTO ds_t (id) VALUES (DEFAULT);",
    )
    .await?;
    assert_eq!(
      cell_str(&mut f.admin, "SELECT id FROM ds_t WHERE id = 2")
        .await?
        .as_deref(),
      Some("2"),
      "attaching an independent sequence must not rewind the serial column"
    );
    assert_eq!(
      cell_str(&mut f.admin, "SELECT nextval('free_seq')")
        .await?
        .as_deref(),
      Some("1"),
      "an attached independent sequence keeps its own counter"
    );
    Ok(())
  })
}

#[test]
fn rebinding_a_native_serial_sequence_keeps_the_target_column_counter() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut f = build().await?;
    // Drive the original sequence cursor explicitly: an implicit identity
    // `DEFAULT` only advances the column watermark, so `nextval` records the
    // last allocated value the rebind must carry onto the detached key.
    exec_all(
      &mut f.admin,
      "CREATE TABLE rb_t1 (id serial PRIMARY KEY);\
       INSERT INTO rb_t1 (id) VALUES (nextval('rb_t1_id_seq'));\
       CREATE TABLE rb_t2 (id serial PRIMARY KEY);\
       INSERT INTO rb_t2 (id) VALUES (DEFAULT);\
       INSERT INTO rb_t2 (id) VALUES (DEFAULT);\
       INSERT INTO rb_t2 (id) VALUES (DEFAULT);\
       ALTER SEQUENCE rb_t1_id_seq OWNED BY rb_t2.id;\
       INSERT INTO rb_t2 (id) VALUES (DEFAULT);",
    )
    .await?;
    assert_eq!(
      cell_str(&mut f.admin, "SELECT id FROM rb_t2 WHERE id = 4")
        .await?
        .as_deref(),
      Some("4"),
      "rebinding a native serial sequence must not rewind the target column"
    );
    assert_eq!(
      cell_str(&mut f.admin, "SELECT nextval('rb_t1_id_seq')")
        .await?
        .as_deref(),
      Some("2"),
      "the detached serial sequence continues on its own allocation key"
    );
    Ok(())
  })
}

#[test]
fn alter_sequence_owned_by_rejects_a_missing_or_cross_schema_target() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut f = build().await?;
    exec_all(
      &mut f.admin,
      "CREATE SCHEMA alt_s;\
       CREATE SEQUENCE keep_seq;\
       CREATE TABLE alt_s.alt_t (id serial PRIMARY KEY);",
    )
    .await?;
    assert_eq!(
      exec_err(&mut f.admin, "ALTER SEQUENCE keep_seq OWNED BY ;").await?,
      "42601",
      "an OWNED BY clause without a target must be a syntax error"
    );
    assert_eq!(
      exec_err(
        &mut f.admin,
        "ALTER SEQUENCE keep_seq OWNED BY alt_s.alt_t.id"
      )
      .await?,
      "0A000",
      "a cross-schema OWNED BY target must be rejected"
    );
    Ok(())
  })
}

#[test]
fn sequence_start_and_cycle_survive_cold_reload() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut f = build().await?;
    exec_all(
      &mut f.admin,
      "CREATE SEQUENCE s START WITH 10 MAXVALUE 12 CYCLE;",
    )
    .await?;
    let schema_id = SchemaId::new(1);
    f.engine.mark_db_stale(f.org_id, f.db_id, 0, None);
    f.engine
      .ensure_db_loaded(f.org_id, f.db_id, TimeoutBudget::empty())
      .await
      .map_err(|e| e.to_string())?;
    {
      let dir = f.engine.probe().dir.borrow();
      let entry = dir
        .sequence_in(f.org_id, f.db_id, schema_id, "s")
        .ok_or("s missing after cold reload")?;
      assert_eq!(entry.meta.start, 10, "start must survive cold reload");
      assert!(entry.meta.cycle, "cycle must survive cold reload");
    }
    for expected in ["10", "11", "12"] {
      assert_eq!(
        cell_str(&mut f.admin, "SELECT nextval('s')")
          .await?
          .as_deref(),
        Some(expected)
      );
    }
    f.engine.mark_db_stale(f.org_id, f.db_id, 0, None);
    f.engine
      .ensure_db_loaded(f.org_id, f.db_id, TimeoutBudget::empty())
      .await
      .map_err(|e| e.to_string())?;
    let dir = f.engine.probe().dir.borrow();
    let entry = dir
      .sequence_in(f.org_id, f.db_id, schema_id, "s")
      .ok_or("s missing after second cold reload")?;
    assert_eq!(entry.meta.start, 10, "start must stay stable after nextval");
    assert!(entry.meta.cycle, "cycle must stay set after nextval");
    Ok(())
  })
}

#[test]
fn r9p9b_setval_keeps_start_and_restart_uses_start() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut f = build().await?;
    exec_all(
      &mut f.admin,
      "CREATE SEQUENCE s START WITH 10 MAXVALUE 12 CYCLE;",
    )
    .await?;
    assert_eq!(
      cell_str(&mut f.admin, "SELECT setval('s', 12)")
        .await?
        .as_deref(),
      Some("12")
    );
    let schema_id = SchemaId::new(1);
    {
      let dir = f.engine.probe().dir.borrow();
      let entry = dir
        .sequence_in(f.org_id, f.db_id, schema_id, "s")
        .ok_or("s missing")?;
      assert_eq!(entry.meta.start, 10, "setval must not overwrite start");
      assert!(entry.meta.cycle, "setval must preserve cycle");
    }
    exec_all(&mut f.admin, "ALTER SEQUENCE s RESTART").await?;
    assert_eq!(
      cell_str(&mut f.admin, "SELECT nextval('s')")
        .await?
        .as_deref(),
      Some("10"),
      "RESTART without a value must rewind to start instead of min_value"
    );
    Ok(())
  })
}

#[test]
fn r9p9b_alter_sequence_applies_cycle_start_cache_and_default_min() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut f = build().await?;
    exec_all(
      &mut f.admin,
      "CREATE SEQUENCE opt_seq START WITH 5 MAXVALUE 20 NO CYCLE;\
       ALTER SEQUENCE opt_seq CYCLE;\
       ALTER SEQUENCE opt_seq START WITH 10;\
       ALTER SEQUENCE opt_seq CACHE 4;\
       CREATE SEQUENCE min_seq MINVALUE 5 START WITH 5 MAXVALUE 20;\
       ALTER SEQUENCE min_seq NO MINVALUE;\
       ALTER SEQUENCE min_seq NO MAXVALUE;",
    )
    .await?;
    let schema_id = SchemaId::new(1);
    {
      let dir = f.engine.probe().dir.borrow();
      let opt = dir
        .sequence_in(f.org_id, f.db_id, schema_id, "opt_seq")
        .ok_or("opt_seq missing")?;
      assert!(opt.meta.cycle, "CYCLE must update the sequence flag");
      assert_eq!(opt.meta.start, 10, "START WITH must update start");
      let min = dir
        .sequence_in(f.org_id, f.db_id, schema_id, "min_seq")
        .ok_or("min_seq missing")?;
      assert_eq!(
        min.meta.min_value, 1,
        "NO MINVALUE on an ascending sequence must default to 1"
      );
      assert_eq!(
        min.meta.max_value,
        i64::MAX,
        "NO MAXVALUE must restore the default"
      );
    }
    exec_all(&mut f.admin, "ALTER SEQUENCE opt_seq RESTART").await?;
    assert_eq!(
      cell_str(&mut f.admin, "SELECT nextval('opt_seq')")
        .await?
        .as_deref(),
      Some("10"),
      "updated START WITH must feed a following RESTART"
    );
    Ok(())
  })
}

#[test]
fn r9p9b_alter_sequence_rejects_invalid_bounds_and_options() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut f = build().await?;
    exec_all(
      &mut f.admin,
      "CREATE SEQUENCE bad_seq START WITH 10 MAXVALUE 20;",
    )
    .await?;
    for (sql, label) in [
      (
        "ALTER SEQUENCE bad_seq MINVALUE 20 MAXVALUE 20",
        "equal bounds",
      ),
      ("ALTER SEQUENCE bad_seq MINVALUE 30", "min above max"),
      ("ALTER SEQUENCE bad_seq START WITH 21", "start above max"),
      ("ALTER SEQUENCE bad_seq START WITH 0", "start below min"),
      (
        "ALTER SEQUENCE bad_seq RESTART WITH 21",
        "restart above max",
      ),
      ("ALTER SEQUENCE bad_seq RESTART WITH 0", "restart below min"),
      ("ALTER SEQUENCE bad_seq CACHE 0", "zero cache"),
      ("ALTER SEQUENCE bad_seq INCREMENT BY 0", "zero increment"),
      (
        "ALTER SEQUENCE bad_seq INCREMENT BY -1",
        "negative increment",
      ),
    ] {
      assert_eq!(
        exec_err(&mut f.admin, sql).await?,
        "22023",
        "{label} must be rejected as an invalid parameter"
      );
    }
    Ok(())
  })
}

#[test]
fn r10p14_create_sequence_rejects_invalid_options_and_defaults_min() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut f = build().await?;
    for (sql, label) in [
      (
        "CREATE SEQUENCE bad_bounds MINVALUE 100 MAXVALUE 10",
        "min above max",
      ),
      (
        "CREATE SEQUENCE bad_equal MINVALUE 10 MAXVALUE 10",
        "equal bounds",
      ),
      (
        "CREATE SEQUENCE bad_start_low MINVALUE 10 START WITH 1",
        "start below min",
      ),
      (
        "CREATE SEQUENCE bad_start_high MAXVALUE 10 START WITH 11",
        "start above max",
      ),
      ("CREATE SEQUENCE bad_cache CACHE 0", "zero cache"),
      ("CREATE SEQUENCE bad_neg_cache CACHE -1", "negative cache"),
      (
        "CREATE SEQUENCE bad_increment INCREMENT BY -1",
        "negative increment",
      ),
      (
        "CREATE SEQUENCE bad_zero_increment INCREMENT BY 0",
        "zero increment",
      ),
    ] {
      assert_eq!(
        exec_err(&mut f.admin, sql).await?,
        "22023",
        "{label} must be rejected as an invalid parameter"
      );
    }

    exec_all(
      &mut f.admin,
      "CREATE SEQUENCE default_min_seq NO MINVALUE NO MAXVALUE;",
    )
    .await?;
    let schema_id = SchemaId::new(1);
    {
      let dir = f.engine.probe().dir.borrow();
      let entry = dir
        .sequence_in(f.org_id, f.db_id, schema_id, "default_min_seq")
        .ok_or("default_min_seq missing")?;
      assert_eq!(
        entry.meta.min_value, 1,
        "an ascending NO MINVALUE sequence must default to 1"
      );
      assert_eq!(entry.meta.max_value, i64::MAX);
    }
    assert_eq!(
      cell_str(&mut f.admin, "SELECT nextval('default_min_seq')")
        .await?
        .as_deref(),
      Some("1")
    );
    Ok(())
  })
}

#[test]
fn r10p14_cycle_sequence_wraps_at_max_value() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut f = build().await?;
    exec_all(
      &mut f.admin,
      "CREATE SEQUENCE cyc_seq START 1 MINVALUE 1 MAXVALUE 2 CYCLE;",
    )
    .await?;
    for expected in ["1", "2", "1", "2"] {
      assert_eq!(
        cell_str(&mut f.admin, "SELECT nextval('cyc_seq')")
          .await?
          .as_deref(),
        Some(expected),
        "cyclic sequence must wrap to MINVALUE at MAXVALUE"
      );
    }
    Ok(())
  })
}
