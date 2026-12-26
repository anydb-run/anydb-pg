//! Regression coverage for r8p6: index descriptor decoding separates
//! registrable, non-registrable and corrupt payloads, rejects broken key
//! columns, restores full loads and point refreshes through one validated
//! path, and surfaces failures instead of letting writes skip maintenance.

use std::{error, rc::Rc};

use anydb_base::{ColId, DatabaseId, IndexId, OrgId, TimeoutBudget, TimeoutCeiling, Tso};
use anydb_catalog::{DatabaseMeta, IndexKind, IndexMeta, TableMeta};
use anydb_cdc::InvalidationKey;
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{
  AnyDbConfig, EmbedSqlSession, EngineCtx, PgRoleRecord, RuntimeInvalidation, auth::try_auth_lookup,
};
use anydb_pg_proto::SqlSessionSpi;
use anydb_tenant::TenantMeta;
use hio::MockRuntime;
use hio_sync::AbortSource;
use support::{SimEngine, mock_engine};

use crate::support;

type TestResult = Result<(), Box<dyn error::Error>>;

#[derive(Debug, icode::Encode, icode::Decode)]
enum IndexKindWire {
  Registered(u8),
  NonRegistrable,
}

struct Setup {
  cfg: AnyDbConfig,
  engine: Rc<EngineCtx<ScopedMemKvStore>>,
  session: EmbedSqlSession<ScopedMemKvStore>,
  org: TenantMeta,
  db: DatabaseMeta,
  role: PgRoleRecord,
}

async fn exec(session: &mut EmbedSqlSession<ScopedMemKvStore>, sql: &str) -> Result<(), String> {
  let abort = AbortSource::new();
  session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map(|_| ())
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))
}

async fn setup(sql: &str) -> Result<Setup, String> {
  let cfg = AnyDbConfig::default();
  let engine = Rc::new(mock_engine(&cfg).map_err(|err| err.to_string())?);
  let (org, db, role) = engine
    .seed("r8p6_org", "r8p6_db", "admin", TimeoutCeiling::default())
    .await
    .map_err(|err| format!("seed: {err:?}"))?;
  let identity = try_auth_lookup(org.clone(), db.clone(), role.clone())
    .expect("auth lookup requires non-zero tenant and role ids")
    .identity;
  let mut session = EmbedSqlSession::new(Rc::clone(&engine), identity);
  exec(&mut session, sql).await?;
  Ok(Setup {
    cfg,
    engine,
    session,
    org,
    db,
    role,
  })
}

async fn setup_gin() -> Result<Setup, String> {
  setup(
    "CREATE TABLE docs (id int8 PRIMARY KEY, body text); \
     CREATE INDEX docs_gin ON docs USING gin (to_tsvector('simple', body)); \
     INSERT INTO docs VALUES (1, 'alpha beta');",
  )
  .await
}

async fn setup_hnsw() -> Result<Setup, String> {
  setup(
    "CREATE EXTENSION IF NOT EXISTS vector; \
     CREATE TABLE vecs (id int8 PRIMARY KEY, emb vector(3)); \
     CREATE INDEX vecs_hnsw ON vecs USING hnsw (emb vector_l2_ops); \
     INSERT INTO vecs VALUES (1, '[1,0,0]');",
  )
  .await
}

fn table_meta(
  engine: &EngineCtx<ScopedMemKvStore>,
  org_id: OrgId,
  db_id: DatabaseId,
  name: &str,
) -> Result<TableMeta, String> {
  engine
    .probe()
    .dir
    .borrow()
    .table(org_id, db_id, name)
    .map(|entry| entry.meta.clone())
    .ok_or_else(|| format!("table {name} is not resident"))
}

fn index_mut<'a>(meta: &'a mut TableMeta, name: &str) -> Result<&'a mut IndexMeta, String> {
  meta
    .index_li
    .iter_mut()
    .find(|index| index.name.as_str() == name)
    .ok_or_else(|| format!("index {name} is missing"))
}

async fn rewrite_table(
  setup: &Setup,
  db_id: DatabaseId,
  table: &str,
  mutate: impl FnOnce(&mut TableMeta) -> Result<(), String>,
) -> Result<TableMeta, String> {
  let ts = setup
    .engine
    .probe()
    .tso
    .tso()
    .await
    .map_err(|err| err.to_string())?;
  let table_li = setup
    .engine
    .probe()
    .kv
    .list_table_with_ext_li_at(
      OrgId::new(setup.org.tenant_id),
      db_id,
      Tso::new(ts),
      TimeoutBudget::empty(),
    )
    .await
    .map_err(|err| format!("list: {err:?}"))?;
  let (mut meta, ext, epoch) = table_li
    .into_iter()
    .find(|(meta, ..)| meta.name.as_str() == table)
    .ok_or("persisted table descriptor is missing")?;
  mutate(&mut meta)?;
  meta.table_version = meta.table_version.saturating_add(1);
  setup
    .engine
    .probe()
    .kv
    .put_table_with_ext(&meta, epoch, &ext, TimeoutBudget::empty())
    .await
    .map_err(|err| format!("rewrite: {err:?}"))?;
  Ok(meta)
}

fn fresh_node(setup: &Setup) -> Result<Rc<EngineCtx<ScopedMemKvStore>>, String> {
  setup
    .engine
    .clone_node(&setup.cfg)
    .map(Rc::new)
    .map_err(|err| err.to_string())
}

async fn assert_cold_rejects(setup: &Setup, table: &str, expect: &str) -> Result<(), String> {
  let fresh = fresh_node(setup)?;
  let err = match fresh
    .ensure_db_loaded(
      OrgId::new(setup.org.tenant_id),
      setup.db.db_id,
      TimeoutBudget::empty(),
    )
    .await
  {
    Ok(_) => return Err("corrupt descriptor must be rejected on cold load".into()),
    Err(err) => err.to_string(),
  };
  assert!(
    err.contains(expect),
    "cold reload error {err:?} must contain {expect:?}"
  );
  let dir = fresh.probe().dir.borrow();
  assert!(
    dir
      .table(OrgId::new(setup.org.tenant_id), setup.db.db_id, table)
      .is_none(),
    "a failed cold load must not publish a partial table snapshot"
  );
  Ok(())
}

async fn assert_incremental_rejects(
  setup: &mut Setup,
  table: &str,
  old_version: u64,
  new_version: u64,
  write_sql: &str,
  expect: &str,
) -> Result<(), String> {
  let meta = table_meta(
    &setup.engine,
    OrgId::new(setup.org.tenant_id),
    setup.db.db_id,
    table,
  )?;
  let _ = setup
    .engine
    .apply_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::Table {
        org_id: OrgId::new(setup.org.tenant_id),
        db_id: setup.db.db_id,
        schema_id: meta.schema_id,
        table_id: meta.table_id,
        new_epoch: new_version,
      },
      Tso::new(100),
    ));
  assert!(
    !setup
      .engine
      .db_loaded(OrgId::new(setup.org.tenant_id), setup.db.db_id)
  );
  let err = match setup
    .engine
    .ensure_db_loaded(
      OrgId::new(setup.org.tenant_id),
      setup.db.db_id,
      TimeoutBudget::empty(),
    )
    .await
  {
    Ok(_) => return Err("corrupt descriptor must be rejected on incremental refresh".into()),
    Err(err) => err.to_string(),
  };
  assert!(
    err.contains(expect),
    "incremental reload error {err:?} must contain {expect:?}"
  );
  assert!(
    !setup
      .engine
      .db_loaded(OrgId::new(setup.org.tenant_id), setup.db.db_id)
  );
  let resident = table_meta(
    &setup.engine,
    OrgId::new(setup.org.tenant_id),
    setup.db.db_id,
    table,
  )?;
  assert_eq!(
    resident.table_version, old_version,
    "a failed refresh must not publish a partial table descriptor"
  );
  let write_err = exec(&mut setup.session, write_sql).await;
  assert!(
    write_err.is_err(),
    "a write must fail visibly instead of skipping index maintenance"
  );
  assert!(
    write_err.err().is_some_and(|err| err.contains(expect)),
    "the write failure must report the descriptor corruption"
  );
  Ok(())
}

fn corrupt_gin_raw(raw: &mut Vec<u8>, value: &[u8]) {
  raw.clear();
  raw.extend_from_slice(value);
}

#[test]
fn gin_unknown_tag_and_truncated_payload_are_rejected() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    for (raw, expect) in [
      (b"GIN2\x00".as_slice(), "invalid GIN index kind payload"),
      (b"GIN1".as_slice(), "invalid GIN index kind payload"),
    ] {
      let mut setup = setup_gin().await?;
      let old_version = table_meta(
        &setup.engine,
        OrgId::new(setup.org.tenant_id),
        setup.db.db_id,
        "docs",
      )?
      .table_version;
      let new_meta = rewrite_table(&setup, setup.db.db_id, "docs", |meta| {
        let index = index_mut(meta, "docs_gin")?;
        if let IndexKind::Gin { raw: value } = &mut index.kind {
          corrupt_gin_raw(value, raw);
        }
        Ok(())
      })
      .await?;
      assert_cold_rejects(&setup, "docs", expect).await?;
      assert_incremental_rejects(
        &mut setup,
        "docs",
        old_version,
        new_meta.table_version,
        "INSERT INTO docs VALUES (2, 'gamma')",
        expect,
      )
      .await?;
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn hnsw_invalid_metric_and_truncated_payload_are_rejected() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let invalid_metric = icode::encode(&IndexKindWire::Registered(0x7f));
    let mut truncated = icode::encode(&IndexKindWire::Registered(0));
    truncated.pop();
    for (raw, expect) in [
      (invalid_metric.as_slice(), "invalid HNSW metric tag"),
      (truncated.as_slice(), "invalid HNSW index kind payload"),
    ] {
      let mut setup = setup_hnsw().await?;
      let old_version = table_meta(
        &setup.engine,
        OrgId::new(setup.org.tenant_id),
        setup.db.db_id,
        "vecs",
      )?
      .table_version;
      let new_meta = rewrite_table(&setup, setup.db.db_id, "vecs", |meta| {
        let index = index_mut(meta, "vecs_hnsw")?;
        if let IndexKind::Hnsw { raw: value } = &mut index.kind {
          corrupt_gin_raw(value, raw);
        }
        Ok(())
      })
      .await?;
      assert_cold_rejects(&setup, "vecs", expect).await?;
      assert_incremental_rejects(
        &mut setup,
        "vecs",
        old_version,
        new_meta.table_version,
        "INSERT INTO vecs VALUES (2, '[0,1,0]')",
        expect,
      )
      .await?;
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn missing_or_invalid_required_key_columns_are_rejected() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut setup = setup_gin().await?;
    let old_version = table_meta(
      &setup.engine,
      OrgId::new(setup.org.tenant_id),
      setup.db.db_id,
      "docs",
    )?
    .table_version;
    let new_meta = rewrite_table(&setup, setup.db.db_id, "docs", |meta| {
      index_mut(meta, "docs_gin")?.key_col_li.clear();
      Ok(())
    })
    .await?;
    let expect = "GIN index descriptor is missing its key column";
    assert_cold_rejects(&setup, "docs", expect).await?;
    assert_incremental_rejects(
      &mut setup,
      "docs",
      old_version,
      new_meta.table_version,
      "INSERT INTO docs VALUES (2, 'gamma')",
      expect,
    )
    .await?;

    let mut setup = setup_hnsw().await?;
    let old_version = table_meta(
      &setup.engine,
      OrgId::new(setup.org.tenant_id),
      setup.db.db_id,
      "vecs",
    )?
    .table_version;
    let new_meta = rewrite_table(&setup, setup.db.db_id, "vecs", |meta| {
      index_mut(meta, "vecs_hnsw")?.key_col_li = vec![ColId::new(99)];
      Ok(())
    })
    .await?;
    let expect = "HNSW index descriptor references a missing key column";
    assert_cold_rejects(&setup, "vecs", expect).await?;
    assert_incremental_rejects(
      &mut setup,
      "vecs",
      old_version,
      new_meta.table_version,
      "INSERT INTO vecs VALUES (2, '[0,1,0]')",
      expect,
    )
    .await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn registration_failure_does_not_publish_partial_snapshot() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut setup = setup_gin().await?;
    let old_version = table_meta(
      &setup.engine,
      OrgId::new(setup.org.tenant_id),
      setup.db.db_id,
      "docs",
    )?
    .table_version;
    let new_meta = rewrite_table(&setup, setup.db.db_id, "docs", |meta| {
      index_mut(meta, "docs_gin")?.index_id = IndexId::new(u64::MAX);
      Ok(())
    })
    .await?;
    let expect = "failed to restore GIN index";
    assert_cold_rejects(&setup, "docs", expect).await?;
    assert_incremental_rejects(
      &mut setup,
      "docs",
      old_version,
      new_meta.table_version,
      "INSERT INTO docs VALUES (2, 'gamma')",
      expect,
    )
    .await?;

    let mut setup = setup_hnsw().await?;
    let old_version = table_meta(
      &setup.engine,
      OrgId::new(setup.org.tenant_id),
      setup.db.db_id,
      "vecs",
    )?
    .table_version;
    let new_meta = rewrite_table(&setup, setup.db.db_id, "vecs", |meta| {
      index_mut(meta, "vecs_hnsw")?.index_id = IndexId::new(u64::MAX);
      Ok(())
    })
    .await?;
    let expect = "failed to restore HNSW index";
    assert_cold_rejects(&setup, "vecs", expect).await?;
    assert_incremental_rejects(
      &mut setup,
      "vecs",
      old_version,
      new_meta.table_version,
      "INSERT INTO vecs VALUES (2, '[0,1,0]')",
      expect,
    )
    .await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn valid_child_non_registrable_and_sibling_scope_survive_reload() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let setup = setup(
      "CREATE EXTENSION IF NOT EXISTS vector; \
       CREATE TABLE payload_docs (id int8 PRIMARY KEY, payload jsonb); \
       CREATE INDEX payload_docs_gin ON payload_docs USING gin (payload); \
       CREATE TABLE pgin (id int8, body text) PARTITION BY RANGE (id); \
       CREATE TABLE pgin_p1 PARTITION OF pgin FOR VALUES FROM (0) TO (100); \
       CREATE INDEX pgin_gin ON pgin USING gin (to_tsvector('simple', body)); \
       CREATE TABLE phnsw (id int8, emb vector(3)) PARTITION BY RANGE (id); \
       CREATE TABLE phnsw_p1 PARTITION OF phnsw FOR VALUES FROM (0) TO (100); \
       CREATE INDEX phnsw_hnsw ON phnsw USING hnsw (emb vector_l2_ops);",
    )
    .await?;
    let org_id = OrgId::new(setup.org.tenant_id);
    let db_id = setup.db.db_id;
    let payload_id = table_meta(&setup.engine, org_id, db_id, "payload_docs")?
      .table_id
      .get();
    let pgin_id = table_meta(&setup.engine, org_id, db_id, "pgin")?
      .table_id
      .get();
    let pgin_child_id = table_meta(&setup.engine, org_id, db_id, "pgin_p1")?
      .table_id
      .get();
    let phnsw_id = table_meta(&setup.engine, org_id, db_id, "phnsw")?
      .table_id
      .get();
    let phnsw_child_id = table_meta(&setup.engine, org_id, db_id, "phnsw_p1")?
      .table_id
      .get();

    // A sibling database owns a valid registrable GIN definition.
    let other = setup
      .engine
      .create_database_budget(
        org_id,
        "r8p6_other",
        setup.role.role_id,
        TimeoutBudget::empty(),
      )
      .await
      .map_err(|err| format!("create db: {err:?}"))?;
    let other_auth = try_auth_lookup(setup.org.clone(), other.clone(), setup.role.clone())
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    let mut other_session = EmbedSqlSession::new(Rc::clone(&setup.engine), other_auth);
    exec(
      &mut other_session,
      "CREATE TABLE docs (id int8 PRIMARY KEY, body text); \
       CREATE INDEX docs_gin ON docs USING gin (to_tsvector('simple', body)); \
       INSERT INTO docs VALUES (1, 'alpha beta');",
    )
    .await?;
    let other_table_id = table_meta(&setup.engine, org_id, other.db_id, "docs")?
      .table_id
      .get();

    let fresh = fresh_node(&setup)?;
    fresh
      .ensure_db_loaded(org_id, db_id, TimeoutBudget::empty())
      .await
      .map_err(|err| format!("valid reload: {err:?}"))?;
    assert!(fresh.tier2.has_gin(pgin_id));
    assert!(!fresh.tier2.has_gin(pgin_child_id));
    assert!(!fresh.tier2.has_gin(payload_id));
    assert!(fresh.tier2.has_hnsw(phnsw_id));
    assert!(!fresh.tier2.has_hnsw(phnsw_child_id));
    assert!(
      fresh
        .probe()
        .dir
        .borrow()
        .table(org_id, db_id, "payload_docs")
        .is_some()
    );

    // Corrupting one database must not break the sibling database's scope.
    rewrite_table(&setup, db_id, "payload_docs", |meta| {
      let index = index_mut(meta, "payload_docs_gin")?;
      if let IndexKind::Gin { raw } = &mut index.kind {
        corrupt_gin_raw(raw, b"GIN9");
      }
      Ok(())
    })
    .await?;
    let fresh = fresh_node(&setup)?;
    fresh
      .ensure_db_loaded(org_id, other.db_id, TimeoutBudget::empty())
      .await
      .map_err(|err| format!("sibling reload: {err:?}"))?;
    assert!(fresh.tier2.has_gin(other_table_id));
    let err = match fresh
      .ensure_db_loaded(org_id, db_id, TimeoutBudget::empty())
      .await
    {
      Ok(_) => return Err("corrupt scope must be rejected".into()),
      Err(err) => err.to_string(),
    };
    assert!(
      err.contains("invalid GIN index kind payload"),
      "unexpected scope error: {err}"
    );
    assert!(fresh.tier2.has_gin(other_table_id));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
