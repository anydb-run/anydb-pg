//! r9p12b regression: legacy catalog payloads are rejected, table descriptor
//! decode failures abort the update, and renames remove stale name keys.

use std::io::Error;

use anydb_base::OrgId;
#[path = "support/mod.rs"]
mod support;

use std::{error, rc::Rc};

use anydb_base::{RoleId, SchemaId, TimeoutBudget, TimeoutCeiling};
use anydb_catalog::{
  CatalogNameKind, MetaKind, MetaObject, TableExt, TableMeta, meta_name_key, meta_object_key,
  obj_key,
};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{
  AnyDbConfig, EmbedSqlSession, EngineCtx, Error as EngineError, auth::try_auth_lookup,
  engine::DEFAULT_SCHEMA_ID,
};
use anydb_pg_proto::SqlSessionSpi;
use hio::MockRuntime;
use hio_sync::AbortSource;
use support::{SimEngine, mock_engine};

type TestResult = Result<(), Box<dyn error::Error>>;

fn boxed(message: impl Into<String>) -> Box<dyn error::Error> {
  Box::new(Error::other(message.into()))
}

fn put_str(w: &mut Vec<u8>, s: &str) -> Result<(), Box<dyn error::Error>> {
  let len = u32::try_from(s.len()).map_err(|_| boxed("string too long"))?;
  w.extend_from_slice(&len.to_be_bytes());
  w.extend_from_slice(s.as_bytes());
  Ok(())
}

async fn exec(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  text: &str,
) -> Result<(), Box<dyn error::Error>> {
  let abort = AbortSource::new();
  session
    .execute_simple(text, TimeoutBudget::empty(), &abort.token())
    .await
    .map(|_| ())
    .map_err(|diag| boxed(format!("{} ({})", diag.message, diag.sqlstate)))
}

struct ExtensionSpec<'a> {
  schema_id: SchemaId,
  object_id: u64,
  name: &'a str,
  payload: Vec<u8>,
}

async fn put_extension(
  engine: &EngineCtx<ScopedMemKvStore>,
  org_id: anydb_base::OrgId,
  db_id: anydb_base::DatabaseId,
  spec: ExtensionSpec<'_>,
) -> Result<(), Box<dyn error::Error>> {
  let key = meta_object_key(
    MetaKind::Extension.table_id(),
    org_id.get(),
    db_id.get(),
    spec.schema_id.get(),
    spec.object_id,
  );
  let obj = MetaObject {
    org_id,
    db_id,
    schema_id: spec.schema_id,
    object_id: spec.object_id,
    name: spec.name.into(),
    pg_oid: 0,
    version: 0,
    payload: spec.payload,
  };
  engine
    .probe()
    .kv
    .put_raw(&key, &obj.encode()?, TimeoutBudget::empty())
    .await?;
  Ok(())
}

fn legacy_table_acl_v1(table_id: u64, role_id: u64, bits: u16) -> Vec<u8> {
  let mut payload = Vec::with_capacity(26);
  payload.push(1);
  payload.push(4);
  payload.extend_from_slice(&table_id.to_be_bytes());
  payload.extend_from_slice(&1_u32.to_be_bytes());
  payload.extend_from_slice(&role_id.to_be_bytes());
  payload.extend_from_slice(&u32::from(bits).to_be_bytes());
  payload
}

#[test]
fn r9p12b_legacy_catalog_payloads_are_rejected() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let budget = TimeoutBudget::empty();

    // Legacy v1 table ACL tag is no longer decodable.
    {
      let cfg = AnyDbConfig::default();
      let engine = Rc::new(mock_engine(&cfg)?);
      let (org, db, role) = engine
        .seed(
          "r9p12b_acl_org",
          "r9p12b_acl_db",
          "r9p12b_admin",
          TimeoutCeiling::default(),
        )
        .await?;
      let auth = try_auth_lookup(org.clone(), db.clone(), role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity;
      let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
      exec(
        &mut session,
        "CREATE TABLE legacy_acl (id int8 PRIMARY KEY)",
      )
      .await?;
      let table_id = engine
        .probe()
        .dir
        .borrow()
        .table(OrgId::new(org.tenant_id), db.db_id, "legacy_acl")
        .ok_or_else(|| boxed("missing legacy_acl"))?
        .meta
        .table_id;
      let payload = legacy_table_acl_v1(table_id.get(), RoleId::new(1).get(), 1);
      put_extension(
        &engine,
        OrgId::new(org.tenant_id),
        db.db_id,
        ExtensionSpec {
          schema_id: SchemaId::new(0),
          object_id: table_id.get(),
          name: "acl:legacy",
          payload,
        },
      )
      .await?;
      let node = Rc::new(engine.clone_core(&cfg)?);
      node.mark_db_stale(OrgId::new(org.tenant_id), db.db_id, 0, None);
      let err = node
        .ensure_db_loaded(OrgId::new(org.tenant_id), db.db_id, budget)
        .await
        .expect_err("legacy v1 table ACL payload must be rejected");
      assert!(
        matches!(
          err,
          EngineError::Config(ref msg) if msg.contains("corrupt extension payload")
        ),
        "expected Config error for legacy v1 ACL, got {err:?}"
      );
    }

    // Table extension payload missing the trailing temporary-owner field.
    {
      let cfg = AnyDbConfig::default();
      let engine = Rc::new(mock_engine(&cfg)?);
      let (org, db, role) = engine
        .seed(
          "r9p12b_tail_org",
          "r9p12b_tail_db",
          "r9p12b_admin",
          TimeoutCeiling::default(),
        )
        .await?;
      let auth = try_auth_lookup(org.clone(), db.clone(), role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity;
      let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
      exec(
        &mut session,
        "CREATE TABLE legacy_tail (id int8 GENERATED ALWAYS AS IDENTITY PRIMARY KEY, v int4)",
      )
      .await?;
      let table_id = engine
        .probe()
        .dir
        .borrow()
        .table(OrgId::new(org.tenant_id), db.db_id, "legacy_tail")
        .ok_or_else(|| boxed("missing legacy_tail"))?
        .meta
        .table_id;
      let raw_key = obj_key(
        org.tenant_id,
        db.db_id.get(),
        DEFAULT_SCHEMA_ID.get(),
        table_id.get(),
      );
      let raw = engine
        .probe()
        .kv
        .get_raw(&raw_key, budget)
        .await?
        .ok_or_else(|| boxed("missing persisted table row"))?;
      let (meta, mut ext_li, epoch) = TableMeta::decode_with_ext_epoch(&raw)?;
      let mut trimmed = false;
      for ext in &mut ext_li.ext_li {
        if let TableExt::Pg(pg) = ext {
          pg.reloption_raw.pop();
          trimmed = true;
        }
      }
      assert!(trimmed, "identity table must persist a Pg extension");
      let mutated = meta.encode_with_ext(epoch, &ext_li)?;
      engine
        .probe()
        .kv
        .put_raw(&raw_key, &mutated, budget)
        .await?;
      let node = Rc::new(engine.clone_core(&cfg)?);
      node.mark_db_stale(OrgId::new(org.tenant_id), db.db_id, 0, None);
      let err = node
        .ensure_db_loaded(OrgId::new(org.tenant_id), db.db_id, budget)
        .await
        .expect_err("table extension without its trailing field must be rejected");
      assert!(
        matches!(
          err,
          EngineError::Config(ref msg) if msg.contains("corrupt table extension payload")
        ),
        "expected Config error for truncated table extension, got {err:?}"
      );
    }

    // Stored routine payload missing the owner option tag.
    {
      let cfg = AnyDbConfig::default();
      let engine = Rc::new(mock_engine(&cfg)?);
      let (org, db, _) = engine
        .seed(
          "r9p12b_routine_org",
          "r9p12b_routine_db",
          "r9p12b_admin",
          TimeoutCeiling::default(),
        )
        .await?;
      let mut payload = vec![1_u8, 3_u8];
      put_str(&mut payload, "SELECT 1")?;
      put_extension(
        &engine,
        OrgId::new(org.tenant_id),
        db.db_id,
        ExtensionSpec {
          schema_id: DEFAULT_SCHEMA_ID,
          object_id: 990_001,
          name: "legacy_routine",
          payload,
        },
      )
      .await?;
      let node = Rc::new(engine.clone_core(&cfg)?);
      node.mark_db_stale(OrgId::new(org.tenant_id), db.db_id, 0, None);
      let err = node
        .ensure_db_loaded(OrgId::new(org.tenant_id), db.db_id, budget)
        .await
        .expect_err("routine payload without an owner tag must be rejected");
      assert!(
        matches!(
          err,
          EngineError::Config(ref msg) if msg.contains("corrupt extension payload")
        ),
        "expected Config error for legacy routine payload, got {err:?}"
      );
    }

    // Stored role-default payload missing the trailing database option.
    {
      let cfg = AnyDbConfig::default();
      let engine = Rc::new(mock_engine(&cfg)?);
      let (org, db, _) = engine
        .seed(
          "r9p12b_role_org",
          "r9p12b_role_db",
          "r9p12b_admin",
          TimeoutCeiling::default(),
        )
        .await?;
      let mut payload = vec![1_u8, 6_u8];
      payload.extend_from_slice(&RoleId::new(1).get().to_be_bytes());
      payload.extend_from_slice(&RoleId::new(2).get().to_be_bytes());
      put_str(&mut payload, "alice")?;
      put_extension(
        &engine,
        OrgId::new(org.tenant_id),
        db.db_id,
        ExtensionSpec {
          schema_id: DEFAULT_SCHEMA_ID,
          object_id: 990_002,
          name: "legacy_role_default",
          payload,
        },
      )
      .await?;
      let node = Rc::new(engine.clone_core(&cfg)?);
      node.mark_db_stale(OrgId::new(org.tenant_id), db.db_id, 0, None);
      let err = node
        .ensure_db_loaded(OrgId::new(org.tenant_id), db.db_id, budget)
        .await
        .expect_err("role-default payload without its trailing option must be rejected");
      assert!(
        matches!(
          err,
          EngineError::Config(ref msg) if msg.contains("corrupt extension payload")
        ),
        "expected Config error for legacy role-default payload, got {err:?}"
      );
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r9p12b_rename_preserves_quoted_case_and_deletes_stale_name_key() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(mock_engine(&cfg)?);
    let (org, db, role) = engine
      .seed(
        "r9p12b_rename_org",
        "r9p12b_rename_db",
        "r9p12b_admin",
        TimeoutCeiling::default(),
      )
      .await?;
    let auth = try_auth_lookup(org.clone(), db.clone(), role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
    exec(&mut session, "CREATE TABLE \"Foo\" (id int8 PRIMARY KEY)").await?;
    let table_id = engine
      .probe()
      .dir
      .borrow()
      .table_in(
        OrgId::new(org.tenant_id),
        db.db_id,
        DEFAULT_SCHEMA_ID,
        "Foo",
      )
      .ok_or_else(|| boxed("missing Foo"))?
      .meta
      .table_id;

    exec(&mut session, "ALTER TABLE \"Foo\" RENAME TO \"foo\"").await?;
    let foo_key = meta_name_key(
      org.tenant_id,
      db.db_id.get(),
      DEFAULT_SCHEMA_ID.get(),
      CatalogNameKind::Table,
      "Foo",
    );
    let lower_key = meta_name_key(
      org.tenant_id,
      db.db_id.get(),
      DEFAULT_SCHEMA_ID.get(),
      CatalogNameKind::Table,
      "foo",
    );
    assert_ne!(foo_key, lower_key);
    assert!(
      engine
        .probe()
        .kv
        .get_raw(&foo_key, TimeoutBudget::empty())
        .await?
        .is_none(),
      "old case-sensitive name key must be deleted on rename"
    );
    let stored = engine
      .probe()
      .kv
      .get_raw(&lower_key, TimeoutBudget::empty())
      .await?
      .ok_or_else(|| boxed("missing lowercased name key"))?;
    assert_eq!(stored, table_id.get().to_be_bytes());
    assert!(
      engine
        .probe()
        .dir
        .borrow()
        .table_in(
          OrgId::new(org.tenant_id),
          db.db_id,
          DEFAULT_SCHEMA_ID,
          "foo"
        )
        .is_some(),
      "quoted lowercase table must resolve after rename"
    );

    // A rename that changes the normalized name key removes the old key.
    exec(&mut session, "ALTER TABLE \"foo\" RENAME TO \"Bar\"").await?;
    let old_key = meta_name_key(
      org.tenant_id,
      db.db_id.get(),
      DEFAULT_SCHEMA_ID.get(),
      CatalogNameKind::Table,
      "foo",
    );
    let new_key = meta_name_key(
      org.tenant_id,
      db.db_id.get(),
      DEFAULT_SCHEMA_ID.get(),
      CatalogNameKind::Table,
      "Bar",
    );
    assert_ne!(old_key, new_key);
    assert!(
      engine
        .probe()
        .kv
        .get_raw(&old_key, TimeoutBudget::empty())
        .await?
        .is_none(),
      "stale name key must be deleted on rename"
    );
    let stored = engine
      .probe()
      .kv
      .get_raw(&new_key, TimeoutBudget::empty())
      .await?
      .ok_or_else(|| boxed("missing new name key"))?;
    assert_eq!(stored, table_id.get().to_be_bytes());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r9p12b_rename_rejects_corrupt_old_descriptor() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(mock_engine(&cfg)?);
    let (org, db, role) = engine
      .seed(
        "r9p12b_corrupt_org",
        "r9p12b_corrupt_db",
        "r9p12b_admin",
        TimeoutCeiling::default(),
      )
      .await?;
    let auth = try_auth_lookup(org.clone(), db.clone(), role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
    exec(&mut session, "CREATE TABLE corrupt_t (id int8 PRIMARY KEY)").await?;
    let table_id = engine
      .probe()
      .dir
      .borrow()
      .table_in(
        OrgId::new(org.tenant_id),
        db.db_id,
        DEFAULT_SCHEMA_ID,
        "corrupt_t",
      )
      .ok_or_else(|| boxed("missing corrupt_t"))?
      .meta
      .table_id;
    let raw_key = obj_key(
      org.tenant_id,
      db.db_id.get(),
      DEFAULT_SCHEMA_ID.get(),
      table_id.get(),
    );
    let raw = engine
      .probe()
      .kv
      .get_raw(&raw_key, TimeoutBudget::empty())
      .await?
      .ok_or_else(|| boxed("missing persisted table row"))?;
    // Keep the fixed header intact so only the descriptor body fails to decode.
    let corrupt = raw[..16].to_vec();
    engine
      .probe()
      .kv
      .put_raw(&raw_key, &corrupt, TimeoutBudget::empty())
      .await?;
    let err = exec(
      &mut session,
      "ALTER TABLE corrupt_t RENAME TO corrupt_t_new",
    )
    .await
    .expect_err("a corrupt old descriptor must abort the rename");
    assert!(
      err.to_string().contains("(XX000)"),
      "expected SQLSTATE XX000 on corrupt descriptor rename, got: {err}"
    );
    let old_key = meta_name_key(
      org.tenant_id,
      db.db_id.get(),
      DEFAULT_SCHEMA_ID.get(),
      CatalogNameKind::Table,
      "corrupt_t",
    );
    let new_key = meta_name_key(
      org.tenant_id,
      db.db_id.get(),
      DEFAULT_SCHEMA_ID.get(),
      CatalogNameKind::Table,
      "corrupt_t_new",
    );
    assert!(
      engine
        .probe()
        .kv
        .get_raw(&old_key, TimeoutBudget::empty())
        .await?
        .is_some(),
      "failed rename must keep the old name key"
    );
    assert!(
      engine
        .probe()
        .kv
        .get_raw(&new_key, TimeoutBudget::empty())
        .await?
        .is_none(),
      "failed rename must not write the new name key"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
