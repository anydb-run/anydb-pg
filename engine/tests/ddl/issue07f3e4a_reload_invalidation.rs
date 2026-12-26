//! Reload invalidation is scoped per sequence and survives plugin failures.

use std::rc::Rc;

use anydb_autoid::AutoIdKey;
use anydb_base::{DatabaseId, OrgId, SchemaId, TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, auth::try_auth_lookup};
use anydb_plugin_core::PluginSet;
use anydb_spi_plugin::{PgPlugin, PluginManifest};
use hio::MockRuntime;
use pl_sql::exec_all;
use support::SimEngine;

use crate::{execute as pl_sql, support};

type TestResult = Result<(), String>;

/// A pure-Rust extension installed before the reload.
#[derive(Clone)]
struct FaultPlugin;

impl PgPlugin for FaultPlugin {
  fn manifest(&self) -> &PluginManifest {
    static MANIFEST: PluginManifest =
      PluginManifest::static_simple("fault_ext", "1.0", "fault injection extension");
    &MANIFEST
  }

  fn invoke_scalar<H: anydb_spi_plugin::PluginHost + ?Sized>(
    &self,
    _name: &str,
    _arg_li: &[anydb_spi_type::Datum<'_>],
    _host: &mut H,
  ) -> anydb_spi_plugin::PluginResult<anydb_spi_type::OwnedDatum> {
    Ok(anydb_spi_type::OwnedDatum::Null)
  }

  fn invoke_set<H: anydb_spi_plugin::PluginHost + ?Sized>(
    &self,
    _name: &str,
    _arg_li: &[anydb_spi_type::Datum<'_>],
    _host: &mut H,
    _out: &mut anydb_spi_plugin::PluginSetBuf,
  ) -> anydb_spi_plugin::PluginResult<()> {
    Ok(())
  }
}

/// A second extension added remotely so the reload must install it.
#[derive(Clone)]
struct FaultPlugin2;

impl PgPlugin for FaultPlugin2 {
  fn manifest(&self) -> &PluginManifest {
    static MANIFEST: PluginManifest =
      PluginManifest::static_simple("fault_ext2", "1.0", "remote fault injection extension");
    &MANIFEST
  }

  fn invoke_scalar<H: anydb_spi_plugin::PluginHost + ?Sized>(
    &self,
    _name: &str,
    _arg_li: &[anydb_spi_type::Datum<'_>],
    _host: &mut H,
  ) -> anydb_spi_plugin::PluginResult<anydb_spi_type::OwnedDatum> {
    Ok(anydb_spi_type::OwnedDatum::Null)
  }

  fn invoke_set<H: anydb_spi_plugin::PluginHost + ?Sized>(
    &self,
    _name: &str,
    _arg_li: &[anydb_spi_type::Datum<'_>],
    _host: &mut H,
    _out: &mut anydb_spi_plugin::PluginSetBuf,
  ) -> anydb_spi_plugin::PluginResult<()> {
    Ok(())
  }
}

fn fault_set() -> PluginSet {
  PluginSet::new()
    .with_plugin(FaultPlugin)
    .with_plugin(FaultPlugin2)
}

fn independent_key(
  engine: &EngineCtx<ScopedMemKvStore>,
  org_id: OrgId,
  db_id: DatabaseId,
  name: &str,
) -> Result<AutoIdKey, String> {
  let pg_oid = engine
    .probe()
    .dir
    .borrow()
    .sequence_in(org_id, db_id, SchemaId::new(1), name)
    .ok_or_else(|| format!("sequence {name} is not resident"))?
    .meta
    .pg_oid
    .get();
  Ok(AutoIdKey::column(org_id.get(), db_id.get(), 0, pg_oid))
}

#[test]
fn one_changed_sequence_keeps_the_other_window() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let node_a = Rc::new(support::mock_engine(&cfg).map_err(|e| e.to_string())?);
    let (org, db, role) = node_a
      .seed(
        "rev07f3e4a_scope",
        "main_db",
        "admin",
        TimeoutCeiling::default(),
      )
      .await
      .map_err(|e| e.to_string())?;
    let db_id = db.db_id;
    let mut sess_a = EmbedSqlSession::new(
      Rc::clone(&node_a),
      try_auth_lookup(org.clone(), db.clone(), role.clone())
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    exec_all(
      &mut sess_a,
      "CREATE SEQUENCE a_seq; CREATE SEQUENCE b_seq;\
       SELECT nextval('a_seq'); SELECT nextval('b_seq');",
    )
    .await?;
    let a_key = independent_key(&node_a, OrgId::new(org.tenant_id), db_id, "a_seq")?;
    let b_key = independent_key(&node_a, OrgId::new(org.tenant_id), db_id, "b_seq")?;
    assert!(node_a.probe().auto_id.0.slot_of(a_key).is_some());
    assert!(node_a.probe().auto_id.0.slot_of(b_key).is_some());
    let b_last = node_a.probe().sequence.borrow().last_val(
      OrgId::new(org.tenant_id),
      db_id,
      SchemaId::new(1),
      "b_seq",
    );
    assert!(b_last.is_some());

    // A sibling core alters only `a_seq`; the local core still holds the old
    // spec and both cached windows.
    let node_b = Rc::new(node_a.clone_core(&cfg).map_err(|e| e.to_string())?);
    let mut sess_b = EmbedSqlSession::new(
      node_b,
      try_auth_lookup(org.clone(), db.clone(), role.clone())
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    exec_all(&mut sess_b, "ALTER SEQUENCE a_seq INCREMENT BY 5").await?;

    node_a.mark_db_stale(OrgId::new(org.tenant_id), db_id, 0, None);
    node_a
      .ensure_db_loaded(OrgId::new(org.tenant_id), db_id, TimeoutBudget::empty())
      .await
      .map_err(|e| e.to_string())?;

    assert!(
      node_a.probe().auto_id.0.slot_of(a_key).is_none(),
      "the changed sequence window must be dropped"
    );
    assert!(
      node_a.probe().auto_id.0.slot_of(b_key).is_some(),
      "an unchanged sequence window must survive the reload"
    );
    assert_eq!(
      node_a.probe().sequence.borrow().last_val(
        OrgId::new(org.tenant_id),
        db_id,
        SchemaId::new(1),
        "a_seq"
      ),
      None,
      "the changed sequence local cursor must be dropped"
    );
    assert_eq!(
      node_a.probe().sequence.borrow().last_val(
        OrgId::new(org.tenant_id),
        db_id,
        SchemaId::new(1),
        "b_seq"
      ),
      b_last,
      "an unchanged sequence local cursor must survive the reload"
    );
    Ok(())
  })
}

#[test]
fn failed_plugin_restore_still_invalidates_changed_sequence() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let node_a = Rc::new(support::mock_engine(&cfg).map_err(|e| e.to_string())?);
    node_a
      .apply_plugin_set(&fault_set())
      .map_err(|e| e.to_string())?;
    let (org, db, role) = node_a
      .seed(
        "rev07f3e4a_fault",
        "main_db",
        "admin",
        TimeoutCeiling::default(),
      )
      .await
      .map_err(|e| e.to_string())?;
    let db_id = db.db_id;
    let mut sess_a = EmbedSqlSession::new(
      Rc::clone(&node_a),
      try_auth_lookup(org.clone(), db.clone(), role.clone())
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    exec_all(
      &mut sess_a,
      "CREATE EXTENSION fault_ext;\
       CREATE SEQUENCE fault_seq;\
       SELECT nextval('fault_seq');",
    )
    .await?;
    let key = independent_key(&node_a, OrgId::new(org.tenant_id), db_id, "fault_seq")?;
    assert!(node_a.probe().auto_id.0.slot_of(key).is_some());
    assert!(
      node_a
        .probe()
        .sequence
        .borrow()
        .last_val(
          OrgId::new(org.tenant_id),
          db_id,
          SchemaId::new(1),
          "fault_seq"
        )
        .is_some()
    );

    let node_b = Rc::new(node_a.clone_core(&cfg).map_err(|e| e.to_string())?);
    node_b
      .apply_plugin_set(&fault_set())
      .map_err(|e| e.to_string())?;
    let mut sess_b = EmbedSqlSession::new(
      Rc::clone(&node_b),
      try_auth_lookup(org.clone(), db.clone(), role.clone())
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    // A remote core adds an extension this core never installed, so the reload
    // must install it before it can finish.
    exec_all(
      &mut sess_b,
      "CREATE EXTENSION fault_ext2; ALTER SEQUENCE fault_seq INCREMENT BY 7;",
    )
    .await?;

    // Exhaust the extension OID space so the plugin restore fails after the
    // directory snapshot has already been swapped.
    node_a
      .probe()
      .plugin_reg
      .borrow_mut()
      .set_next_oid(u32::MAX);
    node_a.mark_db_stale(OrgId::new(org.tenant_id), db_id, 0, None);
    let reload = node_a
      .ensure_db_loaded(OrgId::new(org.tenant_id), db_id, TimeoutBudget::empty())
      .await;
    assert!(reload.is_err(), "the injected plugin restore must fail");

    assert!(
      node_a.probe().auto_id.0.slot_of(key).is_none(),
      "a failed plugin restore must not keep the stale sequence window"
    );
    assert_eq!(
      node_a.probe().sequence.borrow().last_val(
        OrgId::new(org.tenant_id),
        db_id,
        SchemaId::new(1),
        "fault_seq"
      ),
      None,
      "a failed plugin restore must not keep the stale local cursor"
    );
    Ok(())
  })
}
