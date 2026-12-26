//! `DROP ORG` reclaims organization-scoped admin control-plane tables.

#[path = "support/mod.rs"]
mod support;

use std::{error, rc::Rc};

use anydb_base::{OrgId, TimeoutBudget, TimeoutCeiling};
use anydb_pg_engine::{
  AnyDbConfig, EmbedSqlSession,
  auth::try_auth_lookup,
  database_ext::{DatabaseExtRow, DatabaseExtRowKey},
};
use anydb_pg_proto::SqlSessionSpi;
use anydb_rel_sys::{PrincipalRow, PrincipalRowKey};
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_type::{DatabaseId, SchemaId, TenantId};
use hio::MockRuntime;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn error::Error>>;

fn budget() -> TimeoutBudget {
  TimeoutBudget::empty()
}

fn diag(error: Box<anydb_base::PgDiag>) -> String {
  format!("{} ({})", error.message, error.sqlstate)
}

#[test]
fn drop_org_clears_frozen_admin_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg)?);
    let (admin_org, admin_db, admin_role) = engine
      .seed("org_admin", "admin_db", "admin", TimeoutCeiling::default())
      .await?;
    let (victim, _victim_db, victim_role) = engine
      .seed(
        "org_victim",
        "victim_db",
        "victim",
        TimeoutCeiling::default(),
      )
      .await?;
    let victim_tid = TenantId::new(victim.tenant_id).ok_or("zero tenant")?;
    let key = PrincipalRowKey {
      tenant_id: victim.tenant_id,
      principal_id: victim_role.role_id.get(),
    };
    {
      let mut txn = engine
        .rel_catalog()
        .begin(
          victim_tid,
          DatabaseId::new(0),
          SchemaId::new(0),
          PrincipalRow::TABLE,
        )
        .await?;
      let mut row = PrincipalRow::get(&txn, &key)
        .await?
        .ok_or("victim principal")?;
      row.frozen = true;
      PrincipalRow::put(&mut txn, &row).await?;
      txn.commit().await?;
    }

    let mut session = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(admin_org, admin_db, admin_role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    session
      .execute_simple(
        "DROP ORG org_victim;",
        budget(),
        &AbortSource::new().token(),
      )
      .await
      .map_err(diag)?;

    let txn = engine
      .rel_catalog()
      .begin(
        victim_tid,
        DatabaseId::new(0),
        SchemaId::new(0),
        PrincipalRow::TABLE,
      )
      .await?;
    assert_eq!(PrincipalRow::get(&txn, &key).await?, None);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn drop_database_clears_database_ext_and_drop_org_completes_over_64_children() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg)?);
    let (admin_org, admin_db, admin_role) = engine
      .seed("org_root", "admin_db", "admin", TimeoutCeiling::default())
      .await?;
    let (victim, _victim_db, _victim_role) = engine
      .seed("org_deep", "victim_db", "victim", TimeoutCeiling::default())
      .await?;

    let mut admin_sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(admin_org.clone(), admin_db, admin_role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    admin_sess
      .execute_simple(
        "CREATE DATABASE ext_drop_db;",
        budget(),
        &AbortSource::new().token(),
      )
      .await
      .map_err(diag)?;
    let ext_db = engine
      .probe()
      .kv
      .list_database_li(OrgId::new(admin_org.tenant_id), budget())
      .await?
      .into_iter()
      .find(|db| db.name.as_str() == "ext_drop_db")
      .ok_or("ext_drop_db")?;
    let admin_tid = TenantId::new(admin_org.tenant_id).ok_or("zero admin tenant")?;
    {
      let mut rel_txn = engine
        .rel_catalog()
        .begin(
          admin_tid,
          DatabaseId::new(0),
          SchemaId::new(0),
          DatabaseExtRow::TABLE,
        )
        .await?;
      DatabaseExtRow::put(
        &mut rel_txn,
        &DatabaseExtRow {
          database_id: ext_db.db_id.get(),
          tenant_id: admin_org.tenant_id,
          owner_id: ext_db.owner_role_id.get(),
          collation: String::from("C"),
          ctype: String::from("C"),
          template_id: None,
          quota_byte: None,
        },
      )
      .await?;
      rel_txn.commit().await?;
    }
    admin_sess
      .execute_simple(
        "DROP DATABASE ext_drop_db;",
        budget(),
        &AbortSource::new().token(),
      )
      .await
      .map_err(diag)?;
    {
      let rel_txn = engine
        .rel_catalog()
        .begin(
          admin_tid,
          DatabaseId::new(0),
          SchemaId::new(0),
          DatabaseExtRow::TABLE,
        )
        .await?;
      assert_eq!(
        DatabaseExtRow::get(
          &rel_txn,
          &DatabaseExtRowKey {
            tenant_id: admin_org.tenant_id,
            database_id: ext_db.db_id.get(),
          },
        )
        .await?,
        None
      );
    }

    let victim_tid = TenantId::new(victim.tenant_id).ok_or("zero victim tenant")?;
    let mut child_id_li = Vec::with_capacity(70);
    for idx in 0..70_usize {
      let child = engine
        .tenant_plane()
        .create_tenant(TenantId::ROOT, victim_tid, &format!("child_t_{idx}"), None)
        .await?;
      child_id_li.push(child.tenant_id);
    }
    admin_sess
      .execute_simple("DROP ORG org_deep;", budget(), &AbortSource::new().token())
      .await
      .map_err(diag)?;

    assert!(
      engine
        .tenant_plane()
        .load_tenant(victim_tid)
        .await?
        .is_none()
    );
    for child_id in child_id_li {
      let tid = TenantId::new(child_id).ok_or("zero child tenant")?;
      assert!(
        engine.tenant_plane().load_tenant(tid).await?.is_none(),
        "child tenant {child_id} was left active after DROP ORG"
      );
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
