//! `DROP ORG` reclaims organization-scoped admin control-plane tables.

#[path = "support/mod.rs"]
mod support;

use std::{error, rc::Rc};

use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, auth::auth_lookup};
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
      auth_lookup(admin_org, admin_db, admin_role).identity,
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
