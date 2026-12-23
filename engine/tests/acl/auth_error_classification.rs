//! Login must not report a failover-window storage failure as a bad password.

use anydb_base::{DatabaseId, OrgId};
use anydb_catalog::Error as CatalogError;
use anydb_pg_engine::{Error as RuntimeError, auth::resolve_auth_error};
use anydb_spi_kv::KvErr;
use anydb_spi_tenant::Error as TenantErr;

type TestResult = Result<(), String>;

#[test]
fn missing_identity_maps_to_not_found() {
  assert!(matches!(
    resolve_auth_error(RuntimeError::Catalog(Box::new(
      CatalogError::DatabaseNotFound {
        org_id: OrgId::new(1),
        db_id: DatabaseId::new(2),
      }
    ))),
    TenantErr::NotFound
  ));
}

#[test]
fn transient_storage_failures_keep_their_semantics() -> TestResult {
  let timeout = resolve_auth_error(RuntimeError::Kv(Box::new(KvErr::LockTimeout)));
  assert!(
    matches!(timeout, TenantErr::Timeout),
    "a KV lock timeout must stay a timeout"
  );
  assert!(matches!(
    resolve_auth_error(RuntimeError::Kv(Box::new(KvErr::Unavailable(
      "unavailable".into()
    )))),
    TenantErr::Backend(_)
  ));
  assert!(matches!(
    resolve_auth_error(RuntimeError::Kv(Box::new(KvErr::Conflict))),
    TenantErr::Backend(_)
  ));
  Ok(())
}
