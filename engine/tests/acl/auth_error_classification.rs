//! Login must not report a failover-window storage failure as a bad password.

use anydb_base::{DatabaseId, Error as BaseError, OrgId, TimeoutKind};
use anydb_catalog::Error as CatalogError;
use anydb_kv::KvError;
use anydb_org::Error as OrgError;
use anydb_pg_engine::auth::resolve_auth_error;
use anydb_runtime::Error as RuntimeError;

type TestResult = Result<(), String>;

#[test]
fn missing_identity_maps_to_auth() {
  assert!(matches!(
    resolve_auth_error(RuntimeError::Org(Box::new(OrgError::UnknownOrg))),
    BaseError::Auth
  ));
  assert!(matches!(
    resolve_auth_error(RuntimeError::Org(Box::new(OrgError::RoleNotAuthorized))),
    BaseError::Auth
  ));
  assert!(matches!(
    resolve_auth_error(RuntimeError::Catalog(Box::new(
      CatalogError::DatabaseNotFound {
        org_id: OrgId::new(1),
        db_id: DatabaseId::new(2),
      }
    ))),
    BaseError::Auth
  ));
}

#[test]
fn transient_storage_failures_keep_their_semantics() -> TestResult {
  let timeout = resolve_auth_error(RuntimeError::Org(Box::new(OrgError::Timeout(
    TimeoutKind::Statement,
  ))));
  assert!(
    matches!(timeout, BaseError::Timeout(TimeoutKind::Statement)),
    "an org read deadline must stay a timeout"
  );
  assert!(matches!(
    resolve_auth_error(RuntimeError::Org(Box::new(OrgError::Canceled))),
    BaseError::Canceled
  ));
  assert!(matches!(
    resolve_auth_error(RuntimeError::Kv(Box::new(KvError::Timeout(
      TimeoutKind::Lock
    )))),
    BaseError::Timeout(TimeoutKind::Lock)
  ));
  assert!(matches!(
    resolve_auth_error(RuntimeError::Kv(Box::new(KvError::Conflict))),
    BaseError::Conflict
  ));
  assert!(
    matches!(
      resolve_auth_error(RuntimeError::Org(Box::new(OrgError::OrgNotResident))),
      BaseError::Protocol(_)
    ),
    "a local cache miss is not an authentication failure"
  );
  Ok(())
}
