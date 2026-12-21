//! Derived-OID cache identity tests migrated from the inline module.

use std::rc::Rc;

use anydb_base::{DatabaseId, OrgId, RoleId};
use anydb_pg_sysview::{DerivedOidMap, SessionAuth, SnapshotSource, SysContext};

fn context() -> SysContext {
  let session = SessionAuth::database_scoped(
    OrgId::new(1),
    DatabaseId::new(1),
    RoleId::new(10),
    "anydb",
    "org",
    "alice",
  );
  SysContext::new(session, 0, 1)
}

fn source(epoch: u64) -> SnapshotSource {
  SnapshotSource::new(
    OrgId::new(1),
    Vec::new(),
    Vec::new(),
    Vec::new(),
    Vec::new(),
    Vec::new(),
  )
  .with_catalog_epoch(epoch)
}

#[test]
fn oid_cache_validates_scope_epoch_and_context_lifetime() {
  let ctx = context();
  let base = source(1);
  let same = source(1);
  let next = source(2);

  let first = DerivedOidMap::cached_oid_map_for_test(&ctx, &base);
  let second = DerivedOidMap::cached_oid_map_for_test(&ctx, &same);
  assert!(Rc::ptr_eq(&first, &second));

  let third = DerivedOidMap::cached_oid_map_for_test(&ctx, &next);
  assert!(!Rc::ptr_eq(&first, &third));

  let other_ctx = context();
  let fourth = DerivedOidMap::cached_oid_map_for_test(&other_ctx, &base);
  assert!(
    !Rc::ptr_eq(&first, &fourth),
    "the cache belongs to one context and must not leak"
  );
}
