//! Role catalog views and org-scoped role lookup.

use anydb_base::{
  AuthCredential, DatabaseId, EngineKind, OrgId, OwnedDatum, RoleId, RoleScope, TimeoutCeiling,
};
use anydb_org::OrgRole;
use anydb_pg_sysview::{
  Lookup, MetaSource, SessionAuth, SnapshotSource, SysContext, VirtualSysTableScan, relation,
};

#[path = "common/role_fixture.rs"]
mod role_fixture;
#[path = "common/scope_base.rs"]
mod scope_base;

use role_fixture::role;
use scope_base::{
  DatumExt, column, db_meta, multi_db_source, org_admin_ctx, row_li_for, schema_meta,
};

/// `pg_authid` is readable only with superuser authority.
fn superuser_ctx() -> SysContext {
  let session = SessionAuth::database_scoped(
    OrgId::new(1),
    DatabaseId::new(1),
    RoleId::new(10),
    "anydb",
    "org_a",
    "alice",
  )
  .with_scope(RoleScope::ClusterSuperuser)
  .with_superuser(true);
  SysContext::new(session, 1_700_000_000, 4242)
}

/// Whether one `text[]` cell contains `needle`.
fn array_contains(value: &OwnedDatum, needle: &str) -> bool {
  match value {
    OwnedDatum::Array(array) => {
      let view = array.as_ref();
      (0..view.len()).any(|index| view.get_str(index) == Some(needle))
    }
    _ => false,
  }
}

#[test]
fn role_relation_exposes_the_session_role() {
  let source = multi_db_source().with_role_li(vec![role(10, 1_010, "alice")]);
  let ctx = superuser_ctx();
  let role_li = row_li_for("pg_catalog", "pg_roles", &source, &ctx);
  assert_eq!(role_li.len(), 1);
  assert_eq!(
    role_li[0][column("pg_catalog", "pg_roles", "rolname")].as_text(),
    Some("alice")
  );
  let user_li = row_li_for("pg_catalog", "pg_user", &source, &ctx);
  assert_eq!(user_li.len(), 1);
  assert_eq!(
    user_li[0][column("pg_catalog", "pg_user", "usename")].as_text(),
    Some("alice")
  );
  assert_eq!(
    row_li_for("pg_catalog", "pg_authid", &source, &ctx).len(),
    1
  );
  assert!(row_li_for("pg_catalog", "pg_auth_members", &source, &ctx).is_empty());
}

#[test]
fn role_metadata_drives_pg_role_and_db_role_setting() {
  let org = OrgId::new(1);
  let mut db = db_meta(1, "alpha", 7);
  db.timeout_ceiling = TimeoutCeiling {
    statement_ms: 4_000,
    lock_ms: 500,
    ..TimeoutCeiling::default()
  };
  db.max_conn = 20;
  let source = SnapshotSource::new(
    org,
    vec![db],
    vec![schema_meta(1, 1)],
    Vec::new(),
    Vec::new(),
    Vec::new(),
  )
  .with_role_li(vec![
    OrgRole {
      user_id: None,
      role_id: RoleId::new(10),
      org_id: org,
      pg_oid: 1_010,
      name: "alice".into(),
      scope: RoleScope::OrgAdmin,
      allowed_db_id: None,
      can_login: true,
      can_create_db: true,
      can_create_role: true,
      bypass_rls: false,
      can_replicate: false,
      conn_limit: -1,
      valid_until_us: None,
      engine: EngineKind::Pg,
      credential: AuthCredential::None,
      timeout_ceiling: TimeoutCeiling {
        statement_ms: 2_000,
        ..TimeoutCeiling::default()
      },
    },
    OrgRole {
      user_id: None,
      role_id: RoleId::new(11),
      org_id: org,
      pg_oid: 1_011,
      name: "bob".into(),
      scope: RoleScope::DatabaseScoped,
      allowed_db_id: Some(DatabaseId::new(1)),
      can_login: true,
      can_create_db: false,
      can_create_role: false,
      bypass_rls: true,
      can_replicate: false,
      conn_limit: 5,
      valid_until_us: None,
      engine: EngineKind::Pg,
      credential: AuthCredential::None,
      timeout_ceiling: TimeoutCeiling::default(),
    },
  ]);
  let ctx = superuser_ctx();

  // Both org-scoped roles appear, with their attributes and connection cap.
  let role_li = row_li_for("pg_catalog", "pg_roles", &source, &ctx);
  assert_eq!(role_li.len(), 2);
  assert_eq!(
    role_li[0][column("pg_catalog", "pg_roles", "rolname")].as_text(),
    Some("alice")
  );
  assert_eq!(
    role_li[0][column("pg_catalog", "pg_roles", "rolsuper")],
    OwnedDatum::Bool(false)
  );
  assert_eq!(
    role_li[1][column("pg_catalog", "pg_roles", "rolconnlimit")],
    OwnedDatum::Int4(5)
  );
  assert_eq!(
    role_li[1][column("pg_catalog", "pg_roles", "rolbypassrls")],
    OwnedDatum::Bool(true)
  );
  assert_eq!(row_li_for("pg_catalog", "pg_user", &source, &ctx).len(), 2);
  assert_eq!(
    row_li_for("pg_catalog", "pg_authid", &source, &ctx).len(),
    2
  );

  // `pg_database.datconnlimit` reflects the database connection cap.
  let db_li = row_li_for("pg_catalog", "pg_database", &source, &ctx);
  assert_eq!(
    db_li[0][column("pg_catalog", "pg_database", "datconnlimit")],
    OwnedDatum::Int4(20)
  );

  // The database ceiling and both role ceilings project into settings rows.
  let setting_li = row_li_for("pg_catalog", "pg_db_role_setting", &source, &ctx);
  assert_eq!(setting_li.len(), 2);
  let setdatabase = column("pg_catalog", "pg_db_role_setting", "setdatabase");
  let setrole = column("pg_catalog", "pg_db_role_setting", "setrole");
  let setconfig = column("pg_catalog", "pg_db_role_setting", "setconfig");
  assert!(setting_li.iter().any(|row| {
    row[setdatabase] == OwnedDatum::Oid(1)
      && row[setrole] == OwnedDatum::Oid(0)
      && array_contains(&row[setconfig], "statement_timeout=4000")
  }));
  assert!(setting_li.iter().any(|row| {
    row[setdatabase] == OwnedDatum::Oid(0)
      && row[setrole] == OwnedDatum::Oid(1_010)
      && array_contains(&row[setconfig], "statement_timeout=2000")
  }));
}

#[test]
fn role_oid_lookup_miss_does_not_fabricate_row() {
  let org = OrgId::new(1);
  let source = multi_db_source().with_role_li(vec![OrgRole {
    user_id: None,
    role_id: RoleId::new(10),
    org_id: org,
    pg_oid: 1_010,
    name: "alice".into(),
    scope: RoleScope::OrgAdmin,
    allowed_db_id: None,
    can_login: true,
    can_create_db: false,
    can_create_role: false,
    bypass_rls: false,
    can_replicate: false,
    conn_limit: -1,
    valid_until_us: None,
    engine: EngineKind::Pg,
    credential: AuthCredential::None,
    timeout_ceiling: TimeoutCeiling::default(),
  }]);
  let ctx = org_admin_ctx();
  let spec = relation("pg_roles").expect("pg_roles");

  // Metadata exists, so an unknown OID yields no row instead of the session
  // role using its role id as a fabricated OID.
  assert!(
    VirtualSysTableScan::new(spec, &source, &ctx, Lookup::by_oid(9_999))
      .collect()
      .is_empty()
  );
  let row_li = VirtualSysTableScan::new(spec, &source, &ctx, Lookup::by_oid(1_010)).collect();
  assert_eq!(row_li.len(), 1);
  assert_eq!(
    row_li[0][column("pg_catalog", "pg_roles", "rolname")].as_text(),
    Some("alice")
  );
}

#[test]
fn role_of_another_org_is_dropped() {
  let source = multi_db_source().with_role_li(vec![
    role(10, 1_010, "alice"),
    OrgRole {
      user_id: None,
      role_id: RoleId::new(20),
      org_id: OrgId::new(2),
      pg_oid: 2_020,
      name: "bob".into(),
      scope: RoleScope::OrgAdmin,
      allowed_db_id: None,
      can_login: true,
      can_create_db: false,
      can_create_role: false,
      bypass_rls: false,
      can_replicate: false,
      conn_limit: -1,
      valid_until_us: None,
      engine: EngineKind::Pg,
      credential: AuthCredential::None,
      timeout_ceiling: TimeoutCeiling::default(),
    },
  ]);
  assert_eq!(source.role_li(OrgId::new(2)).len(), 0);
  assert!(source.role_by_oid(OrgId::new(2), 2_020).is_none());
  assert_eq!(source.role_li(OrgId::new(1)).len(), 1);
  assert!(source.role_by_oid(OrgId::new(1), 1_010).is_some());
}

#[test]
fn role_views_stream_one_row_chunks_without_reordering() {
  let source = multi_db_source().with_role_li(vec![
    role(10, 1_010, "alice"),
    role(11, 1_011, "bob"),
    role(12, 1_012, "carol"),
  ]);
  let ctx = superuser_ctx();
  for name in ["pg_roles", "pg_user", "pg_authid"] {
    let spec = relation(name).expect("role view");
    let materialized = VirtualSysTableScan::new(spec, &source, &ctx, Lookup::none()).collect();
    let mut scan = VirtualSysTableScan::new(spec, &source, &ctx, Lookup::none());
    let mut streamed = Vec::new();
    while let Some(chunk) = scan.next_chunk(1) {
      assert_eq!(chunk.len(), 1, "{name} emits one row per chunk");
      streamed.extend(chunk);
    }
    assert_eq!(streamed, materialized, "{name} preserves row order");
  }
}
