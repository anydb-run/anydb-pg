//! Org-role fixture shared by role catalog tests.

use anydb_base::{AuthCredential, EngineKind, OrgId, RoleId, RoleScope, TimeoutCeiling};
use anydb_org::OrgRole;

pub fn role(role_id: u64, pg_oid: u32, name: &str) -> OrgRole {
  OrgRole {
    user_id: None,
    role_id: RoleId::new(role_id),
    org_id: OrgId::new(1),
    pg_oid,
    name: name.into(),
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
  }
}
