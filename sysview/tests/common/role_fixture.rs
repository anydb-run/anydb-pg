//! Org-role fixture shared by role catalog tests.

use anydb_base::{OrgId, RoleId, TimeoutCeiling};
use anydb_pg_sysview::PgRoleMeta;
use anydb_spi_tenant::CapMask;

pub fn role(role_id: u64, pg_oid: u32, name: &str) -> PgRoleMeta {
  PgRoleMeta {
    role_id: RoleId::new(role_id),
    org_id: OrgId::new(1),
    pg_oid,
    name: name.into(),
    superuser: false,
    cap_mask: CapMask::ALL,
    allowed_db_id: None,
    can_login: true,
    can_create_db: false,
    can_create_role: false,
    bypass_rls: false,
    can_replicate: false,
    conn_limit: -1,
    valid_until_us: None,
    timeout_ceiling: TimeoutCeiling::default(),
  }
}
