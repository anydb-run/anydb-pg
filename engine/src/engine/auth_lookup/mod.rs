//! Targeted `_sys` role-graph and `_pg` single-database authentication lookups.

mod cache;
mod payload;
mod role_cache;
mod role_loader;
mod snapshot;

pub(crate) use cache::DbLookupKey;
pub(crate) use snapshot::{
  OrgSnapshot, StartupRoleReject, role_can_access_db, role_member_pair_li, startup_role_diag,
  validate_startup_role,
};
pub use snapshot::{PgRoleMember, PgRoleRecord};
