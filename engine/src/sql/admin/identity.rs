//! Maps authenticated PostgreSQL session identity into [`AdminIdentity`].

use anydb_admin_core::AdminIdentity;
use anydb_base::RoleScope;
use anydb_engine_spi::SessionIdentity;

/// Builds a trusted [`AdminIdentity`] from the active SQL session identity.
#[must_use]
pub(crate) fn admin_identity_of(auth: &SessionIdentity) -> AdminIdentity {
  let platform = auth.scope == RoleScope::ClusterSuperuser || auth.is_superuser;
  let scope = if platform {
    RoleScope::ClusterSuperuser
  } else {
    auth.scope
  };
  AdminIdentity {
    org_id: auth.org_id,
    org_name: auth.org_name.as_str().to_owned(),
    role_id: auth.role_id,
    role_name: auth.role_name.as_str().to_owned(),
    user_id: auth.user_id,
    scope,
    platform,
  }
}
