//! Maps [`anydb_admin_core::Error`] to PostgreSQL SQLSTATE diagnostics.

use anydb_admin_core::Error as AdminError;
use anydb_org::Error as OrgError;
use anydb_base::PgDiag;
use anydb_pg_err::{
  SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_INSUFFICIENT_PRIVILEGE, SQLSTATE_INTERNAL_ERROR,
  SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_UNIQUE_VIOLATION,
};
use anydb_pg_proto::pg_error;

/// Converts a shared admin-plane failure into a boxed [`PgDiag`].
#[must_use]
pub(crate) fn admin_err_diag(err: AdminError) -> Box<PgDiag> {
  match &err {
    AdminError::Unauthenticated | AdminError::Forbidden(_) => {
      pg_error(SQLSTATE_INSUFFICIENT_PRIVILEGE, err.to_string())
    }
    AdminError::InvalidInput(_)
    | AdminError::InvalidBudget
    | AdminError::GroupNotFound
    | AdminError::GroupNotGranted
    | AdminError::Regression
    | AdminError::Snapshot
    | AdminError::Json(_) => pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, err.to_string()),
    AdminError::Conflict(_) => pg_error(SQLSTATE_UNIQUE_VIOLATION, err.to_string()),
    AdminError::EngineUnavailable(_) => pg_error(SQLSTATE_FEATURE_NOT_SUPPORTED, err.to_string()),
    AdminError::Org(org_err) => match org_err {
      OrgError::Base(base) => pg_error(base.sqlstate(), err.to_string()),
      OrgError::RoleNotAuthorized => pg_error(SQLSTATE_INSUFFICIENT_PRIVILEGE, err.to_string()),
      OrgError::RoleExists { .. }
      | OrgError::UserExists { .. }
      | OrgError::DatabaseExists
      | OrgError::BindConflict { .. }
      | OrgError::OrgNameTaken { .. } => pg_error(SQLSTATE_UNIQUE_VIOLATION, err.to_string()),
      OrgError::InvalidRole { .. }
      | OrgError::InvalidUser { .. }
      | OrgError::InvalidReservation
      | OrgError::OrgSuspended
      | OrgError::LastAdmin
      | OrgError::RequestConflict
      | OrgError::UserOwnsResource { .. } => {
        pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, err.to_string())
      }
      _ => pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()),
    },
    AdminError::Usage(_) | AdminError::Kv(_) | AdminError::Corrupt => {
      pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string())
    }
  }
}
