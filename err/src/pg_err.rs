//! Canonical PostgreSQL error constructors.
//!
//! [`PgErr`] carries the hand-written diagnostic builders that encode
//! PostgreSQL's exact wording for common failures. The protocol-neutral
//! [`PgDiag`](crate::PgDiag) type holds the fields; this module only supplies
//! the PostgreSQL-specific message text.

use crate::{
  PgDiag,
  pg_err_gen::{
    SQLSTATE_CARDINALITY_VIOLATION, SQLSTATE_DIVISION_BY_ZERO, SQLSTATE_DUPLICATE_ALIAS,
    SQLSTATE_DUPLICATE_TABLE, SQLSTATE_EXCLUSION_VIOLATION, SQLSTATE_INVALID_COLUMN_REFERENCE,
    SQLSTATE_SYNTAX_ERROR, SQLSTATE_UNDEFINED_COLUMN, SQLSTATE_UNDEFINED_TABLE,
    SQLSTATE_UNIQUE_VIOLATION, SQLSTATE_WRONG_OBJECT_TYPE,
  },
};

/// Canonical PostgreSQL 19 error constructors.
pub struct PgErr;

impl PgErr {
  /// `42P01 relation "<name>" does not exist`.
  #[must_use]
  pub fn relation_does_not_exist(name: &str) -> PgDiag {
    PgDiag::new(
      SQLSTATE_UNDEFINED_TABLE,
      format!("relation \"{name}\" does not exist"),
    )
    .with_table(name)
  }

  /// `42P07 relation "<name>" already exists`.
  #[must_use]
  pub fn relation_already_exists(name: &str) -> PgDiag {
    PgDiag::new(
      SQLSTATE_DUPLICATE_TABLE,
      format!("relation \"{name}\" already exists"),
    )
    .with_table(name)
  }

  /// `42703 column "<name>" does not exist`.
  #[must_use]
  pub fn column_does_not_exist(name: &str) -> PgDiag {
    PgDiag::new(
      SQLSTATE_UNDEFINED_COLUMN,
      format!("column \"{name}\" does not exist"),
    )
    .with_column(name)
  }

  /// `22012 division by zero`.
  #[must_use]
  pub fn division_by_zero() -> PgDiag {
    PgDiag::new(SQLSTATE_DIVISION_BY_ZERO, "division by zero")
  }

  /// `42601 ON CONFLICT DO SELECT requires a RETURNING clause`.
  #[must_use]
  pub fn on_conflict_select_requires_returning() -> PgDiag {
    PgDiag::new(
      SQLSTATE_SYNTAX_ERROR,
      "ON CONFLICT DO SELECT requires a RETURNING clause",
    )
  }

  /// `42601 ON CONFLICT DO SELECT requires inference specification or constraint name`.
  #[must_use]
  pub fn on_conflict_select_requires_inference() -> PgDiag {
    PgDiag::new(
      SQLSTATE_SYNTAX_ERROR,
      "ON CONFLICT DO SELECT requires inference specification or constraint name",
    )
    .with_hint("For example, ON CONFLICT (column_name).")
  }

  /// `42809 ON CONFLICT DO SELECT not supported with exclusion constraints`.
  #[must_use]
  pub fn on_conflict_select_exclusion() -> PgDiag {
    PgDiag::new(
      SQLSTATE_WRONG_OBJECT_TYPE,
      "ON CONFLICT DO SELECT not supported with exclusion constraints",
    )
  }

  /// `42P10 there is no unique or exclusion constraint matching the ON CONFLICT specification`.
  #[must_use]
  pub fn on_conflict_no_matching_constraint() -> PgDiag {
    PgDiag::new(
      SQLSTATE_INVALID_COLUMN_REFERENCE,
      "there is no unique or exclusion constraint matching the ON CONFLICT specification",
    )
  }

  /// `42P01 invalid reference to FROM-clause entry for table "excluded"`.
  #[must_use]
  pub fn returning_excluded_reference() -> PgDiag {
    PgDiag::new(
      SQLSTATE_UNDEFINED_TABLE,
      "invalid reference to FROM-clause entry for table \"excluded\"",
    )
    .with_detail(
      "There is an entry for table \"excluded\", but it cannot be referenced from this part of the query.",
    )
    .with_table("excluded")
  }

  /// `21000 ON CONFLICT DO SELECT command cannot affect row a second time`.
  #[must_use]
  pub fn on_conflict_select_affects_row_twice() -> PgDiag {
    PgDiag::new(
      SQLSTATE_CARDINALITY_VIOLATION,
      "ON CONFLICT DO SELECT command cannot affect row a second time",
    )
    .with_hint(
      "Ensure that no rows proposed for insertion within the same command have duplicate constrained values.",
    )
  }

  /// `42601 OLD cannot be specified multiple times`.
  #[must_use]
  pub fn returning_old_twice() -> PgDiag {
    PgDiag::new(
      SQLSTATE_SYNTAX_ERROR,
      "OLD cannot be specified multiple times",
    )
  }

  /// `42601 NEW cannot be specified multiple times`.
  #[must_use]
  pub fn returning_new_twice() -> PgDiag {
    PgDiag::new(
      SQLSTATE_SYNTAX_ERROR,
      "NEW cannot be specified multiple times",
    )
  }

  /// `42712 table name "<name>" specified more than once`.
  ///
  /// PostgreSQL 19 raises `ERRCODE_DUPLICATE_ALIAS` for both RETURNING alias
  /// collisions and FROM-clause collisions.
  #[must_use]
  pub fn duplicate_returning_alias(name: &str) -> PgDiag {
    PgDiag::new(
      SQLSTATE_DUPLICATE_ALIAS,
      format!("table name \"{name}\" specified more than once"),
    )
    .with_table(name)
  }

  /// `23505 duplicate key value violates unique constraint "<name>"`.
  #[must_use]
  pub fn duplicate_key(constraint: &str) -> PgDiag {
    PgDiag::new(
      SQLSTATE_UNIQUE_VIOLATION,
      format!("duplicate key value violates unique constraint \"{constraint}\""),
    )
    .with_constraint(constraint)
  }

  /// `23P01 conflicting key value violates exclusion constraint "<name>"`.
  #[must_use]
  pub fn exclusion_violation(constraint: &str) -> PgDiag {
    PgDiag::new(
      SQLSTATE_EXCLUSION_VIOLATION,
      format!("conflicting key value violates exclusion constraint \"{constraint}\""),
    )
    .with_constraint(constraint)
  }
}
