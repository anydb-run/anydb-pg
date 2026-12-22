//! PostgreSQL diagnostic constructors, SQLSTATE catalogue and builtin functions.
//!
//! [`PgErr`] builds canonical messages using [`anydb_base::PgDiag`].
//! The generated catalogue maps condition names and message templates to
//! SQLSTATE codes. See [`anydb_base::lookup_condition`] for reverse lookup.

#![forbid(unsafe_code)]

mod builtin;
mod pg_err;
mod pg_err_gen;

pub use builtin::{BUILTIN_FUNC_LI, builtin_func_name, is_builtin_func};
pub use pg_err::PgErr;

// Explicit `pub use` list generated alongside the catalogue.
include!("pg_err_gen_api.rs");
