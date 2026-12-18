//! PostgreSQL 19 diagnostics, SQLSTATE catalogue and type OIDs.
//!
//! This crate owns the generated PostgreSQL error catalogue while re-exporting
//! the shared OID, diagnostic and SQLSTATE contracts from `anydb_base`:
//!
//! - [`PgDiag`] is the PostgreSQL name for the shared [`anydb_base::SqlDiag`].
//! - [`OidMap`] owns the `pg_type` OID table in `anydb_base`, so the plugin
//!   layer reaches it without depending on this dialect crate.
//! - [`PgErr`] builds PostgreSQL's canonical error messages.
//! - The generated SQLSTATE catalogue owns the PostgreSQL condition constants
//!   and lookup helpers, while the shared [`PG_ERR_TABLE`], [`PgErrorDef`],
//!   [`Severity`], [`SQLSTATE_OUT_OF_MEMORY`] and
//!   [`SQLSTATE_STATEMENT_TOO_COMPLEX`] contracts are forwarded from
//!   `anydb_base` as their single source of truth.
//!
//! The raw message-template tables stay private; only the lookup helpers and
//! the [`PG_ERR_TABLE`] row type are part of the public surface.

#![forbid(unsafe_code)]

mod builtin;
mod oid;
mod pg_err;
mod pg_err_gen;
mod pg_type;

pub use anydb_base::PgDiag;
pub use builtin::{BUILTIN_FUNC_LI, builtin_func_name, is_builtin_func};
pub use oid::OidMap;
pub use pg_err::PgErr;
pub use pg_type::{PgTypeMeta, extension_array_element, extension_type};

// Explicit `pub use` list generated alongside the catalogue.
include!("pg_err_gen_api.rs");
