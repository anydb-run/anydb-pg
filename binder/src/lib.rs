//! PostgreSQL 19 AST semantic binder and offline `schema.sql` builder.
//!
//! The binder resolves the four-level namespace
//! (`OrgId -> DatabaseId -> SchemaId -> TableId`), applies `search_path`,
//! rejects cross-database reads with SQLSTATE `0A000`, and lowers the
//! PostgreSQL AST into the shared [`anydb_plan`] plan IR. Keeping it here lets
//! `anydb_plan` parameterize its shared binder and optimizer over
//! `SqlDialect` without depending on a PostgreSQL front end.
//!
//! Dialect-independent binding rules live in [`anydb_plan::shared`]: numeric
//! promotion, cast-aware common types, aggregate and window argument bounds,
//! result typing, window-name lookup, expression emitters (predicate trees,
//! subqueries, `CASE`, column and outer references), system-column mapping,
//! primary-key slot lookup and DML column/assignment/FK/table-source/conflict
//! helpers. This crate keeps only the PostgreSQL AST dispatch, overload and
//! cast resolution, record/array/enum/range semantics, RLS and system-view
//! rules, CTE and set-operation binding, and PostgreSQL-specific `ON CONFLICT`
//! arbiter inference.

mod binder;
mod ddl;
mod type_name;

pub use binder::{
  Binder, bind_sql, canonical_index_elem, canonical_index_expr, encode_index_expr_raw,
  index_elem_attr, is_sys_func_name,
};
// Test hook for the flat scope-slot lookup; not part of the stable API.
#[doc(hidden)]
pub use binder::{BoundColumn, Scope, find_col_by_slot};
pub use ddl::SchemaSnapshotExt;
pub use type_name::{resolve_type_and_elem, resolve_type_text};
