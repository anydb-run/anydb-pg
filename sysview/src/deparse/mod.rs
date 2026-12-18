//! PostgreSQL 19 AST deparsing and `pg_get_*` definition rendering.
//!
//! `render` turns a bound or freshly parsed [`anydb_pg_parser`] arena into
//! schema-qualified, fully parenthesized PostgreSQL 19 text. `def` renders
//! the `pg_get_*` definitions from catalog descriptors. Both reuse the
//! dialect-aware writer and `EXPLAIN` diagnostics of [`anydb_gen`], while the
//! PostgreSQL-only failure kinds stay in this module.

mod def;
mod error;
mod render;
mod writer;

pub use def::{
  ArgMode, FkTargetMeta, FunctionArgMeta, FunctionMeta, PartitionBound, PartitionStrategy,
  RuleAction, RuleMeta, TriggerEvent, TriggerMeta, TriggerTiming, index_expr_text,
  pg_get_constraintdef, pg_get_expr, pg_get_function_arguments, pg_get_function_identity_arguments,
  pg_get_function_result, pg_get_functiondef, pg_get_indexdef, pg_get_partbounddef,
  pg_get_partkeydef, pg_get_ruledef, pg_get_triggerdef, regclass_literal, render_column_list,
  write_stored_expr,
};
pub use error::{Error, Result};
pub use render::{
  deparse_expr, deparse_expr_sql, deparse_select, deparse_sql, deparse_stmt, pg_get_viewdef,
  write_expr, write_stmt,
};
pub use writer::{format_type, quote_ident, quote_literal, write_ident, write_literal, write_type};
