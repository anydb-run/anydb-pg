//! Live asynchronous PL/pgSQL, trigger and SQL-routine execution host.
//!
//! `EmbedRoutineHost<B>` implements [`anydb_sql_vm::RoutineHostSpi`] directly over
//! the session's live `SqlTxn`, GIN staging, GUC state and transition tables.
//! Every statement binds through the real planner and executes through the
//! regular `sql/exec`, `sql/dml` and `sql/ddl` entry points, so routine, trigger
//! and extension code observes exactly the same access control and transaction
//! semantics as a top-level statement.

mod cursor;
mod host;
mod nested;
mod plan_eval;
mod row_expr;
mod sp;
mod spi;
mod sql_udf;
mod trampoline;
mod util;

pub(crate) use cursor::EmbedCursor;
pub(crate) use host::{EmbedRoutineHost, HostReq};
pub(crate) use row_expr::{EmbedRowEval, RowEvalHost};
pub(crate) use spi::SpiCache;
pub(crate) use sql_udf::{SqlUdfEval, SqlUdfReq, UdfHook, build_udf_def};
pub(crate) use trampoline::RoutineTrampoline;
pub(crate) use util::{SqlOutcome, catalog_sqlstate};
