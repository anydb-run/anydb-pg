//! `LOCK TABLE` execution and transaction-scoped table lock bookkeeping.
//!
//! Table lock modes follow PostgreSQL's eight-mode compatibility matrix. The
//! durable lock rows live in TiKV beside advisory leases, so every worker core
//! observes the same holder set; each core only keeps the modes it currently
//! holds per session and its savepoint snapshots in single-core state. Locks
//! are released when the owning transaction commits or rolls back, when a
//! savepoint rollback drops them, or when the session disconnects.

mod collect;
mod exec;
mod state;

#[doc(hidden)]
pub use self::collect::{LockTargetKind, statement_lock_reqs};
pub(crate) use self::state::flush_engine_table_locks;
pub(super) use self::{
  collect::lock_savepoint_name, exec::CachedTableLockMeta, exec::select_has_into,
};
