//! Consolidated `plugin_abi` integration test suite.

#[path = "support/auth.rs"]
mod auth;
#[cfg(feature = "pg_abi")]
#[path = "plugin_abi/issue07f3e2b_c_func_owner.rs"]
mod issue07f3e2b_c_func_owner;
#[path = "support/pl_sql.rs"]
mod pl_sql;
#[cfg(any(feature = "builtin_all", feature = "pg_abi"))]
#[path = "plugin_abi/plugin_txn.rs"]
mod plugin_txn;
#[cfg(feature = "builtin_all")]
#[path = "support/simple.rs"]
mod simple;
#[cfg(feature = "builtin_all")]
#[path = "support/stack.rs"]
mod stack;
mod support;
