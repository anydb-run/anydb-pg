//! Consolidated `plugin_ext` integration test suite.

#[cfg(feature = "builtin_all")]
#[path = "support/auth.rs"]
mod auth;
#[cfg(feature = "pg_trgm")]
#[path = "plugin_ext/issue09c2a_collapse.rs"]
mod issue09c2a_collapse;
#[cfg(feature = "pg_trgm")]
#[path = "support/lookup.rs"]
mod lookup;
#[path = "plugin_ext/if80_scalar_cache.rs"]
mod if80_scalar_cache;
#[cfg(feature = "hstore")]
mod multi_node_suite;
#[path = "plugin_ext/plugin_ext_core.rs"]
mod plugin_ext_core;
#[cfg(feature = "builtin_all")]
#[path = "plugin_ext/r5a2b_scope_wiring.rs"]
mod r5a2b_scope_wiring;
#[cfg(any(feature = "hstore", feature = "builtin_all", feature = "pg_trgm"))]
#[path = "support/simple.rs"]
mod simple;
#[cfg(feature = "hstore")]
#[path = "support/stack.rs"]
mod stack;
mod support;
#[cfg(feature = "pg_trgm")]
#[path = "support/watch.rs"]
mod watch;
