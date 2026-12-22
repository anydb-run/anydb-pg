//! Consolidated `cluster` integration test suite.

#[path = "support/auth.rs"]
mod auth;
#[path = "support/cdc.rs"]
mod cdc;
#[path = "cluster/cdc_drain.rs"]
mod cdc_drain;
#[path = "cluster/cdc_invalidation.rs"]
mod cdc_invalidation;
#[path = "cluster/cluster_advisory.rs"]
mod cluster_advisory;
#[path = "cluster/cluster_seal.rs"]
mod cluster_seal;
#[path = "cluster/db_drop_recreate_invalidation.rs"]
mod db_drop_recreate_invalidation;
#[path = "cluster/db_recreate_failover.rs"]
mod db_recreate_failover;
#[path = "support/execute.rs"]
mod execute;
#[path = "support/flaky_feed.rs"]
mod flaky_feed;
#[path = "cluster/infra_wakeup.rs"]
mod infra_wakeup;
#[path = "cluster/instance.rs"]
mod instance;
#[path = "cluster/invalidation_fallback.rs"]
mod invalidation_fallback;
#[path = "cluster/issue07f3e4b_cluster_recovery.rs"]
mod issue07f3e4b_cluster_recovery;
#[path = "cluster/issue07f3e4b_multi_worker_hook.rs"]
mod issue07f3e4b_multi_worker_hook;
#[path = "cluster/issue07f3e4d_self_echo.rs"]
mod issue07f3e4d_self_echo;
#[path = "cluster/keyspace_layout.rs"]
mod keyspace_layout;
#[path = "cluster/multi_db.rs"]
mod multi_db;
#[path = "support/pl_sql.rs"]
mod pl_sql;
#[path = "support/poll.rs"]
mod poll;
#[path = "support/probe_store.rs"]
mod probe_store;
#[path = "cluster/provision.rs"]
mod provision;
#[path = "cluster/r10p9_plan_cache_invalidation.rs"]
mod r10p9_plan_cache_invalidation;
#[path = "cluster/r11p18_repl_slot_name_keys.rs"]
mod r11p18_repl_slot_name_keys;
#[path = "cluster/r4e2b1_event_epoch.rs"]
mod r4e2b1_event_epoch;
#[path = "cluster/r5c3_database_name.rs"]
mod r5c3_database_name;
#[path = "cluster/r5c6_epoch_cleanup.rs"]
mod r5c6_epoch_cleanup;
#[path = "cluster/r7d5b1_incremental_catalog_acl.rs"]
mod r7d5b1_incremental_catalog_acl;
#[path = "cluster/r8k7_scan_limit.rs"]
mod r8k7_scan_limit;
#[path = "cluster/restart_catalog_epoch.rs"]
mod restart_catalog_epoch;
#[path = "cluster/schema_fence_lease.rs"]
mod schema_fence_lease;
#[path = "support/shared_mock.rs"]
pub mod shared_mock;
#[path = "support/simple.rs"]
mod simple;
#[path = "support/stack.rs"]
mod stack;
#[path = "support/statement.rs"]
mod statement;
#[path = "cluster/static_generic.rs"]
mod static_generic;
mod support;
#[path = "support/topology.rs"]
mod topology;
#[path = "support/watch.rs"]
mod watch;
