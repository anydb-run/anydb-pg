//! Consolidated `ddl` integration test suite.

#[path = "support/auth.rs"]
mod auth;
#[path = "support/ddl.rs"]
mod ddl;
#[path = "support/ddl_error.rs"]
mod ddl_error;
#[path = "ddl/ddl_gc_task.rs"]
mod ddl_gc_task;
#[path = "ddl/ddl_invalidation_reload.rs"]
mod ddl_invalidation_reload;
#[path = "support/ddl_query.rs"]
mod ddl_query;
#[path = "support/ddl_run.rs"]
mod ddl_run;
#[path = "ddl/ddl_unification.rs"]
mod ddl_unification;
#[path = "support/execute.rs"]
mod execute;
#[path = "ddl/index_recovery.rs"]
mod index_recovery;
#[path = "ddl/issue07f3e4a_autoid_window.rs"]
mod issue07f3e4a_autoid_window;
#[path = "ddl/issue07f3e4a_clone_watermark.rs"]
mod issue07f3e4a_clone_watermark;
#[path = "ddl/issue07f3e4a_reload_invalidation.rs"]
mod issue07f3e4a_reload_invalidation;
#[path = "ddl/issue07f3e4a_sequence_drop.rs"]
mod issue07f3e4a_sequence_drop;
#[path = "ddl/issue07f3e4a_sequence_option.rs"]
mod issue07f3e4a_sequence_option;
#[path = "ddl/issue07f3e4d_ddl_lease.rs"]
mod issue07f3e4d_ddl_lease;
#[path = "ddl/issue07f3e4d_sequence_eval.rs"]
mod issue07f3e4d_sequence_eval;
#[path = "ddl/partition_constraint_oid.rs"]
mod partition_constraint_oid;
#[path = "ddl/partition_host_cas.rs"]
mod partition_host_cas;
#[path = "ddl/pg3_05_online_index_isolation.rs"]
mod pg3_05_online_index_isolation;
#[path = "support/pl_sql.rs"]
mod pl_sql;
#[path = "support/poll.rs"]
mod poll;
#[path = "support/probe_store.rs"]
mod probe_store;
#[path = "ddl/r10p11_alter_drop_integrity.rs"]
mod r10p11_alter_drop_integrity;
#[path = "ddl/r10p12_attach_partition_rekey.rs"]
mod r10p12_attach_partition_rekey;
#[path = "ddl/r11k2_autocommit_table_lock_lease.rs"]
mod r11k2_autocommit_table_lock_lease;
#[path = "ddl/r11k3_lock_pending_cleanup.rs"]
mod r11k3_lock_pending_cleanup;
#[path = "ddl/r32b03_phys_extent.rs"]
mod r32b03_phys_extent;
#[path = "ddl/r35b01_database_owner_usage.rs"]
mod r35b01_database_owner_usage;
#[path = "ddl/r36p21_drop_database_acl_error.rs"]
mod r36p21_drop_database_acl_error;
#[path = "ddl/r7c12_trigger_ddl.rs"]
mod r7c12_trigger_ddl;
#[path = "ddl/r7c7_truncate_fk_cascade.rs"]
mod r7c7_truncate_fk_cascade;
#[path = "ddl/r7d11_add_constraint.rs"]
mod r7d11_add_constraint;
#[path = "ddl/r7d12_ctas.rs"]
mod r7d12_ctas;
#[path = "ddl/r7d13_no_scan_ddl.rs"]
mod r7d13_no_scan_ddl;
#[path = "ddl/r7d21_validate_lock.rs"]
mod r7d21_validate_lock;
#[path = "ddl/r7d6_ast_ddl.rs"]
mod r7d6_ast_ddl;
#[path = "ddl/r7e11_cross_core_lock.rs"]
mod r7e11_cross_core_lock;
#[path = "ddl/r7e15_ctas.rs"]
mod r7e15_ctas;
#[path = "ddl/r7e26_view_dml_lock_release.rs"]
mod r7e26_view_dml_lock_release;
#[path = "ddl/r7e27_lock_pending_and_subquery.rs"]
mod r7e27_lock_pending_and_subquery;
#[path = "ddl/r9p10_matview_refresh_lease.rs"]
mod r9p10_matview_refresh_lease;
#[path = "ddl/r9p2a_rekey_gin_hnsw.rs"]
mod r9p2a_rekey_gin_hnsw;
#[path = "ddl/schema_enum.rs"]
mod schema_enum;
#[path = "ddl/seq_lifecycle.rs"]
mod seq_lifecycle;
#[path = "support/shared_mock.rs"]
mod shared_mock;
#[path = "support/simple.rs"]
mod simple;
#[path = "support/stack.rs"]
mod stack;
#[path = "support/statement.rs"]
mod statement;
mod support;
#[path = "ddl/type_resolution.rs"]
mod type_resolution;
