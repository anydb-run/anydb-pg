//! Consolidated `dml` integration test suite.

#[path = "dml/copy_in.rs"]
mod copy_in;
#[path = "dml/issue08a4b_point_fastpath.rs"]
mod issue08a4b_point_fastpath;
#[path = "dml/issue09c2b3_copy_stream.rs"]
mod issue09c2b3_copy_stream;
#[path = "dml/issue09c2b3_dml_host.rs"]
mod issue09c2b3_dml_host;
#[path = "dml/issue09c2b3_dml_partition.rs"]
mod issue09c2b3_dml_partition;
#[path = "dml/issue09c2b3_edge2.rs"]
mod issue09c2b3_edge2;
#[path = "dml/on_conflict_arbiter.rs"]
mod on_conflict_arbiter;
#[path = "support/outcome.rs"]
mod outcome;
#[path = "dml/point_fast_autocommit.rs"]
mod point_fast_autocommit;
#[path = "support/probe_store.rs"]
mod probe_store;
#[path = "dml/r10p13_fk_probe_handle_kind.rs"]
mod r10p13_fk_probe_handle_kind;
#[path = "dml/r38_anydb_invoke.rs"]
mod r38_anydb_invoke;
#[path = "dml/r4c1r4_merge_copy_pred_unique.rs"]
mod r4c1r4_merge_copy_pred_unique;
#[path = "dml/r4e1c1r_fk_field_sync.rs"]
mod r4e1c1r_fk_field_sync;
#[path = "dml/r6s5_pg_insert.rs"]
mod r6s5_pg_insert;
#[path = "dml/r7c13_trigger_after_deferred.rs"]
mod r7c13_trigger_after_deferred;
#[path = "dml/r7c14_trigger_runtime.rs"]
mod r7c14_trigger_runtime;
#[path = "dml/r7c6a_fk_validate.rs"]
mod r7c6a_fk_validate;
#[path = "dml/r7c6bc_fk_cache_cascade.rs"]
mod r7c6bc_fk_cache_cascade;
#[path = "dml/r7d5b2_dml_batch.rs"]
mod r7d5b2_dml_batch;
#[path = "support/session.rs"]
mod session;
#[path = "support/simple.rs"]
mod simple;
#[path = "support/stack.rs"]
mod stack;
#[path = "support/statement.rs"]
mod statement;
mod support;
#[path = "dml/unique_key_type.rs"]
mod unique_key_type;
#[path = "support/worker.rs"]
mod worker;
