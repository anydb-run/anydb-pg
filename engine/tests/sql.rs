//! Consolidated `sql` integration test suite.
#![recursion_limit = "256"]

mod analytics;
#[path = "support/auth.rs"]
mod auth;
#[path = "sql/compile_op.rs"]
mod compile_op;
#[path = "support/ddl.rs"]
mod ddl;
#[path = "support/ddl_error.rs"]
mod ddl_error;
#[path = "support/ddl_query.rs"]
mod ddl_query;
#[path = "sql/dispatch_state.rs"]
mod dispatch_state;
#[path = "support/encoded.rs"]
mod encoded;
#[path = "sql/exec_bridge_review.rs"]
mod exec_bridge_review;
#[path = "sql/gin_mvcc_elision.rs"]
mod gin_mvcc_elision;
#[path = "support/handle.rs"]
mod handle;
#[path = "sql/inet_order.rs"]
mod inet_order;
#[path = "sql/issue06_sql_udf_jsonb_advisory.rs"]
mod issue06_sql_udf_jsonb_advisory;
#[path = "sql/issue07e_review.rs"]
mod issue07e_review;
#[path = "sql/issue07f0.rs"]
mod issue07f0;
#[path = "sql/issue07f0_review.rs"]
mod issue07f0_review;
#[path = "sql/issue07f1_review.rs"]
mod issue07f1_review;
#[path = "sql/issue07f3d_review_entry.rs"]
mod issue07f3d_review_entry;
#[path = "sql/issue07g2a_typmod_introspection.rs"]
mod issue07g2a_typmod_introspection;
#[path = "sql/issue07h1a_review.rs"]
mod issue07h1a_review;
#[path = "sql/issue07h1b_review.rs"]
mod issue07h1b_review;
#[path = "sql/issue07h1c_review.rs"]
mod issue07h1c_review;
mod issue44_suite;
#[path = "sql/issue49_oltp.rs"]
mod issue49_oltp;
#[path = "sql/issue50_olap_fts.rs"]
mod issue50_olap_fts;
#[path = "sql/join_reorder_08c2b5.rs"]
mod join_reorder_08c2b5;
#[path = "support/pl_sql.rs"]
mod pl_sql;
#[path = "support/portal.rs"]
mod portal;
#[path = "sql/portal.rs"]
mod portal_test;
#[path = "support/probe_store.rs"]
mod probe_store;
#[path = "sql/r10k9_index_expr_col_id.rs"]
mod r10k9_index_expr_col_id;
#[path = "sql/r1j1_engine_consistency.rs"]
mod r1j1_engine_consistency;
#[path = "sql/r1j2_engine_hardening.rs"]
mod r1j2_engine_hardening;
#[path = "sql/r22h1_point_reuse.rs"]
mod r22h1_point_reuse;
#[path = "sql/r22p1_stats_zero_rpc.rs"]
mod r22p1_stats_zero_rpc;
#[path = "sql/r22p2_autocommit_weak_lock_1pc.rs"]
mod r22p2_autocommit_weak_lock_1pc;
#[path = "sql/r5s1_stmt_snapshot.rs"]
mod r5s1_stmt_snapshot;
#[path = "sql/r5s2_index_overlay.rs"]
mod r5s2_index_overlay;
#[path = "sql/r5s4_srf_prune.rs"]
mod r5s4_srf_prune;
#[path = "sql/r6s6_pg_covering.rs"]
mod r6s6_pg_covering;
#[path = "sql/r7d14_prepare.rs"]
mod r7d14_prepare;
#[path = "sql/r7d17_expr_partial.rs"]
mod r7d17_expr_partial;
#[path = "sql/r7d22_sorted_scan.rs"]
mod r7d22_sorted_scan;
#[path = "sql/r7d2e_gin_tso.rs"]
mod r7d2e_gin_tso;
#[path = "sql/r7d5c_r7d10_regress.rs"]
mod r7d5c_r7d10_regress;
#[path = "sql/r7e4_partition_prune.rs"]
mod r7e4_partition_prune;
#[path = "sql/r7e59_in_set.rs"]
mod r7e59_in_set;
#[path = "sql/r7e5_cte_materialized.rs"]
mod r7e5_cte_materialized;
#[path = "sql/r7e5a_decimal_literal.rs"]
mod r7e5a_decimal_literal;
#[path = "sql/r7e5e_nested_correlated.rs"]
mod r7e5e_nested_correlated;
#[path = "sql/r7e5f_exists_residual.rs"]
mod r7e5f_exists_residual;
#[path = "sql/r7e5n_exists_prefix_lookup.rs"]
mod r7e5n_exists_prefix_lookup;
#[path = "sql/r8p1_physical_order.rs"]
mod r8p1_physical_order;
#[path = "sql/r9p12_stats_cache_and_client.rs"]
mod r9p12_stats_cache_and_client;
#[path = "sql/r9p1_pk_range_strinc.rs"]
mod r9p1_pk_range_strinc;
#[path = "sql/r9p4_cast_keyrange.rs"]
mod r9p4_cast_keyrange;
#[path = "sql/r9p4a_jsonb_order.rs"]
mod r9p4a_jsonb_order;
#[path = "sql/r9p4b_keyrange_consolidation.rs"]
mod r9p4b_keyrange_consolidation;
#[path = "sql/r9p5b_dag_desc_fallback.rs"]
mod r9p5b_dag_desc_fallback;
#[path = "sql/rc_lock_and_gin_cfg.rs"]
mod rc_lock_and_gin_cfg;
#[path = "support/review.rs"]
mod review;
#[path = "support/row.rs"]
mod row;
#[path = "sql/row_cmp_single_eval.rs"]
mod row_cmp_single_eval;
#[path = "support/session.rs"]
mod session;
#[path = "support/simple.rs"]
mod simple;
mod sql_test_suite;
#[path = "support/stack.rs"]
mod stack;
#[path = "sql/stage5_sql_seal.rs"]
mod stage5_sql_seal;
#[path = "support/stats_write.rs"]
mod stats_write;
mod support;
