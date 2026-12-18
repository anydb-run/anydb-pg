//! Lexical pre-classification of simple-query fragments.
//!
//! Regression coverage for r4e1a: leading comments are stripped before the
//! first keyword is read and verbs must match a whole token, so
//! `/* ok */ BEGIN` is transaction control and `SET CONSTRAINTS` or a
//! statement opening with `SETUP` never counts as a session-GUC change.

use anydb_pg_server::{sql_is_batchable, sql_syncs_guc};

#[test]
fn leading_comment_does_not_hide_transaction_control() {
  assert!(!sql_is_batchable("/* ok */ BEGIN"));
  assert!(!sql_is_batchable("/* ok */ START TRANSACTION"));
  assert!(!sql_is_batchable("-- note\nBEGIN"));
  assert!(!sql_is_batchable("/* depth /* nested */ */ COMMIT"));
  assert!(!sql_is_batchable("/* x */ SAVEPOINT s"));
  assert!(!sql_is_batchable("/* x */ RELEASE s"));
  assert!(!sql_is_batchable("/* x */ ROLLBACK"));
  assert!(!sql_is_batchable("/* x */ COPY t FROM stdin"));
  assert!(!sql_is_batchable("/* x */ END"));
}

#[test]
fn plain_and_commented_statements_stay_batchable() {
  assert!(sql_is_batchable("SELECT 1"));
  assert!(sql_is_batchable("/* ok */ SELECT 1"));
  assert!(sql_is_batchable("/* ok */ SET work_mem = '1MB'"));
  assert!(sql_is_batchable("-- note\nINSERT INTO t VALUES (1)"));
  assert!(sql_is_batchable(""));
  assert!(sql_is_batchable("(SELECT 1)"));
}

#[test]
fn keyword_must_end_at_a_token_boundary() {
  assert!(sql_is_batchable("BEGINX"));
  assert!(sql_is_batchable("COMMITTED_MODE"));
  assert!(sql_is_batchable("STARTLE"));
}

#[test]
fn set_constraints_never_syncs_a_session_guc() {
  assert!(!sql_syncs_guc("SET CONSTRAINTS ALL IMMEDIATE"));
  assert!(!sql_syncs_guc("SET CONSTRAINTS ALL DEFERRED"));
  assert!(!sql_syncs_guc("set constraints all deferred"));
  assert!(!sql_syncs_guc("SET\nCONSTRAINTS ALL IMMEDIATE"));
  assert!(!sql_syncs_guc("SET /* mode */ CONSTRAINTS ALL"));
  assert!(!sql_syncs_guc("/* ok */ SET CONSTRAINTS ALL"));
}

#[test]
fn guc_verbs_sync_with_word_boundaries() {
  assert!(sql_syncs_guc("SET work_mem = '1MB'"));
  assert!(sql_syncs_guc("/* ok */ SET work_mem = '1MB'"));
  assert!(sql_syncs_guc("SET LOCAL work_mem = '1MB'"));
  assert!(sql_syncs_guc("set search_path = public"));
  assert!(sql_syncs_guc("RESET ALL"));
  assert!(sql_syncs_guc("DISCARD ALL"));
  assert!(sql_syncs_guc("ROLLBACK"));
  assert!(sql_syncs_guc("COMMIT"));
  assert!(sql_syncs_guc("RELEASE s"));
  assert!(sql_syncs_guc("SAVEPOINT s"));
}

#[test]
fn non_guc_statements_and_prefixes_do_not_sync() {
  assert!(!sql_syncs_guc("SELECT 1"));
  assert!(!sql_syncs_guc("SETUP session"));
  assert!(!sql_syncs_guc("SETTINGS_VIEW"));
  assert!(!sql_syncs_guc("/* ok */ SELECT 1"));
  assert!(!sql_syncs_guc("-- c\nINSERT INTO t VALUES (1)"));
}
