//! Consolidated `session_pl` integration test suite.

#[path = "session_pl/app_compat.rs"]
mod app_compat;
#[path = "support/auth.rs"]
mod auth;
#[path = "session_pl/base0_pg_compat.rs"]
mod base0_pg_compat;
#[path = "support/encoded.rs"]
mod encoded;
#[path = "support/execute.rs"]
mod execute;
#[path = "support/identity.rs"]
mod identity;
#[path = "session_pl/issue07f3e2_pl_host.rs"]
mod issue07f3e2_pl_host;
#[path = "session_pl/issue07f3e3_session_state.rs"]
mod issue07f3e3_session_state;
#[path = "session_pl/issue07f3e4c_identity_sqlstate.rs"]
mod issue07f3e4c_identity_sqlstate;
#[path = "session_pl/issue07f_river.rs"]
mod issue07f_river;
#[path = "session_pl/pgadmin_compat.rs"]
mod pgadmin_compat;
#[path = "session_pl/pl_host_review.rs"]
mod pl_host_review;
#[path = "support/pl_sql.rs"]
mod pl_sql;
#[path = "session_pl/postgrest_compat.rs"]
mod postgrest_compat;
#[path = "session_pl/r7a2c_compute_checkpoint.rs"]
mod r7a2c_compute_checkpoint;
#[path = "session_pl/r7a2c_pl_host_checkpoint.rs"]
mod r7a2c_pl_host_checkpoint;
#[path = "session_pl/r7a2c_row_ambient.rs"]
mod r7a2c_row_ambient;
#[path = "session_pl/r7d4_session_security_and_ddl.rs"]
mod r7d4_session_security_and_ddl;
#[path = "session_pl/routine_txn.rs"]
mod routine_txn;
#[path = "support/session.rs"]
mod session;
#[path = "session_pl/session_guc.rs"]
mod session_guc;
#[path = "session_pl/session_lifecycle.rs"]
mod session_lifecycle;
#[path = "support/simple.rs"]
mod simple;
#[path = "support/stack.rs"]
mod stack;
#[path = "support/statement.rs"]
mod statement;
mod support;
#[path = "session_pl/temp_table_session.rs"]
mod temp_table_session;
#[path = "session_pl/tier2.rs"]
mod tier2;
