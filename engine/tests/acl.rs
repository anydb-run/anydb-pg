//! Consolidated `acl` integration test suite.

mod acl_suite;
#[path = "support/auth.rs"]
mod auth;
#[path = "acl/auth_error_classification.rs"]
mod auth_error_classification;
#[path = "acl/auth.rs"]
mod auth_test;
#[path = "support/identity.rs"]
mod identity;
#[path = "acl/issue07f3e2_definer_strict.rs"]
mod issue07f3e2_definer_strict;
#[path = "acl/issue07f3e2a_owner_acl.rs"]
mod issue07f3e2a_owner_acl;
#[path = "acl/issue07f3e2b_routine_owner.rs"]
mod issue07f3e2b_routine_owner;
#[path = "acl/issue07f3e2c_qualified_routine.rs"]
mod issue07f3e2c_qualified_routine;
#[path = "acl/issue07f3e2d_pending_routine_owner.rs"]
mod issue07f3e2d_pending_routine_owner;
#[path = "acl/issue07f3e3_acl_seq_opener.rs"]
mod issue07f3e3_acl_seq_opener;
#[path = "acl/issue07f3e4a_clone_owner.rs"]
mod issue07f3e4a_clone_owner;
#[path = "acl/issue07f3e4c_acl_clone_auth.rs"]
mod issue07f3e4c_acl_clone_auth;
#[path = "acl/issue07f3e4f_cross_org_login.rs"]
mod issue07f3e4f_cross_org_login;
#[path = "support/lookup.rs"]
mod lookup;
#[path = "support/owner.rs"]
mod owner;
#[path = "support/pl_sql.rs"]
mod pl_sql;
#[path = "acl/r4e2a1_security_fix.rs"]
mod r4e2a1_security_fix;
#[path = "acl/r4e2b2_acl_org.rs"]
mod r4e2b2_acl_org;
#[path = "acl/r4e2b3_drop_org_reclaim.rs"]
mod r4e2b3_drop_org_reclaim;
#[path = "acl/r5c4_auth_invalidation.rs"]
mod r5c4_auth_invalidation;
#[path = "acl/r5c4_auth_lookup.rs"]
mod r5c4_auth_lookup;
#[path = "acl/r7e13_view_dml_privilege.rs"]
mod r7e13_view_dml_privilege;
#[path = "acl/r7e20_view_dml_read_priv.rs"]
mod r7e20_view_dml_read_priv;
#[path = "support/simple.rs"]
mod simple;
#[path = "support/statement.rs"]
mod statement;
mod support;
#[path = "support/watch.rs"]
mod watch;
