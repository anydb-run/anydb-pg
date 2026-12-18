//! Recursive binding must fail with `54001` instead of exhausting the stack.

use anydb_base::RoleId;
use anydb_pg_binder::{SchemaSnapshotExt, bind_sql};
use anydb_plan::{Error, RoleContext, SchemaSnapshot};

use crate::support::{ctx, role};

const MAX_SQLSTATE: &str = "54001";

fn schema() -> SchemaSnapshot {
  SchemaSnapshot::from_ddl("CREATE TABLE t (a int8);").expect("schema")
}

fn bind(sql: &str) -> Result<(), Error> {
  bind_sql(&schema(), ctx(), role(), sql).map(|_| ())
}

#[test]
fn flat_operator_chain_hits_the_bind_stack_budget() {
  // A flat `AND` chain has no syntactic nesting, so the parser accepts it while
  // the binder recurses once per node.
  let sql = format!("SELECT 1 FROM t WHERE {}a = 0", "a = 0 AND ".repeat(50_000));
  let error = bind(&sql).expect_err("stack budget");
  assert!(matches!(error, Error::StackDepthExceeded), "{error}");
  assert_eq!(error.sqlstate(), MAX_SQLSTATE);

  let sql = format!("SELECT {}a FROM t", "a + ".repeat(50_000) + "a");
  let error = bind(&sql).expect_err("stack budget");
  assert!(matches!(error, Error::StackDepthExceeded), "{error}");
}

#[test]
fn nested_set_operation_hits_the_bind_stack_budget() {
  let sql = "SELECT 1 UNION ".repeat(50_000) + "SELECT 1";
  let error = bind(&sql).expect_err("stack budget");
  assert!(matches!(error, Error::StackDepthExceeded), "{error}");
  assert_eq!(error.sqlstate(), MAX_SQLSTATE);
}

#[test]
fn flat_join_chain_hits_the_bind_stack_budget() {
  let depth = 50_000;
  let mut sql = String::from("SELECT 1 FROM t AS a0");
  for i in 0..depth {
    sql.push_str(&format!(" JOIN t AS a{} ON a{}.a = a{}.a", i + 1, i, i + 1));
  }
  let error = bind(&sql).expect_err("stack budget");
  assert!(matches!(error, Error::StackDepthExceeded), "{error}");
}

#[test]
fn nested_call_and_subselect_stop_before_overflow() {
  let call_sql = format!("SELECT {}1{}", "abs(".repeat(4_000), ")".repeat(4_000));
  let subselect = format!("SELECT {}1{}", "(SELECT ".repeat(4_000), ")".repeat(4_000));
  for sql in [call_sql, subselect] {
    let error = bind(&sql).expect_err("stack limit");
    assert_eq!(error.sqlstate(), MAX_SQLSTATE, "{error}");
  }
}

#[test]
fn row_security_policy_depth_is_bounded() {
  let flat = format!("{}a = 0", "a = 0 AND ".repeat(50_000));
  let nested = format!("{}a{}", "abs(".repeat(4_000), ")".repeat(4_000));
  for using in [flat, nested] {
    let ddl = format!(
      "CREATE TABLE t (a int8);\
       CREATE POLICY p ON t USING ({using});\
       ALTER TABLE t ENABLE ROW LEVEL SECURITY;"
    );
    let sqlstate = match SchemaSnapshot::from_ddl(&ddl) {
      Ok(schema) => bind_sql(
        &schema,
        ctx(),
        RoleContext::role(RoleId::new(2)),
        "SELECT a FROM t",
      )
      .expect_err("policy depth")
      .sqlstate(),
      Err(error) => error.sqlstate(),
    };
    assert_eq!(sqlstate, MAX_SQLSTATE);
  }
}

#[test]
fn ordinary_depth_still_binds() {
  let sql = format!("SELECT 1 FROM t WHERE {}a = 0", "a = 0 AND ".repeat(16));
  bind(&sql).expect("moderate depth");
}
