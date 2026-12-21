//! Engine lock collection regression migrated from inline lock_table/exec tests.

use anydb_pg_engine::sql::{LockTargetKind, statement_lock_reqs};
use anydb_pg_parser::{TableLockMode, parse};

#[test]
fn drop_index_and_materialized_view_collect_engine_locks() {
  for (sql, kind) in [
    ("DROP INDEX idx", LockTargetKind::Index),
    (
      "DROP MATERIALIZED VIEW mv",
      LockTargetKind::MaterializedView,
    ),
  ] {
    let parsed = parse(sql).expect("parse");
    let mut req_li = Vec::new();
    statement_lock_reqs(&parsed.arena, parsed.stmt_li[0], &mut req_li);
    assert_eq!(req_li.len(), 1);
    assert_eq!(
      req_li[0].0,
      vec![sql.rsplit(' ').next().unwrap().to_owned()]
    );
    assert_eq!(req_li[0].1, TableLockMode::AccessExclusive);
    assert_eq!(req_li[0].2, kind);
  }
}
