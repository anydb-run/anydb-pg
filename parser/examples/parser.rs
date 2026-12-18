//! Parse a query and a data-modification statement, then inspect the arena.

use anydb_pg_parser::{Error, Node, SetExpr, Stmt, parse};

/// Builds a diagnostic for an arena invariant that the parser should have
/// guaranteed.
fn missing(sql: &str, what: &str) -> Error {
  Error::semantic(sql, 0, format!("expected {what}"))
}

fn main() -> anydb_pg_parser::Result<()> {
  let sql = "WITH RECURSIVE t(n) AS \
             (SELECT 1 UNION ALL SELECT n + 1 FROM t WHERE n < 5) \
             SELECT * FROM t";
  let parsed = parse(sql)?;

  let stmt_id = *parsed
    .stmt_li
    .first()
    .ok_or_else(|| missing(sql, "a statement"))?;
  let stmt = parsed
    .stmt(stmt_id)
    .as_select()
    .ok_or_else(|| missing(sql, "a SELECT statement"))?;
  let with = stmt
    .with
    .as_ref()
    .ok_or_else(|| missing(sql, "a WITH clause"))?;
  assert!(with.recursive);
  let cte_id = *parsed
    .arena
    .list_slice(with.cte_li)
    .first()
    .ok_or_else(|| missing(sql, "a common table expression"))?;
  let Node::Cte(cte) = parsed.arena.node(cte_id) else {
    return Err(missing(sql, "a CTE node"));
  };
  assert_eq!(cte.name.as_str(), "t");

  let inner = parsed
    .arena
    .stmt(cte.query)
    .as_select()
    .ok_or_else(|| missing(sql, "an inner SELECT"))?;
  let Node::SetExpr(SetExpr::SetOp { all, .. }) = parsed.arena.node(inner.body) else {
    return Err(missing(sql, "a set operation"));
  };
  assert!(all);

  let insert_sql = "INSERT INTO t (a, b) VALUES (1, 2), (3, 4) \
                    ON CONFLICT (a) DO UPDATE SET b = excluded.b RETURNING *";
  let parsed = parse(insert_sql)?;
  let insert_id = *parsed
    .stmt_li
    .first()
    .ok_or_else(|| missing(insert_sql, "a statement"))?;
  let Stmt::Insert(insert) = parsed.stmt(insert_id) else {
    return Err(missing(insert_sql, "an INSERT statement"));
  };
  assert!(insert.on_conflict.is_some());
  assert!(!parsed.arena.list_slice(insert.returning_li).is_empty());

  Ok(())
}
