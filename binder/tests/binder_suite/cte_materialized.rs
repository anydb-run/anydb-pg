//! CTE `MATERIALIZED` / `NOT MATERIALIZED` plan decisions.

use anydb_plan::{Error, PlanIr};

use crate::bind_support::{bind, schema};

fn cte_materialized(plan: &PlanIr) -> Vec<bool> {
  plan.cte_li.iter().map(|cte| cte.materialized).collect()
}

#[test]
fn explicit_materialization_hints_win() -> Result<(), Error> {
  let schema = schema()?;
  let plan = bind(
    &schema,
    "WITH x AS MATERIALIZED (SELECT id FROM t) SELECT id FROM x",
  )?;
  assert_eq!(cte_materialized(&plan), vec![true]);

  let plan = bind(
    &schema,
    "WITH x AS NOT MATERIALIZED (SELECT random() AS id) \
     SELECT a.id, b.id FROM x a, x b",
  )?;
  assert_eq!(cte_materialized(&plan), vec![false]);
  Ok(())
}

#[test]
fn default_inlines_single_safe_reference() -> Result<(), Error> {
  let schema = schema()?;
  let plan = bind(&schema, "WITH x AS (SELECT id FROM t) SELECT id FROM x")?;
  assert_eq!(cte_materialized(&plan), vec![false]);
  Ok(())
}

#[test]
fn multiple_references_or_volatile_call_materializes() -> Result<(), Error> {
  let schema = schema()?;
  let plan = bind(
    &schema,
    "WITH x AS (SELECT id FROM t) SELECT a.id FROM x a, x b",
  )?;
  assert_eq!(cte_materialized(&plan), vec![true]);

  let plan = bind(&schema, "WITH x AS (SELECT random()) SELECT * FROM x")?;
  assert_eq!(cte_materialized(&plan), vec![true]);

  let plan = bind(
    &schema,
    "WITH x AS (SELECT nextval('s') AS v) SELECT v FROM x",
  )?;
  assert_eq!(cte_materialized(&plan), vec![true]);
  Ok(())
}

#[test]
fn nested_cte_tracks_references_per_scope() -> Result<(), Error> {
  let schema = schema()?;
  let plan = bind(
    &schema,
    "WITH a AS (SELECT id FROM t), \
          b AS (SELECT id FROM a), \
          c AS (SELECT id FROM a) \
     SELECT b.id, c.id FROM b, c",
  )?;
  assert_eq!(cte_materialized(&plan), vec![true, false, false]);
  Ok(())
}

#[test]
fn modifying_and_recursive_ctes_keep_their_paths() -> Result<(), Error> {
  let schema = schema()?;
  let plan = bind(
    &schema,
    "WITH ins AS (INSERT INTO plain (id, name) VALUES (1, 'a') RETURNING id) \
     SELECT a.id, b.id FROM ins a, ins b",
  )?;
  assert!(plan.cte_li.is_empty());
  assert_eq!(plan.dml_cte_li.len(), 1);

  let plan = bind(
    &schema,
    "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 3) \
     SELECT * FROM r",
  )?;
  assert!(plan.cte_li.is_empty());
  assert_eq!(plan.recursive_cte_li.len(), 1);
  Ok(())
}
