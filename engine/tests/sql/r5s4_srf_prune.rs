//! Column pruning must keep set-returning projection items that drive row counts.

use std::error;

use anydb_pg_engine::AnyDbConfig;
use handle::{cell, run};
use hio::MockRuntime;

use crate::{handle, support};

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn pruned_set_returning_column_keeps_row_count() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;
    run(&mut session, "CREATE TABLE t(id int, spare int)").await?;
    run(&mut session, "INSERT INTO t VALUES (1, 9)").await?;

    let out = run(
      &mut session,
      "SELECT q.id FROM (SELECT id, unnest(ARRAY[1,2]::int4[]) x FROM t) q",
    )
    .await?;
    assert_eq!(out.row_li.len(), 2, "multi-element unnest must yield two rows");
    assert_eq!(cell(&out, 0, 0), "1");
    assert_eq!(cell(&out, 1, 0), "1");

    let out = run(
      &mut session,
      "SELECT q.id FROM (SELECT id, unnest(ARRAY[]::int4[]) x FROM t) q",
    )
    .await?;
    assert_eq!(out.row_li.len(), 0, "empty unnest must yield zero rows");

    let out = run(
      &mut session,
      "SELECT q.id FROM (SELECT id, unnest(ARRAY[7]::int4[]) x FROM t) q",
    )
    .await?;
    assert_eq!(out.row_li.len(), 1, "single-element unnest must yield one row");
    assert_eq!(cell(&out, 0, 0), "1");

    let out = run(
      &mut session,
      "SELECT q.id FROM (SELECT id, unnest(ARRAY[1,2]::int4[]) a, unnest(ARRAY[3,4,5]::int4[]) b FROM t) q",
    )
    .await?;
    assert_eq!(out.row_li.len(), 3, "parallel unnests zip to the longest input");
    assert_eq!(cell(&out, 2, 0), "1");

    let out = run(
      &mut session,
      "SELECT pg_catalog.unnest(ARRAY(SELECT pg_catalog.generate_series(1, v.x))) FROM (VALUES (1), (2)) v(x)",
    )
    .await?;
    assert_eq!(out.row_li.len(), 3, "correlated series expands per outer row");
    assert_eq!(cell(&out, 0, 0), "1");
    assert_eq!(cell(&out, 1, 0), "1");
    assert_eq!(cell(&out, 2, 0), "2");
    Ok(())
  })
}
