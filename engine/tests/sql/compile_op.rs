//! Exact `SUM`, bounded top-N sort and the physical compiler.

use core::cell::RefCell;
use std::{error, rc::Rc};

use anydb_base::{DatabaseId, OrgId, OwnedDatum, RoleId, SchemaId, SqlType, TimeoutBudget};
use anydb_exec::{
  AggSpec, AggregateExec, DataRow, ExecContext, PhysExec, ScalarExpr, SortKeySpec, SortedExec,
  ValuesExec, compile,
};
use anydb_pg_binder::{SchemaSnapshotExt, bind_sql};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_plan::{AggFunc, BindContext, CatalogView, PlanNode, RoleContext, SchemaSnapshot};
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_sql_ir::{NullOrder, SortDir};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn value_exec(type_li: Vec<SqlType>, row_li: Vec<DataRow>) -> Box<PhysExec<ScopedMemKvStore>> {
  Box::new(PhysExec::Values(ValuesExec::new(type_li, row_li)))
}

fn int(value: i64) -> OwnedDatum {
  OwnedDatum::Int8(value)
}

async fn collect(
  exec: &mut PhysExec<ScopedMemKvStore>,
  context: &mut ExecContext<PgDialect, NoSysView, ScopedMemKvStore>,
) -> Result<Vec<DataRow>, Box<dyn error::Error>> {
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(context).await? {
    out.extend(chunk.row_iter());
  }
  Ok(out)
}

#[test]
fn sum_keeps_exact_wide_integer_total() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let input = value_exec(
      vec![SqlType::Int8],
      vec![vec![int(i64::MAX)], vec![int(i64::MAX - 1)]],
    );
    let exec = AggregateExec::new(
      input,
      Vec::new(),
      Vec::new(),
      vec![AggSpec::new(AggFunc::Sum, Some(ScalarExpr::Col(0)))],
      vec![SqlType::Numeric],
    );
    let mut exec = PhysExec::Aggregate(Box::new(exec));
    let mut context = ExecContext::new(TimeoutBudget::empty());
    let row_li = collect(&mut exec, &mut context).await?;
    assert_eq!(row_li.len(), 1);
    match &row_li[0][0] {
      OwnedDatum::Numeric(value) => {
        assert_eq!(value.to_string(), "18446744073709551613");
      }
      other => return Err(format!("expected numeric, got {other:?}").into()),
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn top_n_keeps_only_the_smallest_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let input = value_exec(
      vec![SqlType::Int8],
      vec![
        vec![int(5)],
        vec![int(3)],
        vec![int(1)],
        vec![int(4)],
        vec![int(2)],
      ],
    );
    let key_li = vec![SortKeySpec {
      col: 0,
      dir: SortDir::Asc,
      null_order: NullOrder::Last,
    }];
    let mut exec = PhysExec::Sort(Box::new(
      SortedExec::new(input, vec![SqlType::Int8], key_li).with_limit(3),
    ));
    let mut context = ExecContext::new(TimeoutBudget::empty());
    let row_li = collect(&mut exec, &mut context).await?;
    let value_li: Vec<i64> = row_li
      .iter()
      .map(|row| match row[0] {
        OwnedDatum::Int8(value) => Ok(value),
        _ => Err("unexpected datum"),
      })
      .collect::<Result<_, _>>()?;
    assert_eq!(value_li, vec![1, 2, 3]);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn compiler_join_rebases_right_keys() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let schema = SchemaSnapshot::from_ddl("CREATE TABLE a (x int8); CREATE TABLE b (y int8);")?;
    let context = BindContext::<PgDialect>::new(
      OrgId::new(1),
      DatabaseId::new(1),
      anydb_plan::OFFLINE_DB_NAME,
      "alice",
    );
    let plan = bind_sql(
      &schema,
      context,
      RoleContext::role(RoleId::new(1)),
      "SELECT * FROM a JOIN b ON a.x = b.y",
    )?;
    let leaf = Rc::new(RefCell::new(
      move |_: &anydb_plan::PlanRef<'_>, _: anydb_plan::PlanId| {
        // Each scan also exposes `tableoid`, `xmin` and `ctid`.
        Ok(Some(Box::new(PhysExec::Values(ValuesExec::new(
          vec![
            SqlType::Int8,
            SqlType::Oid,
            SqlType::Xid,
            SqlType::Xid,
            SqlType::Xid,
            SqlType::Xid,
            SqlType::Tid,
          ],
          vec![vec![
            int(7),
            OwnedDatum::Oid(0),
            int(0),
            int(0),
            int(0),
            int(0),
            OwnedDatum::Text("(0,0)".into()),
          ]],
        )))))
      },
    ));
    let mut exec = compile::<PgDialect, NoSysView, ScopedMemKvStore, _>(&plan, Rc::clone(&leaf))?;
    let mut context = ExecContext::new(TimeoutBudget::empty());
    let row_li = collect(&mut exec, &mut context).await?;
    assert_eq!(row_li, vec![vec![int(7), int(7)]]);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn compiler_rejects_invalid_window_frame() -> TestResult {
  let schema = SchemaSnapshot::from_ddl("CREATE TABLE t (x int8);")?;
  let context = BindContext::<PgDialect>::new(
    OrgId::new(1),
    DatabaseId::new(1),
    anydb_plan::OFFLINE_DB_NAME,
    "alice",
  );
  let plan = bind_sql(
    &schema,
    context,
    RoleContext::role(RoleId::new(1)),
    "SELECT sum(x) OVER (ORDER BY x ROWS BETWEEN CURRENT ROW AND 1 PRECEDING) FROM t",
  )?;
  let leaf = Rc::new(RefCell::new(
    move |_: &anydb_plan::PlanRef<'_>, _: anydb_plan::PlanId| {
      Ok(Some(Box::new(PhysExec::Values(ValuesExec::new(
        vec![SqlType::Int8],
        Vec::new(),
      )))))
    },
  ));
  assert!(compile::<PgDialect, NoSysView, ScopedMemKvStore, _>(&plan, Rc::clone(&leaf)).is_err());
  Ok(())
}

#[test]
fn sum_float4_stays_float4() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let input = value_exec(
      vec![SqlType::Float4],
      vec![vec![OwnedDatum::Float4(1.5)], vec![OwnedDatum::Float4(2.5)]],
    );
    let exec = AggregateExec::new(
      input,
      Vec::new(),
      Vec::new(),
      vec![AggSpec::new(AggFunc::Sum, Some(ScalarExpr::Col(0)))],
      vec![SqlType::Float4],
    );
    let mut exec = PhysExec::Aggregate(Box::new(exec));
    let mut context = ExecContext::new(TimeoutBudget::empty());
    let row_li = collect(&mut exec, &mut context).await?;
    assert!(matches!(row_li[0][0], OwnedDatum::Float4(value) if value == 4.0));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn compiler_lowers_pure_operators() -> TestResult {
  let schema = SchemaSnapshot::from_ddl("CREATE TABLE t (id int8);")?;
  let context = BindContext::<PgDialect>::new(
    OrgId::new(1),
    DatabaseId::new(1),
    anydb_plan::OFFLINE_DB_NAME,
    "alice",
  );
  let plan = bind_sql(
    &schema,
    context,
    RoleContext::role(RoleId::new(1)),
    "SELECT id + 1 FROM t",
  )?;
  let leaf = Rc::new(RefCell::new(
    move |_: &anydb_plan::PlanRef<'_>, _: anydb_plan::PlanId| {
      Ok(Some(Box::new(PhysExec::Values(ValuesExec::new(
        vec![SqlType::Int8],
        vec![vec![int(1)], vec![int(2)]],
      )))))
    },
  ));
  let exec = compile::<PgDialect, NoSysView, ScopedMemKvStore, _>(&plan, Rc::clone(&leaf))?;
  assert_eq!(exec.schema(), &[SqlType::Int8]);
  Ok(())
}

fn bind_plan(ddl: &str, sql: &str) -> Result<anydb_plan::PlanIr, Box<dyn error::Error>> {
  let schema = SchemaSnapshot::from_ddl(ddl)?;
  let context = BindContext::<PgDialect>::new(
    OrgId::new(1),
    DatabaseId::new(1),
    anydb_plan::OFFLINE_DB_NAME,
    "alice",
  );
  Ok(bind_sql(
    &schema,
    context,
    RoleContext::role(RoleId::new(1)),
    sql,
  )?)
}

#[test]
fn compiler_applies_having_over_aggregate_results() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let plan = bind_plan(
      "CREATE TABLE t (x int8);",
      "SELECT x, count(*) FROM t GROUP BY x HAVING count(*) > 1",
    )?;
    let leaf = Rc::new(RefCell::new(
      move |_: &anydb_plan::PlanRef<'_>, _: anydb_plan::PlanId| {
        Ok(Some(Box::new(PhysExec::Values(ValuesExec::new(
          vec![
            SqlType::Int8,
            SqlType::Oid,
            SqlType::Xid,
            SqlType::Xid,
            SqlType::Xid,
            SqlType::Xid,
            SqlType::Tid,
          ],
          vec![
            vec![
              int(1),
              OwnedDatum::Oid(0),
              int(0),
              int(0),
              int(0),
              int(0),
              OwnedDatum::Text("(0,0)".into()),
            ],
            vec![
              int(1),
              OwnedDatum::Oid(0),
              int(0),
              int(0),
              int(0),
              int(0),
              OwnedDatum::Text("(0,0)".into()),
            ],
            vec![
              int(2),
              OwnedDatum::Oid(0),
              int(0),
              int(0),
              int(0),
              int(0),
              OwnedDatum::Text("(0,0)".into()),
            ],
          ],
        )))))
      },
    ));
    let mut exec = compile::<PgDialect, NoSysView, ScopedMemKvStore, _>(&plan, Rc::clone(&leaf))?;
    let mut context = ExecContext::new(TimeoutBudget::empty());
    let row_li = collect(&mut exec, &mut context).await?;
    assert_eq!(row_li, vec![vec![int(1), int(2)]]);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn compiler_applies_qualify_after_window_results() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let plan = bind_plan(
      "CREATE TABLE t (x int8);",
      "SELECT x FROM t QUALIFY row_number() OVER (ORDER BY x) = 1",
    )?;
    let leaf = Rc::new(RefCell::new(
      move |_: &anydb_plan::PlanRef<'_>, _: anydb_plan::PlanId| {
        Ok(Some(Box::new(PhysExec::Values(ValuesExec::new(
          vec![
            SqlType::Int8,
            SqlType::Oid,
            SqlType::Xid,
            SqlType::Xid,
            SqlType::Xid,
            SqlType::Xid,
            SqlType::Tid,
          ],
          vec![
            vec![
              int(3),
              OwnedDatum::Oid(0),
              int(0),
              int(0),
              int(0),
              int(0),
              OwnedDatum::Text("(0,0)".into()),
            ],
            vec![
              int(1),
              OwnedDatum::Oid(0),
              int(0),
              int(0),
              int(0),
              int(0),
              OwnedDatum::Text("(0,0)".into()),
            ],
            vec![
              int(2),
              OwnedDatum::Oid(0),
              int(0),
              int(0),
              int(0),
              int(0),
              OwnedDatum::Text("(0,0)".into()),
            ],
          ],
        )))))
      },
    ));
    let mut exec = compile::<PgDialect, NoSysView, ScopedMemKvStore, _>(&plan, Rc::clone(&leaf))?;
    let mut context = ExecContext::new(TimeoutBudget::empty());
    let row_li = collect(&mut exec, &mut context).await?;
    assert_eq!(row_li, vec![vec![int(1)]]);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn compiler_splits_composite_join_predicate() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let plan = bind_plan(
      "CREATE TABLE a (x int8); CREATE TABLE b (y int8);",
      "SELECT a.x, b.y FROM a JOIN b ON a.x = b.y AND a.x > 0",
    )?;
    let leaf = Rc::new(RefCell::new(
      move |_: &anydb_plan::PlanRef<'_>, _: anydb_plan::PlanId| {
        Ok(Some(Box::new(PhysExec::Values(ValuesExec::new(
          vec![
            SqlType::Int8,
            SqlType::Oid,
            SqlType::Xid,
            SqlType::Xid,
            SqlType::Xid,
            SqlType::Xid,
            SqlType::Tid,
          ],
          vec![
            vec![
              int(2),
              OwnedDatum::Oid(0),
              int(0),
              int(0),
              int(0),
              int(0),
              OwnedDatum::Text("(0,0)".into()),
            ],
            vec![
              int(1),
              OwnedDatum::Oid(0),
              int(0),
              int(0),
              int(0),
              int(0),
              OwnedDatum::Text("(0,0)".into()),
            ],
            vec![
              int(-1),
              OwnedDatum::Oid(0),
              int(0),
              int(0),
              int(0),
              int(0),
              OwnedDatum::Text("(0,0)".into()),
            ],
          ],
        )))))
      },
    ));
    let mut exec = compile::<PgDialect, NoSysView, ScopedMemKvStore, _>(&plan, Rc::clone(&leaf))?;
    let mut context = ExecContext::new(TimeoutBudget::empty());
    let row_li = collect(&mut exec, &mut context).await?;
    let mut pair_li: Vec<(i64, i64)> = row_li
      .iter()
      .map(|row| match (&row[0], &row[1]) {
        (OwnedDatum::Int8(left), OwnedDatum::Int8(right)) => Ok((*left, *right)),
        other => Err(format!("unexpected pair {other:?}")),
      })
      .collect::<Result<_, _>>()?;
    pair_li.sort_unstable();
    assert_eq!(pair_li, vec![(1, 1), (2, 2)]);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn compiler_executes_scalar_subquery_before_filtering() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let schema = SchemaSnapshot::from_ddl("CREATE TABLE t (x int8); CREATE TABLE s (x int8);")?;
    let context = BindContext::<PgDialect>::new(
      OrgId::new(1),
      DatabaseId::new(1),
      anydb_plan::OFFLINE_DB_NAME,
      "alice",
    );
    let plan = bind_sql(
      &schema,
      context,
      RoleContext::role(RoleId::new(1)),
      "SELECT x FROM t WHERE x = (SELECT max(x) FROM s)",
    )?;
    let t_id = schema
      .table_by_name(SchemaId::new(1), "t")
      .ok_or("missing t")?
      .meta
      .table_id;
    let s_id = schema
      .table_by_name(SchemaId::new(1), "s")
      .ok_or("missing s")?
      .meta
      .table_id;
    let leaf = Rc::new(RefCell::new(
      move |plan_ref: &anydb_plan::PlanRef<'_>, id: anydb_plan::PlanId| {
        let table_id = match plan_ref.node(id) {
          Some(PlanNode::Scan(scan)) => scan.table_id,
          _ => return Ok(None),
        };
        let row_li = if table_id == t_id {
          vec![
            vec![
              int(5),
              OwnedDatum::Oid(0),
              int(0),
              int(0),
              int(0),
              int(0),
              OwnedDatum::Text("(0,0)".into()),
            ],
            vec![
              int(9),
              OwnedDatum::Oid(0),
              int(0),
              int(0),
              int(0),
              int(0),
              OwnedDatum::Text("(0,0)".into()),
            ],
          ]
        } else if table_id == s_id {
          vec![
            vec![
              int(3),
              OwnedDatum::Oid(0),
              int(0),
              int(0),
              int(0),
              int(0),
              OwnedDatum::Text("(0,0)".into()),
            ],
            vec![
              int(5),
              OwnedDatum::Oid(0),
              int(0),
              int(0),
              int(0),
              int(0),
              OwnedDatum::Text("(0,0)".into()),
            ],
          ]
        } else {
          return Ok(None);
        };
        Ok(Some(Box::new(PhysExec::Values(ValuesExec::new(
          vec![
            SqlType::Int8,
            SqlType::Oid,
            SqlType::Xid,
            SqlType::Xid,
            SqlType::Xid,
            SqlType::Xid,
            SqlType::Tid,
          ],
          row_li,
        )))))
      },
    ));
    let mut exec = compile::<PgDialect, NoSysView, ScopedMemKvStore, _>(&plan, Rc::clone(&leaf))?;
    let mut context = ExecContext::new(TimeoutBudget::empty());
    let row_li = collect(&mut exec, &mut context).await?;
    assert_eq!(row_li, vec![vec![int(5)]]);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn sum_smallint_widens_to_int8() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let input = value_exec(
      vec![SqlType::Int2],
      vec![
        vec![OwnedDatum::Int2(30_000)],
        vec![OwnedDatum::Int2(30_000)],
      ],
    );
    let exec = AggregateExec::new(
      input,
      Vec::new(),
      Vec::new(),
      vec![AggSpec::new(AggFunc::Sum, Some(ScalarExpr::Col(0)))],
      vec![SqlType::Int8],
    );
    let mut exec = PhysExec::Aggregate(Box::new(exec));
    let mut context = ExecContext::new(TimeoutBudget::empty());
    let row_li = collect(&mut exec, &mut context).await?;
    assert_eq!(row_li, vec![vec![int(60_000)]]);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn compiler_reexecutes_correlated_lateral_per_row() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let plan = bind_plan(
      "CREATE TABLE t (x int8);",
      "SELECT t.x, s.y FROM t, LATERAL (SELECT t.x + 1 AS y) s",
    )?;
    let leaf = Rc::new(RefCell::new(
      move |_: &anydb_plan::PlanRef<'_>, _: anydb_plan::PlanId| {
        Ok(Some(Box::new(PhysExec::Values(ValuesExec::new(
          vec![
            SqlType::Int8,
            SqlType::Oid,
            SqlType::Xid,
            SqlType::Xid,
            SqlType::Xid,
            SqlType::Xid,
            SqlType::Tid,
          ],
          vec![
            vec![
              int(1),
              OwnedDatum::Oid(0),
              int(0),
              int(0),
              int(0),
              int(0),
              OwnedDatum::Text("(0,0)".into()),
            ],
            vec![
              int(4),
              OwnedDatum::Oid(0),
              int(0),
              int(0),
              int(0),
              int(0),
              OwnedDatum::Text("(0,0)".into()),
            ],
          ],
        )))))
      },
    ));
    let mut exec = compile::<PgDialect, NoSysView, ScopedMemKvStore, _>(&plan, leaf)?;
    let mut context = ExecContext::new(TimeoutBudget::empty());
    let row_li = collect(&mut exec, &mut context).await?;
    let mut pair_li: Vec<(i64, i64)> = row_li
      .iter()
      .map(|row| match (&row[0], &row[1]) {
        (OwnedDatum::Int8(left), OwnedDatum::Int8(right)) => Ok((*left, *right)),
        other => Err(format!("unexpected pair {other:?}")),
      })
      .collect::<Result<_, _>>()?;
    pair_li.sort_unstable();
    assert_eq!(pair_li, vec![(1, 2), (4, 5)]);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn compiler_iterates_recursive_cte_work_table() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let plan = bind_plan(
      "CREATE TABLE unused (x int8);",
      "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 3) \
       SELECT n FROM r",
    )?;
    let leaf = Rc::new(RefCell::new(
      move |_: &anydb_plan::PlanRef<'_>, _: anydb_plan::PlanId| Ok(None),
    ));
    let mut exec = compile::<PgDialect, NoSysView, ScopedMemKvStore, _>(&plan, leaf)?;
    let mut context = ExecContext::new(TimeoutBudget::empty());
    let row_li = collect(&mut exec, &mut context).await?;
    let value_li: Vec<i64> = row_li
      .iter()
      .map(|row| match row[0] {
        OwnedDatum::Int4(value) => Ok(i64::from(value)),
        _ => Err("unexpected datum"),
      })
      .collect::<Result<_, _>>()?;
    assert_eq!(value_li, vec![1, 2, 3]);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn compiler_lowers_lag_and_lead_with_offset_and_default() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let plan = bind_plan(
      "CREATE TABLE t (x int8);",
      "SELECT x, lag(x, 2, -1) OVER (ORDER BY x), lead(x, 1, 99) OVER (ORDER BY x) FROM t",
    )?;
    let leaf = Rc::new(RefCell::new(
      move |_: &anydb_plan::PlanRef<'_>, _: anydb_plan::PlanId| {
        Ok(Some(Box::new(PhysExec::Values(ValuesExec::new(
          vec![
            SqlType::Int8,
            SqlType::Oid,
            SqlType::Xid,
            SqlType::Xid,
            SqlType::Xid,
            SqlType::Xid,
            SqlType::Tid,
          ],
          vec![
            vec![
              int(10),
              OwnedDatum::Oid(0),
              int(0),
              int(0),
              int(0),
              int(0),
              OwnedDatum::Text("(0,0)".into()),
            ],
            vec![
              int(20),
              OwnedDatum::Oid(0),
              int(0),
              int(0),
              int(0),
              int(0),
              OwnedDatum::Text("(0,0)".into()),
            ],
            vec![
              int(30),
              OwnedDatum::Oid(0),
              int(0),
              int(0),
              int(0),
              int(0),
              OwnedDatum::Text("(0,0)".into()),
            ],
          ],
        )))))
      },
    ));
    let mut exec = compile::<PgDialect, NoSysView, ScopedMemKvStore, _>(&plan, leaf)?;
    let mut context = ExecContext::new(TimeoutBudget::empty());
    let row_li = collect(&mut exec, &mut context).await?;
    assert_eq!(
      row_li,
      vec![
        vec![int(10), int(-1), int(20)],
        vec![int(20), int(-1), int(30)],
        vec![int(30), int(10), int(99)],
      ]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
