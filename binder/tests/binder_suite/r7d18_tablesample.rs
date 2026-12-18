//! `TABLESAMPLE` binding, validation and plan attachment.

use anydb_plan::{Error, PlanIr, ir::TableSampleMethod};

use crate::bind_support::{bind, schema};

fn sample_method(plan: &PlanIr) -> TableSampleMethod {
  let (_, sample) = plan.sample_li.first().expect("tablesample plan entry");
  sample.method
}

fn bind_err(sql: &str) -> Error {
  let schema = schema().expect("schema");
  bind(&schema, sql).expect_err("expected bind error")
}

#[test]
fn tablesample_methods_attach_to_scan() -> Result<(), Error> {
  let schema = schema()?;
  let plan = bind(
    &schema,
    "SELECT x.id AS c FROM public.t AS x TABLESAMPLE BERNOULLI (50) REPEATABLE (1)",
  )?;
  assert_eq!(plan.sample_li.len(), 1);
  assert_eq!(sample_method(&plan), TableSampleMethod::Bernoulli);
  assert_eq!(plan.output_li().len(), 1);
  assert_eq!(
    plan.name_li()[plan.output_li()[0].name_id as usize].as_str(),
    "c"
  );
  let (_, sample) = plan.sample_li.first().expect("sample");
  assert!(sample.rate.is_some());
  assert!(sample.repeatable.is_some());

  let plan = bind(&schema, "SELECT id FROM t TABLESAMPLE SYSTEM (10 * 2)")?;
  assert_eq!(sample_method(&plan), TableSampleMethod::System);

  let plan = bind(&schema, "SELECT id FROM t TABLESAMPLE REGIONS ()")?;
  assert_eq!(sample_method(&plan), TableSampleMethod::Regions);
  assert!(plan.sample_li[0].1.rate.is_none());
  Ok(())
}

#[test]
fn tablesample_errors_follow_postgres() {
  let err = bind_err("SELECT id FROM t TABLESAMPLE FOOBAR (1)");
  assert_eq!(err.sqlstate(), "42704");
  assert!(
    err
      .to_string()
      .contains("tablesample method foobar does not exist")
  );

  let err = bind_err("SELECT id FROM t TABLESAMPLE BERNOULLI ()");
  assert_eq!(err.sqlstate(), "2202H");
  assert!(
    err
      .to_string()
      .contains("tablesample method bernoulli requires 1 argument, not 0")
  );

  let err = bind_err("SELECT id FROM t TABLESAMPLE REGIONS (1)");
  assert_eq!(err.sqlstate(), "2202H");
  assert!(
    err
      .to_string()
      .contains("tablesample method regions requires 0 arguments, not 1")
  );

  let err = bind_err("SELECT id FROM t TABLESAMPLE SYSTEM (NULL)");
  assert_eq!(err.sqlstate(), "2202H");
  assert!(
    err
      .to_string()
      .contains("TABLESAMPLE parameter cannot be null")
  );

  let err = bind_err("SELECT id FROM t TABLESAMPLE SYSTEM (50) REPEATABLE (NULL)");
  assert_eq!(err.sqlstate(), "2202G");
  assert!(
    err
      .to_string()
      .contains("TABLESAMPLE REPEATABLE parameter cannot be null")
  );

  for sql in [
    "SELECT id FROM t TABLESAMPLE BERNOULLI (-1)",
    "SELECT id FROM t TABLESAMPLE BERNOULLI (200)",
    "SELECT id FROM t TABLESAMPLE SYSTEM (-1)",
    "SELECT id FROM t TABLESAMPLE SYSTEM (200)",
  ] {
    let err = bind_err(sql);
    assert_eq!(err.sqlstate(), "22023", "{sql}");
    assert!(
      err
        .to_string()
        .contains("sample percentage must be between 0 and 100")
    );
  }
}

#[test]
fn tablesample_rejects_non_tables() {
  let err = bind_err("WITH q AS (SELECT id FROM t) SELECT id FROM q TABLESAMPLE BERNOULLI (1)");
  assert_eq!(err.sqlstate(), "0A000");
  assert!(
    err
      .to_string()
      .contains("TABLESAMPLE clause can only be applied to tables and materialized views")
  );

  let err = bind_err("SELECT q.id FROM (SELECT id FROM t) AS q TABLESAMPLE BERNOULLI (1)");
  assert_eq!(err.sqlstate(), "0A000");
}
