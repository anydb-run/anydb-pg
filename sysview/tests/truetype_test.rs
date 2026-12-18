//! `information_schema._pg_truetypid` and `_pg_truetypmod` behavior.

use anydb_base::{DatabaseId, OrgId, OwnedDatum, RoleId, SqlArray, SqlType};
use anydb_pg_sysview::{SessionAuth, SnapshotSource, SysContext, SysFuncEval};

fn text(value: &str) -> OwnedDatum {
  OwnedDatum::Text(value.into())
}

fn int(value: i64) -> OwnedDatum {
  OwnedDatum::Int8(value)
}

/// Packs one composite row as a text array with `0` in every unset field.
fn row(field_li: &[(usize, &str)]) -> OwnedDatum {
  let width = field_li.iter().map(|(idx, _)| idx + 1).max().unwrap_or(0);
  let mut cell_li: Vec<OwnedDatum> = (0..width).map(|_| text("0")).collect();
  for (idx, value) in field_li {
    cell_li[*idx] = text(value);
  }
  OwnedDatum::Array(SqlArray::from_owned_slice(SqlType::Text, &cell_li).expect("composite row"))
}

/// `pg_attribute` fields `atttypid` and `atttypmod`.
fn attribute(atttypid: &str, atttypmod: &str) -> OwnedDatum {
  row(&[(2, atttypid), (8, atttypmod)])
}

/// `pg_type` fields `typtype`, `typbasetype` and `typtypmod`.
fn typ(typtype: &str, typbasetype: &str, typtypmod: &str) -> OwnedDatum {
  row(&[(6, typtype), (24, typbasetype), (25, typtypmod)])
}

fn setup() -> (SnapshotSource, SysContext) {
  let session = SessionAuth::database_scoped(
    OrgId::new(1),
    DatabaseId::new(1),
    RoleId::new(10),
    "anydb",
    "org_a",
    "alice",
  );
  (
    SnapshotSource::default(),
    SysContext::new(session, 1_700_000_000, 4242),
  )
}

fn eval(name: &str, arg_li: &[OwnedDatum]) -> OwnedDatum {
  let (source, ctx) = setup();
  SysFuncEval::new(&ctx, &source)
    .eval(name, arg_li)
    .expect("true type function")
}

#[test]
fn scalar_argument_carries_no_composite_field() {
  for name in [
    "information_schema._pg_truetypid",
    "information_schema._pg_truetypmod",
  ] {
    assert_eq!(eval(name, &[int(23), int(25)]), OwnedDatum::Null);
  }
}

#[test]
fn null_argument_returns_null() {
  for name in [
    "information_schema._pg_truetypid",
    "information_schema._pg_truetypmod",
  ] {
    assert_eq!(
      eval(name, &[OwnedDatum::Null, typ("b", "0", "0")]),
      OwnedDatum::Null
    );
    assert_eq!(
      eval(name, &[attribute("23", "12"), OwnedDatum::Null]),
      OwnedDatum::Null
    );
  }
}

#[test]
fn a_plain_type_uses_the_attribute_definition() {
  assert_eq!(
    eval(
      "information_schema._pg_truetypid",
      &[attribute("23", "12"), typ("b", "0", "0")]
    ),
    OwnedDatum::Oid(23)
  );
  assert_eq!(
    eval(
      "information_schema._pg_truetypmod",
      &[attribute("23", "12"), typ("b", "0", "0")]
    ),
    OwnedDatum::Int4(12)
  );
}

#[test]
fn a_domain_uses_the_base_type_definition() {
  assert_eq!(
    eval(
      "information_schema._pg_truetypid",
      &[attribute("23", "12"), typ("d", "100", "8")]
    ),
    OwnedDatum::Oid(100)
  );
  assert_eq!(
    eval(
      "information_schema._pg_truetypmod",
      &[attribute("23", "12"), typ("d", "100", "8")]
    ),
    OwnedDatum::Int4(8)
  );
}

#[test]
fn a_domain_without_base_metadata_is_null() {
  let incomplete = row(&[(6, "d")]);
  assert_eq!(
    eval(
      "information_schema._pg_truetypid",
      &[attribute("23", "12"), incomplete.clone()]
    ),
    OwnedDatum::Null
  );
  assert_eq!(
    eval(
      "information_schema._pg_truetypmod",
      &[attribute("23", "12"), incomplete]
    ),
    OwnedDatum::Null
  );
}
