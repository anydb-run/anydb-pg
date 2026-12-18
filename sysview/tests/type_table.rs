//! `pg_type` OID and `typlen` consistency.

use anydb_pg_sysview::{TYPE_LI, type_by_name, type_by_oid};

#[test]
fn tsquery_and_gtsvector_oids_do_not_collide() {
  let tsquery = type_by_oid(3615).expect("tsquery");
  assert_eq!(tsquery.name, "tsquery");
  assert_eq!(tsquery.array, 3645, "tsquery.typarray");

  let tsquery_array = type_by_oid(3645).expect("_tsquery");
  assert_eq!(tsquery_array.name, "_tsquery");
  assert_eq!(tsquery_array.elem, 3615);

  let gtsvector = type_by_oid(3642).expect("gtsvector");
  assert_eq!(gtsvector.name, "gtsvector");
  assert_eq!(gtsvector.array, 3644, "gtsvector.typarray");

  let gtsvector_array = type_by_oid(3644).expect("_gtsvector");
  assert_eq!(gtsvector_array.name, "_gtsvector");
  assert_eq!(gtsvector_array.elem, 3642);

  assert_eq!(type_by_name("gtsvector").map(|row| row.oid), Some(3642));
  assert_eq!(type_by_name("_gtsvector").map(|row| row.oid), Some(3644));
  assert_eq!(type_by_name("_tsquery").map(|row| row.oid), Some(3645));
}

#[test]
fn fixed_width_typlen_matches_postgresql() {
  for (name, len) in [
    ("point", 16),
    ("circle", 24),
    ("aclitem", 16),
    ("unknown", -2),
  ] {
    assert_eq!(type_by_name(name).map(|row| row.len), Some(len), "{name}");
  }
}

#[test]
fn oid_and_name_indexes_agree_for_every_row() {
  for row in TYPE_LI {
    assert_eq!(
      type_by_oid(row.oid).map(|found| found.name),
      Some(row.name),
      "oid {}",
      row.oid
    );
    assert_eq!(
      type_by_name(row.name).map(|found| found.oid),
      Some(row.oid),
      "name {}",
      row.name
    );
  }
}
