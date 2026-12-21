//! Persistable column type checks migrated from inline dml_host/encode tests.

use anydb_base::SqlType;
use anydb_pg_engine::sql::is_persistable_type;

#[test]
fn cidr_and_anyarray_are_persistable() {
  assert!(is_persistable_type(SqlType::Cidr));
  assert!(is_persistable_type(SqlType::AnyArray));
}

#[test]
fn persistable_arrays_have_persistable_element_types() {
  for ty in SqlType::list() {
    if !ty.is_array() || !is_persistable_type(ty) {
      continue;
    }
    let elem = ty.array_element().expect("array type has element");
    assert_ne!(elem, SqlType::AnyArray);
    assert!(
      is_persistable_type(elem),
      "persistable array {ty:?} has unsupported element {elem:?}"
    );
  }
}

#[test]
fn unsupported_families_stay_rejected() {
  for ty in [
    SqlType::Point,
    SqlType::AnyRange,
    SqlType::Int4Range,
    SqlType::Int4MultiRange,
    SqlType::Int2Vector,
  ] {
    assert!(!is_persistable_type(ty), "{ty:?} must be rejected");
  }
}
