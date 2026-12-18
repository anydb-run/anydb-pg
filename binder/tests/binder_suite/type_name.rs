//! Frozen rendered type-name resolution, including PostgreSQL range families.

use anydb_base::SqlType;
use anydb_pg_binder::{resolve_type_and_elem, resolve_type_text};

#[test]
fn range_and_multirange_names_keep_their_family() {
  let case_li = [
    ("int4range", SqlType::Int4Range),
    ("int8range", SqlType::Int8Range),
    ("numrange", SqlType::NumRange),
    ("tsrange", SqlType::TsRange),
    ("tstzrange", SqlType::TsTzRange),
    ("daterange", SqlType::DateRange),
    ("int4multirange", SqlType::Int4MultiRange),
    ("datemultirange", SqlType::DateMultiRange),
  ];
  for (name, want) in case_li {
    assert_eq!(resolve_type_text(name), Some(want), "{name}");
    assert_eq!(resolve_type_text(&name.to_ascii_uppercase()), Some(want));
    assert_eq!(resolve_type_text(&format!("pg_catalog.{name}")), Some(want));
  }
}

#[test]
fn array_spelling_keeps_the_range_element() {
  assert_eq!(
    resolve_type_and_elem("int4range[]"),
    Some((SqlType::AnyArray, Some(SqlType::Int4Range)))
  );
  assert_eq!(
    resolve_type_and_elem("_int8range"),
    Some((SqlType::AnyArray, Some(SqlType::Int8Range)))
  );
}
