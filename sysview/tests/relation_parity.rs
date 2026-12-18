//! One-for-one parity between the scanner relation registry and the binder's
//! virtual catalog.

use anydb_catalog::ConstraintKind;
use anydb_pg_sysview::{RELATION_LI, virtual_relation};

#[test]
fn relation_registry_matches_plan_catalog() {
  assert!(!RELATION_LI.is_empty());
  for spec in RELATION_LI {
    let table = virtual_relation(spec.schema, spec.name).unwrap_or_else(|| {
      panic!(
        "{} relation {} is missing from the sysview virtual catalog",
        spec.schema, spec.name
      )
    });
    assert_eq!(
      table.meta.pg_oid, spec.oid,
      "{}.{} OID differs",
      spec.schema, spec.name
    );
    let col_li: Vec<_> = table
      .meta
      .column_li
      .iter()
      .filter(|col| !col.dropped)
      .collect();
    assert_eq!(
      col_li.len(),
      spec.col_li.len(),
      "{}.{} column count differs",
      spec.schema,
      spec.name
    );
    for (col, spec_col) in col_li.iter().zip(spec.col_li) {
      assert_eq!(col.name.as_str(), spec_col.name);
      assert_eq!(col.pg_type, spec_col.sql_type);
      assert_eq!(col.not_null, spec_col.not_null);
    }
    let not_null_cnt = table
      .meta
      .constraint_li
      .iter()
      .filter(|item| item.kind == ConstraintKind::NotNull)
      .count();
    assert_eq!(
      not_null_cnt,
      spec.col_li.iter().filter(|col| col.not_null).count()
    );
  }
}

#[test]
fn information_schema_relations_are_browsable() {
  for schema in ["pg_catalog", "information_schema"] {
    let mut cnt = 0;
    for spec in RELATION_LI.iter().filter(|spec| spec.schema == schema) {
      assert!(virtual_relation(schema, spec.name).is_some());
      cnt += 1;
    }
    assert!(cnt > 0, "{schema} has no virtual relations");
  }
}
