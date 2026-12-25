//! Flat slot lookup across a scope stack.

use anydb_base::SqlType;
use anydb_pg_binder::{BoundColumn, Scope, find_col_by_slot};

fn column(name: &str, slot: u32) -> BoundColumn {
  BoundColumn {
    name: name.into(),
    sql_type: SqlType::Int4,
    typmod: -1,
    elem_type: None,
    enum_type_oid: None,
    nullable: true,
    slot,
    hidden: false,
    system: false,
    record_key: 0,
  }
}

#[test]
fn col_by_slot_hits_the_innermost_scope() {
  let outer = Scope::new(vec![column("id", 0)], Vec::new(), 0);
  let inner = Scope::new(vec![column("id", 0), column("name", 1)], Vec::new(), 1);
  assert!(!outer.has_name_index());
  let scope_li = [outer, inner];
  assert_eq!(
    find_col_by_slot(&scope_li, 0).map(|col| col.name.as_str()),
    Some("id")
  );
  assert_eq!(
    find_col_by_slot(&scope_li, 1).map(|col| col.name.as_str()),
    Some("name")
  );
  assert!(find_col_by_slot(&scope_li, 2).is_none());
}

#[test]
fn col_by_slot_falls_back_on_non_sequential_slots() {
  let scope = Scope::new(vec![column("a", 10), column("b", 20)], Vec::new(), 0);
  let scope_li = [scope];
  assert_eq!(
    find_col_by_slot(&scope_li, 10).map(|col| col.name.as_str()),
    Some("a")
  );
  assert_eq!(
    find_col_by_slot(&scope_li, 20).map(|col| col.name.as_str()),
    Some("b")
  );
  assert!(find_col_by_slot(&scope_li, 0).is_none());
}
