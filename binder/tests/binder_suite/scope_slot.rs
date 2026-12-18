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
  let outer = Scope {
    col_li: vec![column("id", 1)],
    relation_li: Vec::new(),
    query_level: 0,
  };
  let inner = Scope {
    col_li: vec![column("id", 1), column("name", 2)],
    relation_li: Vec::new(),
    query_level: 1,
  };
  let scope_li = [outer, inner];
  assert_eq!(
    find_col_by_slot(&scope_li, 1).map(|col| col.name.as_str()),
    Some("id")
  );
  assert_eq!(
    find_col_by_slot(&scope_li, 2).map(|col| col.name.as_str()),
    Some("name")
  );
  assert!(find_col_by_slot(&scope_li, 3).is_none());
}
