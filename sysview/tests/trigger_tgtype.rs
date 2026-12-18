//! `pg_trigger.tgtype` bitmap parity with PostgreSQL.

use anydb_pg_sysview::TriggerMeta;

fn trigger(timing: char, for_each_row: bool, event_li: &[char]) -> TriggerMeta {
  TriggerMeta {
    oid: 1,
    table_oid: 1,
    function_oid: 1,
    name: String::from("t"),
    schema: String::from("public"),
    table: String::from("orders"),
    timing,
    for_each_row,
    event_li: event_li.to_vec(),
    update_col_li: Vec::new(),
    update_col_name_li: Vec::new(),
    when_expr: None,
    function: String::from("public.f()"),
    arg_li: Vec::new(),
    enabled: 'O',
    old_table: None,
    new_table: None,
    is_constraint: false,
    constraint_oid: 0,
    constr_rel_oid: 0,
    constr_rel_schema: None,
    constr_rel_table: None,
    deferrable: false,
    initially_deferred: false,
  }
}

#[test]
fn tgtype_encodes_row_timing_and_events() {
  assert_eq!(trigger('B', true, &['I']).tgtype(), 1 | 2 | 4);
  assert_eq!(trigger('A', false, &['U']).tgtype(), 16);
  assert_eq!(trigger('A', true, &['I', 'U']).tgtype(), 1 | 4 | 16);
  assert_eq!(trigger('I', true, &['D']).tgtype(), 1 | 64 | 8);
  assert_eq!(trigger('A', false, &['T']).tgtype(), 32);
}
