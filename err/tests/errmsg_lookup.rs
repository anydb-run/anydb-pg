//! Reverse message-template lookup under the explicit `errmsg-lookup` feature.

#![cfg(feature = "errmsg-lookup")]

use anydb_pg_err::lookup_errmsg_sqlstate;

#[test]
fn generated_rule_maps_high_frequency_message() {
  assert_eq!(
    lookup_errmsg_sqlstate("relation \"orders\" already exists"),
    Some("42P07")
  );
  assert_eq!(lookup_errmsg_sqlstate("division by zero"), Some("22012"));
  assert_eq!(
    lookup_errmsg_sqlstate("ON CONFLICT DO SELECT requires a RETURNING clause"),
    Some("42601")
  );
  assert_eq!(lookup_errmsg_sqlstate("not a PostgreSQL message"), None);
}

#[test]
fn corrupted_template_regression() {
  // Adjacent C literals split by PRIu64/PRId64 macros.
  assert_eq!(
    lookup_errmsg_sqlstate("setval: value 100 is out of bounds for sequence \"s\" (1..10)"),
    Some("22003")
  );
  assert_eq!(
    lookup_errmsg_sqlstate("transaction ID 42 is in the future"),
    Some("22023")
  );
  assert_eq!(
    lookup_errmsg_sqlstate("index 5 out of valid range, 0..4"),
    Some("2202E")
  );
  // Ternary branches must become two distinct templates.
  assert_eq!(
    lookup_errmsg_sqlstate("cannot inherit from temporary relation of another session"),
    Some("42809")
  );
  assert_eq!(
    lookup_errmsg_sqlstate("cannot create as partition of temporary relation of another session"),
    Some("42809")
  );
}
