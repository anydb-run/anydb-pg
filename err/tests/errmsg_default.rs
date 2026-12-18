//! The default build excludes the reverse message-template tables.

#![cfg(not(feature = "errmsg-lookup"))]

use anydb_pg_err::lookup_errmsg_sqlstate;

#[test]
fn default_build_has_no_reverse_message_table() {
  for message in [
    "relation \"orders\" already exists",
    "division by zero",
    "index 5 out of valid range, 0..4",
  ] {
    assert_eq!(
      lookup_errmsg_sqlstate(message),
      None,
      "the default build must not resolve {message}"
    );
  }
}
