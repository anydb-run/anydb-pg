//! PostgreSQL identifier quoting regression migrated from inline module.

use anydb_pg_proto::quote_ident;

#[test]
fn quote_ident_doubles_embedded_quotes() {
  assert_eq!(quote_ident("plain"), "\"plain\"");
  assert_eq!(quote_ident("a\"b"), "\"a\"\"b\"");
  assert_eq!(quote_ident(""), "\"\"");
  assert_eq!(quote_ident("a b\"c"), "\"a b\"\"c\"");
}
