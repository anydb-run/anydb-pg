//! UTF-8 correctness of the comment stripper used by the word scanners.

use anydb_pg_server::show_setting_key;

#[test]
fn dollar_quoted_utf8_does_not_panic_or_hide_the_setting() {
  // The dollar tag must be recovered from its opening delimiter, not from a
  // byte offset that lands inside a multi-byte character.
  assert_eq!(
    show_setting_key("SHOW timezone $$中文$$ -- trailing"),
    Some(String::from("timezone $$中文$$"))
  );
  assert_eq!(
    show_setting_key("SHOW \"x\" /* 块注释 $$值$$ */ -- 中文"),
    Some(String::from("\"x\""))
  );
}
