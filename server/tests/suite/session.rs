//! Session helper coverage that does not need a wire connection.

use anydb_pg_server::show_setting_key;

#[test]
fn show_setting_key_canonicalizes_multi_word_names() {
  assert_eq!(
    show_setting_key("SHOW TRANSACTION ISOLATION LEVEL;").as_deref(),
    Some("transaction_isolation")
  );
  assert_eq!(
    show_setting_key("  show   TIME   ZONE  ").as_deref(),
    Some("timezone")
  );
  assert_eq!(
    show_setting_key("SHOW /* comment */ server_version").as_deref(),
    Some("server_version")
  );
  assert_eq!(
    show_setting_key("SHOW -- trailing\n search_path").as_deref(),
    Some("search_path")
  );
  assert_eq!(show_setting_key("SHOW ALL"), None);
  assert_eq!(show_setting_key("SHOW"), None);
  assert_eq!(show_setting_key("SHOWCASE"), None);
  assert_eq!(show_setting_key("SELECT 1"), None);
}
