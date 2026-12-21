//! Regression test for `r36p15`: `anydb_pg_proto::StartupParam` is the single
//! authoritative parser and duplicate startup keys obey PostgreSQL's
//! last-occurrence-wins rule.

use anydb_pg_proto::StartupParam;

#[test]
fn r36p15_duplicate_startup_params_use_last_value() {
  let body = b"user\0old_user\0user\0new_user\0database\0old_db\0database\0new_db\0org\0a\0org\0b\0options\0-c x=1\0options\0-c y=2\0replication\0false\0replication\0database\0\0";
  let param = StartupParam::parse(body).expect("valid startup parameters");
  assert_eq!(param.user(), Some("new_user"));
  assert_eq!(param.database(), Some("new_db"));
  assert_eq!(param.org(), Some("b"));
  assert_eq!(param.replication(), Some("database"));
  assert_eq!(param.option(), Some("-c y=2"));
}
