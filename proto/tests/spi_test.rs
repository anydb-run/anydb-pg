//! Wire-boundary helpers moved from the former separate bridge crate.

use core::mem::size_of;

use anydb_pg_proto::{PgResult, is_repl_cmd};

#[test]
fn replication_scanner_matches_pg19_repl_scanner() {
  const CMD_LI: [&str; 7] = [
    "ALTER_REPLICATION_SLOT slot",
    "IDENTIFY_SYSTEM",
    "TIMELINE_HISTORY 1",
    "CREATE_REPLICATION_SLOT slot LOGICAL pgoutput",
    "DROP_REPLICATION_SLOT slot",
    "START_REPLICATION SLOT slot LOGICAL 0/0",
    "READ_REPLICATION_SLOT slot",
  ];
  for cmd in CMD_LI {
    assert!(is_repl_cmd(cmd), "expected replication command: {cmd}");
  }
  assert!(is_repl_cmd("  identify_system"));
  assert!(is_repl_cmd("\u{000b}IDENTIFY_SYSTEM"));
  assert!(!is_repl_cmd("SELECT 1"));
  assert!(!is_repl_cmd("IDENTIFY_SYSTEM_X"));
  assert!(!is_repl_cmd("START_REPLICATIONX"));
  // `$` and every byte at or above `0x80` belong to `ident_cont`, so these are
  // SQL identifiers rather than replication commands.
  assert!(!is_repl_cmd("IDENTIFY_SYSTEM$1"));
  assert!(!is_repl_cmd("IDENTIFY_SYSTEMé"));
  // PostgreSQL trims only ASCII `[ \t\n\r\x0b\x0c]`, not Unicode spaces.
  assert!(!is_repl_cmd("\u{00a0}IDENTIFY_SYSTEM"));
  assert!(!is_repl_cmd("BASE_BACKUP"));
}

#[test]
fn pg_result_stays_pointer_sized() {
  assert!(size_of::<PgResult<()>>() <= size_of::<usize>());
}
