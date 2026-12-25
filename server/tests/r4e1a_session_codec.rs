//! Idle-overlay codec and wire-mode state machine, migrated out of `src/`.

use anydb_base::Oid;
use anydb_pg_proto::{GucDelta, GucSetting};
use anydb_pg_server::{PrepEntry, PrepTable, WireMode, decode_overlay, encode_overlay};

fn sample_guc() -> GucDelta {
  let mut guc = GucDelta::default();
  guc.setting_li.push(GucSetting {
    key: "search_path".into(),
    val: "public".into(),
  });
  guc
}

fn sample_prep() -> PrepTable {
  let mut prep = PrepTable::default();
  prep.insert(
    "s1".into(),
    PrepEntry::new("select $1".to_owned(), vec![Oid::new(23)]),
  );
  prep
}

#[test]
fn prep_entry_caches_guc_and_set_local_flags() {
  let plain = PrepEntry::new(
    "SELECT v FROM t WHERE id = $1".to_owned(),
    vec![Oid::new(23)],
  );
  assert!(!plain.syncs_guc);
  assert!(!plain.is_set_local);

  let set_stmt = PrepEntry::new("SET work_mem = '4MB'".to_owned(), vec![]);
  assert!(set_stmt.syncs_guc);
  assert!(!set_stmt.is_set_local);

  let set_local = PrepEntry::new("SET LOCAL statement_timeout = 100".to_owned(), vec![]);
  assert!(set_local.syncs_guc);
  assert!(set_local.is_set_local);

  let set_cfg = PrepEntry::new(
    "SELECT set_config('statement_timeout', '50', true)".to_owned(),
    vec![],
  );
  assert!(set_cfg.syncs_guc);
  assert!(!set_cfg.is_set_local);
}

#[test]
fn overlay_round_trips_through_the_shared_codec() {
  let guc = sample_guc();
  let prep = sample_prep();
  let payload = encode_overlay(9, Some(&guc), Some(&prep)).expect("overlay fits");
  let mut head = [0_u8; 8];
  head.copy_from_slice(&payload[..8]);
  assert_eq!(u64::from_be_bytes(head), 9);
  let (back_guc, back_prep) = decode_overlay(&payload[8..]).expect("round trip");
  assert_eq!(back_guc.as_deref(), Some(&guc));
  assert_eq!(back_prep.as_deref(), Some(&prep));
}

#[test]
fn empty_sections_round_trip_as_none() {
  let payload = encode_overlay(1, None, None).expect("header only");
  let (guc, prep) = decode_overlay(&payload[8..]).expect("round trip");
  assert!(guc.is_none() && prep.is_none());
}

#[test]
fn pipeline_batch_and_skip_are_exclusive_with_idle() {
  let mut mode = WireMode::default();
  assert!(mode.is_idle());
  mode.enter_pipeline();
  assert!(matches!(mode, WireMode::Pipeline(_)));
  mode.begin_batch();
  assert!(mode.is_coalescing());
  mode.arm_skip();
  assert!(mode.skip_until_sync());
  assert!(!mode.is_coalescing());
  let sync = mode.take_sync();
  assert!(sync.batch);
  assert!(!sync.commit);
  assert!(mode.is_idle());
}

#[test]
fn protocol_error_outside_pipeline_arms_a_discard_window() {
  let mut mode = WireMode::default();
  mode.arm_skip();
  assert!(mode.skip_until_sync());
  let sync = mode.take_sync();
  assert!(!sync.batch);
  assert!(!sync.commit);
  assert!(mode.is_idle());
}

#[test]
fn extended_copy_in_restores_pipeline_state() {
  let mut mode = WireMode::default();
  mode.enter_pipeline();
  mode.begin_batch();
  mode.enter_copy_in(true);
  assert_eq!(mode.copy_in_extended(), Some(true));
  mode.leave_copy_in(false);
  assert!(matches!(mode, WireMode::Pipeline(p) if p.batch && !p.skip_until_sync));
  let sync = mode.take_sync();
  assert!(sync.batch && sync.commit);
}

#[test]
fn extended_copy_failure_resumes_in_discard_window() {
  let mut mode = WireMode::default();
  mode.enter_pipeline();
  mode.begin_batch();
  mode.enter_copy_in(true);
  mode.leave_copy_in(true);
  assert!(mode.skip_until_sync());
  let sync = mode.take_sync();
  assert!(sync.batch);
  assert!(!sync.commit);
}

#[test]
fn simple_copy_in_returns_to_idle() {
  let mut mode = WireMode::default();
  mode.enter_copy_in(false);
  assert_eq!(mode.copy_in_extended(), Some(false));
  mode.leave_copy_in(false);
  assert!(mode.is_idle());
}
