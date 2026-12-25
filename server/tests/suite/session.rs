//! Session helper coverage that does not need a wire connection.

use anydb_pg_server::{HotTenantTracker, show_setting_key};

#[test]
fn hot_tenant_tracker_ranks_heavy_hitters_and_decays_at_constant_memory() {
  let tracker = HotTenantTracker::new(4);
  let initial_bytes = tracker.memory_bytes();

  // Flood with cold tenants while keeping two heavy hitters skewed.
  for tid in 1_000_u64..11_000 {
    tracker.record_tenant(tid, "cold");
  }
  for _ in 0..300 {
    tracker.record_tenant(1, "tenant_alpha");
  }
  for _ in 0..140 {
    tracker.record_tenant(2, "tenant_beta");
  }
  for tid in 11_000_u64..12_000 {
    tracker.record_tenant_hash(tid);
  }

  // Constant bucket+heap capacity never grows with cold-key volume.
  assert_eq!(tracker.memory_bytes(), initial_bytes);

  let top = tracker.top_tenants();
  assert_eq!(top[0].0, "tenant_alpha");
  assert_eq!(top[1].0, "tenant_beta");
  assert!(top[0].1 >= 280);
  assert!(top[1].1 >= 120);
  assert!(tracker.estimate_tenant(1) >= top[0].1.saturating_sub(10));

  let before_alpha = top[0].1;
  tracker.decay();
  let after_top = tracker.top_tenants();
  assert_eq!(after_top[0].0, "tenant_alpha");
  assert_eq!(after_top[0].1, before_alpha / 2);
}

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
