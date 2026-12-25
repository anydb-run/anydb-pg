//! Temporary slot cleanup, stale barriers and slot-name isolation.

use super::*;

#[test]
fn temp_slot_delete_keeps_safe_point_when_cas_loses() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.set_tso(1_000);
  let mut service = PgReplService::new(backend.clone(), config());
  let abort = AbortSource::new().token();
  let session = session(true);
  runtime.block_on(async {
    service
      .handle_command(
        &session,
        "CREATE_REPLICATION_SLOT \"slot_t\" TEMPORARY LOGICAL pgoutput (SNAPSHOT 'export')",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("create");
    assert!(service.has_temporary_slot());
    let key = slot_key(1, 1, "slot_t");
    // The guarded delete loses against a concurrent takeover: the slot row and
    // the new owner's PD safe point must both survive.
    backend.fail_next_atomic();
    service.cleanup().await;
    assert!(
      backend.stored(&key).is_some(),
      "slot must survive a lost CAS"
    );
    assert!(
      backend.del_safe_li().is_empty(),
      "a lost CAS must not drop the safe point"
    );
    // The failed delete is dropped from the connection list (the slot belongs
    // to the new owner now), so a later successful delete must still remove the
    // row and its safe point exactly once.
    service
      .handle_command(
        &session,
        "CREATE_REPLICATION_SLOT \"slot_u\" TEMPORARY LOGICAL pgoutput (SNAPSHOT 'export')",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("create second");
    service.cleanup().await;
    assert!(backend.stored(&slot_key(1, 1, "slot_u")).is_none());
    assert!(backend.stored(&key).is_some());
    assert_eq!(backend.del_safe_li().len(), 1);
  });
}

#[test]
fn stale_cleanup_preserves_recreated_persistent_slot() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.set_tso(1_000);
  let mut first_cfg = config();
  first_cfg.owner_id = 11;
  let mut second_cfg = config();
  second_cfg.owner_id = 22;
  let mut first = PgReplService::new(backend.clone(), first_cfg);
  let mut second = PgReplService::new(backend.clone(), second_cfg);
  let session = session(true);
  let abort = AbortSource::new().token();
  let key = slot_key(1, 1, "slot_x");
  let snapshot = snapshot_key(1, 1, "slot_x");
  runtime.block_on(async {
    first
      .handle_command(
        &session,
        "CREATE_REPLICATION_SLOT \"slot_x\" TEMPORARY LOGICAL pgoutput (SNAPSHOT 'export')",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("create temporary");
    let old = SlotState::decode(&backend.stored(&key).expect("old slot")).expect("decode old");
    assert!(old.temporary);
    assert_eq!(old.session_id, 11);

    backend.set_tso(2_000);
    let outcome = second
      .handle_command(
        &session,
        "DROP_REPLICATION_SLOT slot_x",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("drop temporary");
    drop(outcome);
    assert!(backend.stored(&key).is_none());

    backend.set_tso(3_000);
    let outcome = second
      .handle_command(
        &session,
        "CREATE_REPLICATION_SLOT \"slot_x\" LOGICAL pgoutput (SNAPSHOT 'export')",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("recreate persistent");
    drop(outcome);
    let recreated =
      SlotState::decode(&backend.stored(&key).expect("recreated slot")).expect("decode new");
    assert!(!recreated.temporary);
    assert_eq!(recreated.session_id, 0);
    assert_ne!(recreated.creation_gen, old.creation_gen);
    let recreated_snapshot = backend.stored(&snapshot).expect("recreated snapshot");

    let outcome = second
      .handle_command(
        &session,
        "START_REPLICATION SLOT slot_x LOGICAL 0/0 (proto_version '4', origin 'none')",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("start recreated");
    let ReplOutcome::Stream(mut stream) = outcome else {
      panic!("expected stream");
    };
    let leased_raw = backend.stored(&key).expect("leased slot");
    let leased = SlotState::decode(&leased_raw).expect("decode leased");
    assert_eq!(leased.lease_owner, 22);
    assert_ne!(leased.lease_epoch, 0);

    let safe_before = backend.safe_li();
    let del_before = backend.del_safe_li();
    first.cleanup().await;
    assert_eq!(backend.stored(&key), Some(leased_raw));
    assert_eq!(backend.stored(&snapshot), Some(recreated_snapshot));
    let after = SlotState::decode(&backend.stored(&key).expect("slot survived")).expect("decode");
    assert_eq!(after.lease_owner, 22);
    assert_eq!(after.creation_gen, recreated.creation_gen);
    assert_eq!(backend.safe_li(), safe_before);
    assert_eq!(backend.del_safe_li(), del_before);
    stream.finish(&abort).await.expect("finish");
  });
}

#[test]
fn stale_cleanup_preserves_recreated_temporary_slot() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.set_tso(1_000);
  let mut first_cfg = config();
  first_cfg.owner_id = 11;
  let mut second_cfg = config();
  second_cfg.owner_id = 22;
  let mut first = PgReplService::new(backend.clone(), first_cfg);
  let mut second = PgReplService::new(backend.clone(), second_cfg);
  let session = session(true);
  let abort = AbortSource::new().token();
  let key = slot_key(1, 1, "slot_y");
  let snapshot = snapshot_key(1, 1, "slot_y");
  runtime.block_on(async {
    first
      .handle_command(
        &session,
        "CREATE_REPLICATION_SLOT \"slot_y\" TEMPORARY LOGICAL pgoutput (SNAPSHOT 'export')",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("create old temporary");
    let old = SlotState::decode(&backend.stored(&key).expect("old slot")).expect("decode old");

    backend.set_tso(2_000);
    let outcome = second
      .handle_command(
        &session,
        "DROP_REPLICATION_SLOT slot_y",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("drop old temporary");
    drop(outcome);
    backend.set_tso(3_000);
    let outcome = second
      .handle_command(
        &session,
        "CREATE_REPLICATION_SLOT \"slot_y\" TEMPORARY LOGICAL pgoutput (SNAPSHOT 'export')",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("create new temporary");
    drop(outcome);
    let recreated =
      SlotState::decode(&backend.stored(&key).expect("recreated slot")).expect("decode new");
    assert!(recreated.temporary);
    assert_eq!(recreated.session_id, 22);
    assert_ne!(recreated.creation_gen, old.creation_gen);
    let recreated_snapshot = backend.stored(&snapshot).expect("recreated snapshot");

    let outcome = second
      .handle_command(
        &session,
        "START_REPLICATION SLOT slot_y LOGICAL 0/0 (proto_version '4', origin 'none')",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("start new temporary");
    let ReplOutcome::Stream(mut stream) = outcome else {
      panic!("expected stream");
    };
    let leased_raw = backend.stored(&key).expect("leased slot");
    let leased = SlotState::decode(&leased_raw).expect("decode leased");
    assert_eq!(leased.lease_owner, 22);

    let safe_before = backend.safe_li();
    let del_before = backend.del_safe_li();
    first.cleanup().await;
    assert_eq!(backend.stored(&key), Some(leased_raw));
    assert_eq!(backend.stored(&snapshot), Some(recreated_snapshot));
    let after = SlotState::decode(&backend.stored(&key).expect("slot survived")).expect("decode");
    assert_eq!(after.lease_owner, 22);
    assert_eq!(after.session_id, 22);
    assert_eq!(backend.safe_li(), safe_before);
    assert_eq!(backend.del_safe_li(), del_before);

    stream.finish(&abort).await.expect("finish new temporary");
    assert!(backend.stored(&key).is_none());
    assert!(backend.stored(&snapshot).is_none());
  });
}

#[test]
fn disconnect_drops_only_own_temporary_slot() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.set_tso(1_000);
  let mut first_cfg = config();
  first_cfg.owner_id = 11;
  let mut second_cfg = config();
  second_cfg.owner_id = 22;
  let mut first = PgReplService::new(backend.clone(), first_cfg);
  let mut second = PgReplService::new(backend.clone(), second_cfg);
  let session = session(true);
  let abort = AbortSource::new().token();
  runtime.block_on(async {
    first
      .handle_command(
        &session,
        "CREATE_REPLICATION_SLOT \"slot_mine\" TEMPORARY LOGICAL pgoutput (SNAPSHOT 'export')",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("create mine");
    second
      .handle_command(
        &session,
        "CREATE_REPLICATION_SLOT \"slot_other\" TEMPORARY LOGICAL pgoutput (SNAPSHOT 'export')",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("create other");
    first.cleanup().await;
    assert!(backend.stored(&slot_key(1, 1, "slot_mine")).is_none());
    assert!(backend.stored(&snapshot_key(1, 1, "slot_mine")).is_none());
    assert!(backend.stored(&slot_key(1, 1, "slot_other")).is_some());
    assert!(backend.stored(&snapshot_key(1, 1, "slot_other")).is_some());
    second.cleanup().await;
    assert!(backend.stored(&slot_key(1, 1, "slot_other")).is_none());
    assert!(backend.stored(&snapshot_key(1, 1, "slot_other")).is_none());
  });
}

#[test]
fn stale_barrier_delete_preserves_recreated_slot_barrier() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.set_tso(1_000);
  let mut service = PgReplService::new(backend.clone(), config());
  let session = session(true);
  let abort = AbortSource::new().token();
  let key = slot_key(1, 1, "slot_r");
  runtime.block_on(async {
    service
      .handle_command(
        &session,
        "CREATE_REPLICATION_SLOT \"slot_r\" LOGICAL pgoutput (SNAPSHOT 'export')",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("create old");
    let old = SlotState::decode(&backend.stored(&key).expect("old slot")).expect("decode old");
    let old_service = service_id(3, 1, 1, old.slot_id, old.creation_gen);
    assert_eq!(backend.barrier(&old_service), Some(999));

    // The old slot row disappears while its barrier deletion is still blocked.
    backend.hold_delete();
    let outcome = service
      .handle_command(
        &session,
        "DROP_REPLICATION_SLOT slot_r",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("drop old");
    drop(outcome);
    assert_eq!(backend.barrier(&old_service), Some(999));

    backend.set_tso(3_000);
    let outcome = service
      .handle_command(
        &session,
        "CREATE_REPLICATION_SLOT \"slot_r\" LOGICAL pgoutput (SNAPSHOT 'export')",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("recreate");
    drop(outcome);
    let new = SlotState::decode(&backend.stored(&key).expect("new slot")).expect("decode new");
    assert_ne!(new.creation_gen, old.creation_gen);
    let new_service = service_id(3, 1, 1, new.slot_id, new.creation_gen);
    assert_ne!(new_service, old_service);
    assert_eq!(backend.barrier(&new_service), Some(2_999));

    // Releasing the blocked deletion clears only the old generation's barrier.
    backend.release_delete();
    assert_eq!(backend.barrier(&old_service), None);
    assert_eq!(backend.barrier(&new_service), Some(2_999));

    // A restarted handler redelivering the old deletion still keeps the new
    // barrier, and dropping the new slot cleans its own generation.
    let mut restarted = PgReplService::new(backend.clone(), config());
    backend
      .delete_service_safe_point(&old_service)
      .await
      .expect("replay stale delete");
    assert_eq!(backend.barrier(&new_service), Some(2_999));
    backend.set_tso(4_000);
    let outcome = restarted
      .handle_command(
        &session,
        "DROP_REPLICATION_SLOT slot_r",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("drop new");
    drop(outcome);
    assert_eq!(backend.barrier(&new_service), None);
    assert_eq!(backend.barrier(&old_service), None);
    assert!(backend.stored(&key).is_none());
    backend
      .delete_service_safe_point(&old_service)
      .await
      .expect("replay stale delete after drop");
    assert_eq!(backend.barrier(&new_service), None);
  });
}

fn config_for(org_id: u64, db_id: u64) -> ReplConfig {
  ReplConfig::new(OrgId::new(org_id), DatabaseId::new(db_id), "app")
}

fn session_for(org_id: u64, db_id: u64) -> SessionIdentity {
  let mut identity = session(true);
  identity.tenant_id = TenantId::new(org_id).expect("tenant");
  identity.db_id = SpiDatabaseId::new(db_id);
  identity
}

#[test]
fn distinct_slot_names_keep_distinct_rows_across_lifecycle() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.set_tso(1_000);
  let abort = AbortSource::new().token();
  let max_name = "a".repeat(63);
  let entry_li = [
    (1_u64, 1_u64, String::from("slot_pref")),
    (1, 1, String::from("slot_pref_x")),
    (1, 1, max_name),
    (2, 1, String::from("slot_pref")),
    (1, 2, String::from("slot_pref")),
  ];
  runtime.block_on(async {
    let mut key_li = Vec::new();
    for &(org_id, db_id, ref name) in &entry_li {
      let mut service = PgReplService::new(backend.clone(), config_for(org_id, db_id));
      let sess = session_for(org_id, db_id);
      let create =
        format!("CREATE_REPLICATION_SLOT \"{name}\" LOGICAL pgoutput (SNAPSHOT 'export')");
      service
        .handle_command(&sess, &create, TimeoutBudget::empty(), &abort)
        .await
        .expect("create");
      let key = slot_key(org_id, db_id, name);
      assert_eq!(
        anydb_catalog::parse_repl_slot_key(&key),
        Some((org_id, db_id, name.as_str()))
      );
      assert!(backend.stored(&key).is_some());
      assert!(backend.stored(&snapshot_key(org_id, db_id, name)).is_some());
      assert!(
        key_li.iter().all(|seen| seen != &key),
        "distinct names must never share a slot key"
      );
      key_li.push(key);
    }

    // Every row stays readable and streamable while the others coexist.
    for &(org_id, db_id, ref name) in &entry_li {
      let mut service = PgReplService::new(backend.clone(), config_for(org_id, db_id));
      let sess = session_for(org_id, db_id);
      let read = format!("READ_REPLICATION_SLOT {name}");
      let outcome = service
        .handle_command(&sess, &read, TimeoutBudget::empty(), &abort)
        .await
        .expect("read");
      assert!(matches!(outcome, ReplOutcome::RowSet { .. }));
      drop(outcome);

      let start =
        format!("START_REPLICATION SLOT {name} LOGICAL 0/0 (proto_version '4', origin 'none')");
      let outcome = service
        .handle_command(&sess, &start, TimeoutBudget::empty(), &abort)
        .await
        .expect("start");
      let ReplOutcome::Stream(mut stream) = outcome else {
        panic!("expected stream");
      };
      assert_eq!(stream.slot().name, *name);
      stream.finish(&abort).await.expect("finish");
      drop(stream);
    }

    // A fresh handler over the same store sees every slot after a restart.
    for &(org_id, db_id, ref name) in &entry_li {
      let mut restarted = PgReplService::new(backend.clone(), config_for(org_id, db_id));
      let sess = session_for(org_id, db_id);
      let read = format!("READ_REPLICATION_SLOT {name}");
      let outcome = restarted
        .handle_command(&sess, &read, TimeoutBudget::empty(), &abort)
        .await
        .expect("read after restart");
      assert!(matches!(outcome, ReplOutcome::RowSet { .. }));
    }

    // Dropping one row removes only that name's slot and snapshot rows.
    for (idx, &(org_id, db_id, ref name)) in entry_li.iter().enumerate() {
      let mut service = PgReplService::new(backend.clone(), config_for(org_id, db_id));
      let sess = session_for(org_id, db_id);
      let drop_cmd = format!("DROP_REPLICATION_SLOT {name}");
      service
        .handle_command(&sess, &drop_cmd, TimeoutBudget::empty(), &abort)
        .await
        .expect("drop");
      assert!(backend.stored(&slot_key(org_id, db_id, name)).is_none());
      assert!(backend.stored(&snapshot_key(org_id, db_id, name)).is_none());
      for &(other_org, other_db, ref other_name) in &entry_li[idx + 1..] {
        assert!(
          backend
            .stored(&slot_key(other_org, other_db, other_name))
            .is_some()
        );
        assert!(
          backend
            .stored(&snapshot_key(other_org, other_db, other_name))
            .is_some()
        );
      }
    }
  });
}

#[test]
fn concurrent_same_name_creation_succeeds_once() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.set_tso(1_000);
  let abort = AbortSource::new().token();
  let sess = session(true);
  let mut first = PgReplService::new(backend.clone(), config());
  let mut second = PgReplService::new(backend.clone(), config());
  runtime.block_on(async {
    let create = "CREATE_REPLICATION_SLOT \"slot_same\" LOGICAL pgoutput (SNAPSHOT 'export')";
    first
      .handle_command(&sess, create, TimeoutBudget::empty(), &abort)
      .await
      .expect("first create");
    let key = slot_key(1, 1, "slot_same");
    let original = backend.stored(&key).expect("first slot");
    let Err(err) = second
      .handle_command(&sess, create, TimeoutBudget::empty(), &abort)
      .await
    else {
      panic!("the second creation of the same name must fail");
    };
    assert_eq!(err.sqlstate, anydb_base::SQLSTATE_DUPLICATE_OBJECT);
    assert_eq!(backend.stored(&key).as_deref(), Some(original.as_slice()));
    assert_eq!(backend.safe_li().len(), 1);

    // A distinct name with the same prefix still creates its own row.
    let other = "CREATE_REPLICATION_SLOT \"slot_same_x\" LOGICAL pgoutput (SNAPSHOT 'export')";
    second
      .handle_command(&sess, other, TimeoutBudget::empty(), &abort)
      .await
      .expect("distinct create");
    assert!(backend.stored(&slot_key(1, 1, "slot_same_x")).is_some());
    assert_eq!(backend.stored(&key).as_deref(), Some(original.as_slice()));
  });
}

#[test]
fn another_session_cannot_take_over_temporary_slot() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  backend.set_tso(1_000);
  let mut first_cfg = config();
  first_cfg.owner_id = 11;
  let mut second_cfg = config();
  second_cfg.owner_id = 22;
  let mut first = PgReplService::new(backend.clone(), first_cfg);
  let mut second = PgReplService::new(backend.clone(), second_cfg);
  let session = session(true);
  let abort = AbortSource::new().token();
  runtime.block_on(async {
    first
      .handle_command(
        &session,
        "CREATE_REPLICATION_SLOT \"slot_own\" TEMPORARY LOGICAL pgoutput (SNAPSHOT 'export')",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("create own temporary");
    let Err(err) = second
      .handle_command(
        &session,
        "START_REPLICATION SLOT slot_own LOGICAL 0/0 (proto_version '4', origin 'none')",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
    else {
      panic!("foreign session cannot start temporary slot");
    };
    assert_eq!(err.sqlstate, "55006");
    let outcome = first
      .handle_command(
        &session,
        "START_REPLICATION SLOT slot_own LOGICAL 0/0 (proto_version '4', origin 'none')",
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .expect("own session starts temporary");
    let ReplOutcome::Stream(mut stream) = outcome else {
      panic!("expected stream");
    };
    assert_eq!(stream.slot().session_id, 11);
    stream.finish(&abort).await.expect("finish");
  });
}
