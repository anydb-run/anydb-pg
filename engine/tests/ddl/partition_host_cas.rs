//! Integration tests for partition host CAS, lossless snapshots, paginated scans,
//! key-family alignment, and cross-partition row movement.

use std::error;

use anydb_base::{ColId, SqlType, TimeoutBudget};
use anydb_catalog::{ColumnMeta, TableExtList};
use anydb_partition::{
  BoundValue, Error as PartError, PartBound, PartValue, PartitionCatalogReq, PartitionHost,
  PartitionMeta, PartitionState, ScanReq,
};
use anydb_pg_engine::{partition_host::EmbedPartitionHost, tier2::key_kind_li_for};
use anydb_store::row_scope_range;
use ddl::new_session;
use ddl_query::{cell, run};
use hio::MockRuntime;

use crate::{ddl, ddl_query};

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn partition_host_rejects_stale_cas_missing_bound_and_preserves_reload() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (engine, mut session, org, db) = new_session().await?;
    run(
      &mut session,
      "CREATE TABLE prt (k int8) PARTITION BY RANGE (k)",
    )
    .await?;
    run(
      &mut session,
      "CREATE TABLE prt_p1 PARTITION OF prt FOR VALUES FROM (0) TO (10)",
    )
    .await?;
    run(&mut session, "CREATE TABLE prt_p2 (k int8)").await?;

    let root = engine
      .probe()
      .dir
      .borrow()
      .table(org, db, "prt")
      .ok_or("root missing")?
      .meta
      .clone();
    let p1 = engine
      .probe()
      .dir
      .borrow()
      .table(org, db, "prt_p1")
      .ok_or("p1 missing")?
      .meta
      .clone();
    let p2 = engine
      .probe()
      .dir
      .borrow()
      .table(org, db, "prt_p2")
      .ok_or("p2 missing")?
      .meta
      .clone();

    let mut host = EmbedPartitionHost::new(&engine, org.get(), db.get(), root.table_id.get());

    // 1. New child without explicit routing bound must be rejected (no silent Default fallback).
    let err = host
      .commit_catalog(
        PartitionCatalogReq {
          path: &[1],
          state: PartitionState::Attached,
          org_id: org.get(),
          db_id: db.get(),
          root_table_id: root.table_id.get(),
          schema_epoch: 1,
          expected_schema_epoch: 0,
          partition_meta: Some(PartitionMeta::new(
            "prt_p2",
            p2.table_id.get(),
            p2.phys_table_id,
          )),
          bound: None,
          destroy_phys_li: Vec::new(),
        },
        TimeoutBudget::empty(),
      )
      .await
      .expect_err("missing routing bound must be rejected");
    assert!(matches!(err, PartError::InvalidBound(_)), "got {err:?}");

    // 2. Stale expected_schema_epoch must return CatalogEpochChanged.
    let err = host
      .commit_catalog(
        PartitionCatalogReq {
          path: &[0],
          state: PartitionState::PendingDetach { fence_ts: 77 },
          org_id: org.get(),
          db_id: db.get(),
          root_table_id: root.table_id.get(),
          schema_epoch: 2,
          expected_schema_epoch: 99,
          partition_meta: Some(PartitionMeta::new(
            "prt_p1",
            p1.table_id.get(),
            p1.phys_table_id,
          )),
          bound: None,
          destroy_phys_li: Vec::new(),
        },
        TimeoutBudget::empty(),
      )
      .await
      .expect_err("stale schema epoch must be rejected");
    assert!(
      matches!(
        err,
        PartError::CatalogEpochChanged {
          expected: 99,
          actual: 0
        }
      ),
      "got {err:?}"
    );

    // 3. Commit PendingDetach { fence_ts: 77 } with schema_epoch 0 -> 1, then reload DB and
    // verify both non-zero schema_epoch and PendingDetach survived reload.
    host
      .commit_catalog(
        PartitionCatalogReq {
          path: &[0],
          state: PartitionState::PendingDetach { fence_ts: 77 },
          org_id: org.get(),
          db_id: db.get(),
          root_table_id: root.table_id.get(),
          schema_epoch: 1,
          expected_schema_epoch: 0,
          partition_meta: Some(PartitionMeta::new(
            "prt_p1",
            p1.table_id.get(),
            p1.phys_table_id,
          )),
          bound: Some(PartBound::Range {
            lower: vec![BoundValue::Value(PartValue::Int(0))],
            upper: vec![BoundValue::Value(PartValue::Int(10))],
          }),
          destroy_phys_li: Vec::new(),
        },
        TimeoutBudget::empty(),
      )
      .await?;

    engine.mark_db_stale(org, db, 0, None);
    engine
      .ensure_db_loaded(org, db, TimeoutBudget::empty())
      .await?;
    let mut host = EmbedPartitionHost::new(&engine, org.get(), db.get(), root.table_id.get());

    // After reload, schema_epoch must still be 1 (expected 0 must fail with actual: 1).
    let err = host
      .commit_catalog(
        PartitionCatalogReq {
          path: &[0],
          state: PartitionState::Attached,
          org_id: org.get(),
          db_id: db.get(),
          root_table_id: root.table_id.get(),
          schema_epoch: 2,
          expected_schema_epoch: 0,
          partition_meta: Some(PartitionMeta::new(
            "prt_p1",
            p1.table_id.get(),
            p1.phys_table_id,
          )),
          bound: None,
          destroy_phys_li: Vec::new(),
        },
        TimeoutBudget::empty(),
      )
      .await
      .expect_err("reloaded schema_epoch must still reject stale expected_schema_epoch=0");
    assert!(
      matches!(
        err,
        PartError::CatalogEpochChanged {
          expected: 0,
          actual: 1
        }
      ),
      "got {err:?}"
    );

    // PendingDetach state must survive reload and reject new writes into [0, 10).
    let err = run(&mut session, "INSERT INTO prt VALUES (5)")
      .await
      .expect_err("reloaded PendingDetach partition must reject writes");
    assert!(
      err.to_string().contains("23514") || err.to_string().contains("55000"),
      "got {err}"
    );

    // 4. Stale table_version when another writer already bumped durable table_version must fail
    // strict expected-version CAS even though target version equals durable version.
    let mut competing = engine
      .probe()
      .dir
      .borrow()
      .table(org, db, "prt")
      .ok_or("root missing")?
      .meta
      .clone();
    competing.table_version = competing.table_version.saturating_add(1);
    engine
      .probe()
      .kv
      .put_table_with_ext(
        &competing,
        engine.db_epoch(org, db),
        &TableExtList::default(),
        TimeoutBudget::empty(),
      )
      .await?;
    // Do NOT mark the scope stale: host/dir still holds the older table_version (v),
    // so v+1 == durable v+1.
    let err = host
      .commit_catalog(
        PartitionCatalogReq {
          path: &[0],
          state: PartitionState::Attached,
          org_id: org.get(),
          db_id: db.get(),
          root_table_id: root.table_id.get(),
          schema_epoch: 2,
          expected_schema_epoch: 1,
          partition_meta: Some(PartitionMeta::new(
            "prt_p1",
            p1.table_id.get(),
            p1.phys_table_id,
          )),
          bound: None,
          destroy_phys_li: Vec::new(),
        },
        TimeoutBudget::empty(),
      )
      .await
      .expect_err("strict CAS must reject stale local table_version against equal target");
    assert!(matches!(err, PartError::Catalog(_)), "got {err:?}");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn scan_window_and_paginated_default_partition_attach_validation() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (engine, mut session, org, db) = new_session().await?;
    run(
      &mut session,
      "CREATE TABLE pdef (k int8 PRIMARY KEY, v int8) PARTITION BY RANGE (k)",
    )
    .await?;
    run(
      &mut session,
      "CREATE TABLE pdef_1 PARTITION OF pdef FOR VALUES FROM (0) TO (100)",
    )
    .await?;
    run(
      &mut session,
      "CREATE TABLE pdef_def PARTITION OF pdef DEFAULT",
    )
    .await?;
    run(
      &mut session,
      "CREATE TABLE pdef_new (k int8 PRIMARY KEY, v int8)",
    )
    .await?;

    // Seed > 1,100 rows into pdef_def so scan_matching_any spans multiple 1,024-row pages.
    let mut vals = Vec::with_capacity(1_150);
    for i in 100..1_250 {
      if i == 1_200 {
        vals.push(String::from("(1500, 99)"));
      } else {
        vals.push(format!("({}, 1)", 10_000 + i));
      }
    }
    let insert_sql = format!("INSERT INTO pdef VALUES (5, 1), {}", vals.join(","));
    run(&mut session, &insert_sql).await?;

    // scan_window on both partitions returns consistent non-empty results under one shared TSO.
    let root = engine
      .probe()
      .dir
      .borrow()
      .table(org, db, "pdef")
      .ok_or("root")?
      .meta
      .clone();
    let c1 = engine
      .probe()
      .dir
      .borrow()
      .table(org, db, "pdef_1")
      .ok_or("pdef_1")?
      .meta
      .clone();
    let c2 = engine
      .probe()
      .dir
      .borrow()
      .table(org, db, "pdef_def")
      .ok_or("pdef_def")?
      .meta
      .clone();
    let host = EmbedPartitionHost::new(&engine, org.get(), db.get(), root.table_id.get());
    let out_li = host
      .scan_window(
        vec![
          ScanReq {
            phys_table_id: c1.phys_table_id,
            range: row_scope_range(c1.phys_table_id, c1.scope_id),
            limit: None,
            order_col_li: Vec::new(),
            budget: TimeoutBudget::empty(),
          },
          ScanReq {
            phys_table_id: c2.phys_table_id,
            range: row_scope_range(c2.phys_table_id, c2.scope_id),
            limit: None,
            order_col_li: Vec::new(),
            budget: TimeoutBudget::empty(),
          },
        ],
        TimeoutBudget::empty(),
      )
      .await?;
    assert_eq!(out_li.len(), 2);
    assert_eq!(out_li[0].row_li.len(), 1);
    assert_eq!(out_li[1].row_li.len(), 1_150);

    // Row (1500, 99) sits past the first 1,024-row page and must block attaching [1000, 2000).
    run(
      &mut session,
      "ALTER TABLE pdef ATTACH PARTITION pdef_new FOR VALUES FROM (1000) TO (2000)",
    )
    .await
    .expect_err("row past first 1,024-row page must still block attach");

    // Removing the single conflicting row lets attach succeed across all >1,100 default rows.
    run(&mut session, "DELETE FROM pdef WHERE k = 1500").await?;
    run(
      &mut session,
      "ALTER TABLE pdef ATTACH PARTITION pdef_new FOR VALUES FROM (1000) TO (2000)",
    )
    .await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn move_host_cross_partition_update_rollback_and_typed_keys() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (engine, mut session, org, db) = new_session().await?;
    // 1. Multi-row cross-partition UPDATE + unique violation rollback + secondary index move.
    run(
      &mut session,
      "CREATE TABLE mv (id int8 PRIMARY KEY, part int8, tag text, UNIQUE (part, tag)) PARTITION BY RANGE (part)",
    )
    .await?;
    run(
      &mut session,
      "CREATE TABLE mv_a PARTITION OF mv FOR VALUES FROM (0) TO (10)",
    )
    .await?;
    run(
      &mut session,
      "CREATE TABLE mv_b PARTITION OF mv FOR VALUES FROM (10) TO (20)",
    )
    .await?;
    run(&mut session, "CREATE INDEX mv_tag_idx ON mv (tag)").await?;
    run(
      &mut session,
      "INSERT INTO mv VALUES (1, 1, 'x'), (2, 2, 'y'), (3, 11, 'dup')",
    )
    .await?;

    // Valid cross-partition UPDATE moves secondary index entry too.
    run(&mut session, "UPDATE mv SET part = 12 WHERE id = 1").await?;
    let hit = run(&mut session, "SELECT id, part FROM mv WHERE tag = 'x'").await?;
    assert_eq!(hit.row_li.len(), 1);
    assert_eq!(cell(&hit, 0, 0), "1");
    assert_eq!(cell(&hit, 0, 1), "12");
    assert_eq!(
      run(&mut session, "SELECT id FROM mv_a ORDER BY id")
        .await?
        .row_li
        .len(),
      1
    );

    // Colliding cross-partition UPDATE into mv_b (part=11, tag='dup') must fail with 23505
    // and leave source row (2, 2, 'y') completely intact in mv_a.
    let err = run(&mut session, "UPDATE mv SET part = 11, tag = 'dup' WHERE id = 2")
      .await
      .expect_err("destination unique violation must abort move");
    assert!(err.to_string().contains("23505"), "got {err}");
    let kept = run(&mut session, "SELECT part, tag FROM mv_a WHERE id = 2").await?;
    assert_eq!(kept.row_li.len(), 1);
    assert_eq!(cell(&kept, 0, 0), "2");
    assert_eq!(cell(&kept, 0, 1), "y");

    // Multi-row UPDATE colliding inside the same transaction's overlay also aborts cleanly.
    let err = run(&mut session, "UPDATE mv SET part = 12, tag = 'same' WHERE id IN (2, 3)")
      .await
      .expect_err("duplicate key inside multi-row cross-partition UPDATE must fail");
    assert!(err.to_string().contains("23505"), "got {err}");
    assert_eq!(
      cell(&run(&mut session, "SELECT tag FROM mv_b WHERE id = 3").await?, 0, 0),
      "dup"
    );

    // ON CONFLICT DO UPDATE moving row from mv_a (part=2) to mv_b (part=15) and updating secondary index.
    run(
      &mut session,
      "INSERT INTO mv VALUES (2, 2, 'ignored') ON CONFLICT (id) DO UPDATE SET part = 15, tag = 'up'",
    )
    .await?;
    assert_eq!(
      cell(&run(&mut session, "SELECT id, part FROM mv WHERE tag = 'up'").await?, 0, 1),
      "15"
    );
    assert!(run(&mut session, "SELECT id FROM mv_a WHERE id = 2").await?.row_li.is_empty());

    // 2. BOOL, FLOAT8, NUMERIC, and NULL->DEFAULT routing + INT128 key_kind rejection.
    run(
      &mut session,
      "CREATE TABLE tb (flag bool, v int8) PARTITION BY LIST (flag)",
    )
    .await?;
    run(
      &mut session,
      "CREATE TABLE tb_t PARTITION OF tb FOR VALUES IN (true)",
    )
    .await?;
    run(&mut session, "CREATE TABLE tb_d PARTITION OF tb DEFAULT").await?;
    run(&mut session, "INSERT INTO tb VALUES (true, 1), (false, 2), (NULL, 3)").await?;
    assert_eq!(
      run(&mut session, "SELECT v FROM tb_t").await?.row_li.len(),
      1
    );
    assert_eq!(
      run(&mut session, "SELECT v FROM tb_d ORDER BY v")
        .await?
        .row_li
        .len(),
      2
    );

    run(
      &mut session,
      "CREATE TABLE tf (x float8, v int8) PARTITION BY RANGE (x)",
    )
    .await?;
    run(
      &mut session,
      "CREATE TABLE tf_1 PARTITION OF tf FOR VALUES FROM (0.0) TO (10.5)",
    )
    .await?;
    run(&mut session, "INSERT INTO tf VALUES (2.5, 42)").await?;
    assert_eq!(
      cell(&run(&mut session, "SELECT v FROM tf_1").await?, 0, 0),
      "42"
    );

    run(
      &mut session,
      "CREATE TABLE tn (n numeric, v int8) PARTITION BY RANGE (n)",
    )
    .await?;
    run(
      &mut session,
      "CREATE TABLE tn_1 PARTITION OF tn FOR VALUES FROM (1.00) TO (5.50)",
    )
    .await?;
    run(&mut session, "INSERT INTO tn VALUES (2.25, 7)").await?;
    assert_eq!(
      cell(&run(&mut session, "SELECT v FROM tn_1").await?, 0, 0),
      "7"
    );

    let mut bad_meta = engine
      .probe().dir
      .borrow()
      .table(org, db, "mv")
      .ok_or("mv missing")?
      .meta
      .clone();
    bad_meta.column_li = vec![ColumnMeta::new(ColId::new(1), "k", SqlType::Int128)];
    assert!(key_kind_li_for(&bad_meta, &[ColId::new(1)]).is_err());
    run(&mut session, "CREATE TABLE bad_p (k jsonb, v int) PARTITION BY RANGE (k)")
      .await
      .expect_err("unsupported partition key type must be rejected");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
