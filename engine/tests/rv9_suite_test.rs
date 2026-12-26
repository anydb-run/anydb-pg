//! Regression and invariant tests for RV9_01..RV9_04:
//! - epoch-cached sysview snapshots with DDL/ACL/routine invalidation and live cluster activity
//! - billing snapshot multi-tenant rollup scans, non-folding read-only queries, and corrupt row errors
//! - logical replication cached column maps across wide tables and schema evolution

#[path = "support/mod.rs"]
mod support;

use std::{error, rc::Rc};

use anydb_base::{OrgId, RawUsageDelta, SqlType, TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_pg_engine::{
  AnyDbConfig, CreateRoleSpec, EmbedInboundSink, EmbedSqlSession, EngineCtx, InboundSinkStorage,
  PgModule, PgOrgAuth, auth::try_auth_lookup,
};
use anydb_pg_proto::{COLUMN_FLAG_PART_OF_KEY, ExecOutput, SqlSessionSpi};
use anydb_pg_repl::{InboundColumn, InboundRelation, InboundRow, InboundSink};
use anydb_rel_sys::{
  PrincipalRow, PrincipalRowKey, TenantChildRow, TenantChildRowKey, UsageRollupRow,
};
use anydb_spi_proto::ServerModule;
use anydb_spi_rel::{
  PutMode, RelKey, RelRow, RelStaticTable, RelTxn, RowBuilder, RowBytes, ShardKey,
};
use anydb_spi_tenant::{CapMask, EngineAuthSpi, EngineLoginReq};
use anydb_spi_type::{DatabaseId as SpiDatabaseId, EngineId, SchemaId as SpiSchemaId, TenantId};
use anydb_usage::{
  GRANULARITY_LIFETIME, GRANULARITY_MONTH, HOUR_MS, SETTLE_GRACE_MS, SUBJECT_DB, SUBJECT_TENANT,
  SUBJECT_USER, UsageRow, UsageStore, UsageTarget, delta_to_usage_row, encode_usage_delta_row,
  encode_usage_rollup_row, month_of_hour, settleable_hour_from_ms, usage_delta_key,
  usage_rollup_key,
};
use hio::MockRuntime;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn error::Error>>;

async fn run_sql(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  sql: &str,
) -> Result<Vec<Vec<Option<String>>>, (String, String)> {
  let abort = AbortSource::new();
  let token = abort.token();
  let out_li = session
    .execute_simple(sql, TimeoutBudget::empty(), &token)
    .await
    .map_err(|diag| (diag.sqlstate.to_owned(), diag.message.to_string()))?;
  match out_li.into_iter().next() {
    Some(ExecOutput::RowSet(batch)) => Ok(
      batch
        .row_li
        .into_iter()
        .map(|row| {
          row
            .iter()
            .map(|col| col.map(|bytes| String::from_utf8_lossy(bytes).into_owned()))
            .collect()
        })
        .collect(),
    ),
    _ => Ok(Vec::new()),
  }
}

async fn exec_ok(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  sql: &str,
) -> Result<Vec<Vec<Option<String>>>, Box<dyn error::Error>> {
  run_sql(session, sql)
    .await
    .map_err(|(state, msg)| format!("sql `{sql}` failed ({state}): {msg}").into())
}

type TestEngine = Rc<EngineCtx<ScopedMemKvStore>>;

fn admin_provision_engine(
  cluster: &MockKvCluster,
  tag: &str,
) -> Result<TestEngine, Box<dyn error::Error>> {
  let sys_cfg = AnyDbConfig {
    keyspace: format!("anydb_sys_{tag}"),
    ..AnyDbConfig::default()
  };
  let pg_cfg = AnyDbConfig {
    keyspace: format!("anydb_pg_{tag}"),
    ..AnyDbConfig::default()
  };
  let sys_ks = support::resolve_keyspace(cluster, &sys_cfg)?;
  let pg_ks = support::resolve_keyspace(cluster, &pg_cfg)?;
  let pg_client = cluster.scoped(pg_ks.clone());
  let sys_client = cluster.scoped(sys_ks.clone());
  let engine = Rc::new(EngineCtx::from_backends_with_keyspace(
    pg_client, pg_ks, sys_client, sys_ks, &pg_cfg,
  )?);
  let pg_schemas: Vec<_> = PgModule.static_schema_li().iter().collect();
  engine.register_static_schemas(&pg_schemas);
  Ok(engine)
}

#[test]
fn rv9_01_cached_sysview_invalidates_on_ddl_acl_routine_and_keeps_live_activity() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, alice) = engine
      .seed("rv9_org", "rv9_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org.clone(), db.clone(), alice)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    let mut sess = EmbedSqlSession::new(Rc::clone(&engine), auth);

    exec_ok(
      &mut sess,
      "CREATE TABLE items (id int8 PRIMARY KEY, v int8)",
    )
    .await?;
    for _ in 0..16 {
      let rows = exec_ok(
        &mut sess,
        "SELECT current_user, pg_backend_pid(), \
         (SELECT relname FROM pg_class WHERE relname = 'items')",
      )
      .await?;
      assert_eq!(rows[0][0].as_deref(), Some("alice"));
      assert_eq!(rows[0][2].as_deref(), Some("items"));
    }

    // Catalog DDL invalidation updates pg_class immediately.
    exec_ok(&mut sess, "CREATE TABLE items2 (id int8)").await?;
    let class_rows = exec_ok(
      &mut sess,
      "SELECT relname FROM pg_class WHERE relname = 'items2'",
    )
    .await?;
    assert_eq!(class_rows, vec![vec![Some(String::from("items2"))]]);

    // ACL epoch invalidation updates privilege checks immediately.
    let reader = engine
      .create_role(CreateRoleSpec::login(
        OrgId::new(org.tenant_id),
        db.db_id,
        "reader",
        false,
        CapMask::EMPTY,
        None,
      ))
      .await?;
    assert_eq!(
      exec_ok(
        &mut sess,
        "SELECT has_table_privilege('reader', 'items', 'SELECT')",
      )
      .await?,
      vec![vec![Some(String::from("f"))]]
    );
    exec_ok(&mut sess, "GRANT SELECT ON items TO reader").await?;
    assert_eq!(
      exec_ok(
        &mut sess,
        "SELECT has_table_privilege('reader', 'items', 'SELECT')",
      )
      .await?,
      vec![vec![Some(String::from("t"))]]
    );

    // Routine epoch invalidation updates pg_proc immediately.
    exec_ok(
      &mut sess,
      "CREATE FUNCTION rv9_add(a int4, b int4) RETURNS int4 LANGUAGE sql AS 'SELECT a + b'",
    )
    .await?;
    let proc_rows = exec_ok(
      &mut sess,
      "SELECT proname FROM pg_proc WHERE proname = 'rv9_add'",
    )
    .await?;
    assert_eq!(proc_rows, vec![vec![Some(String::from("rv9_add"))]]);

    // Live activity reflects a peer session without waiting for catalog epoch changes.
    let reader_auth = try_auth_lookup(org, db, reader)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    let mut reader_sess = EmbedSqlSession::new(Rc::clone(&engine), reader_auth);
    let _ = exec_ok(&mut reader_sess, "SELECT 1").await?;
    let act_rows = exec_ok(&mut sess, "SELECT count(*) FROM pg_stat_activity").await?;
    let cnt: i64 = act_rows[0][0]
      .as_deref()
      .unwrap_or("0")
      .parse()
      .unwrap_or(0);
    assert!(cnt >= 1);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn rv9_02_billing_rollup_scans_skip_fold_and_reject_corrupt_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let engine = admin_provision_engine(&cluster, "rv9_02")?;
    let (plat_org, plat_db, plat_root) = engine
      .seed("root", "sys_db", "plat_root", TimeoutCeiling::default())
      .await?;
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(plat_org.clone(), plat_db.clone(), plat_root)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    let org_raw = plat_org.tenant_id;
    let db_raw = plat_db.db_id.get();
    let tid = TenantId::new(org_raw).ok_or("non-zero tenant")?;

    let store = engine.usage_store()?;
    let target = UsageTarget::Engine(EngineId::PG);
    let budget = TimeoutBudget::empty();
    let abort_source = AbortSource::new();
    let abort = abort_source.token();
    let now_ms = anydb_base::now_ms();
    let now_hour = now_ms / HOUR_MS;
    let month = u64::from(month_of_hour(now_hour));
    let settled_hour = settleable_hour_from_ms(now_ms, SETTLE_GRACE_MS).saturating_sub(1);

    // Seed an old-enough unsealed delta row: read-only org/database views must NOT fold it.
    let unsealed_delta = delta_to_usage_row(
      org_raw,
      SUBJECT_DB,
      db_raw,
      EngineId::PG,
      settled_hour,
      RawUsageDelta::new(2, 3, 512),
    );
    let delta_key = usage_delta_key(
      org_raw,
      SUBJECT_DB,
      db_raw,
      EngineId::PG.get(),
      settled_hour,
    );
    store
      .write_target(
        target,
        &[UsageRow::from_parts(
          target,
          &delta_key,
          &encode_usage_delta_row(&unsealed_delta)?,
        )],
        budget,
        &abort,
      )
      .await?;

    // Seed child tenants + principals in RelCatalog and tenant/user/db rollups in KvUsageStore.
    let mut txn = engine
      .rel_catalog()
      .begin(
        TenantId::ROOT,
        SpiDatabaseId::new(0),
        SpiSchemaId::new(0),
        TenantChildRow::TABLE,
      )
      .await?;
    let mut rollup_rows = Vec::new();
    for offset in 0..10_u64 {
      let child_id = 5_000 + offset;
      TenantChildRow::put(
        &mut txn,
        &TenantChildRow {
          parent_id: TenantId::ROOT.get(),
          name: format!("child_org_{offset}"),
          child_id,
        },
      )
      .await?;
      let life_row = UsageRollupRow {
        tenant_id: child_id,
        subject_kind: SUBJECT_TENANT,
        subject_id: child_id,
        engine_id: EngineId::PG.get(),
        granularity: GRANULARITY_LIFETIME,
        period_ts: 0,
        obj_cnt: 3,
        byte_cnt: 4_096,
        req_cnt: 1,
        in_byte: now_hour,
        out_byte: 0,
      };
      rollup_rows.push(UsageRow::from_parts(
        target,
        &usage_rollup_key(
          child_id,
          SUBJECT_TENANT,
          child_id,
          EngineId::PG.get(),
          GRANULARITY_LIFETIME,
          0,
        ),
        &encode_usage_rollup_row(&life_row)?,
      ));
      let month_row = UsageRollupRow {
        tenant_id: child_id,
        subject_kind: SUBJECT_TENANT,
        subject_id: child_id,
        engine_id: EngineId::PG.get(),
        granularity: GRANULARITY_MONTH,
        period_ts: month,
        obj_cnt: 0,
        byte_cnt: 0,
        req_cnt: 11 + offset,
        in_byte: 0,
        out_byte: 0,
      };
      rollup_rows.push(UsageRow::from_parts(
        target,
        &usage_rollup_key(
          child_id,
          SUBJECT_TENANT,
          child_id,
          EngineId::PG.get(),
          GRANULARITY_MONTH,
          month,
        ),
        &encode_usage_rollup_row(&month_row)?,
      ));
    }
    // Include a diamond child reachable from two parents (tests O(1) dedup)
    // plus a rollup for `org_raw` (returned through `pg_stat_org_usage`).
    TenantChildRow::put(
      &mut txn,
      &TenantChildRow {
        parent_id: 5_000,
        name: String::from("shared_grandchild"),
        child_id: 5_010,
      },
    )
    .await?;
    TenantChildRow::put(
      &mut txn,
      &TenantChildRow {
        parent_id: 5_001,
        name: String::from("shared_grandchild"),
        child_id: 5_010,
      },
    )
    .await?;
    let root_life = UsageRollupRow {
      tenant_id: org_raw,
      subject_kind: SUBJECT_TENANT,
      subject_id: org_raw,
      engine_id: EngineId::PG.get(),
      granularity: GRANULARITY_LIFETIME,
      period_ts: 0,
      obj_cnt: 3,
      byte_cnt: 4_096,
      req_cnt: 1,
      in_byte: now_hour,
      out_byte: 0,
    };
    rollup_rows.push(UsageRow::from_parts(
      target,
      &usage_rollup_key(
        org_raw,
        SUBJECT_TENANT,
        org_raw,
        EngineId::PG.get(),
        GRANULARITY_LIFETIME,
        0,
      ),
      &encode_usage_rollup_row(&root_life)?,
    ));
    let root_month = UsageRollupRow {
      tenant_id: org_raw,
      subject_kind: SUBJECT_TENANT,
      subject_id: org_raw,
      engine_id: EngineId::PG.get(),
      granularity: GRANULARITY_MONTH,
      period_ts: month,
      obj_cnt: 0,
      byte_cnt: 0,
      req_cnt: 11,
      in_byte: 0,
      out_byte: 0,
    };
    rollup_rows.push(UsageRow::from_parts(
      target,
      &usage_rollup_key(
        org_raw,
        SUBJECT_TENANT,
        org_raw,
        EngineId::PG.get(),
        GRANULARITY_MONTH,
        month,
      ),
      &encode_usage_rollup_row(&root_month)?,
    ));
    PrincipalRow::put(
      &mut txn,
      &PrincipalRow {
        principal_id: 777,
        tenant_id: org_raw,
        name: String::from("bob_u"),
        kind: 0,
        disabled: false,
        frozen: false,
        created_ms: 1,
        updated_ms: 1,
      },
    )
    .await?;
    let user_row = UsageRollupRow {
      tenant_id: org_raw,
      subject_kind: SUBJECT_USER,
      subject_id: 777,
      engine_id: EngineId::PG.get(),
      granularity: GRANULARITY_MONTH,
      period_ts: month,
      obj_cnt: 0,
      byte_cnt: 0,
      req_cnt: 42,
      in_byte: 100,
      out_byte: 50,
    };
    rollup_rows.push(UsageRow::from_parts(
      target,
      &usage_rollup_key(
        org_raw,
        SUBJECT_USER,
        777,
        EngineId::PG.get(),
        GRANULARITY_MONTH,
        month,
      ),
      &encode_usage_rollup_row(&user_row)?,
    ));
    let db_row = UsageRollupRow {
      tenant_id: org_raw,
      subject_kind: SUBJECT_DB,
      subject_id: db_raw,
      engine_id: EngineId::PG.get(),
      granularity: GRANULARITY_LIFETIME,
      period_ts: 0,
      obj_cnt: 4,
      byte_cnt: 2_048,
      req_cnt: now_hour,
      in_byte: 1,
      out_byte: u64::MAX,
    };
    rollup_rows.push(UsageRow::from_parts(
      target,
      &usage_rollup_key(
        org_raw,
        SUBJECT_DB,
        db_raw,
        EngineId::PG.get(),
        GRANULARITY_LIFETIME,
        0,
      ),
      &encode_usage_rollup_row(&db_row)?,
    ));
    txn.commit().await?;
    store
      .write_target(target, &rollup_rows, budget, &abort)
      .await?;

    let org_rows = exec_ok(
      &mut sess,
      "SELECT org_id, data_bytes, read_row_cnt FROM pg_stat_org_usage ORDER BY org_id",
    )
    .await?;
    assert_eq!(org_rows.len(), 12);
    assert_eq!(org_rows[0][0].as_deref(), Some("1"));
    assert_eq!(org_rows[0][1].as_deref(), Some("4096"));
    assert_eq!(org_rows[0][2].as_deref(), Some("11"));
    for (idx, row) in org_rows[1..11].iter().enumerate() {
      let expected_org = (5_000 + idx).to_string();
      let expected_reads = (11 + idx).to_string();
      assert_eq!(row[0].as_deref(), Some(expected_org.as_str()));
      assert_eq!(row[1].as_deref(), Some("4096"));
      assert_eq!(row[2].as_deref(), Some(expected_reads.as_str()));
    }
    assert_eq!(org_rows[11][0].as_deref(), Some("5010"));
    assert_eq!(org_rows[11][1].as_deref(), Some("0"));
    assert_eq!(org_rows[11][2].as_deref(), Some("0"));

    let user_rows = exec_ok(
      &mut sess,
      "SELECT user_name, read_row_cnt FROM pg_stat_user_usage WHERE user_name = 'bob_u'",
    )
    .await?;
    assert_eq!(
      user_rows,
      vec![vec![Some(String::from("bob_u")), Some(String::from("42"))]]
    );

    let db_rows = exec_ok(&mut sess, "SELECT data_bytes FROM pg_stat_database_usage").await?;
    assert!(!db_rows.is_empty());

    // Confirm read-only org/user/database queries did not trigger `fold_sealed_hours`.
    let raw_delta = engine
      .probe()
      .kv
      .get_raw(&delta_key, budget)
      .await?
      .ok_or("delta row missing")?;
    let decoded_delta = anydb_usage::decode_usage_delta_row(&raw_delta)?;
    assert!(!decoded_delta.sealed);

    // Inject a type-corrupt SROW payload into TenantChildRow: must error instead of skipping.
    let mut bad_buf = Vec::new();
    let mut builder = RowBuilder::new(&mut bad_buf);
    builder.start_row(0);
    let bad_child_handle = TenantChildRowKey {
      parent_id: TenantId::ROOT.get(),
      name: String::from("corrupt_child"),
    }
    .to_handle();
    let mut corrupt_txn = engine
      .rel_catalog()
      .begin(
        TenantId::ROOT,
        SpiDatabaseId::new(0),
        SpiSchemaId::new(0),
        TenantChildRow::TABLE,
      )
      .await?;
    corrupt_txn
      .put(
        TenantChildRow::TABLE,
        &ShardKey::from_u64(TenantId::ROOT.get()),
        RowBytes::new(bad_child_handle.as_slice(), &bad_buf),
        PutMode::Upsert,
      )
      .await?;
    corrupt_txn.commit().await?;

    let err = run_sql(&mut sess, "SELECT * FROM pg_stat_org_usage")
      .await
      .expect_err("corrupt tenant_child row must fail instead of dropping rows");
    assert_eq!(err.0, "58000");

    // Inject a type-corrupt SROW payload into PrincipalRow: must error instead of skipping.
    let bad_principal_handle = PrincipalRowKey {
      tenant_id: tid.get(),
      principal_id: 9_999,
    }
    .to_handle();
    let mut corrupt_txn2 = engine
      .rel_catalog()
      .begin(
        tid,
        SpiDatabaseId::new(0),
        SpiSchemaId::new(0),
        PrincipalRow::TABLE,
      )
      .await?;
    corrupt_txn2
      .put(
        PrincipalRow::TABLE,
        &ShardKey::from_u64(tid.get()),
        RowBytes::new(bad_principal_handle.as_slice(), &bad_buf),
        PutMode::Upsert,
      )
      .await?;
    corrupt_txn2.commit().await?;

    let err = run_sql(&mut sess, "SELECT * FROM pg_stat_user_usage")
      .await
      .expect_err("corrupt principal row must fail instead of dropping rows");
    assert_eq!(err.0, "58000");

    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn rv9_03_wide_table_repl_caches_col_map_and_invalidates_on_schema_change() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, database, role) = engine
      .seed(
        "repl_w_org",
        "repl_w_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let auth = try_auth_lookup(org.clone(), database.clone(), role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    let mut sess = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());

    let col_cnt = 128_usize;
    let mut ddl = String::from("CREATE TABLE wide (id int8 PRIMARY KEY");
    for i in 0..col_cnt {
      ddl.push_str(&format!(", c{i} int8"));
    }
    ddl.push(')');
    exec_ok(&mut sess, &ddl).await?;

    let mut col_li = Vec::with_capacity(col_cnt + 1);
    col_li.push(InboundColumn {
      name: String::from("id"),
      flag: COLUMN_FLAG_PART_OF_KEY,
      remote_oid: 20,
      type_modifier: -1,
      sql_type: Some(SqlType::Int8),
      elem_type: None,
    });
    for i in 0..col_cnt {
      col_li.push(InboundColumn {
        name: format!("c{i}"),
        flag: 0,
        remote_oid: 20,
        type_modifier: -1,
        sql_type: Some(SqlType::Int8),
        elem_type: None,
      });
    }
    let rel = InboundRelation {
      rel_id: 9001,
      nspname: String::from("public"),
      relname: String::from("wide"),
      replica_identity: b'd',
      col_li,
    };

    let mut sink = EmbedInboundSink::new(
      InboundSinkStorage {
        backend: engine.backend.clone(),
      },
      Rc::clone(engine.probe().dir),
      OrgId::new(org.tenant_id),
      database.db_id,
      Rc::clone(engine.probe().auto_id),
    )
    .with_tier2(engine.tier2.clone_repl_handle())
    .with_trigger_host(Rc::clone(&engine), auth);
    sink.set_session_replication_role(true).await?;
    sink.begin(1).await?;
    sink.relation(&rel).await?;

    for row_id in 1_i64..=40 {
      let mut value_li = Vec::with_capacity(col_cnt + 1);
      value_li.push(Some(row_id.to_string().into_bytes()));
      for i in 0..col_cnt {
        value_li.push(Some((row_id * 100 + i as i64).to_string().into_bytes()));
      }
      let row = InboundRow {
        value_li,
        binary_li: vec![false; col_cnt + 1],
      };
      sink.insert(&rel, &row).await?;
    }
    sink.commit(100).await?;

    let check_rows = exec_ok(&mut sess, "SELECT c0, c64, c127 FROM wide WHERE id = 25").await?;
    assert_eq!(
      check_rows,
      vec![vec![
        Some(String::from("2500")),
        Some(String::from("2564")),
        Some(String::from("2627")),
      ]]
    );

    // Update row 25 via cached column map and delete row 1.
    sink.begin(2).await?;
    let mut upd_vals = Vec::with_capacity(col_cnt + 1);
    upd_vals.push(Some(b"25".to_vec()));
    for i in 0..col_cnt {
      let v = if i == 127 { 9_999 } else { 2500 + i as i64 };
      upd_vals.push(Some(v.to_string().into_bytes()));
    }
    let upd_row = InboundRow {
      value_li: upd_vals,
      binary_li: vec![false; col_cnt + 1],
    };
    sink.update(&rel, None, &upd_row).await?;
    let del_key = InboundRow {
      value_li: vec![Some(b"1".to_vec())],
      binary_li: vec![false],
    };
    sink.delete(&rel, &del_key).await?;
    sink.commit(200).await?;

    let after_upd = exec_ok(&mut sess, "SELECT c0, c127 FROM wide WHERE id = 25").await?;
    assert_eq!(
      after_upd,
      vec![vec![Some(String::from("2500")), Some(String::from("9999")),]]
    );
    assert!(
      exec_ok(&mut sess, "SELECT id FROM wide WHERE id = 1")
        .await?
        .is_empty()
    );

    // Local ALTER TABLE bumps table_version: cached col_map must invalidate and apply DEFAULT.
    exec_ok(
      &mut sess,
      "ALTER TABLE wide ADD COLUMN extra int8 DEFAULT 77",
    )
    .await?;
    sink.begin(3).await?;
    let mut new_vals = Vec::with_capacity(col_cnt + 1);
    new_vals.push(Some(b"99".to_vec()));
    for i in 0..col_cnt {
      new_vals.push(Some((9900 + i as i64).to_string().into_bytes()));
    }
    sink
      .insert(
        &rel,
        &InboundRow {
          value_li: new_vals,
          binary_li: vec![false; col_cnt + 1],
        },
      )
      .await?;
    sink.commit(300).await?;

    let evolved = exec_ok(&mut sess, "SELECT c127, extra FROM wide WHERE id = 99").await?;
    assert_eq!(
      evolved,
      vec![vec![Some(String::from("10027")), Some(String::from("77"))]]
    );

    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn resolve_auth_loads_gate_when_meta_cache_is_warm_and_gate_cache_is_empty() -> TestResult {
  use support::SimEngine as _;

  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let warm_engine = Rc::new(support::mock_engine(&cfg)?);
    let (org, _db, _alice) = warm_engine
      .seed("cold_org", "cold_db", "alice", TimeoutCeiling::default())
      .await?;
    let tid = TenantId::new(org.tenant_id).ok_or("non-zero tenant")?;

    // Build a cold sibling core whose `meta_cache` gets warmed via `load_tenant`
    // (simulating `resolve_tenant_id`) while `gate_cache` remains empty.
    let cold_engine = Rc::new(warm_engine.clone_core(&cfg)?);
    let cold_auth = PgOrgAuth::new(Rc::clone(&cold_engine), Some("cold_org"));
    let loaded_meta = cold_auth.plane().load_tenant(tid).await?;
    assert!(loaded_meta.is_some());
    assert!(cold_auth.plane().cached_tenant(tid).is_some());
    assert!(cold_auth.plane().cached_gate_if_present(tid).is_none());

    let abort = AbortSource::new();
    let token = abort.token();
    let lookup = cold_auth
      .resolve_auth(
        &EngineLoginReq {
          engine_id: EngineId::PG,
          principal_name: "alice",
          database_name: "cold_db",
          tenant_hint: Some("cold_org"),
          sni_host: None,
          is_tls: false,
          default_tenant: Some("cold_org"),
        },
        None,
        &token,
      )
      .await?;
    assert_eq!(lookup.identity.tenant_id, tid);
    assert!(cold_auth.plane().cached_gate_if_present(tid).is_some());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
