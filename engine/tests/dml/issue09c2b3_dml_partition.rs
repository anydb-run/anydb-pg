//! Partition, constraint and coercion boundaries of the embedded DML host.

use std::rc::Rc;

use anydb_base::{ColId, DatabaseId, OrgId, TableId, TimeoutCeiling};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_partition::{PartBound, PartitionStrategy, ValueKind};
use anydb_pg_engine::{
  AnyDbConfig, EmbedSqlSession, EngineCtx, QueryOutcome,
  auth::try_auth_lookup,
  tier2::{PartitionChild, PartitionRoot},
};
use hio::MockRuntime;
use outcome::{instance, row_li, sql};

use crate::{
  outcome,
  probe_store::{ProbeMetric, ProbeStore},
  simple::{exec, try_exec},
  support,
};

type TestResult = Result<(), String>;

fn cell_text(out: &QueryOutcome, row: usize, col: usize) -> String {
  out.row_li[row][col].as_ref().map_or_else(
    || String::from("NULL"),
    |raw| String::from_utf8_lossy(raw).into_owned(),
  )
}

#[test]
fn partitioned_partial_unique_index_rejects_cross_partition_duplicate() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let instance = instance().await?;
    let mut session = instance.session().map_err(|error| error.to_string())?;
    sql(
      session
        .execute(
          "CREATE TABLE ppu (id int, tag text, flag boolean) PARTITION BY RANGE (id); \
           CREATE TABLE ppu_a PARTITION OF ppu FOR VALUES FROM (0) TO (10); \
           CREATE TABLE ppu_b PARTITION OF ppu FOR VALUES FROM (10) TO (20)",
        )
        .await,
    )?;
    sql(
      session
        .execute("CREATE UNIQUE INDEX ppu_tag_u ON ppu (tag) WHERE flag")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO ppu VALUES (1, 'a', true)")
        .await,
    )?;
    let err = session
      .execute("INSERT INTO ppu VALUES (2, 'a', true)")
      .await
      .expect_err("the leaf partition enforces its partial unique index");
    assert_eq!(err.sqlstate, "23505");
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn partitioned_primary_key_null_reports_23502() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let instance = instance().await?;
    let mut session = instance.session().map_err(|error| error.to_string())?;
    sql(
      session
        .execute(
          "CREATE TABLE pnull (id int PRIMARY KEY, v int) PARTITION BY RANGE (id); \
           CREATE TABLE pnull_a PARTITION OF pnull FOR VALUES FROM (0) TO (10)",
        )
        .await,
    )?;
    let err = session
      .execute("INSERT INTO pnull VALUES (NULL, 1)")
      .await
      .expect_err("a partition key column is NOT NULL");
    assert_eq!(err.sqlstate, "23502");
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn serial_identity_and_text_coercion_cover_update_and_conflict() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let instance = instance().await?;
    let mut session = instance.session().map_err(|error| error.to_string())?;
    sql(
      session
        .execute("CREATE TABLE ser_t (id serial PRIMARY KEY, v int)")
        .await,
    )?;
    sql(session.execute("INSERT INTO ser_t (v) VALUES (1)").await)?;
    let generated = sql(session.execute("SELECT id FROM ser_t").await)?;
    assert_eq!(cell_text(&generated, 0, 0), "1");

    sql(
      session
        .execute("UPDATE ser_t SET v = '9' WHERE id = 1")
        .await,
    )?;
    sql(
      session
        .execute(
          "INSERT INTO ser_t (id, v) VALUES (1, 2) \
           ON CONFLICT (id) DO UPDATE SET v = '8'",
        )
        .await,
    )?;
    let out = sql(session.execute("SELECT id, v FROM ser_t ORDER BY id").await)?;
    assert_eq!(
      row_li(&out),
      vec![vec![String::from("1"), String::from("8")]]
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn foreign_key_to_partitioned_parent_validates_every_leaf() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let instance = instance().await?;
    let mut session = instance.session().map_err(|error| error.to_string())?;
    sql(
      session
        .execute(
          "CREATE TABLE fk_p (id int PRIMARY KEY) PARTITION BY RANGE (id); \
           CREATE TABLE fk_p_a PARTITION OF fk_p FOR VALUES FROM (0) TO (10); \
           CREATE TABLE fk_c (id int PRIMARY KEY, p_id int REFERENCES fk_p (id))",
        )
        .await,
    )?;
    sql(session.execute("INSERT INTO fk_p VALUES (1)").await)?;
    sql(session.execute("INSERT INTO fk_c VALUES (1, 1)").await)?;

    let missing = session
      .execute("INSERT INTO fk_c VALUES (2, 2)")
      .await
      .expect_err("the referenced leaf has no parent row");
    assert_eq!(missing.sqlstate, "23503");
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn target_pagination_keeps_a_longer_handle_after_a_ff_byte() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let instance = instance().await?;
    let mut session = instance.session().map_err(|error| error.to_string())?;
    sql(
      session
        .execute("CREATE TABLE page_pk (k text PRIMARY KEY, v int)")
        .await,
    )?;
    // The 1024th key is exactly eight bytes, so its comparable handle carries
    // the `0xFF` group marker; `zzzzzzzzZ` extends that key's text prefix and
    // must still be reached by the next page.
    let mut insert = String::from("INSERT INTO page_pk VALUES ");
    for i in 0..1_023 {
      insert.push_str(&format!("('a{i:07}', 0), "));
    }
    insert.push_str("('zzzzzzzz', 0), ('zzzzzzzzZ', 0)");
    sql(session.execute(&insert).await)?;
    // The `MERGE` target is materialized page by page, so a cursor that drops
    // the longer sibling leaves its row untouched.
    sql(
      session
        .execute(
          "MERGE INTO page_pk t USING (SELECT k FROM page_pk) s \
           ON t.k = s.k WHEN MATCHED THEN UPDATE SET v = 1",
        )
        .await,
    )?;
    let out = sql(
      session
        .execute("SELECT count(*) FROM page_pk WHERE v = 1")
        .await,
    )?;
    assert_eq!(cell_text(&out, 0, 0), "1025");
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn target_pagination_handles_ff_int_handles_across_pages() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let instance = instance().await?;
    let mut session = instance.session().map_err(|error| error.to_string())?;
    sql(
      session
        .execute("CREATE TABLE page_int (id bigint PRIMARY KEY, v int)")
        .await,
    )?;
    // The 1024th key (1023) ends its handle in `0xFF`, and the final row is
    // `i64::MAX`, whose handle is eight `0xFF` bytes.
    let mut insert = String::from("INSERT INTO page_int VALUES ");
    for i in 0..1_024 {
      insert.push_str(&format!("({i}, 0), "));
    }
    insert.push_str("(9223372036854775807, 0)");
    sql(session.execute(&insert).await)?;
    sql(
      session
        .execute(
          "MERGE INTO page_int t USING (SELECT id FROM page_int) s \
           ON t.id = s.id WHEN MATCHED THEN UPDATE SET v = 1",
        )
        .await,
    )?;
    let out = sql(
      session
        .execute("SELECT count(*) FROM page_int WHERE v = 1")
        .await,
    )?;
    assert_eq!(cell_text(&out, 0, 0), "1025");
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn attach_partition_remaps_column_order_and_dropped_columns() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let instance = instance().await?;
    let mut session = instance.session().map_err(|error| error.to_string())?;
    sql(
      session
        .execute(
          "CREATE TABLE ap_parent (id int, a int, b int) PARTITION BY RANGE (id); \
           CREATE TABLE ap_child (b int, id int, a int, gone int); \
           ALTER TABLE ap_child DROP COLUMN gone; \
           INSERT INTO ap_child (id, a, b) VALUES (1, 10, 100), (11, 20, 200); \
           ALTER TABLE ap_parent ATTACH PARTITION ap_child FOR VALUES FROM (0) TO 20",
        )
        .await,
    )?;
    // The update crosses into the attached leaf whose physical column order and
    // dropped column differ from the parent descriptor.
    sql(session.execute("UPDATE ap_parent SET b = a + 1").await)?;
    let out = sql(
      session
        .execute("SELECT id, a, b FROM ap_parent ORDER BY id")
        .await,
    )?;
    assert_eq!(
      row_li(&out),
      vec![
        vec![String::from("1"), String::from("10"), String::from("11")],
        vec![String::from("11"), String::from("20"), String::from("21")],
      ]
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn mixed_correlated_and_uncorrelated_subqueries_share_one_slot_space() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let instance = instance().await?;
    let mut session = instance.session().map_err(|error| error.to_string())?;
    sql(
      session
        .execute(
          "CREATE TABLE mix_t (id int PRIMARY KEY, k int, v int); \
           CREATE TABLE mix_s (k int, x int)",
        )
        .await,
    )?;
    sql(
      session
        .execute(
          "INSERT INTO mix_t VALUES (1, 1, 0), (2, 2, 0); \
           INSERT INTO mix_s VALUES (1, 10), (2, 20)",
        )
        .await,
    )?;
    sql(
      session
        .execute(
          "UPDATE mix_t \
           SET v = (SELECT max(x) FROM mix_s) \
           WHERE (SELECT x FROM mix_s WHERE mix_s.k = mix_t.k) = 20",
        )
        .await,
    )?;
    let out = sql(session.execute("SELECT id, v FROM mix_t ORDER BY id").await)?;
    assert_eq!(
      row_li(&out),
      vec![
        vec![String::from("1"), String::from("0")],
        vec![String::from("2"), String::from("20")],
      ]
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

struct ProbeEnv {
  session: EmbedSqlSession<ProbeStore>,
  engine: Rc<EngineCtx<ProbeStore>>,
  metric: Rc<ProbeMetric>,
  org: OrgId,
  db: DatabaseId,
}

async fn probe_session(tag: &str) -> Result<ProbeEnv, String> {
  let cfg = AnyDbConfig::default();
  let cluster = MockKvCluster::new();
  let codec = support::resolve_keyspace(&cluster, &cfg).map_err(|err| err.to_string())?;
  let (store, metric) = ProbeStore::new(cluster.scoped(codec.clone()));
  let engine = Rc::new(
    EngineCtx::from_backend_with_keyspace(store, codec, &cfg).map_err(|err| err.to_string())?,
  );
  let (org, db, role) = engine
    .seed(
      &format!("ar73_04_{tag}"),
      &format!("ar73_04_db_{tag}"),
      "admin",
      TimeoutCeiling::default(),
    )
    .await
    .map_err(|err| err.to_string())?;
  let org_id = OrgId::new(org.tenant_id);
  let db_id = db.db_id;
  let auth = try_auth_lookup(org, db, role)
    .expect("auth lookup requires non-zero tenant and role ids")
    .identity;
  Ok(ProbeEnv {
    session: EmbedSqlSession::new(Rc::clone(&engine), auth),
    engine,
    metric,
    org: org_id,
    db: db_id,
  })
}

#[test]
fn dml_non_partition_where_early_exits_and_multilevel_prunes() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let ProbeEnv {
      mut session,
      metric,
      ..
    } = probe_session("multi").await?;

    // Single-level 8-partition table.
    exec(
      &mut session,
      "CREATE TABLE sp (id int PRIMARY KEY, tag int, v int) PARTITION BY RANGE (id);
       CREATE TABLE sp0 PARTITION OF sp FOR VALUES FROM (0) TO (10);
       CREATE TABLE sp1 PARTITION OF sp FOR VALUES FROM (10) TO (20);
       CREATE TABLE sp2 PARTITION OF sp FOR VALUES FROM (20) TO (30);
       CREATE TABLE sp3 PARTITION OF sp FOR VALUES FROM (30) TO (40);
       CREATE TABLE sp4 PARTITION OF sp FOR VALUES FROM (40) TO (50);
       CREATE TABLE sp5 PARTITION OF sp FOR VALUES FROM (50) TO (60);
       CREATE TABLE sp6 PARTITION OF sp FOR VALUES FROM (60) TO (70);
       CREATE TABLE sp7 PARTITION OF sp FOR VALUES FROM (70) TO (80);
       INSERT INTO sp VALUES (5, 42, 0), (35, 42, 0), (75, 99, 0);",
    )
    .await
    .map_err(|err| err.to_string())?;

    // Non-partition column WHERE hits `PartPred::All` early-exit and still
    // updates matching rows across all partitions.
    exec(&mut session, "UPDATE sp SET v = 1 WHERE tag = 42")
      .await
      .map_err(|err| err.to_string())?;
    let out = exec(&mut session, "SELECT id, v FROM sp ORDER BY id")
      .await
      .map_err(|err| err.to_string())?;
    assert_eq!(
      row_li(&out),
      vec![
        vec![String::from("5"), String::from("1")],
        vec![String::from("35"), String::from("1")],
        vec![String::from("75"), String::from("0")],
      ]
    );

    // Point predicate on partition key prunes 8 leaves to 1: 1 point target read
    // + 1 point lock/refresh fetch in UpdateExec, with zero table scans.
    metric.reset();
    exec(&mut session, "UPDATE sp SET v = 2 WHERE id = 35")
      .await
      .map_err(|err| err.to_string())?;
    assert_eq!(metric.base_get_key_cnt.get(), 2);
    assert_eq!(metric.user_scan_req_cnt.get(), 0);

    // Two-level partitioned table: level 0 on `a`, level 1 on `b`.
    exec(
      &mut session,
      "CREATE TABLE mp (a int, b int, tag int, v int, PRIMARY KEY (a, b)) PARTITION BY RANGE (a);
       CREATE TABLE mp_a0 PARTITION OF mp FOR VALUES FROM (0) TO (10) PARTITION BY RANGE (b);
       CREATE TABLE mp_a1 PARTITION OF mp FOR VALUES FROM (10) TO (20) PARTITION BY RANGE (b);
       CREATE TABLE mp_a0_b0 PARTITION OF mp_a0 FOR VALUES FROM (0) TO (10);
       CREATE TABLE mp_a0_b1 PARTITION OF mp_a0 FOR VALUES FROM (10) TO (20);
       CREATE TABLE mp_a1_b0 PARTITION OF mp_a1 FOR VALUES FROM (0) TO (10);
       CREATE TABLE mp_a1_b1 PARTITION OF mp_a1 FOR VALUES FROM (10) TO (20);
       INSERT INTO mp VALUES (1, 1, 7, 0), (1, 15, 7, 0), (12, 1, 7, 0), (12, 15, 8, 0);",
    )
    .await
    .map_err(|err| err.to_string())?;

    // Full-tree `PartPred::All` on multi-level table (`tag = 7` has no partition key).
    exec(&mut session, "UPDATE mp SET v = 10 WHERE tag = 7")
      .await
      .map_err(|err| err.to_string())?;
    let mp_all = exec(&mut session, "SELECT a, b, v FROM mp ORDER BY a, b")
      .await
      .map_err(|err| err.to_string())?;
    assert_eq!(
      row_li(&mp_all),
      vec![
        vec![String::from("1"), String::from("1"), String::from("10")],
        vec![String::from("1"), String::from("15"), String::from("10")],
        vec![String::from("12"), String::from("1"), String::from("10")],
        vec![String::from("12"), String::from("15"), String::from("0")],
      ]
    );

    // Level-0 `PartPred::All`, level-1 pruned (`b = 15`): touches only 2 of 4 leaves.
    metric.reset();
    exec(&mut session, "UPDATE mp SET v = 20 WHERE b = 15")
      .await
      .map_err(|err| err.to_string())?;
    assert_eq!(metric.user_scan_req_cnt.get(), 2);

    // Level-0 pruned (`a = 1`), level-1 `PartPred::All`: touches only 2 of 4 leaves.
    metric.reset();
    exec(&mut session, "UPDATE mp SET v = 30 WHERE a = 1")
      .await
      .map_err(|err| err.to_string())?;
    assert_eq!(metric.user_scan_req_cnt.get(), 2);

    // Both levels pruned (`a = 1 AND b = 15`): touches only 1 leaf (1 point
    // target read + 1 point lock/refresh fetch in DeleteExec, zero scans).
    metric.reset();
    exec(&mut session, "DELETE FROM mp WHERE a = 1 AND b = 15")
      .await
      .map_err(|err| err.to_string())?;
    assert_eq!(metric.base_get_key_cnt.get(), 2);
    assert_eq!(metric.user_scan_req_cnt.get(), 0);
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn dml_partition_prune_error_propagates_and_all_pred_skips_prune() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let ProbeEnv {
      mut session,
      engine,
      metric,
      org,
      db,
    } = probe_session("err").await?;
    exec(
      &mut session,
      "CREATE TABLE err_p (id int PRIMARY KEY, v int) PARTITION BY RANGE (id);
       CREATE TABLE err_p_a PARTITION OF err_p FOR VALUES FROM (0) TO (10);
       CREATE TABLE err_p_b PARTITION OF err_p FOR VALUES FROM (10) TO (20);",
    )
    .await
    .map_err(|err| err.to_string())?;

    let (root_table_id, root_phys_table_id) = {
      let dir = engine.probe().dir.borrow();
      dir
        .table_id_li(org, db)
        .into_iter()
        .find_map(|id| {
          let t = dir.table_by_id(org, db, id)?;
          (t.meta.name.as_str() == "err_p").then_some((t.meta.table_id.get(), t.meta.phys_table_id))
        })
        .ok_or_else(|| String::from("err_p missing from catalog"))?
    };
    let children = engine
      .tier2
      .partition_child_li(org, db, TableId::new(root_table_id));
    assert_eq!(children.len(), 2);

    // Replace the directory scheme with a mismatched key kind (`Text` vs `int`)
    // so `PartitionDirectory::prune` returns `PartitionKeyType`.
    let root = PartitionRoot {
      org_id: org,
      db_id: db,
      table: "err_p",
      root_table_id,
      root_phys_table_id,
    };
    engine.tier2.create_partition_scheme(
      root,
      vec![ColId::new(1)],
      vec![ValueKind::Text],
      PartitionStrategy::Hash { modulus: 2 },
    )?;
    for (rem, child) in children.into_iter().enumerate() {
      engine.tier2.attach_partition(
        root,
        PartitionChild {
          name: child.child_name,
          table_id: child.table_id,
          phys_table_id: child.phys_table_id,
          bound: PartBound::Hash {
            modulus: 2,
            remainder: rem as u32,
          },
        },
      )?;
    }

    // 1. Non-partition column WHERE hits `PartPred::All` early-exit and never
    //    invokes `part_dir.prune`, scanning both leaves cleanly when zero rows route.
    metric.reset();
    exec(&mut session, "UPDATE err_p SET v = 55 WHERE v = 999")
      .await
      .map_err(|err| err.to_string())?;
    assert_eq!(metric.user_scan_req_cnt.get(), 2);
    let check = exec(&mut session, "SELECT v FROM err_p WHERE id = 1")
      .await
      .map_err(|err| err.to_string())?;
    assert!(row_li(&check).is_empty());

    // 2. Partition-key predicate calls `part_dir.prune` before any KV scan/get
    //    and must propagate the error instead of falling back to a full scan.
    metric.reset();
    let Err(err) = try_exec(&mut session, "UPDATE err_p SET v = 99 WHERE id = 1").await else {
      return Err(String::from("prune failure must propagate"));
    };
    assert_eq!(err.sqlstate, "22023");
    assert_eq!(metric.base_get_key_cnt.get(), 0);
    assert_eq!(metric.user_scan_req_cnt.get(), 0);
    Ok::<(), String>(())
  })?;
  Ok(())
}
