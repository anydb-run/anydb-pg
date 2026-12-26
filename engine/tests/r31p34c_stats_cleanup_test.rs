//! r31p34c: retire `SYS_STATS` rows when TRUNCATE swaps or DROP removes a
//! physical table identity.

use std::{error, rc::Rc};

use anydb_base::{DatabaseId, OrgId, TimeoutBudget, TimeoutCeiling};
use anydb_catalog::TableMeta;
use anydb_exec::{TABLE_STAT_COL, delete_stats_table, stats_key};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, auth::try_auth_lookup};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_spi_tenant::SessionIdentity;
use hio::MockRuntime;
use hio_sync::AbortSource;

mod support;

type TestResult = Result<(), Box<dyn error::Error>>;

struct Fixture {
  engine: Rc<EngineCtx<ScopedMemKvStore>>,
  session: EmbedSqlSession<ScopedMemKvStore>,
  org_id: OrgId,
  db_id: DatabaseId,
}

async fn run_sql(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  sql: &str,
) -> Result<Vec<Vec<Option<Vec<u8>>>>, Box<dyn error::Error>> {
  let abort = AbortSource::new().token();
  let out_li = session
    .execute_simple(sql, TimeoutBudget::empty(), &abort)
    .await
    .map_err(|diag| format!("{sql}: {} ({})", diag.message, diag.sqlstate))?;
  let mut row_li = Vec::new();
  for out in out_li {
    if let ExecOutput::RowSet(batch) = out {
      for row in batch.row_li {
        row_li.push(row.iter().map(|cell| cell.map(|b| b.to_vec())).collect());
      }
    }
  }
  Ok(row_li)
}

async fn setup() -> Result<Fixture, Box<dyn error::Error>> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
  let (org, database, role) = engine
    .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
    .await?;
  let auth: SessionIdentity = try_auth_lookup(org.clone(), database.clone(), role)
    .expect("auth lookup requires non-zero tenant and role ids")
    .identity
    .clone();
  let session = EmbedSqlSession::new(Rc::clone(&engine), auth);
  Ok(Fixture {
    engine,
    session,
    org_id: OrgId::new(org.tenant_id),
    db_id: database.db_id,
  })
}

fn table_meta(fx: &Fixture, name: &str) -> Result<TableMeta, Box<dyn error::Error>> {
  fx.engine
    .probe()
    .dir
    .borrow()
    .table(fx.org_id, fx.db_id, name)
    .map(|entry| entry.meta.clone())
    .ok_or_else(|| format!("missing table {name}").into())
}

fn table_keys(fx: &Fixture, table_id: i64, meta: &TableMeta) -> Vec<Vec<u8>> {
  let mut out = Vec::with_capacity(meta.column_li.len() + 1);
  out.push(stats_key(fx.org_id, fx.db_id, table_id, TABLE_STAT_COL));
  for col in &meta.column_li {
    out.push(stats_key(
      fx.org_id,
      fx.db_id,
      table_id,
      i64::from(col.col_id.get()),
    ));
  }
  out
}

async fn seed_keys(fx: &Fixture, key_li: &[Vec<u8>]) -> Result<(), Box<dyn error::Error>> {
  let catalog = fx.engine.probe().kv;
  for key in key_li {
    catalog
      .put_raw(key, b"stale-stats", TimeoutBudget::empty())
      .await?;
  }
  Ok(())
}

async fn key_exists(fx: &Fixture, key: &[u8]) -> Result<bool, Box<dyn error::Error>> {
  Ok(
    fx.engine
      .probe()
      .kv
      .get_raw(key, TimeoutBudget::empty())
      .await?
      .is_some(),
  )
}

async fn assert_present(fx: &Fixture, key_li: &[Vec<u8>], label: &str) -> TestResult {
  for key in key_li {
    if !key_exists(fx, key).await? {
      return Err(format!("{label} key disappeared: {key:?}").into());
    }
  }
  Ok(())
}

async fn assert_absent(fx: &Fixture, key_li: &[Vec<u8>], label: &str) -> TestResult {
  for key in key_li {
    if key_exists(fx, key).await? {
      return Err(format!("{label} key survived: {key:?}").into());
    }
  }
  Ok(())
}

#[test]
fn truncate_removes_old_phys_stats_without_touching_neighbors() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut fx = setup().await?;
    run_sql(
      &mut fx.session,
      "CREATE TABLE stats_t (id int8 PRIMARY KEY, v int4)",
    )
    .await?;
    run_sql(
      &mut fx.session,
      "CREATE TABLE stats_neighbor (id int8 PRIMARY KEY)",
    )
    .await?;
    let old_meta = table_meta(&fx, "stats_t")?;
    let old_phys = old_meta.phys_table_id;
    let neighbor_meta = table_meta(&fx, "stats_neighbor")?;
    let old_keys = table_keys(&fx, old_phys, &old_meta);
    let same_table_other_phys = old_phys + 1_000;
    let other_phys_keys = table_keys(&fx, same_table_other_phys, &old_meta);
    let neighbor_keys = table_keys(&fx, neighbor_meta.phys_table_id, &neighbor_meta);
    seed_keys(
      &fx,
      &old_keys
        .iter()
        .chain(&other_phys_keys)
        .chain(&neighbor_keys)
        .cloned()
        .collect::<Vec<_>>(),
    )
    .await?;

    run_sql(&mut fx.session, "TRUNCATE TABLE stats_t").await?;

    let new_meta = table_meta(&fx, "stats_t")?;
    assert_ne!(
      new_meta.phys_table_id, old_phys,
      "TRUNCATE must allocate a new physical table id"
    );
    assert_absent(&fx, &old_keys, "truncated old physical table").await?;
    assert_present(&fx, &other_phys_keys, "same table sibling physical id").await?;
    assert_present(&fx, &neighbor_keys, "neighbor table").await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn drop_removes_old_phys_stats_without_touching_neighbors() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut fx = setup().await?;
    run_sql(
      &mut fx.session,
      "CREATE TABLE drop_stats_t (id int8 PRIMARY KEY, v int4)",
    )
    .await?;
    run_sql(
      &mut fx.session,
      "CREATE TABLE keep_stats_t (id int8 PRIMARY KEY)",
    )
    .await?;
    let old_meta = table_meta(&fx, "drop_stats_t")?;
    let old_phys = old_meta.phys_table_id;
    let keep_meta = table_meta(&fx, "keep_stats_t")?;
    let old_keys = table_keys(&fx, old_phys, &old_meta);
    let other_phys_keys = table_keys(&fx, old_phys + 1_000, &old_meta);
    let keep_keys = table_keys(&fx, keep_meta.phys_table_id, &keep_meta);
    seed_keys(
      &fx,
      &old_keys
        .iter()
        .chain(&other_phys_keys)
        .chain(&keep_keys)
        .cloned()
        .collect::<Vec<_>>(),
    )
    .await?;

    run_sql(&mut fx.session, "DROP TABLE drop_stats_t").await?;

    assert_absent(&fx, &old_keys, "dropped physical table").await?;
    assert_present(&fx, &other_phys_keys, "same table sibling physical id").await?;
    assert_present(&fx, &keep_keys, "unrelated table").await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn prefix_delete_covers_all_column_keys_of_one_phys_table_only() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let fx = setup().await?;
    let old_phys = 9_001;
    let new_phys = 9_002;
    let old_keys = vec![
      stats_key(fx.org_id, fx.db_id, old_phys, TABLE_STAT_COL),
      stats_key(fx.org_id, fx.db_id, old_phys, 1),
      stats_key(fx.org_id, fx.db_id, old_phys, 99),
    ];
    let new_keys = vec![
      stats_key(fx.org_id, fx.db_id, new_phys, TABLE_STAT_COL),
      stats_key(fx.org_id, fx.db_id, new_phys, 1),
    ];
    seed_keys(
      &fx,
      &old_keys
        .iter()
        .chain(&new_keys)
        .cloned()
        .collect::<Vec<_>>(),
    )
    .await?;

    delete_stats_table(
      fx.engine.probe().kv.as_ref(),
      fx.org_id,
      fx.db_id,
      old_phys,
      TimeoutBudget::empty(),
    )
    .await?;

    assert_absent(&fx, &old_keys, "deleted physical table").await?;
    assert_present(&fx, &new_keys, "adjacent physical id").await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
