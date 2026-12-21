//! Database-level contiguous physical table extents, extent GC tasks and affinity ids.

use std::error;

use anydb_base::{ColId, RoleId, SchemaId, SqlType, TimeoutBudget};
use anydb_catalog::ColumnMeta;
use anydb_ddl::GcQueue;
use anydb_kv_mock::MockTiKvClient;
use anydb_pg_engine::{
  EmbedSqlSession,
  engine::CreateTableSpec,
};
use anydb_pg_proto::SqlSessionSpi;
use hio::MockRuntime;
use hio_sync::AbortSource;

use crate::ddl::new_session;

type TestResult = Result<(), Box<dyn error::Error>>;

async fn run(
  session: &mut EmbedSqlSession<MockTiKvClient>,
  text: &str,
) -> TestResult {
  let abort = AbortSource::new();
  session
    .execute_simple(text, TimeoutBudget::empty(), &abort.token())
    .await
    .map(|_| ())
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

#[test]
fn r32b03_fifty_tables_share_one_contiguous_phys_extent() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (engine, mut session, org, db) = new_session().await?;
    for index in 0..50 {
      run(&mut session, &format!("CREATE TABLE t{index} (id int8)")).await?;
    }
    let extent_li = engine
      .probe()
      .kv
      .get_database(org, db, TimeoutBudget::empty())
      .await?
      .ok_or("database missing")?
      .phys_extent_li;
    assert_eq!(extent_li.len(), 1, "50 tables must stay in one extent");
    let extent = extent_li[0];
    assert_eq!(extent.start_phys_id, 1024);
    assert_eq!(extent.end_phys_id, 1088);
    let mut id_li = Vec::new();
    for index in 0..50 {
      let meta = engine
        .probe()
        .dir
        .borrow()
        .table(org, db, &format!("t{index}"))
        .ok_or("table missing")?
        .meta
        .clone();
      assert!(extent.contains(meta.phys_table_id));
      id_li.push(meta.phys_table_id);
    }
    id_li.sort_unstable();
    assert_eq!(id_li.first().copied(), Some(1024));
    assert_eq!(id_li.last().copied(), Some(1073));
    Ok(())
  })
}

#[test]
fn r32b03_drop_database_queues_one_task_per_extent() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (engine, mut session, org, _db) = new_session().await?;
    let db2 = engine
      .create_database(org, "extent_drop_db", RoleId::new(1))
      .await?
      .db_id;
    for index in 0..200 {
      engine
        .create_table(
          org,
          db2,
          CreateTableSpec {
            schema_id: SchemaId::new(1),
            name: format!("t{index}"),
            column_li: vec![ColumnMeta::new(ColId::new(1), "id", SqlType::Int8)],
            constraint_li: Vec::new(),
            index_li: Vec::new(),
            owner: RoleId::new(1),
            temporary: false,
            unlogged: false,
          },
        )
        .await?;
    }
    let meta = engine
      .probe()
      .kv
      .get_database(org, db2, TimeoutBudget::empty())
      .await?
      .ok_or("database missing")?;
    assert_eq!(meta.phys_extent_li.len(), 2);
    run(&mut session, "DROP DATABASE extent_drop_db").await?;
    let pending = GcQueue::new()
      .pending_li(&engine.kv_backend(), TimeoutBudget::empty())
      .await?;
    assert_eq!(pending.len(), meta.phys_extent_li.len());
    assert_eq!(pending.len(), 2);
    let start_li: Vec<Vec<u8>> = pending
      .iter()
      .filter_map(|task| task.range_li.first().map(|(start, _)| start.clone()))
      .collect();
    for extent in &meta.phys_extent_li {
      let start = anydb_catalog::table_boundary(extent.start_phys_id);
      assert!(start_li.contains(&start));
    }
    Ok(())
  })
}
