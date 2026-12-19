//! r9p1 regressions: integer primary-key upper bounds stay intact when pushed
//! to a TiKV DAG scan.

use std::{error, rc::Rc};

use anydb_base::{DatabaseId, OrgId, TimeoutCeiling};
use anydb_kv::{CoprClient, CoprValue};
use anydb_kv_mock::{CoprRow, MockTiKvClient};
use anydb_pg_engine::{EmbedSqlSession, EngineCtx, auth::auth_lookup};
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use support::SimEngine;

use crate::{encoded::run_row_li, support};

type TestResult = Result<(), Box<dyn error::Error>>;
type RawRow = Vec<Option<Vec<u8>>>;
type RawTable = Vec<RawRow>;
type TextRow = (String, String);

const ROW_LI: [(i64, i64); 9] = [
  (1, 10),
  (255, 20),
  (256, 21),
  (511, 30),
  (512, 31),
  (-257, 40),
  (-256, 41),
  (i64::MAX, 50),
  (i64::MIN, 51),
];

struct Fixture {
  engine: Rc<EngineCtx<MockTiKvClient>>,
  session: EmbedSqlSession<MockTiKvClient>,
  org_id: OrgId,
  db_id: DatabaseId,
}

impl Fixture {
  async fn new(copr: bool) -> Result<Self, Box<dyn error::Error>> {
    let mut engine = support::mock_engine(&AnyDbConfig::default())?;
    if copr {
      let client = MockTiKvClient::new(
        engine.sim_cluster().expect("mock engine").clone(),
        engine.probe().keyspace.clone(),
      );
      engine.install_copr_client(Rc::new(CoprClient::new(client)));
    }
    let engine = Rc::new(engine);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let org_id = org.org_id;
    let db_id = database.db_id;
    let lookup = auth_lookup(org, database, role);
    let session = EmbedSqlSession::new(Rc::clone(&engine), lookup.identity);
    Ok(Self {
      engine,
      session,
      org_id,
      db_id,
    })
  }

  async fn setup(&mut self) -> Result<(), Box<dyn error::Error>> {
    run_row_li(
      &mut self.session,
      "CREATE TABLE pk_range (id int8 PRIMARY KEY, v int4)",
    )
    .await?;
    let values = ROW_LI
      .iter()
      .map(|(id, v)| format!("({id}, {v})"))
      .collect::<Vec<_>>()
      .join(", ");
    run_row_li(
      &mut self.session,
      &format!("INSERT INTO pk_range VALUES {values}"),
    )
    .await?;
    let meta = self
      .engine
      .probe()
      .dir
      .borrow()
      .table(self.org_id, self.db_id, "pk_range")
      .map(|entry| entry.meta.clone())
      .ok_or("pk_range table meta is missing")?;
    assert!(meta.scope_id.is_none(), "fixture must use a Mode B table");
    let prefix = anydb_store::row_prefix(meta.phys_table_id, meta.scope_id);
    let row_li = ROW_LI
      .iter()
      .map(|&(id, v)| {
        let mut handle = prefix.clone();
        handle.extend_from_slice(&anydb_tuple::encode_i64(id));
        CoprRow::new(handle, vec![CoprValue::Int(id), CoprValue::Int(v)])
      })
      .collect();
    self
      .engine
      .sim_cluster()
      .expect("mock engine")
      .seed_table(meta.phys_table_id, row_li);
    Ok(())
  }
}

fn text_row_li(row_li: &RawTable) -> Vec<TextRow> {
  row_li
    .iter()
    .map(|row| {
      (
        String::from_utf8_lossy(row[0].as_deref().unwrap_or_default()).into_owned(),
        String::from_utf8_lossy(row[1].as_deref().unwrap_or_default()).into_owned(),
      )
    })
    .collect()
}

fn expected_row_li(id_li: &[i64]) -> Vec<TextRow> {
  id_li
    .iter()
    .map(|id| {
      let value = ROW_LI
        .iter()
        .find(|(row_id, _)| row_id == id)
        .map(|(_, value)| *value)
        .expect("expected id is in ROW_LI");
      (id.to_string(), value.to_string())
    })
    .collect()
}

#[test]
fn pk_upper_bounds_match_local_and_dag_scans() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut local = Fixture::new(false).await?;
    local.setup().await?;
    let mut dag = Fixture::new(true).await?;
    dag.setup().await?;
    let cluster = dag.engine.sim_cluster().expect("mock engine");
    let before = cluster.copr_call_li().len();

    let cases: [(&str, &[i64]); 4] = [
      (
        "SELECT id, v FROM pk_range WHERE id <= 255 ORDER BY id",
        &[i64::MIN, -257, -256, 1, 255],
      ),
      (
        "SELECT id, v FROM pk_range WHERE id <= 511 ORDER BY id",
        &[i64::MIN, -257, -256, 1, 255, 256, 511],
      ),
      (
        "SELECT id, v FROM pk_range WHERE id <= -257 ORDER BY id",
        &[i64::MIN, -257],
      ),
      (
        "SELECT id, v FROM pk_range WHERE id <= 9223372036854775807 ORDER BY id",
        &[i64::MIN, -257, -256, 1, 255, 256, 511, 512, i64::MAX],
      ),
    ];
    for (query, expected_id_li) in cases {
      let expected = expected_row_li(expected_id_li);
      let local_rows = text_row_li(&run_row_li(&mut local.session, query).await?);
      let dag_rows = text_row_li(&run_row_li(&mut dag.session, query).await?);
      assert_eq!(local_rows, expected, "local scan: {query}");
      assert_eq!(dag_rows, expected, "DAG scan: {query}");
    }
    assert!(
      cluster.copr_call_li().len() > before,
      "queries must execute through the TiKV coprocessor"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
