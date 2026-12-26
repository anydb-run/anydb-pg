//! r9p1 regressions: integer primary-key upper bounds stay intact across scan paths.

use std::{error, rc::Rc};

use anydb_base::TimeoutCeiling;
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, auth::try_auth_lookup};
use hio::MockRuntime;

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
  session: EmbedSqlSession<ScopedMemKvStore>,
}

impl Fixture {
  async fn new() -> Result<Self, Box<dyn error::Error>> {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let lookup = try_auth_lookup(org, database, role)
      .expect("auth lookup requires non-zero tenant and role ids");
    let session = EmbedSqlSession::new(Rc::clone(&engine), lookup.identity);
    Ok(Self { session })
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
    let mut fx = Fixture::new().await?;
    fx.setup().await?;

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
      let rows = text_row_li(&run_row_li(&mut fx.session, query).await?);
      assert_eq!(rows, expected, "scan: {query}");
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
