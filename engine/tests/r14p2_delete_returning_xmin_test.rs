//! r14p2: `DELETE ... RETURNING` keeps the old row's creating `xmin`, and
//! `RETURNING WITH (OLD AS ..., NEW AS ...)` keeps system columns scoped to
//! each side instead of copying the opposite side across a missing image.

use std::{error, rc::Rc};

use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, auth::try_auth_lookup};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use hio::MockRuntime;
use hio_sync::AbortSource;

mod support;

type TestResult = Result<(), Box<dyn error::Error>>;
type RowList = Vec<Vec<Option<Vec<u8>>>>;

async fn new_session() -> Result<EmbedSqlSession<ScopedMemKvStore>, Box<dyn error::Error>> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
  let (org, database, role) = engine
    .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
    .await?;
  let auth = try_auth_lookup(org, database, role)
    .expect("auth lookup requires non-zero tenant and role ids")
    .identity
    .clone();
  Ok(EmbedSqlSession::new(engine, auth))
}

async fn run_sql(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  text: &str,
) -> Result<RowList, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let out_li = session
    .execute_simple(text, TimeoutBudget::new(None, None, None), &abort.token())
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
  let mut row_li = Vec::new();
  for out in out_li {
    if let ExecOutput::RowSet(batch) = out {
      for row in batch.row_li {
        row_li.push(row.iter().map(|cell| cell.map(<[u8]>::to_vec)).collect());
      }
    }
  }
  Ok(row_li)
}

fn cell_text(row: &[Option<Vec<u8>>], col: usize) -> Option<String> {
  row
    .get(col)?
    .as_deref()
    .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
}

fn cell_u32(row: &[Option<Vec<u8>>], col: usize) -> Result<u32, Box<dyn error::Error>> {
  let text = cell_text(row, col).ok_or("expected non-null u32 cell")?;
  Ok(text.parse::<u32>()?)
}

#[test]
fn delete_and_merge_returning_keep_old_xmin_and_split_old_new_sys_col() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut session = new_session().await?;
    run_sql(
      &mut session,
      "CREATE TABLE r14p2_t (id int8 PRIMARY KEY, v int8)",
    )
    .await?;
    run_sql(
      &mut session,
      "CREATE TABLE r14p2_src (id int8 PRIMARY KEY, v int8)",
    )
    .await?;
    run_sql(
      &mut session,
      "INSERT INTO r14p2_t VALUES (1, 10), (2, 20), (3, 30), (4, 40), (5, 50)",
    )
    .await?;
    run_sql(
      &mut session,
      "INSERT INTO r14p2_src VALUES (2, 200), (3, 300)",
    )
    .await?;

    let seed_row_li = run_sql(&mut session, "SELECT id, xmin FROM r14p2_t ORDER BY id").await?;
    assert_eq!(seed_row_li.len(), 5);
    let create_xmin = cell_u32(&seed_row_li[0], 1)?;
    assert_ne!(create_xmin, 0);
    for row in &seed_row_li {
      assert_eq!(cell_u32(row, 1)?, create_xmin);
    }

    // 1. Plain DELETE ... RETURNING xmin, xmax reports (A, B) with A != B.
    let del_row_li = run_sql(
      &mut session,
      "DELETE FROM r14p2_t WHERE id = 1 RETURNING xmin, xmax",
    )
    .await?;
    assert_eq!(del_row_li.len(), 1);
    let del_xmin = cell_u32(&del_row_li[0], 0)?;
    let del_xmax = cell_u32(&del_row_li[0], 1)?;
    assert_eq!(del_xmin, create_xmin);
    assert_ne!(del_xmax, 0);
    assert_ne!(del_xmin, del_xmax);

    // 2. DELETE ... USING ... RETURNING xmin, xmax reports (A, B) with A != B.
    let using_row_li = run_sql(
      &mut session,
      "DELETE FROM r14p2_t t USING r14p2_src s WHERE t.id = s.id AND t.id = 2 RETURNING t.xmin, t.xmax",
    )
    .await?;
    assert_eq!(using_row_li.len(), 1);
    let using_xmin = cell_u32(&using_row_li[0], 0)?;
    let using_xmax = cell_u32(&using_row_li[0], 1)?;
    assert_eq!(using_xmin, create_xmin);
    assert_ne!(using_xmax, 0);
    assert_ne!(using_xmin, using_xmax);

    // 3. MERGE ... WHEN MATCHED THEN DELETE RETURNING xmin, xmax reports (A, B).
    let merge_row_li = run_sql(
      &mut session,
      "MERGE INTO r14p2_t t USING r14p2_src s ON t.id = s.id AND t.id = 3 \
       WHEN MATCHED THEN DELETE RETURNING xmin, xmax",
    )
    .await?;
    assert_eq!(merge_row_li.len(), 1);
    let merge_xmin = cell_u32(&merge_row_li[0], 0)?;
    let merge_xmax = cell_u32(&merge_row_li[0], 1)?;
    assert_eq!(merge_xmin, create_xmin);
    assert_ne!(merge_xmax, 0);
    assert_ne!(merge_xmin, merge_xmax);

    // 4. DELETE ... RETURNING WITH (OLD AS o, NEW AS n) yields (A, B, NULL, NULL).
    let old_new_row_li = run_sql(
      &mut session,
      "DELETE FROM r14p2_t WHERE id = 4 \
       RETURNING WITH (OLD AS o, NEW AS n) o.xmin, o.xmax, n.xmin, n.xmax",
    )
    .await?;
    assert_eq!(old_new_row_li.len(), 1);
    let on_old_xmin = cell_u32(&old_new_row_li[0], 0)?;
    let on_old_xmax = cell_u32(&old_new_row_li[0], 1)?;
    assert_eq!(on_old_xmin, create_xmin);
    assert_ne!(on_old_xmax, 0);
    assert_ne!(on_old_xmin, on_old_xmax);
    assert_eq!(cell_text(&old_new_row_li[0], 2), None);
    assert_eq!(cell_text(&old_new_row_li[0], 3), None);

    // 5. Rolling back a DELETE leaves the row's stored xmin unchanged at A.
    run_sql(&mut session, "BEGIN").await?;
    let rb_del = run_sql(
      &mut session,
      "DELETE FROM r14p2_t WHERE id = 5 RETURNING xmin, xmax",
    )
    .await?;
    assert_eq!(rb_del.len(), 1);
    let rb_xmin = cell_u32(&rb_del[0], 0)?;
    let rb_xmax = cell_u32(&rb_del[0], 1)?;
    assert_eq!(rb_xmin, create_xmin);
    assert_ne!(rb_xmax, 0);
    assert_ne!(rb_xmin, rb_xmax);
    run_sql(&mut session, "ROLLBACK").await?;

    let survived = run_sql(&mut session, "SELECT xmin FROM r14p2_t WHERE id = 5").await?;
    assert_eq!(survived.len(), 1);
    assert_eq!(cell_u32(&survived[0], 0)?, create_xmin);

    // 6. INSERT ... RETURNING WITH (OLD AS o, NEW AS n) keeps old side NULL.
    let ins_row_li = run_sql(
      &mut session,
      "INSERT INTO r14p2_t VALUES (6, 60) \
       RETURNING WITH (OLD AS o, NEW AS n) o.xmin, o.xmax, n.xmin, n.xmax",
    )
    .await?;
    assert_eq!(ins_row_li.len(), 1);
    assert_eq!(cell_text(&ins_row_li[0], 0), None);
    assert_eq!(cell_text(&ins_row_li[0], 1), None);
    let ins_new_xmin = cell_u32(&ins_row_li[0], 2)?;
    assert_ne!(ins_new_xmin, 0);
    assert_eq!(cell_u32(&ins_row_li[0], 3)?, 0);

    // 7. UPDATE ... RETURNING WITH (OLD AS o, NEW AS n) keeps old xmin and new xid.
    let upd_row_li = run_sql(
      &mut session,
      "UPDATE r14p2_t SET v = 55 WHERE id = 5 \
       RETURNING WITH (OLD AS o, NEW AS n) o.xmin, o.xmax, n.xmin, n.xmax",
    )
    .await?;
    assert_eq!(upd_row_li.len(), 1);
    let upd_old_xmin = cell_u32(&upd_row_li[0], 0)?;
    let upd_old_xmax = cell_u32(&upd_row_li[0], 1)?;
    let upd_new_xmin = cell_u32(&upd_row_li[0], 2)?;
    let upd_new_xmax = cell_u32(&upd_row_li[0], 3)?;
    assert_eq!(upd_old_xmin, create_xmin);
    assert_ne!(upd_old_xmax, 0);
    assert_ne!(upd_old_xmin, upd_old_xmax);
    assert_eq!(upd_new_xmin, upd_old_xmax);
    assert_eq!(upd_new_xmax, upd_old_xmax);

    Ok(())
  })
}
