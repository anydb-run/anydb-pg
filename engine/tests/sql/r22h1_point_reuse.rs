//! Extended-protocol read-only point select snapshot reuse and invalidation.

use std::{error, rc::Rc};

use anydb_base::{Oid, OrgId, TimeoutBudget, TimeoutCeiling, Tso};
use anydb_cdc::InvalidationKey;
use anydb_pg_engine::{
  AnyDbBuilder, AnyDbConfig, EmbedSqlSession, RuntimeInvalidation, auth::try_auth_lookup,
};
use anydb_pg_proto::{BindReq, ExecOutput, FormatCode, SqlSessionSpi};
use hio::MockRuntime;
use hio_sync::AbortSource;

use crate::support::BuildMock as _;

type TestResult = Result<(), Box<dyn error::Error>>;

fn ok<T>(res: anydb_pg_proto::PgResult<T>) -> Result<T, Box<dyn error::Error>> {
  res.map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

fn single_cell_bytes(out: ExecOutput<'_>) -> Result<Vec<u8>, Box<dyn error::Error>> {
  let ExecOutput::RowSet(rows) = out else {
    return Err("expected row set".into());
  };
  let row = rows.row_li.first().ok_or("missing row")?;
  let val = row.first().and_then(|cell| *cell).ok_or("missing cell")?;
  Ok(val.to_vec())
}

#[test]
fn extended_point_select_reuses_snapshots_and_respects_invalidation() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let instance = AnyDbBuilder::new(AnyDbConfig::default())
      .build_mock()
      .await?;
    let engine = instance.engine_handle();
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let org_id = OrgId::new(org.tenant_id);
    let auth = try_auth_lookup(org, database, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
    let token = AbortSource::new().token();
    let budget = TimeoutBudget::empty();

    ok(
      session
        .execute_simple(
          "CREATE TABLE kv_pt (id int4 PRIMARY KEY, val text); \
           INSERT INTO kv_pt VALUES (1, 'one'), (2, 'two');",
          budget,
          &token,
        )
        .await,
    )?;
    engine.publish_node_lease(budget).await?;

    let stmt = "pt_get";
    ok(
      session
        .parse(
          stmt,
          "SELECT val FROM kv_pt WHERE id = $1",
          &[Oid::new(23)],
          budget,
          &token,
        )
        .await,
    )?;

    // Repeated unnamed-portal binary bind/execute/sync reuses cached snapshots.
    for (id, expected) in [(1_i32, b"one".as_slice()), (2_i32, b"two".as_slice())] {
      let raw_id = id.to_be_bytes();
      let param_li = [Some(raw_id.as_slice())];
      ok(
        session
          .bind(BindReq {
            portal: "",
            stmt,
            param_format_li: &[FormatCode::Binary],
            param_val_li: &param_li,
            result_format_li: &[FormatCode::Binary],
          })
          .await,
      )?;
      let out = ok(session.execute_portal("", 0, budget, &token).await)?;
      assert_eq!(single_cell_bytes(out)?, expected);
      ok(session.sync(true).await)?;
    }

    // Evicting `_sys` org cache forces the next execute to reload safely.
    engine.apply_runtime_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::Org { org_id },
      Tso::new(100),
    ));
    let raw_id = 1_i32.to_be_bytes();
    let param_li = [Some(raw_id.as_slice())];
    ok(
      session
        .bind(BindReq {
          portal: "",
          stmt,
          param_format_li: &[FormatCode::Binary],
          param_val_li: &param_li,
          result_format_li: &[FormatCode::Text],
        })
        .await,
    )?;
    let out = ok(session.execute_portal("", 0, budget, &token).await)?;
    assert_eq!(single_cell_bytes(out)?, b"one");
    ok(session.sync(true).await)?;

    // Schema DDL bumps epoch so the next extended query never uses a stale catalog.
    ok(
      session
        .execute_simple(
          "ALTER TABLE kv_pt ADD COLUMN extra int4 DEFAULT 7;",
          budget,
          &token,
        )
        .await,
    )?;
    ok(
      session
        .bind(BindReq {
          portal: "",
          stmt,
          param_format_li: &[FormatCode::Binary],
          param_val_li: &param_li,
          result_format_li: &[FormatCode::Text],
        })
        .await,
    )?;
    let out = ok(session.execute_portal("", 0, budget, &token).await)?;
    assert_eq!(single_cell_bytes(out)?, b"one");
    ok(session.sync(true).await)?;

    Ok(())
  }))
}
