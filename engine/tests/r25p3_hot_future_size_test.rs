//! Regression tests for hot-path future sizes and fast-select optimizations.

use core::mem::size_of_val;
use std::{error, rc::Rc, time::Instant};

use anydb_base::{KeyspaceId, TimeoutBudget, TimeoutCeiling, Tso};
use anydb_kv::KeyspaceCodec;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_pg_engine::{AnyDbInstance, EmbedSqlSession, EngineCtx, auth::auth_lookup};
use anydb_pg_proto::{BindReq, ExecOutput, FormatCode, PgResult, SqlSessionSpi};
use anydb_plugin_spi::PluginSet;
use anydb_runtime::AnyDbConfig;
use anydb_runtime_mock::MockCdcFeed;
use hio::{MockRuntime, sync::AbortSource};

type TestResult = Result<(), Box<dyn error::Error>>;

fn sql<T>(res: PgResult<T>) -> Result<T, String> {
  res.map_err(|diag| format!("{}: {}", diag.sqlstate, diag.message))
}

fn row_text_li(out: ExecOutput<'_>) -> Vec<Vec<Option<String>>> {
  match out {
    ExecOutput::RowSet(batch) => batch
      .row_li
      .iter()
      .map(|row| {
        row
          .iter()
          .map(|cell| {
            cell
              .as_ref()
              .map(|raw| String::from_utf8_lossy(raw).into_owned())
          })
          .collect()
      })
      .collect(),
    _ => Vec::new(),
  }
}

async fn setup_session() -> Result<
  (
    AnyDbInstance<MockTiKvClient, MockCdcFeed, MockCluster>,
    EmbedSqlSession<MockTiKvClient>,
  ),
  Box<dyn error::Error>,
> {
  let cfg = AnyDbConfig::default();
  let cluster = MockCluster::new();
  let codec = cluster.add_keyspace(&cfg.keyspace);
  let id = KeyspaceId::new(codec.id.unwrap_or(1).min(0x00FF_FFFF))?;
  let keyspace = KeyspaceCodec::new(id, &codec.name);
  let engine = EngineCtx::from_backend(MockTiKvClient::new(cluster.clone(), keyspace), &cfg)?;
  let instance =
    AnyDbInstance::from_engine(cfg, engine, &PluginSet::new(), Tso::ZERO, Rc::new(cluster)).await?;
  let engine = instance.engine_handle();
  let (org, db, role) = engine
    .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
    .await?;
  let auth = auth_lookup(org, db, role).identity;
  let mut session = EmbedSqlSession::new(engine, auth);
  let budget = TimeoutBudget::empty();
  let abort = AbortSource::new().token();
  sql(
    session
      .execute_simple(
        "CREATE TABLE items (id INT PRIMARY KEY, a TEXT, b TEXT, c INT); \
         INSERT INTO items VALUES (1, 'alpha', 'beta', 42)",
        budget,
        &abort,
      )
      .await,
  )?;
  Ok((instance, session))
}

#[test]
fn hot_path_future_sizes_stay_bounded() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_instance, mut session) = setup_session().await?;
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new().token();

    let bind_sz = {
      let fut = session.bind(BindReq {
        portal: "",
        stmt: "",
        param_format_li: &[],
        param_val_li: &[],
        result_format_li: &[],
      });
      size_of_val(&fut)
    };
    let exec_sz = {
      let fut = session.execute_portal("", 0, budget, &abort);
      size_of_val(&fut)
    };
    let sync_sz = {
      let fut = session.sync(true);
      size_of_val(&fut)
    };
    let end_batch_sz = {
      let fut = session.end_simple_batch(true);
      size_of_val(&fut)
    };
    let close_sz = {
      let fut = session.close_portal("");
      size_of_val(&fut)
    };
    let parse_sz = {
      let fut = session.parse("p", "SELECT 1", &[], budget, &abort);
      size_of_val(&fut)
    };

    assert!(
      bind_sz <= 1_344,
      "bind future regressed: {bind_sz} bytes (limit 1344)"
    );
    assert!(
      exec_sz <= 4_608,
      "execute_portal future regressed: {exec_sz} bytes (limit 4608)"
    );
    assert!(
      sync_sz <= 208,
      "sync future regressed: {sync_sz} bytes (limit 208)"
    );
    assert!(
      end_batch_sz <= 192,
      "end_simple_batch future regressed: {end_batch_sz} bytes (limit 192)"
    );
    assert!(
      close_sz <= 1_472,
      "close_portal future regressed: {close_sz} bytes (limit 1472)"
    );
    assert!(
      parse_sz <= 528,
      "parse future regressed: {parse_sz} bytes (limit 528)"
    );
    Ok(())
  }))
}

#[test]
fn fast_select_projection_format_restore_and_expired_budget() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_instance, mut session) = setup_session().await?;
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new().token();
    let text_fmt = [FormatCode::Text];
    let params: [Option<&[u8]>; 1] = [Some(b"1")];

    // Non-identity distinct projection and repeated-slot projection.
    sql(
      session
        .parse(
          "distinct_proj",
          "SELECT c, a FROM items WHERE id = $1",
          &[],
          budget,
          &abort,
        )
        .await,
    )?;
    sql(
      session
        .parse(
          "dup_proj",
          "SELECT a, a, c FROM items WHERE id = $1",
          &[],
          budget,
          &abort,
        )
        .await,
    )?;

    let bin_fmt = [FormatCode::Binary, FormatCode::Text];
    sql(
      session
        .bind(BindReq {
          portal: "p_dist",
          stmt: "distinct_proj",
          param_format_li: &text_fmt,
          param_val_li: &params,
          result_format_li: &bin_fmt,
        })
        .await,
    )?;
    let out = sql(session.execute_portal("p_dist", 0, budget, &abort).await)?;
    match out {
      ExecOutput::RowSet(batch) => {
        assert_eq!(batch.row_li.len(), 1);
        assert_eq!(batch.row_li[0][0], Some(&42_i32.to_be_bytes()[..]));
        assert_eq!(batch.row_li[0][1], Some(&b"alpha"[..]));
      }
      _ => return Err("expected RowSet".into()),
    }
    // Verify result_format_li was restored after Execute by describing the portal.
    let desc = sql(session.describe_portal("p_dist").await)?;
    assert_eq!(desc.len(), 2);
    assert_eq!(desc[0].format, FormatCode::Binary);
    assert_eq!(desc[1].format, FormatCode::Text);

    // Repeated slot projection (falls back from move-out to clone).
    sql(
      session
        .bind(BindReq {
          portal: "p_dup",
          stmt: "dup_proj",
          param_format_li: &text_fmt,
          param_val_li: &params,
          result_format_li: &text_fmt,
        })
        .await,
    )?;
    let rows = row_text_li(sql(
      session.execute_portal("p_dup", 0, budget, &abort).await,
    )?);
    assert_eq!(
      rows,
      vec![vec![
        Some(String::from("alpha")),
        Some(String::from("alpha")),
        Some(String::from("42")),
      ]]
    );

    // Expired statement deadline is rejected by BudgetFut.
    let expired = TimeoutBudget::new(Some(Instant::now()), None, None);
    sql(
      session
        .bind(BindReq {
          portal: "p_exp",
          stmt: "dup_proj",
          param_format_li: &text_fmt,
          param_val_li: &params,
          result_format_li: &text_fmt,
        })
        .await,
    )?;
    let err = session
      .execute_portal("p_exp", 0, expired, &abort)
      .await
      .err()
      .ok_or("expected timeout error")?;
    assert_eq!(err.sqlstate, "57014");
    Ok(())
  }))
}

#[test]
fn encode_flat_row_timezone_and_shared_col_meta() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_instance, mut session) = setup_session().await?;
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new().token();
    sql(
      session
        .execute_simple(
          "CREATE TABLE tz_items (id INT PRIMARY KEY, label TEXT, ts TIMESTAMPTZ, d DATE); \
           INSERT INTO tz_items VALUES (1, 'row1', '2025-01-01 00:00:00+00', '2025-01-02')",
          budget,
          &abort,
        )
        .await,
    )?;

    let text_fmt = [FormatCode::Text];
    let params: [Option<&[u8]>; 1] = [Some(b"1")];

    // Non-calendar point select under non-UTC timezone keeps exact shared metadata.
    sql(
      session
        .execute_simple("SET TimeZone = '+05:30'", budget, &abort)
        .await,
    )?;
    sql(
      session
        .parse(
          "nc_sel",
          "SELECT id, label FROM tz_items WHERE id = $1",
          &[],
          budget,
          &abort,
        )
        .await,
    )?;
    for _ in 0..2 {
      sql(
        session
          .bind(BindReq {
            portal: "p_nc",
            stmt: "nc_sel",
            param_format_li: &text_fmt,
            param_val_li: &params,
            result_format_li: &text_fmt,
          })
          .await,
      )?;
      let desc = sql(session.describe_portal("p_nc").await)?;
      assert_eq!(desc.len(), 2);
      assert_eq!(desc[0].name, "id");
      assert_eq!(desc[1].name, "label");
      let out = sql(session.execute_portal("p_nc", 0, budget, &abort).await)?;
      match out {
        ExecOutput::RowSet(batch) => {
          assert!(batch.col_li.is_empty());
          assert_eq!(batch.row_li.len(), 1);
          assert_eq!(batch.row_li[0][0], Some(&b"1"[..]));
          assert_eq!(batch.row_li[0][1], Some(&b"row1"[..]));
        }
        _ => return Err("expected RowSet for non-calendar select".into()),
      }
    }

    // Calendar select renders with session timezone offset in text mode and raw binary in binary mode.
    sql(
      session
        .parse(
          "cal_sel",
          "SELECT ts, d FROM tz_items WHERE id = $1",
          &[],
          budget,
          &abort,
        )
        .await,
    )?;
    sql(
      session
        .bind(BindReq {
          portal: "p_cal_tz",
          stmt: "cal_sel",
          param_format_li: &text_fmt,
          param_val_li: &params,
          result_format_li: &text_fmt,
        })
        .await,
    )?;
    let rows_plus = row_text_li(sql(
      session.execute_portal("p_cal_tz", 0, budget, &abort).await,
    )?);
    let ts_plus = rows_plus[0][0].as_deref().ok_or("missing ts (+05:30)")?;
    assert!(
      ts_plus.contains("+05:30"),
      "expected +05:30 offset in formatted timestamptz, got: {ts_plus}"
    );
    assert_eq!(rows_plus[0][1].as_deref(), Some("2025-01-02"));

    // Binary format skips timezone formatting cleanly and still encodes 8-byte PG timestamptz.
    let bin_fmt = [FormatCode::Binary, FormatCode::Binary];
    sql(
      session
        .bind(BindReq {
          portal: "p_cal_bin",
          stmt: "cal_sel",
          param_format_li: &text_fmt,
          param_val_li: &params,
          result_format_li: &bin_fmt,
        })
        .await,
    )?;
    let out_bin = sql(session.execute_portal("p_cal_bin", 0, budget, &abort).await)?;
    match out_bin {
      ExecOutput::RowSet(batch) => {
        assert_eq!(batch.row_li.len(), 1);
        assert_eq!(batch.row_li[0][0].map(<[u8]>::len), Some(8));
        assert_eq!(batch.row_li[0][1].map(<[u8]>::len), Some(4));
      }
      _ => return Err("expected RowSet for binary calendar select".into()),
    }

    sql(
      session
        .execute_simple("SET TimeZone = 'UTC'", budget, &abort)
        .await,
    )?;
    sql(
      session
        .bind(BindReq {
          portal: "p_cal_utc",
          stmt: "cal_sel",
          param_format_li: &text_fmt,
          param_val_li: &params,
          result_format_li: &text_fmt,
        })
        .await,
    )?;
    let rows_utc = row_text_li(sql(
      session.execute_portal("p_cal_utc", 0, budget, &abort).await,
    )?);
    let ts_utc = rows_utc[0][0].as_deref().ok_or("missing ts (UTC)")?;
    assert!(
      ts_utc.ends_with("+00"),
      "expected +00 offset in UTC timestamptz, got: {ts_utc}"
    );
    Ok(())
  }))
}
