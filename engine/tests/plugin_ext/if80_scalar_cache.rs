//! IF80 regression coverage: 10,000-row scalar evaluation, scope isolation,
//! extension drop/reinstall invalidation, and error/cancel propagation.

use std::{cell::Cell, error, rc::Rc};

use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{
  AnyDbBuilder, AnyDbConfig, EmbedSqlSession, QueryOutcome, auth::try_auth_lookup, own_output,
};
use anydb_pg_proto::{PgResult, SqlSessionSpi};
use anydb_spi_plugin::{
  PgPlugin, PluginErr, PluginFuncDef as SpiPluginFuncDef, PluginHost, PluginManifest, PluginSetBuf,
};
use anydb_spi_type::{Datum, OwnedDatum, SqlType};
use hio::MockRuntime;
use hio_sync::AbortSource;

use crate::support::BuildMock as _;

type TestResult = Result<(), Box<dyn error::Error>>;

async fn try_exec(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  query: &str,
) -> PgResult<QueryOutcome> {
  let abort = AbortSource::new();
  let out_li = session
    .execute_simple(query, TimeoutBudget::empty(), &abort.token())
    .await?;
  Ok(
    out_li
      .into_iter()
      .next()
      .map_or_else(QueryOutcome::default, own_output),
  )
}

thread_local! {
  static V1_CALLS: Cell<usize> = const { Cell::new(0) };
  static V2_CALLS: Cell<usize> = const { Cell::new(0) };
}

fn sql<T>(out: PgResult<T>) -> Result<T, Box<dyn error::Error>> {
  out.map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

fn cell_text(out: &QueryOutcome, row: usize, col: usize) -> String {
  out.row_li[row][col]
    .as_deref()
    .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
    .unwrap_or_default()
}

#[derive(Clone, Default)]
struct If80V1Plugin;

impl PgPlugin for If80V1Plugin {
  fn manifest(&self) -> &PluginManifest {
    static MANIFEST: PluginManifest = PluginManifest::static_simple(
      "if80_probe",
      "1.0",
      "IF80 cached scalar target test extension v1",
    );
    &MANIFEST
  }

  fn func_li(&self) -> &'static [SpiPluginFuncDef] {
    const FUNCS: &[SpiPluginFuncDef] = &[
      SpiPluginFuncDef::static_scalar(
        "if80_scale_add",
        &[SqlType::Int8, SqlType::Int8],
        SqlType::Int8,
      ),
      SpiPluginFuncDef::static_scalar("if80_abort_check", &[SqlType::Int8], SqlType::Int8),
    ];
    FUNCS
  }

  fn invoke_scalar<H: PluginHost + ?Sized>(
    &self,
    name: &str,
    arg_li: &[Datum<'_>],
    host: &mut H,
  ) -> anydb_spi_plugin::PluginResult<OwnedDatum> {
    match name {
      "if80_scale_add" => {
        V1_CALLS.with(|c| c.set(c.get() + 1));
        let a = match arg_li.first() {
          Some(Datum::Int8(v)) => *v,
          Some(Datum::Int4(v)) => i64::from(*v),
          _ => 0,
        };
        let b = match arg_li.get(1) {
          Some(Datum::Int8(v)) => *v,
          Some(Datum::Int4(v)) => i64::from(*v),
          _ => 0,
        };
        Ok(OwnedDatum::Int8((a + b) * 3))
      }
      "if80_abort_check" => {
        if host.is_aborted() {
          return Err(PluginErr::Aborted);
        }
        let v = match arg_li.first() {
          Some(Datum::Int8(n)) => *n,
          Some(Datum::Int4(n)) => i64::from(*n),
          _ => 0,
        };
        if v < 0 {
          return Err(PluginErr::diag("XX999", "negative argument rejected"));
        }
        Ok(OwnedDatum::Int8(v * 2))
      }
      _ => Ok(OwnedDatum::Null),
    }
  }

  fn invoke_set<H: PluginHost + ?Sized>(
    &self,
    _name: &str,
    _arg_li: &[Datum<'_>],
    _host: &mut H,
    _out: &mut PluginSetBuf,
  ) -> anydb_spi_plugin::PluginResult<()> {
    Ok(())
  }
}

#[derive(Clone, Default)]
struct If80V2Plugin;

impl PgPlugin for If80V2Plugin {
  fn manifest(&self) -> &PluginManifest {
    static MANIFEST: PluginManifest = PluginManifest::static_simple(
      "if80_probe_v2",
      "2.0",
      "IF80 cached scalar target test extension v2",
    );
    &MANIFEST
  }

  fn func_li(&self) -> &'static [SpiPluginFuncDef] {
    const FUNCS: &[SpiPluginFuncDef] = &[SpiPluginFuncDef::static_scalar(
      "if80_scale_add",
      &[SqlType::Int8, SqlType::Int8],
      SqlType::Int8,
    )];
    FUNCS
  }

  fn invoke_scalar<H: PluginHost + ?Sized>(
    &self,
    name: &str,
    arg_li: &[Datum<'_>],
    _host: &mut H,
  ) -> anydb_spi_plugin::PluginResult<OwnedDatum> {
    if name == "if80_scale_add" {
      V2_CALLS.with(|c| c.set(c.get() + 1));
      let a = match arg_li.first() {
        Some(Datum::Int8(v)) => *v,
        Some(Datum::Int4(v)) => i64::from(*v),
        _ => 0,
      };
      let b = match arg_li.get(1) {
        Some(Datum::Int8(v)) => *v,
        Some(Datum::Int4(v)) => i64::from(*v),
        _ => 0,
      };
      return Ok(OwnedDatum::Int8((a + b) * 7));
    }
    Ok(OwnedDatum::Null)
  }

  fn invoke_set<H: PluginHost + ?Sized>(
    &self,
    _name: &str,
    _arg_li: &[Datum<'_>],
    _host: &mut H,
    _out: &mut PluginSetBuf,
  ) -> anydb_spi_plugin::PluginResult<()> {
    Ok(())
  }
}

#[test]
fn if80_ten_thousand_scalar_calls_and_scope_drop_reinstall_invalidation() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = AnyDbBuilder::new(AnyDbConfig::default())
      .with_plugin_factory(|| If80V1Plugin)
      .with_plugin_factory(|| If80V2Plugin)
      .build_mock()
      .await?;

    let engine = instance.engine_handle();
    let (org_a, db_a, role_a) = engine
      .seed("if80_org_a", "if80_db", "alice", TimeoutCeiling::default())
      .await?;
    let (org_b, db_b, role_b) = engine
      .seed("if80_org_b", "if80_db", "bob", TimeoutCeiling::default())
      .await?;

    let mut sess_a = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org_a, db_a, role_a)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    let mut sess_b = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org_b, db_b, role_b)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );

    sql(try_exec(&mut sess_a, "CREATE EXTENSION if80_probe").await)?;
    sql(try_exec(&mut sess_a, "CREATE TABLE t10k (id int8 PRIMARY KEY)").await)?;

    // Insert 10,000 rows in batches of 500.
    for batch_start in (1_i64..=10_000).step_by(500) {
      let mut insert_sql = String::from("INSERT INTO t10k VALUES ");
      for offset in 0..500_i64 {
        if offset > 0 {
          insert_sql.push(',');
        }
        let val = batch_start + offset;
        insert_sql.push_str(&format!("({val})"));
      }
      sql(try_exec(&mut sess_a, &insert_sql).await)?;
    }

    V1_CALLS.with(|c| c.set(0));
    V2_CALLS.with(|c| c.set(0));

    let res = sql(
      try_exec(
        &mut sess_a,
        "SELECT id, if80_scale_add(id, 5) FROM t10k ORDER BY id",
      )
      .await,
    )?;
    assert_eq!(res.row_li.len(), 10_000);
    assert_eq!(V1_CALLS.with(Cell::get), 10_000);
    for (idx, _row) in res.row_li.iter().enumerate() {
      let id = i64::try_from(idx + 1)?;
      assert_eq!(cell_text(&res, idx, 0), id.to_string());
      assert_eq!(cell_text(&res, idx, 1), ((id + 5) * 3).to_string());
    }

    // Tenant B does not have `if80_probe` installed; call must not hit v1.
    V1_CALLS.with(|c| c.set(0));
    let cross_err = try_exec(&mut sess_b, "SELECT if80_scale_add(10, 5)")
      .await
      .err()
      .ok_or("cross-tenant scalar call must fail without extension")?;
    assert_eq!(cross_err.sqlstate, "42883");
    assert_eq!(V1_CALLS.with(Cell::get), 0);

    // Drop and reinstall with v2; v1 must receive zero calls afterwards.
    sql(try_exec(&mut sess_a, "DROP EXTENSION if80_probe").await)?;
    let dropped_err = try_exec(&mut sess_a, "SELECT if80_scale_add(10, 5)")
      .await
      .err()
      .ok_or("dropped extension function must fail")?;
    assert_eq!(dropped_err.sqlstate, "42883");
    assert_eq!(V1_CALLS.with(Cell::get), 0);

    sql(try_exec(&mut sess_a, "CREATE EXTENSION if80_probe_v2").await)?;
    let v2_out = sql(try_exec(&mut sess_a, "SELECT if80_scale_add(10, 5)").await)?;
    assert_eq!(cell_text(&v2_out, 0, 0), "105");
    assert_eq!(V1_CALLS.with(Cell::get), 0);
    assert_eq!(V2_CALLS.with(Cell::get), 1);

    // Error and cooperative abort propagation stay intact.
    sql(try_exec(&mut sess_a, "CREATE EXTENSION if80_probe").await)?;
    let diag_err = try_exec(&mut sess_a, "SELECT if80_abort_check(-1)")
      .await
      .err()
      .ok_or("negative arg must return plugin diagnostic")?;
    assert_eq!(diag_err.sqlstate, "XX999");

    let abort = AbortSource::new();
    abort.abort();
    let cancel_err = sess_a
      .execute_simple(
        "SELECT if80_abort_check(4)",
        TimeoutBudget::empty(),
        &abort.token(),
      )
      .await
      .err()
      .ok_or("aborted scalar call must fail")?;
    assert_eq!(cancel_err.sqlstate, "57014");
    Ok(())
  })
}
