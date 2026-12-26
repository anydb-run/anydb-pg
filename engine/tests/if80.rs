//! IF80 scalar dispatch integration tests: zero payload copies, zero dynamic
//! provider calls on static/builtin scalars, NULL/error/cancel parity,
//! `unaccent` overloads, dual-core reload, and
//! `run_topology_unpinned_with_boot_io` (`CoreIoCtxCfg`).

use core::cell::Cell;
use std::{borrow::Cow, error};

use anydb_base::TimeoutBudget;
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{EmbedSqlSession, QueryOutcome, own_output};
use anydb_pg_proto::{PgResult, SqlSessionSpi};
use anydb_spi_plugin::{
  PgPlugin, PluginErr, PluginFuncDef as SpiPluginFuncDef, PluginHost, PluginManifest,
  PluginScalarDispatch, PluginSetBuf, ScalarPluginFnPtr,
};
use anydb_spi_type::{DatabaseId as SpiDatabaseId, Datum, OwnedDatum, SqlType, TenantId};
use hio_sync::{AbortSource, AbortToken};

mod support;

#[path = "if80/scalar_dispatch.rs"]
mod scalar_dispatch;
#[path = "if80/trgm_cache.rs"]
mod trgm_cache;

type TestResult = Result<(), Box<dyn error::Error>>;

thread_local! {
  pub(crate) static PTR_FIXED_CALLS: Cell<usize> = const { Cell::new(0) };
  pub(crate) static PTR_TEXT_CALLS: Cell<usize> = const { Cell::new(0) };
  pub(crate) static PTR_BYTEA_CALLS: Cell<usize> = const { Cell::new(0) };
  pub(crate) static PTR_OVERLOAD_1_CALLS: Cell<usize> = const { Cell::new(0) };
  pub(crate) static PTR_OVERLOAD_2_CALLS: Cell<usize> = const { Cell::new(0) };
  pub(crate) static DYN_PROBE_CALLS: Cell<usize> = const { Cell::new(0) };
  pub(crate) static LAST_TEXT_PTR: Cell<usize> = const { Cell::new(0) };
  pub(crate) static LAST_BYTEA_PTR: Cell<usize> = const { Cell::new(0) };
  pub(crate) static V2_PTR_CALLS: Cell<usize> = const { Cell::new(0) };
  pub(crate) static V2_DYN_CALLS: Cell<usize> = const { Cell::new(0) };
}

pub(crate) fn reset_probe_counters() {
  PTR_FIXED_CALLS.with(|c| c.set(0));
  PTR_TEXT_CALLS.with(|c| c.set(0));
  PTR_BYTEA_CALLS.with(|c| c.set(0));
  PTR_OVERLOAD_1_CALLS.with(|c| c.set(0));
  PTR_OVERLOAD_2_CALLS.with(|c| c.set(0));
  DYN_PROBE_CALLS.with(|c| c.set(0));
  LAST_TEXT_PTR.with(|c| c.set(0));
  LAST_BYTEA_PTR.with(|c| c.set(0));
  V2_PTR_CALLS.with(|c| c.set(0));
  V2_DYN_CALLS.with(|c| c.set(0));
}

fn scalar_fixed_sum<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> anydb_spi_plugin::PluginResult<OwnedDatum> {
  PTR_FIXED_CALLS.with(|c| c.set(c.get() + 1));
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
  Ok(OwnedDatum::Int8(a + b))
}

fn scalar_text_probe<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> anydb_spi_plugin::PluginResult<OwnedDatum> {
  PTR_TEXT_CALLS.with(|c| c.set(c.get() + 1));
  let Some(Datum::Text(lhs)) = arg_li.first() else {
    return Err(PluginErr::diag("22023", "expected text arg 0"));
  };
  let Some(Datum::Text(rhs)) = arg_li.get(1) else {
    return Err(PluginErr::diag("22023", "expected text arg 1"));
  };
  LAST_TEXT_PTR.with(|p| p.set(lhs.as_ptr() as usize));
  Ok(OwnedDatum::Bool(lhs == rhs))
}

fn scalar_bytea_probe<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> anydb_spi_plugin::PluginResult<OwnedDatum> {
  PTR_BYTEA_CALLS.with(|c| c.set(c.get() + 1));
  let Some(Datum::Bytea(raw)) = arg_li.first() else {
    return Err(PluginErr::diag("22023", "expected bytea arg 0"));
  };
  LAST_BYTEA_PTR.with(|p| p.set(raw.as_ptr() as usize));
  let len = i64::try_from(raw.len()).unwrap_or(i64::MAX);
  Ok(OwnedDatum::Int8(len))
}

fn scalar_overload_1<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> anydb_spi_plugin::PluginResult<OwnedDatum> {
  PTR_OVERLOAD_1_CALLS.with(|c| c.set(c.get() + 1));
  let Some(Datum::Text(txt)) = arg_li.first() else {
    return Ok(OwnedDatum::Int4(-1));
  };
  Ok(OwnedDatum::Int4(
    i32::try_from(txt.len()).unwrap_or(i32::MAX),
  ))
}

fn scalar_overload_2<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> anydb_spi_plugin::PluginResult<OwnedDatum> {
  PTR_OVERLOAD_2_CALLS.with(|c| c.set(c.get() + 1));
  let Some(Datum::Text(a)) = arg_li.first() else {
    return Ok(OwnedDatum::Int4(-1));
  };
  let Some(Datum::Text(b)) = arg_li.get(1) else {
    return Ok(OwnedDatum::Int4(-1));
  };
  Ok(OwnedDatum::Int4(
    i32::try_from(a.len().saturating_add(b.len())).unwrap_or(i32::MAX),
  ))
}

fn scalar_strict_abort_check<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  host: &mut H,
) -> anydb_spi_plugin::PluginResult<OwnedDatum> {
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

#[derive(Clone, Default)]
pub(crate) struct If80ProbePlugin;

impl PgPlugin for If80ProbePlugin {
  fn manifest(&self) -> &PluginManifest {
    static MANIFEST: PluginManifest = PluginManifest::static_simple(
      "if80_static_probe",
      "1.0",
      "IF80 zero-copy static pointer probe plugin",
    );
    &MANIFEST
  }

  fn func_li(&self) -> &'static [SpiPluginFuncDef] {
    const FUNCS: &[SpiPluginFuncDef] = &[
      SpiPluginFuncDef::static_scalar(
        "if80_fixed_sum",
        &[SqlType::Int8, SqlType::Int8],
        SqlType::Int8,
      ),
      SpiPluginFuncDef::static_scalar(
        "if80_text_probe",
        &[SqlType::Text, SqlType::Text],
        SqlType::Bool,
      ),
      SpiPluginFuncDef::static_scalar("if80_bytea_probe", &[SqlType::Bytea], SqlType::Int8),
      SpiPluginFuncDef::static_scalar("if80_overload", &[SqlType::Text], SqlType::Int4),
      SpiPluginFuncDef::static_scalar(
        "if80_overload",
        &[SqlType::Text, SqlType::Text],
        SqlType::Int4,
      ),
      SpiPluginFuncDef::static_scalar("if80_abort_probe", &[SqlType::Int8], SqlType::Int8),
    ];
    FUNCS
  }

  fn scalar_dispatch(&self, func_idx: usize) -> Option<PluginScalarDispatch> {
    const PTR_LI: [ScalarPluginFnPtr; 6] = [
      |a, h| scalar_fixed_sum(a, h),
      |a, h| scalar_text_probe(a, h),
      |a, h| scalar_bytea_probe(a, h),
      |a, h| scalar_overload_1(a, h),
      |a, h| scalar_overload_2(a, h),
      |a, h| scalar_strict_abort_check(a, h),
    ];
    PTR_LI.get(func_idx).copied().map(PluginScalarDispatch::Ptr)
  }

  fn invoke_scalar<H: PluginHost + ?Sized>(
    &self,
    _name: &str,
    _arg_li: &[Datum<'_>],
    _host: &mut H,
  ) -> anydb_spi_plugin::PluginResult<OwnedDatum> {
    DYN_PROBE_CALLS.with(|c| c.set(c.get() + 1));
    Err(PluginErr::diag("XX000", "unexpected dynamic fallback call"))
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

fn scalar_fixed_sum_v2<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> anydb_spi_plugin::PluginResult<OwnedDatum> {
  V2_PTR_CALLS.with(|c| c.set(c.get() + 1));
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
  Ok(OwnedDatum::Int8((a + b) * 7))
}

#[derive(Clone, Default)]
pub(crate) struct If80V2StaticPlugin;

impl PgPlugin for If80V2StaticPlugin {
  fn manifest(&self) -> &PluginManifest {
    static MANIFEST: PluginManifest = PluginManifest::static_simple(
      "if80_static_v2",
      "2.0",
      "IF80 v2 static pointer probe plugin",
    );
    &MANIFEST
  }

  fn func_li(&self) -> &'static [SpiPluginFuncDef] {
    const FUNCS: &[SpiPluginFuncDef] = &[SpiPluginFuncDef::static_scalar(
      "if80_fixed_sum",
      &[SqlType::Int8, SqlType::Int8],
      SqlType::Int8,
    )];
    FUNCS
  }

  fn scalar_dispatch(&self, func_idx: usize) -> Option<PluginScalarDispatch> {
    if func_idx == 0 {
      Some(PluginScalarDispatch::Ptr(|a, h| scalar_fixed_sum_v2(a, h)))
    } else {
      None
    }
  }

  fn invoke_scalar<H: PluginHost + ?Sized>(
    &self,
    _name: &str,
    _arg_li: &[Datum<'_>],
    _host: &mut H,
  ) -> anydb_spi_plugin::PluginResult<OwnedDatum> {
    V2_DYN_CALLS.with(|c| c.set(c.get() + 1));
    Err(PluginErr::diag("XX000", "unexpected dynamic v2 fallback"))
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

pub(crate) struct NoopPluginHost;

impl PluginHost for NoopPluginHost {
  fn get_guc(&self, _name: &str) -> Option<Cow<'_, str>> {
    None
  }

  fn set_guc(&mut self, _name: &str, _val: &str) {}

  fn abort_token(&self) -> AbortToken {
    AbortSource::new().token()
  }

  fn tenant_id(&self) -> TenantId {
    TenantId::ROOT
  }

  fn db_id(&self) -> SpiDatabaseId {
    SpiDatabaseId::new(1)
  }

  fn exec_sql(
    &mut self,
    _sql: &str,
    _read_only: bool,
    _max_row: u64,
  ) -> anydb_spi_plugin::PluginResult<anydb_spi_plugin::PluginSqlResult> {
    Err(PluginErr::diag("0A000", "no sql host"))
  }
}

pub(crate) async fn try_exec(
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

pub(crate) fn sql<T>(out: PgResult<T>) -> Result<T, Box<dyn error::Error>> {
  out.map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

pub(crate) fn cell_text(out: &QueryOutcome, row: usize, col: usize) -> String {
  out.row_li[row][col]
    .as_deref()
    .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
    .unwrap_or_default()
}

pub(crate) fn assert_cell_is_null(out: &QueryOutcome, row: usize, col: usize) {
  assert!(
    out.row_li[row][col].is_none(),
    "expected NULL at ({row}, {col}), got {:?}",
    out.row_li[row][col]
  );
}
