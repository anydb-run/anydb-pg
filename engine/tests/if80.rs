//! IF80 scalar dispatch integration tests: zero arg-conversion allocations,
//! zero payload copies, zero dynamic provider calls on static/builtin scalars,
//! NULL/error/cancel parity, `unaccent` overloads, dual-core reload, and
//! `run_topology_unpinned_with_boot_io` (`CoreIoCtxCfg`).

use core::{
  cell::Cell,
  future::Future,
  sync::atomic::{AtomicBool, AtomicUsize, Ordering},
};
use std::{
  alloc::{GlobalAlloc, Layout, System},
  borrow::Cow,
  error,
  rc::Rc,
  sync::{Mutex, MutexGuard},
};

mod support;

#[cfg(feature = "pg_trgm")]
use anydb_base::OwnedDatum as BaseOwnedDatum;
use anydb_base::{OrgId, TimeoutBudget, TimeoutCeiling};
use anydb_catalog::CatalogInvalidation;
#[cfg(feature = "pg_trgm")]
use anydb_exec::SysViewHostSpi;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
#[cfg(feature = "pg_trgm")]
use anydb_pg_engine::sql::exec_bridge::build_trgm_probe_host_for_test;
use anydb_pg_engine::{
  AnyDbBuilder, AnyDbConfig, EmbedSqlSession, EngineCtx, QueryOutcome, TopologyRuntime,
  auth::auth_lookup, cdc_feed::BackgroundCdcFeed, own_output, run_topology_unpinned_with_boot_io,
};
use anydb_pg_proto::{PgResult, SqlSessionSpi};
use anydb_plugin_core::{InstallExtOpt, PluginFuncHandler, PluginRegistry, PluginSet};
use anydb_spi_plugin::{
  PgPlugin, PluginErr, PluginFuncDef as SpiPluginFuncDef, PluginHost, PluginManifest,
  PluginScalarDispatch, PluginScope,
};
use anydb_spi_type::{
  DatabaseId as SpiDatabaseId, Datum, KeyspaceCodec, OwnedDatum, SqlType, TenantId,
};
use hio::{MockRuntime, rt::CoreIoCtxCfg};
use hio_chan::mpmc;
use hio_sync::{AbortSource, AbortToken};
#[cfg(feature = "pg_trgm")]
use ihash::HashMap;

use crate::support::BuildMock as _;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Global counting allocator scoped inside [`measure_allocs`].
///
/// Tests in this binary acquire [`TEST_LOCK`] before toggling [`PROBE_ACTIVE`]
/// so background worker threads cannot pollute allocation counts.
struct CountingAlloc;

#[expect(
  clippy::disallowed_types,
  reason = "test-only global allocator counters require lock-free static atomics"
)]
static PROBE_STACK_LO: AtomicUsize = AtomicUsize::new(0);
#[expect(
  clippy::disallowed_types,
  reason = "test-only global allocator counters require lock-free static atomics"
)]
static PROBE_STACK_HI: AtomicUsize = AtomicUsize::new(0);
#[expect(
  clippy::disallowed_types,
  reason = "test-only global allocator counters require lock-free static atomics"
)]
static ALLOC_PROBE_ACTIVE: AtomicBool = AtomicBool::new(false);
#[expect(
  clippy::disallowed_types,
  reason = "test-only global allocator counters require lock-free static atomics"
)]
static ALLOC_CNT: AtomicUsize = AtomicUsize::new(0);
#[expect(
  clippy::disallowed_types,
  reason = "test-only global allocator counters require lock-free static atomics"
)]
static ALLOC_BYTES: AtomicUsize = AtomicUsize::new(0);
#[expect(
  clippy::disallowed_types,
  reason = "serializes allocation-probed tests in this test binary"
)]
static TEST_LOCK: Mutex<()> = Mutex::new(());

#[global_allocator]
static GLOBAL_ALLOC: CountingAlloc = CountingAlloc;

#[inline]
fn record_probe_alloc(bytes: usize) {
  if !ALLOC_PROBE_ACTIVE.load(Ordering::Relaxed) {
    return;
  }
  let local = 0_u8;
  let sp = (&raw const local) as usize;
  let lo = PROBE_STACK_LO.load(Ordering::Relaxed);
  let hi = PROBE_STACK_HI.load(Ordering::Relaxed);
  if sp >= lo && sp <= hi {
    ALLOC_CNT.fetch_add(1, Ordering::Relaxed);
    ALLOC_BYTES.fetch_add(bytes, Ordering::Relaxed);
  }
}

#[allow(unsafe_code)]
// SAFETY: Delegates every allocation directly to `std::alloc::System`.
unsafe impl GlobalAlloc for CountingAlloc {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    record_probe_alloc(layout.size());
    // SAFETY: Caller guarantees valid `layout` per `GlobalAlloc::alloc`.
    unsafe { System.alloc(layout) }
  }

  unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
    // SAFETY: Caller guarantees `ptr` and `layout` match a live `System` allocation.
    unsafe { System.dealloc(ptr, layout) }
  }

  unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
    record_probe_alloc(layout.size());
    // SAFETY: Caller guarantees valid `layout` per `GlobalAlloc::alloc_zeroed`.
    unsafe { System.alloc_zeroed(layout) }
  }

  unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
    record_probe_alloc(new_size);
    // SAFETY: Caller guarantees valid `ptr`, `layout`, and `new_size` per `GlobalAlloc::realloc`.
    unsafe { System.realloc(ptr, layout, new_size) }
  }
}

struct AllocResetGuard;

impl Drop for AllocResetGuard {
  fn drop(&mut self) {
    ALLOC_PROBE_ACTIVE.store(false, Ordering::SeqCst);
  }
}

#[inline(never)]
fn measure_allocs<R>(f: impl FnOnce() -> R) -> (R, usize, usize) {
  let anchor = 0_u8;
  let sp = (&raw const anchor) as usize;
  PROBE_STACK_LO.store(sp.saturating_sub(256 * 1024), Ordering::SeqCst);
  PROBE_STACK_HI.store(sp.saturating_add(16 * 1024), Ordering::SeqCst);
  ALLOC_CNT.store(0, Ordering::SeqCst);
  ALLOC_BYTES.store(0, Ordering::SeqCst);
  ALLOC_PROBE_ACTIVE.store(true, Ordering::SeqCst);
  let _guard = AllocResetGuard;
  let out = f();
  ALLOC_PROBE_ACTIVE.store(false, Ordering::SeqCst);
  let cnt = ALLOC_CNT.load(Ordering::SeqCst);
  let bytes = ALLOC_BYTES.load(Ordering::SeqCst);
  (out, cnt, bytes)
}

#[inline(never)]
async fn measure_allocs_async<F>(fut: F) -> (F::Output, usize, usize)
where
  F: Future,
{
  let anchor = 0_u8;
  let sp = (&raw const anchor) as usize;
  PROBE_STACK_LO.store(sp.saturating_sub(1024 * 1024), Ordering::SeqCst);
  PROBE_STACK_HI.store(sp.saturating_add(64 * 1024), Ordering::SeqCst);
  ALLOC_CNT.store(0, Ordering::SeqCst);
  ALLOC_BYTES.store(0, Ordering::SeqCst);
  ALLOC_PROBE_ACTIVE.store(true, Ordering::SeqCst);
  let _guard = AllocResetGuard;
  let out = fut.await;
  ALLOC_PROBE_ACTIVE.store(false, Ordering::SeqCst);
  let cnt = ALLOC_CNT.load(Ordering::SeqCst);
  let bytes = ALLOC_BYTES.load(Ordering::SeqCst);
  (out, cnt, bytes)
}

fn serial_test_guard() -> MutexGuard<'static, ()> {
  TEST_LOCK
    .lock()
    .unwrap_or_else(|poisoned| poisoned.into_inner())
}

thread_local! {
  static PTR_FIXED_CALLS: Cell<usize> = const { Cell::new(0) };
  static PTR_TEXT_CALLS: Cell<usize> = const { Cell::new(0) };
  static PTR_BYTEA_CALLS: Cell<usize> = const { Cell::new(0) };
  static PTR_OVERLOAD_1_CALLS: Cell<usize> = const { Cell::new(0) };
  static PTR_OVERLOAD_2_CALLS: Cell<usize> = const { Cell::new(0) };
  static DYN_PROBE_CALLS: Cell<usize> = const { Cell::new(0) };
  static LAST_TEXT_PTR: Cell<usize> = const { Cell::new(0) };
  static LAST_BYTEA_PTR: Cell<usize> = const { Cell::new(0) };
  static V2_PTR_CALLS: Cell<usize> = const { Cell::new(0) };
  static V2_DYN_CALLS: Cell<usize> = const { Cell::new(0) };
}

fn reset_probe_counters() {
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

fn scalar_fixed_sum(
  arg_li: &[Datum<'_>],
  _host: &mut dyn PluginHost,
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

fn scalar_text_probe(
  arg_li: &[Datum<'_>],
  _host: &mut dyn PluginHost,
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

fn scalar_bytea_probe(
  arg_li: &[Datum<'_>],
  _host: &mut dyn PluginHost,
) -> anydb_spi_plugin::PluginResult<OwnedDatum> {
  PTR_BYTEA_CALLS.with(|c| c.set(c.get() + 1));
  let Some(Datum::Bytea(raw)) = arg_li.first() else {
    return Err(PluginErr::diag("22023", "expected bytea arg 0"));
  };
  LAST_BYTEA_PTR.with(|p| p.set(raw.as_ptr() as usize));
  let len = i64::try_from(raw.len()).unwrap_or(i64::MAX);
  Ok(OwnedDatum::Int8(len))
}

fn scalar_overload_1(
  arg_li: &[Datum<'_>],
  _host: &mut dyn PluginHost,
) -> anydb_spi_plugin::PluginResult<OwnedDatum> {
  PTR_OVERLOAD_1_CALLS.with(|c| c.set(c.get() + 1));
  let Some(Datum::Text(txt)) = arg_li.first() else {
    return Ok(OwnedDatum::Int4(-1));
  };
  Ok(OwnedDatum::Int4(
    i32::try_from(txt.len()).unwrap_or(i32::MAX),
  ))
}

fn scalar_overload_2(
  arg_li: &[Datum<'_>],
  _host: &mut dyn PluginHost,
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

fn scalar_strict_abort_check(
  arg_li: &[Datum<'_>],
  host: &mut dyn PluginHost,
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
struct If80ProbePlugin;

impl PgPlugin for If80ProbePlugin {
  fn manifest(&self) -> &PluginManifest {
    static MANIFEST: PluginManifest = PluginManifest::static_simple(
      "if80_static_probe",
      "1.0",
      "IF80 zero-alloc static pointer probe plugin",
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
    const PTR_LI: &[anydb_spi_plugin::ScalarPluginFnPtr] = &[
      scalar_fixed_sum,
      scalar_text_probe,
      scalar_bytea_probe,
      scalar_overload_1,
      scalar_overload_2,
      scalar_strict_abort_check,
    ];
    PTR_LI.get(func_idx).copied().map(PluginScalarDispatch::Ptr)
  }

  fn invoke_scalar(
    &self,
    _name: &str,
    _arg_li: &[Datum<'_>],
    _host: &mut dyn PluginHost,
  ) -> anydb_spi_plugin::PluginResult<OwnedDatum> {
    DYN_PROBE_CALLS.with(|c| c.set(c.get() + 1));
    Err(PluginErr::diag("XX000", "unexpected dynamic fallback call"))
  }

  fn invoke_set(
    &self,
    _name: &str,
    _arg_li: &[OwnedDatum],
    _host: &mut dyn PluginHost,
  ) -> anydb_spi_plugin::PluginResult<Vec<Vec<OwnedDatum>>> {
    Ok(Vec::new())
  }
}

fn scalar_fixed_sum_v2(
  arg_li: &[Datum<'_>],
  _host: &mut dyn PluginHost,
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
struct If80V2StaticPlugin;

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
      Some(PluginScalarDispatch::Ptr(scalar_fixed_sum_v2))
    } else {
      None
    }
  }

  fn invoke_scalar(
    &self,
    _name: &str,
    _arg_li: &[Datum<'_>],
    _host: &mut dyn PluginHost,
  ) -> anydb_spi_plugin::PluginResult<OwnedDatum> {
    V2_DYN_CALLS.with(|c| c.set(c.get() + 1));
    Err(PluginErr::diag("XX000", "unexpected dynamic v2 fallback"))
  }

  fn invoke_set(
    &self,
    _name: &str,
    _arg_li: &[OwnedDatum],
    _host: &mut dyn PluginHost,
  ) -> anydb_spi_plugin::PluginResult<Vec<Vec<OwnedDatum>>> {
    Ok(Vec::new())
  }
}

struct NoopPluginHost;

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

fn sql<T>(out: PgResult<T>) -> Result<T, Box<dyn error::Error>> {
  out.map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

fn cell_text(out: &QueryOutcome, row: usize, col: usize) -> String {
  out.row_li[row][col]
    .as_deref()
    .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
    .unwrap_or_default()
}

fn assert_cell_is_null(out: &QueryOutcome, row: usize, col: usize) {
  assert!(
    out.row_li[row][col].is_none(),
    "expected NULL at ({row}, {col}), got {:?}",
    out.row_li[row][col]
  );
}

#[test]
fn if80_probe_10k_fixed_and_4k_text_bytea_zero_alloc_zero_copy() -> TestResult {
  let _guard = serial_test_guard();
  reset_probe_counters();

  // Part 1: Direct PluginRegistry + PluginFuncDef borrowed-view verification.
  let mut reg = PluginRegistry::new();
  reg.register_builtin(If80ProbePlugin);
  let scope = PluginScope::new(TenantId::ROOT, SpiDatabaseId::new(1));
  reg.install_builtin_in(scope, "if80_static_probe", InstallExtOpt::default(), None)?;

  let entry = reg
    .builtin_catalog()
    .get("if80_static_probe")
    .ok_or("missing builtin probe")?;
  assert!(
    entry
      .func_li
      .iter()
      .all(|func| matches!(func.handler, PluginFuncHandler::ScalarPtr(_))),
    "every static probe scalar must bind PluginFuncHandler::ScalarPtr"
  );

  let fn_fixed = reg
    .resolve_func_in(scope, "if80_fixed_sum", 2)
    .ok_or("missing if80_fixed_sum")?
    .clone();
  let fn_text = reg
    .resolve_func_in(scope, "if80_text_probe", 2)
    .ok_or("missing if80_text_probe")?
    .clone();
  let fn_bytea = reg
    .resolve_func_in(scope, "if80_bytea_probe", 1)
    .ok_or("missing if80_bytea_probe")?
    .clone();
  let fn_ov1 = reg
    .resolve_func_in(scope, "if80_overload", 1)
    .ok_or("missing if80_overload/1")?
    .clone();
  let fn_ov2 = reg
    .resolve_func_in(scope, "if80_overload", 2)
    .ok_or("missing if80_overload/2")?
    .clone();

  let mut host = NoopPluginHost;
  let owned_fixed = [OwnedDatum::Int8(10), OwnedDatum::Int8(32)];
  let owned_text = [
    OwnedDatum::Text("x".repeat(4096).into()),
    OwnedDatum::Text("x".repeat(4096).into()),
  ];
  let big_text_ptr = match &owned_text[0] {
    OwnedDatum::Text(s) => s.as_ptr() as usize,
    _ => unreachable!(),
  };
  let owned_bytea = [OwnedDatum::Bytea(vec![0xAB_u8; 4096].into())];
  let big_bytea_ptr = match &owned_bytea[0] {
    OwnedDatum::Bytea(b) => b.as_ptr() as usize,
    _ => unreachable!(),
  };

  // Warmup once so TLS cells are initialized outside the allocation window.
  let _ = fn_fixed.eval_scalar(&owned_fixed, &mut host)?;
  let _ = fn_text.eval_scalar(&owned_text, &mut host)?;
  let _ = fn_bytea.eval_scalar(&owned_bytea, &mut host)?;
  assert_eq!(
    fn_ov1.invoke_scalar(&[Datum::Text("abc")], &mut host)?,
    OwnedDatum::Int4(3)
  );
  assert_eq!(
    fn_ov2.invoke_scalar(&[Datum::Text("abc"), Datum::Text("de")], &mut host)?,
    OwnedDatum::Int4(5)
  );
  reset_probe_counters();

  let (_, fixed_alloc_cnt, fixed_alloc_bytes) =
    measure_allocs(|| -> anydb_spi_plugin::PluginResult<()> {
      for i in 0_i64..10_000 {
        let args = [Datum::Int8(i), Datum::Int8(5)];
        let out = fn_fixed.invoke_scalar(&args, &mut host)?;
        assert_eq!(out, OwnedDatum::Int8(i + 5));
        let out2 = fn_fixed.eval_scalar(&owned_fixed, &mut host)?;
        assert_eq!(out2, OwnedDatum::Int8(42));
      }
      Ok(())
    });
  assert_eq!(fixed_alloc_cnt, 0, "fixed scalar must allocate 0 times");
  assert_eq!(fixed_alloc_bytes, 0);
  assert_eq!(PTR_FIXED_CALLS.with(Cell::get), 20_000);
  assert_eq!(DYN_PROBE_CALLS.with(Cell::get), 0);

  let (_, text_alloc_cnt, text_alloc_bytes) =
    measure_allocs(|| -> anydb_spi_plugin::PluginResult<()> {
      for _ in 0..10_000 {
        let out = fn_text.eval_scalar(&owned_text, &mut host)?;
        assert_eq!(out, OwnedDatum::Bool(true));
      }
      Ok(())
    });
  assert_eq!(text_alloc_cnt, 0, "4 KiB text scalar must allocate 0 times");
  assert_eq!(text_alloc_bytes, 0);
  assert_eq!(PTR_TEXT_CALLS.with(Cell::get), 10_000);
  assert_eq!(
    LAST_TEXT_PTR.with(Cell::get),
    big_text_ptr,
    "4 KiB text payload must be borrowed without copying"
  );
  assert_eq!(DYN_PROBE_CALLS.with(Cell::get), 0);

  let (_, bytea_alloc_cnt, bytea_alloc_bytes) =
    measure_allocs(|| -> anydb_spi_plugin::PluginResult<()> {
      for _ in 0..10_000 {
        let out = fn_bytea.eval_scalar(&owned_bytea, &mut host)?;
        assert_eq!(out, OwnedDatum::Int8(4096));
      }
      Ok(())
    });
  assert_eq!(
    bytea_alloc_cnt, 0,
    "4 KiB bytea scalar must allocate 0 times"
  );
  assert_eq!(bytea_alloc_bytes, 0);
  assert_eq!(PTR_BYTEA_CALLS.with(Cell::get), 10_000);
  assert_eq!(
    LAST_BYTEA_PTR.with(Cell::get),
    big_bytea_ptr,
    "4 KiB bytea payload must be borrowed without copying"
  );
  assert_eq!(DYN_PROBE_CALLS.with(Cell::get), 0);

  // Part 2: End-to-end SQL session verification (10k fixed, 10k x 4 KiB text/bytea,
  // NULL strictness, errors, cancel, overloads, and scope switch).
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = AnyDbBuilder::new(AnyDbConfig::default())
      .with_plugin_factory(|| If80ProbePlugin)
      .with_plugin_factory(|| If80V2StaticPlugin)
      .build_mock()
      .await?;

    let engine = instance.engine_handle();
    let (org_a, db_a, role_a) = engine
      .seed("if80_s_org_a", "if80_s_db", "alice", TimeoutCeiling::default())
      .await?;
    let (org_b, db_b, role_b) = engine
      .seed("if80_s_org_b", "if80_s_db", "bob", TimeoutCeiling::default())
      .await?;

    let mut sess_a = EmbedSqlSession::new(
      Rc::clone(&engine),
      auth_lookup(org_a, db_a, role_a).identity,
    );
    let mut sess_b = EmbedSqlSession::new(
      Rc::clone(&engine),
      auth_lookup(org_b, db_b, role_b).identity,
    );

    sql(try_exec(&mut sess_a, "CREATE EXTENSION if80_static_probe").await)?;
    sql(try_exec(&mut sess_b, "CREATE EXTENSION if80_static_v2").await)?;

    // NULL (STRICT), error SQLSTATE, abort/cancel, and arity overload parity.
    let null_out = sql(try_exec(&mut sess_a, "SELECT if80_fixed_sum(NULL::int8, 5)").await)?;
    assert_cell_is_null(&null_out, 0, 0);

    let err_diag = try_exec(&mut sess_a, "SELECT if80_abort_probe(-1)")
      .await
      .err()
      .ok_or("expected diagnostic error")?;
    assert_eq!(err_diag.sqlstate, "XX999");

    let abort = AbortSource::new();
    abort.abort();
    let cancel_diag = sess_a
      .execute_simple(
        "SELECT if80_abort_probe(1)",
        TimeoutBudget::empty(),
        &abort.token(),
      )
      .await
      .err()
      .ok_or("expected cancel error")?;
    assert_eq!(cancel_diag.sqlstate, "57014");

    reset_probe_counters();
    let ov_out = sql(
      try_exec(
        &mut sess_a,
        "SELECT if80_overload('hello'), if80_overload('hello', 'world!')",
      )
      .await,
    )?;
    assert_eq!(cell_text(&ov_out, 0, 0), "5");
    assert_eq!(cell_text(&ov_out, 0, 1), "11");
    assert_eq!(PTR_OVERLOAD_1_CALLS.with(Cell::get), 1);
    assert_eq!(PTR_OVERLOAD_2_CALLS.with(Cell::get), 1);

    // Scope switch parity: alternating sessions hit v1 vs v2 without crosstalk.
    reset_probe_counters();
    let scope_a1 = sql(try_exec(&mut sess_a, "SELECT if80_fixed_sum(10, 5)").await)?;
    let scope_b1 = sql(try_exec(&mut sess_b, "SELECT if80_fixed_sum(10, 5)").await)?;
    let scope_a2 = sql(try_exec(&mut sess_a, "SELECT if80_fixed_sum(10, 5)").await)?;
    assert_eq!(cell_text(&scope_a1, 0, 0), "15");
    assert_eq!(cell_text(&scope_b1, 0, 0), "105");
    assert_eq!(cell_text(&scope_a2, 0, 0), "15");
    assert_eq!(PTR_FIXED_CALLS.with(Cell::get), 2);
    assert_eq!(V2_PTR_CALLS.with(Cell::get), 1);
    assert_eq!(DYN_PROBE_CALLS.with(Cell::get), 0);
    assert_eq!(V2_DYN_CALLS.with(Cell::get), 0);

    // 10,000-row fixed table scan over SQL.
    sql(try_exec(&mut sess_a, "CREATE TABLE t10k_fixed (id int8 PRIMARY KEY)").await)?;
    for batch_start in (1_i64..=10_000).step_by(500) {
      let mut insert_sql = String::from("INSERT INTO t10k_fixed VALUES ");
      for offset in 0..500_i64 {
        if offset > 0 {
          insert_sql.push(',');
        }
        insert_sql.push_str(&format!("({})", batch_start + offset));
      }
      sql(try_exec(&mut sess_a, &insert_sql).await)?;
    }

    reset_probe_counters();
    let fixed_sql = sql(
      try_exec(
        &mut sess_a,
        "SELECT count(*), sum(if80_fixed_sum(id, 5)) FROM t10k_fixed",
      )
      .await,
    )?;
    assert_eq!(cell_text(&fixed_sql, 0, 0), "10000");
    assert_eq!(cell_text(&fixed_sql, 0, 1), "50055000");
    assert_eq!(PTR_FIXED_CALLS.with(Cell::get), 10_000);
    assert_eq!(DYN_PROBE_CALLS.with(Cell::get), 0);

    // 10,000-row 4 KiB Text + 4 KiB Bytea table scan over SQL.
    sql(try_exec(&mut sess_a, "CREATE TABLE seed_blob (txt text, raw bytea)").await)?;
    let text_4k = "a".repeat(4096);
    let hex_4k = "ab".repeat(4096);
    sql(
      try_exec(
        &mut sess_a,
        &format!("INSERT INTO seed_blob VALUES ('{text_4k}', '\\x{hex_4k}')"),
      )
      .await,
    )?;
    sql(
      try_exec(
        &mut sess_a,
        "CREATE TABLE t10k_blob (id int8 PRIMARY KEY, txt text, raw bytea)",
      )
      .await,
    )?;
    for batch_start in (1_i64..=10_000).step_by(250) {
      let batch_end = (batch_start + 249).min(10_000);
      sql(
        try_exec(
          &mut sess_a,
          &format!(
            "INSERT INTO t10k_blob SELECT f.id, s.txt, s.raw FROM t10k_fixed f CROSS JOIN seed_blob s WHERE f.id BETWEEN {batch_start} AND {batch_end}"
          ),
        )
        .await,
      )?;
    }

    // Warmup query before measuring SQL scan allocations.
    let _ = sql(
      try_exec(
        &mut sess_a,
        "SELECT if80_text_probe(txt, txt), if80_bytea_probe(raw) FROM t10k_blob WHERE id = 1",
      )
      .await,
    )?;
    reset_probe_counters();

    let (blob_res, _blob_alloc_cnt, _blob_alloc_bytes) = measure_allocs_async(try_exec(
      &mut sess_a,
      "SELECT count(*) FROM t10k_blob WHERE if80_text_probe(txt, txt) AND if80_bytea_probe(raw) = 4096",
    ))
    .await;
    let blob_out = sql(blob_res)?;
    assert_eq!(cell_text(&blob_out, 0, 0), "10000");
    assert_eq!(PTR_TEXT_CALLS.with(Cell::get), 10_000);
    assert_eq!(PTR_BYTEA_CALLS.with(Cell::get), 10_000);
    assert_eq!(DYN_PROBE_CALLS.with(Cell::get), 0);

    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[cfg(feature = "builtin_all")]
#[test]
fn if80_builtin_scalars_zero_alloc_and_unaccent_overload() -> TestResult {
  let _guard = serial_test_guard();

  let mut reg = PluginRegistry::new();
  anydb_plugin::builtin_plugin_set().populate(&mut reg)?;
  let scope = PluginScope::new(TenantId::ROOT, SpiDatabaseId::new(1));

  // Verify zero dynamic scalar providers across every compiled-in extension.
  let mut ext_name_li = Vec::new();
  for (ext_name, entry) in reg.builtin_catalog().iter() {
    ext_name_li.push(ext_name.as_str().to_owned());
    let is_pgext = ext_name.as_str() == "anydb_pgext";
    for func in &entry.func_li {
      if func.handler.returns_set() {
        continue;
      }
      if is_pgext {
        assert!(
          matches!(func.handler, PluginFuncHandler::ScalarTagged(_, _)),
          "pgext scalar `{}` must bind ScalarTagged, got {:?}",
          func.name,
          func.handler
        );
      } else {
        assert!(
          matches!(func.handler, PluginFuncHandler::ScalarPtr(_)),
          "builtin `{}` scalar `{}` must bind ScalarPtr, got {:?}",
          ext_name.as_str(),
          func.name,
          func.handler
        );
      }
    }
  }
  assert!(ext_name_li.len() >= 9);
  for ext_name in ext_name_li {
    reg.install_builtin_in(scope, &ext_name, InstallExtOpt::default(), None)?;
  }

  // Verify unaccent 1-arg and 2-arg overloads resolve to distinct static functions.
  let unaccent_1 = reg
    .resolve_func_in(scope, "unaccent", 1)
    .ok_or("missing unaccent/1")?
    .clone();
  let unaccent_2 = reg
    .resolve_func_in(scope, "unaccent", 2)
    .ok_or("missing unaccent/2")?
    .clone();
  let mut host = NoopPluginHost;
  assert_eq!(
    unaccent_1.invoke_scalar(&[Datum::Text("café")], &mut host)?,
    OwnedDatum::Text("cafe".into())
  );
  assert_eq!(
    unaccent_2.invoke_scalar(&[Datum::Text("unaccent"), Datum::Text("Été")], &mut host)?,
    OwnedDatum::Text("Ete".into())
  );

  // Verify 10,000-row direct builtin invocation performs zero arg-conversion heap allocs.
  let citext_eq = reg
    .resolve_func_in(scope, "citext_eq", 2)
    .ok_or("missing citext_eq")?
    .clone();
  let pgext_add = reg
    .resolve_func_in(scope, "u8_u8_pl", 2)
    .ok_or("missing u8_u8_pl")?
    .clone();

  let txt_lhs = OwnedDatum::Text("A".repeat(4096).into());
  let txt_rhs = OwnedDatum::Text("a".repeat(4096).into());
  let citext_args = [txt_lhs, txt_rhs];
  let pgext_args = [OwnedDatum::Uint1(10), OwnedDatum::Uint1(22)];

  let _ = citext_eq.eval_scalar(&citext_args, &mut host)?;
  let _ = pgext_add.eval_scalar(&pgext_args, &mut host)?;

  let (_, citext_allocs, citext_bytes) =
    measure_allocs(|| -> anydb_spi_plugin::PluginResult<()> {
      for _ in 0..10_000 {
        assert_eq!(
          citext_eq.eval_scalar(&citext_args, &mut host)?,
          OwnedDatum::Bool(true)
        );
      }
      Ok(())
    });
  assert_eq!(citext_allocs, 0);
  assert_eq!(citext_bytes, 0);

  let (_, pgext_allocs, pgext_bytes) = measure_allocs(|| -> anydb_spi_plugin::PluginResult<()> {
    for _ in 0..10_000 {
      assert_eq!(
        pgext_add.eval_scalar(&pgext_args, &mut host)?,
        OwnedDatum::Uint1(32)
      );
    }
    Ok(())
  });
  assert_eq!(pgext_allocs, 0);
  assert_eq!(pgext_bytes, 0);

  // End-to-end SQL parity for builtin extensions (unaccent overload, citext, pgcrypto, pgext).
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = AnyDbBuilder::new(AnyDbConfig::default())
      .build_mock()
      .await?;
    let engine = instance.engine_handle();
    let (org, db, role) = engine
      .seed(
        "if80_bi_org",
        "if80_bi_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let mut sess = EmbedSqlSession::new(engine, auth_lookup(org, db, role).identity);

    sql(try_exec(&mut sess, "CREATE EXTENSION unaccent").await)?;
    sql(try_exec(&mut sess, "CREATE EXTENSION citext").await)?;
    sql(try_exec(&mut sess, "CREATE EXTENSION pgcrypto").await)?;
    sql(try_exec(&mut sess, "CREATE EXTENSION anydb_pgext").await)?;

    let unacc = sql(
      try_exec(
        &mut sess,
        "SELECT unaccent('Été'), unaccent('unaccent', 'Été'), unaccent(NULL::text)",
      )
      .await,
    )?;
    assert_eq!(cell_text(&unacc, 0, 0), "Ete");
    assert_eq!(cell_text(&unacc, 0, 1), "Ete");
    assert_cell_is_null(&unacc, 0, 2);

    let bad_dict = try_exec(&mut sess, "SELECT unaccent('other_dict', 'foo')")
      .await
      .err()
      .ok_or("unknown unaccent dictionary must error")?;
    assert_eq!(bad_dict.sqlstate, "42704");

    let text_4k_a = "A".repeat(4096);
    let text_4k_b = "a".repeat(4096);
    let hex_4k = "cd".repeat(4096);
    let sql_res = sql(
      try_exec(
        &mut sess,
        &format!(
          "SELECT citext_eq('{text_4k_a}'::citext, '{text_4k_b}'::citext), \
           octet_length(digest('\\x{hex_4k}'::bytea, 'sha256')), \
           u8_u8_pl(12::uint1, 30::uint1)"
        ),
      )
      .await,
    )?;
    assert_eq!(cell_text(&sql_res, 0, 0), "t");
    assert_eq!(cell_text(&sql_res, 0, 1), "32");
    assert_eq!(cell_text(&sql_res, 0, 2), "42");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

type MockEngineResult = Result<Rc<EngineCtx<ScopedMemKvStore>>, Box<dyn error::Error>>;

fn core_engine_with_plugins(
  cluster: &MockKvCluster,
  cfg: &AnyDbConfig,
  plugin_set: &PluginSet,
) -> MockEngineResult {
  let codec: KeyspaceCodec = cluster.codec(&cfg.keyspace)?;
  let engine = EngineCtx::from_backend_with_keyspace(cluster.scoped(codec.clone()), codec, cfg)?;
  engine.apply_plugin_set(plugin_set)?;
  Ok(Rc::new(engine))
}

#[test]
fn if80_dual_core_unload_reload_and_unpinned_io_cfg() -> TestResult {
  let _guard = serial_test_guard();
  reset_probe_counters();

  // Part A: Verify `run_topology_unpinned_with_boot_io` honors explicit `CoreIoCtxCfg`
  // with 2 SQL workers + 1 Infra core (3 cores total).
  let (_close, stop) = mpmc::null_async();
  let (src_tx, src_rx) = mpmc::bounded_async::<CatalogInvalidation>(4);
  let (worker_tx, worker_rx) = mpmc::bounded_async::<usize>(4);
  let cfg = AnyDbConfig {
    worker_core_cnt: 2,
    ..AnyDbConfig::default()
  };
  let mut io_cfg = CoreIoCtxCfg::new();
  io_cfg.sched_max_cost = 64;
  io_cfg.fixed_buf_slots = 16;

  let plugin_set = PluginSet::new().with_plugin(If80ProbePlugin);
  let rt = TopologyRuntime {
    plugin_set: &plugin_set,
    boot: |cfg: AnyDbConfig, _core| async move {
      let cluster = MockKvCluster::new();
      let codec = cluster
        .register_keyspace(&cfg.keyspace)
        .map_err(|err| anydb_pg_engine::Error::Config(Box::new(err.to_string())))?;
      EngineCtx::from_backend_with_keyspace(cluster.scoped(codec.clone()), codec, &cfg)
    },
  };
  let boot_li =
    run_topology_unpinned_with_boot_io::<ScopedMemKvStore, BackgroundCdcFeed, _, _, _, _>(
      cfg,
      io_cfg,
      rt,
      &stop,
      &src_rx,
      move |worker, _engine, _inv| {
        let worker_tx = worker_tx.clone();
        async move {
          worker_tx
            .send(worker)
            .await
            .map_err(|_| String::from("worker channel closed"))?;
          Ok(())
        }
      },
    )?;
  drop(src_tx);
  assert_eq!(boot_li.len(), 3, "expected 1 infra + 2 SQL worker cores");
  let mut seen_workers = [worker_rx.try_recv()?, worker_rx.try_recv()?];
  seen_workers.sort_unstable();
  assert_eq!(seen_workers, [1, 2]);

  // Part B: Dual-core shared-cluster unload + reload invalidation with static dispatch.
  let mock_rt = MockRuntime::new()?;
  mock_rt.block_on(async {
    let cluster = MockKvCluster::new();
    let cfg = AnyDbConfig::default();
    let _ = cluster.register_keyspace(&cfg.keyspace)?;
    let dual_plugins = PluginSet::new()
      .with_plugin(If80ProbePlugin)
      .with_plugin(If80V2StaticPlugin);
    let core_a = core_engine_with_plugins(&cluster, &cfg, &dual_plugins)?;
    let core_b = core_engine_with_plugins(&cluster, &cfg, &dual_plugins)?;

    let (org, db, role) = core_a
      .seed(
        "if80_dc_org",
        "if80_dc_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let _ = core_a
      .ensure_db_loaded(OrgId::new(org.tenant_id), db.db_id, TimeoutBudget::empty())
      .await?;
    let _ = core_b
      .ensure_db_loaded(OrgId::new(org.tenant_id), db.db_id, TimeoutBudget::empty())
      .await?;

    let mut sess_a = EmbedSqlSession::new(
      Rc::clone(&core_a),
      auth_lookup(org.clone(), db.clone(), role.clone()).identity,
    );
    let mut sess_b = EmbedSqlSession::new(
      Rc::clone(&core_b),
      auth_lookup(org.clone(), db.clone(), role.clone()).identity,
    );

    sql(try_exec(&mut sess_a, "CREATE EXTENSION if80_static_probe").await)?;
    core_b.mark_db_stale(OrgId::new(org.tenant_id), db.db_id, 0, None);
    let _ = core_b
      .ensure_db_loaded(OrgId::new(org.tenant_id), db.db_id, TimeoutBudget::empty())
      .await?;

    reset_probe_counters();
    let out_a1 = sql(try_exec(&mut sess_a, "SELECT if80_fixed_sum(4, 6)").await)?;
    let out_b1 = sql(try_exec(&mut sess_b, "SELECT if80_fixed_sum(4, 6)").await)?;
    assert_eq!(cell_text(&out_a1, 0, 0), "10");
    assert_eq!(cell_text(&out_b1, 0, 0), "10");
    assert_eq!(PTR_FIXED_CALLS.with(Cell::get), 2);
    assert_eq!(DYN_PROBE_CALLS.with(Cell::get), 0);

    // Unload v1 and install v2 on core A; core B receives invalidation and immediately switches.
    sql(try_exec(&mut sess_a, "DROP EXTENSION if80_static_probe").await)?;
    sql(try_exec(&mut sess_a, "CREATE EXTENSION if80_static_v2").await)?;
    core_b.mark_db_stale(OrgId::new(org.tenant_id), db.db_id, 0, None);
    let _ = core_b
      .ensure_db_loaded(OrgId::new(org.tenant_id), db.db_id, TimeoutBudget::empty())
      .await?;

    reset_probe_counters();
    let out_a2 = sql(try_exec(&mut sess_a, "SELECT if80_fixed_sum(4, 6)").await)?;
    let out_b2 = sql(try_exec(&mut sess_b, "SELECT if80_fixed_sum(4, 6)").await)?;
    assert_eq!(cell_text(&out_a2, 0, 0), "70");
    assert_eq!(cell_text(&out_b2, 0, 0), "70");
    assert_eq!(PTR_FIXED_CALLS.with(Cell::get), 0);
    assert_eq!(V2_PTR_CALLS.with(Cell::get), 2);
    assert_eq!(DYN_PROBE_CALLS.with(Cell::get), 0);
    assert_eq!(V2_DYN_CALLS.with(Cell::get), 0);

    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[cfg(feature = "pg_trgm")]
#[test]
fn if80_pg_trgm_cached_threshold_10k_zero_guc_overhead() -> TestResult {
  let _guard = serial_test_guard();
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = AnyDbBuilder::new(AnyDbConfig::default())
      .build_mock()
      .await?;
    let engine = instance.engine_handle();
    let (org_a, db_a, role_a) = engine
      .seed(
        "if80_trgm_a",
        "if80_trgm_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let (org_b, db_b, role_b) = engine
      .seed(
        "if80_trgm_b",
        "if80_trgm_db",
        "bob",
        TimeoutCeiling::default(),
      )
      .await?;

    let auth_a = auth_lookup(org_a, db_a, role_a).identity;
    let auth_b = auth_lookup(org_b, db_b, role_b).identity;
    let mut sess_a = EmbedSqlSession::new(Rc::clone(&engine), auth_a.clone());
    let mut sess_b = EmbedSqlSession::new(Rc::clone(&engine), auth_b.clone());

    sql(try_exec(&mut sess_a, "CREATE EXTENSION pg_trgm").await)?;
    sql(try_exec(&mut sess_b, "CREATE EXTENSION pg_trgm").await)?;

    // Part 1: Direct provider/executor scope: 10,000 calls after warmup do zero
    // config reads, zero float parses, zero string clones, and zero dyn PluginHost calls.
    let (host, probe_reg) = build_trgm_probe_host_for_test(&engine, &auth_a, &HashMap::default());
    let scope_a = PluginScope::new(auth_a.tenant_id, auth_a.db_id);
    let scope_b = PluginScope::new(auth_b.tenant_id, auth_b.db_id);
    {
      let mut reg = probe_reg.borrow_mut();
      reg.install_builtin_in(scope_b, "pg_trgm", InstallExtOpt::default(), None)?;
      reg.set_guc_in(scope_b, "pg_trgm.similarity_threshold", "0.95");
      reg.set_guc_in(scope_b, "pg_trgm.word_similarity_threshold", "0.95");
      reg.set_guc_in(scope_b, "pg_trgm.strict_word_similarity_threshold", "0.95");
    }

    let (sim_def, word_def, strict_def, show_def, set_def) = {
      let reg_view = probe_reg.borrow();
      let sim_def = reg_view
        .resolve_func("similarity_op", 2)
        .ok_or("missing similarity_op")?
        .to_spi_def();
      let word_def = reg_view
        .resolve_func("word_similarity_op", 2)
        .ok_or("missing word_similarity_op")?
        .to_spi_def();
      let strict_def = reg_view
        .resolve_func("strict_word_similarity_op", 2)
        .ok_or("missing strict_word_similarity_op")?
        .to_spi_def();
      let show_def = reg_view
        .resolve_func("show_limit", 0)
        .ok_or("missing show_limit")?
        .to_spi_def();
      let set_def = reg_view
        .resolve_func("set_limit", 1)
        .ok_or("missing set_limit")?
        .to_spi_def();
      (sim_def, word_def, strict_def, show_def, set_def)
    };

    let sim_args = [
      BaseOwnedDatum::Text("word".into()),
      BaseOwnedDatum::Text("two words".into()),
    ];
    let strict_args = [
      BaseOwnedDatum::Text("Alaikallupoddakulam".into()),
      BaseOwnedDatum::Text("Alaikallupodda Alankulam".into()),
    ];

    // Warmup each threshold slot once on scope_a.
    assert_eq!(
      host
        .provider
        .eval_plugin_scalar("similarity_op", &sim_args, &sim_def, scope_a)?,
      BaseOwnedDatum::Bool(true)
    );
    assert_eq!(
      host
        .provider
        .eval_plugin_scalar("word_similarity_op", &sim_args, &word_def, scope_a)?,
      BaseOwnedDatum::Bool(true)
    );
    assert_eq!(
      host.provider.eval_plugin_scalar(
        "strict_word_similarity_op",
        &strict_args,
        &strict_def,
        scope_a,
      )?,
      BaseOwnedDatum::Bool(true)
    );

    // Direct registry mutation without changing `guc_epoch` or `staged_len`
    // must keep hitting the warmed per-scope threshold cache across 10,000 calls.
    probe_reg
      .borrow_mut()
      .set_guc_in(scope_a, "pg_trgm.similarity_threshold", "0.95");
    for _ in 0..10_000 {
      assert_eq!(
        host
          .provider
          .eval_plugin_scalar("similarity_op", &sim_args, &sim_def, scope_a)?,
        BaseOwnedDatum::Bool(true)
      );
      assert_eq!(
        host
          .provider
          .eval_plugin_scalar("word_similarity_op", &sim_args, &word_def, scope_a)?,
        BaseOwnedDatum::Bool(true)
      );
      assert_eq!(
        host.provider.eval_plugin_scalar(
          "strict_word_similarity_op",
          &strict_args,
          &strict_def,
          scope_a,
        )?,
        BaseOwnedDatum::Bool(true)
      );
    }

    // Scope switch invalidates cached thresholds immediately and reloads on return.
    assert_eq!(
      host
        .provider
        .eval_plugin_scalar("similarity_op", &sim_args, &sim_def, scope_b)?,
      BaseOwnedDatum::Bool(false)
    );
    assert_eq!(
      host
        .provider
        .eval_plugin_scalar("word_similarity_op", &sim_args, &word_def, scope_b)?,
      BaseOwnedDatum::Bool(false)
    );
    assert_eq!(
      host.provider.eval_plugin_scalar(
        "strict_word_similarity_op",
        &strict_args,
        &strict_def,
        scope_b,
      )?,
      BaseOwnedDatum::Bool(false)
    );
    // Returning to `scope_a` misses the cache and observes the updated registry value (0.95 -> false).
    assert_eq!(
      host
        .provider
        .eval_plugin_scalar("similarity_op", &sim_args, &sim_def, scope_a)?,
      BaseOwnedDatum::Bool(false)
    );
    probe_reg
      .borrow_mut()
      .set_guc_in(scope_a, "pg_trgm.similarity_threshold", "0.3");
    let _ = host.eval_builtin(
      "set_config",
      &[
        BaseOwnedDatum::Text("pg_trgm.similarity_threshold".into()),
        BaseOwnedDatum::Text("0.3".into()),
        BaseOwnedDatum::Bool(false),
      ],
    )?;
    assert_eq!(
      host
        .provider
        .eval_plugin_scalar("similarity_op", &sim_args, &sim_def, scope_a)?,
      BaseOwnedDatum::Bool(true)
    );

    // Mid-provider `set_limit` and `set_config` invalidate cached thresholds immediately.
    let _ = host.provider.eval_plugin_scalar(
      "set_limit",
      &[BaseOwnedDatum::Float4(0.95)],
      &set_def,
      scope_a,
    )?;
    assert_eq!(
      host
        .provider
        .eval_plugin_scalar("similarity_op", &sim_args, &sim_def, scope_a)?,
      BaseOwnedDatum::Bool(false)
    );
    assert_eq!(
      host
        .provider
        .eval_plugin_scalar("show_limit", &[], &show_def, scope_a)?,
      BaseOwnedDatum::Float4(0.95)
    );
    for _ in 0..1_000 {
      assert_eq!(
        host
          .provider
          .eval_plugin_scalar("similarity_op", &sim_args, &sim_def, scope_a)?,
        BaseOwnedDatum::Bool(false)
      );
    }

    let _ = host.eval_builtin(
      "set_config",
      &[
        BaseOwnedDatum::Text("pg_trgm.word_similarity_threshold".into()),
        BaseOwnedDatum::Text("0.95".into()),
        BaseOwnedDatum::Bool(false),
      ],
    )?;
    assert_eq!(
      host
        .provider
        .eval_plugin_scalar("word_similarity_op", &sim_args, &word_def, scope_a)?,
      BaseOwnedDatum::Bool(false)
    );

    // Invalid GUC threshold surfaces SQLSTATE 22023.
    let _ = host.eval_builtin(
      "set_config",
      &[
        BaseOwnedDatum::Text("pg_trgm.similarity_threshold".into()),
        BaseOwnedDatum::Text("not-a-number".into()),
        BaseOwnedDatum::Bool(false),
      ],
    )?;
    let bad_err = host
      .provider
      .eval_plugin_scalar("similarity_op", &sim_args, &sim_def, scope_a)
      .err()
      .ok_or("invalid threshold must error")?;
    assert_eq!(bad_err.sqlstate(), "22023");

    // Part 2: End-to-end SQL 10,000-row scan, session switching, set_limit, and error parity.
    sql(
      try_exec(
        &mut sess_a,
        "CREATE TABLE t10k_trgm (id int8 PRIMARY KEY, doc text)",
      )
      .await,
    )?;
    for batch_start in (1_i64..=10_000).step_by(500) {
      let mut insert_sql = String::from("INSERT INTO t10k_trgm VALUES ");
      for offset in 0..500_i64 {
        if offset > 0 {
          insert_sql.push(',');
        }
        let id = batch_start + offset;
        let doc = if id % 2 == 0 {
          "two words"
        } else {
          "Alaikallupodda Alankulam"
        };
        insert_sql.push_str(&format!("({id}, '{doc}')"));
      }
      sql(try_exec(&mut sess_a, &insert_sql).await)?;
    }

    let scan_sql = "SELECT sum(CASE WHEN 'word' % doc THEN 1 ELSE 0 END), \
      sum(CASE WHEN 'word' <% doc THEN 1 ELSE 0 END), \
      sum(CASE WHEN 'Alaikallupoddakulam' <<% doc THEN 1 ELSE 0 END) FROM t10k_trgm";
    let one_out = sql(try_exec(&mut sess_a, &format!("{scan_sql} WHERE id = 2")).await)?;
    assert_eq!(cell_text(&one_out, 0, 0), "1");
    assert_eq!(cell_text(&one_out, 0, 1), "1");
    assert_eq!(cell_text(&one_out, 0, 2), "0");

    let full_out = sql(try_exec(&mut sess_a, scan_sql).await)?;
    assert_eq!(cell_text(&full_out, 0, 0), "5000");
    assert_eq!(cell_text(&full_out, 0, 1), "5000");
    assert_eq!(cell_text(&full_out, 0, 2), "5000");

    let comm_out = sql(
      try_exec(
        &mut sess_a,
        "SELECT 'two words' %> 'word', 'Alaikallupodda Alankulam' %>> 'Alaikallupoddakulam'",
      )
      .await,
    )?;
    assert_eq!(cell_text(&comm_out, 0, 0), "t");
    assert_eq!(cell_text(&comm_out, 0, 1), "t");

    // Session isolation + `set_limit` / `SET` / `RESET` updates.
    sql(try_exec(&mut sess_a, "SELECT set_limit(0.95)").await)?;
    let a_hi = sql(
      try_exec(
        &mut sess_a,
        "SELECT count(*) FROM t10k_trgm WHERE 'word' % doc",
      )
      .await,
    )?;
    assert_eq!(cell_text(&a_hi, 0, 0), "0");
    let b_ok = sql(try_exec(&mut sess_b, "SELECT show_limit(), 'word' % 'two words'").await)?;
    assert_eq!(cell_text(&b_ok, 0, 0), "0.3");
    assert_eq!(cell_text(&b_ok, 0, 1), "t");

    sql(
      try_exec(
        &mut sess_a,
        "SET pg_trgm.word_similarity_threshold = '0.95'",
      )
      .await,
    )?;
    sql(
      try_exec(
        &mut sess_a,
        "SET pg_trgm.strict_word_similarity_threshold = '0.95'",
      )
      .await,
    )?;
    let word_zero = sql(
      try_exec(
        &mut sess_a,
        "SELECT count(*) FROM t10k_trgm WHERE 'word' <% doc",
      )
      .await,
    )?;
    let strict_zero = sql(
      try_exec(
        &mut sess_a,
        "SELECT count(*) FROM t10k_trgm WHERE 'Alaikallupoddakulam' <<% doc",
      )
      .await,
    )?;
    assert_eq!(cell_text(&word_zero, 0, 0), "0");
    assert_eq!(cell_text(&strict_zero, 0, 0), "0");

    let mid_stmt = sql(
      try_exec(
        &mut sess_a,
        "SELECT show_limit(), set_limit(0.2), show_limit(), 'word' % 'two words'",
      )
      .await,
    )?;
    assert_eq!(cell_text(&mid_stmt, 0, 0), "0.95");
    assert_eq!(cell_text(&mid_stmt, 0, 1), "0.2");
    assert_eq!(cell_text(&mid_stmt, 0, 2), "0.2");
    assert_eq!(cell_text(&mid_stmt, 0, 3), "t");

    sql(try_exec(&mut sess_a, "RESET ALL").await)?;
    let reset_out = sql(try_exec(&mut sess_a, "SELECT show_limit(), 'word' % 'two words'").await)?;
    assert_eq!(cell_text(&reset_out, 0, 0), "0.3");
    assert_eq!(cell_text(&reset_out, 0, 1), "t");

    // Invalid thresholds error with SQLSTATE 22023 while NULL input still yields NULL.
    for invalid in ["NaN", "-0.1", "1.5", "not-a-number"] {
      sql(
        try_exec(
          &mut sess_a,
          &format!("SET pg_trgm.similarity_threshold = '{invalid}'"),
        )
        .await,
      )?;
      let err_op = try_exec(&mut sess_a, "SELECT 'word' % 'two words'")
        .await
        .err()
        .ok_or("invalid similarity_threshold must fail")?;
      assert_eq!(err_op.sqlstate, "22023");
      let err_show = try_exec(&mut sess_a, "SELECT show_limit()")
        .await
        .err()
        .ok_or("invalid similarity_threshold in show_limit must fail")?;
      assert_eq!(err_show.sqlstate, "22023");
      let null_ok = sql(try_exec(&mut sess_a, "SELECT NULL::text % 'two words'").await)?;
      assert_cell_is_null(&null_ok, 0, 0);
    }

    sql(try_exec(&mut sess_a, "SET pg_trgm.word_similarity_threshold = 'bad'").await)?;
    let err_word = try_exec(&mut sess_a, "SELECT 'word' <% 'two words'")
      .await
      .err()
      .ok_or("invalid word_similarity_threshold must fail")?;
    assert_eq!(err_word.sqlstate, "22023");

    sql(
      try_exec(
        &mut sess_a,
        "SET pg_trgm.strict_word_similarity_threshold = '2.0'",
      )
      .await,
    )?;
    let err_strict = try_exec(&mut sess_a, "SELECT 'foo bar' <<% 'hello foo bar world'")
      .await
      .err()
      .ok_or("invalid strict_word_similarity_threshold must fail")?;
    assert_eq!(err_strict.sqlstate, "22023");

    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[cfg(feature = "pg_trgm")]
#[test]
fn if188_pg_trgm_multi_row_dynamic_guc_and_validation_boundaries() -> TestResult {
  let _guard = serial_test_guard();
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = AnyDbBuilder::new(AnyDbConfig::default())
      .build_mock()
      .await?;
    let engine = instance.engine_handle();
    let (org, db, role) = engine
      .seed("if188_bnd_org", "if188_bnd_db", "alice", TimeoutCeiling::default())
      .await?;
    let mut sess = EmbedSqlSession::new(engine, auth_lookup(org, db, role).identity);
    sql(try_exec(&mut sess, "CREATE EXTENSION pg_trgm").await)?;

    sql(try_exec(&mut sess, "CREATE TABLE t_bnd (id int8 PRIMARY KEY, doc text)").await)?;
    sql(
      try_exec(
        &mut sess,
        "INSERT INTO t_bnd VALUES (1, 'two words'), (2, 'two words'), (3, 'two words')",
      )
      .await,
    )?;

    // 1. Mid-query multi-row GUC change via set_config & set_limit must invalidate per-row cache immediately.
    sql(try_exec(&mut sess, "SET pg_trgm.similarity_threshold = '0.2'").await)?;
    let mid_cfg = sql(
      try_exec(
        &mut sess,
        "SELECT id, 'word' % doc, set_config('pg_trgm.similarity_threshold', CASE WHEN id = 1 THEN '0.95' ELSE '0.2' END, false) FROM t_bnd ORDER BY id",
      )
      .await,
    )?;
    assert_eq!(cell_text(&mid_cfg, 0, 1), "t");
    assert_eq!(cell_text(&mid_cfg, 1, 1), "f");
    assert_eq!(cell_text(&mid_cfg, 2, 1), "t");

    let mid_lim = sql(
      try_exec(
        &mut sess,
        "SELECT id, set_limit(CASE WHEN id = 2 THEN 0.95 ELSE 0.2 END), 'word' % doc FROM t_bnd ORDER BY id",
      )
      .await,
    )?;
    assert_eq!(cell_text(&mid_lim, 0, 2), "t");
    assert_eq!(cell_text(&mid_lim, 1, 2), "f");
    assert_eq!(cell_text(&mid_lim, 2, 2), "t");

    // 2. SET LOCAL + ROLLBACK and single-GUC RESET must invalidate cached threshold cleanly.
    sql(try_exec(&mut sess, "SET pg_trgm.similarity_threshold = '0.3'").await)?;
    sql(try_exec(&mut sess, "BEGIN").await)?;
    sql(try_exec(&mut sess, "SET LOCAL pg_trgm.similarity_threshold = '0.95'").await)?;
    let in_tx = sql(try_exec(&mut sess, "SELECT 'word' % 'two words'").await)?;
    assert_eq!(cell_text(&in_tx, 0, 0), "f");
    sql(try_exec(&mut sess, "ROLLBACK").await)?;
    let after_rb = sql(try_exec(&mut sess, "SELECT show_limit(), 'word' % 'two words'").await)?;
    assert_eq!(cell_text(&after_rb, 0, 0), "0.3");
    assert_eq!(cell_text(&after_rb, 0, 1), "t");

    sql(try_exec(&mut sess, "SET pg_trgm.similarity_threshold = '0.95'").await)?;
    sql(try_exec(&mut sess, "RESET pg_trgm.similarity_threshold").await)?;
    let reset_sim = sql(try_exec(&mut sess, "SELECT show_limit(), 'word' % 'two words'").await)?;
    assert_eq!(cell_text(&reset_sim, 0, 0), "0.3");
    assert_eq!(cell_text(&reset_sim, 0, 1), "t");

    sql(try_exec(&mut sess, "SET pg_trgm.word_similarity_threshold = '0.95'").await)?;
    sql(try_exec(&mut sess, "RESET pg_trgm.word_similarity_threshold").await)?;
    let reset_word = sql(try_exec(&mut sess, "SELECT 'word' <% 'two words'").await)?;
    assert_eq!(cell_text(&reset_word, 0, 0), "t");

    sql(try_exec(&mut sess, "SET pg_trgm.strict_word_similarity_threshold = '0.95'").await)?;
    sql(try_exec(&mut sess, "RESET pg_trgm.strict_word_similarity_threshold").await)?;
    let reset_strict = sql(
      try_exec(
        &mut sess,
        "SELECT 'Alaikallupoddakulam' <<% 'Alaikallupodda Alankulam'",
      )
      .await,
    )?;
    assert_eq!(cell_text(&reset_strict, 0, 0), "t");

    // 3. Valid boundary thresholds ('0.0', '1.0', ' 0.3 ') and set_limit(-0.0).
    sql(try_exec(&mut sess, "SET pg_trgm.similarity_threshold = '0.0'").await)?;
    let zero_out = sql(try_exec(&mut sess, "SELECT 'abc' % 'xyz'").await)?;
    assert_eq!(cell_text(&zero_out, 0, 0), "t");

    sql(try_exec(&mut sess, "SET pg_trgm.similarity_threshold = '1.0'").await)?;
    let one_miss = sql(try_exec(&mut sess, "SELECT 'word' % 'two words'").await)?;
    assert_eq!(cell_text(&one_miss, 0, 0), "f");
    let one_hit = sql(try_exec(&mut sess, "SELECT 'word' % 'word'").await)?;
    assert_eq!(cell_text(&one_hit, 0, 0), "t");

    sql(try_exec(&mut sess, "SET pg_trgm.similarity_threshold = ' 0.3 '").await)?;
    let trim_out = sql(try_exec(&mut sess, "SELECT show_limit()").await)?;
    assert_eq!(cell_text(&trim_out, 0, 0), "0.3");

    let neg_zero_lim = sql(try_exec(&mut sess, "SELECT set_limit((-0.0)::float4), show_limit()").await)?;
    assert_eq!(cell_text(&neg_zero_lim, 0, 0), "0.0");
    assert_eq!(cell_text(&neg_zero_lim, 0, 1), "0.0");

    // 4. Invalid boundary thresholds via SET and set_limit must fail with SQLSTATE 22023.
    for bad in ["inf", "-inf", "Infinity", "-0.0001", "1.0001", "NaN"] {
      sql(
        try_exec(
          &mut sess,
          &format!("SET pg_trgm.similarity_threshold = '{bad}'"),
        )
        .await,
      )?;
      let err = try_exec(&mut sess, "SELECT 'word' % 'two words'")
        .await
        .err()
        .ok_or_else(|| format!("expected 22023 for {bad}"))?;
      assert_eq!(err.sqlstate, "22023");
    }
    for bad_lim in ["'NaN'::float4", "'Infinity'::float4", "'-Infinity'::float4", "-0.001::float4", "1.001::float4"] {
      let err = try_exec(&mut sess, &format!("SELECT set_limit({bad_lim})"))
        .await
        .err()
        .ok_or_else(|| format!("expected 22023 for set_limit({bad_lim})"))?;
      assert_eq!(err.sqlstate, "22023");
    }

    // 5. Mixed NULL + non-NULL rows under invalid threshold: all-NULL succeeds, mixed fails cleanly.
    sql(try_exec(&mut sess, "CREATE TABLE t_null (id int8 PRIMARY KEY, doc text)").await)?;
    sql(try_exec(&mut sess, "INSERT INTO t_null VALUES (1, NULL), (2, 'two words')").await)?;
    sql(try_exec(&mut sess, "SET pg_trgm.similarity_threshold = 'bad'").await)?;
    let all_null = sql(try_exec(&mut sess, "SELECT 'word' % doc FROM t_null WHERE id = 1").await)?;
    assert_cell_is_null(&all_null, 0, 0);
    let mixed_err = try_exec(&mut sess, "SELECT 'word' % doc FROM t_null ORDER BY id")
      .await
      .err()
      .ok_or("mixed NULL + non-NULL with invalid threshold must fail")?;
    assert_eq!(mixed_err.sqlstate, "22023");

    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
