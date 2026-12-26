use std::{borrow::Cow, error};

#[cfg(feature = "builtin_all")]
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::QueryOutcome;
use anydb_pg_proto::PgResult;
use anydb_spi_plugin::{
  PgPlugin, PluginFuncDef as SpiPluginFuncDef, PluginGucDef, PluginHost, PluginManifest,
  PluginOpDef, PluginSetBuf,
};
use anydb_spi_type::{Datum, OwnedDatum, SqlType};

pub(super) type TestResult = Result<(), Box<dyn error::Error>>;

pub(super) fn sql<T>(out: PgResult<T>) -> Result<T, Box<dyn error::Error>> {
  out.map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

pub(super) fn cell_text(out: &QueryOutcome, row: usize, col: usize) -> String {
  out.row_li[row][col]
    .as_deref()
    .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
    .unwrap_or_default()
}

#[derive(Clone, Default)]
pub(super) struct CustomMathPlugin;

impl PgPlugin for CustomMathPlugin {
  fn manifest(&self) -> &PluginManifest {
    static MANIFEST: PluginManifest =
      PluginManifest::static_simple("custom_math", "1.0", "Custom Rust plugin test extension");
    &MANIFEST
  }

  fn func_li(&self) -> &'static [SpiPluginFuncDef] {
    const FUNCS: &[SpiPluginFuncDef] = &[SpiPluginFuncDef::static_scalar(
      "custom_scale_add",
      &[SqlType::Int4, SqlType::Int4],
      SqlType::Int8,
    )];
    FUNCS
  }

  fn op_li(&self) -> &'static [PluginOpDef] {
    const OPS: &[PluginOpDef] = &[PluginOpDef {
      symbol: Cow::Borrowed("#+#"),
      left_ty: Some(SqlType::Int4),
      right_ty: SqlType::Int4,
      ret_ty: SqlType::Int8,
      func_name: Cow::Borrowed("custom_scale_add"),
    }];
    OPS
  }

  fn guc_li(&self) -> &'static [PluginGucDef] {
    const GUCS: &[PluginGucDef] = &[PluginGucDef {
      name: Cow::Borrowed("custom_math.scale"),
      default_val: Cow::Borrowed("3"),
      short_desc: Cow::Borrowed("Scale factor for custom_scale_add"),
    }];
    GUCS
  }

  fn invoke_scalar<H: PluginHost + ?Sized>(
    &self,
    name: &str,
    arg_li: &[Datum<'_>],
    host: &mut H,
  ) -> anydb_spi_plugin::PluginResult<OwnedDatum> {
    if name == "custom_scale_add" {
      return fn_custom_scale_add(arg_li, host);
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

fn fn_custom_scale_add<H: PluginHost + ?Sized>(
  args: &[Datum<'_>],
  ctx: &mut H,
) -> anydb_spi_plugin::PluginResult<OwnedDatum> {
  let a = match args[0] {
    Datum::Int4(v) => i64::from(v),
    Datum::Int8(v) => v,
    _ => 0,
  };
  let b = match args[1] {
    Datum::Int4(v) => i64::from(v),
    Datum::Int8(v) => v,
    _ => 0,
  };
  let scale = ctx
    .get_guc("custom_math.scale")
    .and_then(|s| s.parse::<i64>().ok())
    .unwrap_or(1);
  Ok(OwnedDatum::Int8((a + b) * scale))
}

#[derive(Clone, Default)]
pub(super) struct DepBasePlugin;

impl PgPlugin for DepBasePlugin {
  fn manifest(&self) -> &PluginManifest {
    static MANIFEST: PluginManifest =
      PluginManifest::static_simple("dep_base", "1.0", "Dependency target for install checks");
    &MANIFEST
  }

  fn invoke_scalar<H: PluginHost + ?Sized>(
    &self,
    _name: &str,
    _arg_li: &[Datum<'_>],
    _host: &mut H,
  ) -> anydb_spi_plugin::PluginResult<OwnedDatum> {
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

#[derive(Clone, Default)]
pub(super) struct DepUserPlugin;

impl PgPlugin for DepUserPlugin {
  fn manifest(&self) -> &PluginManifest {
    const REQUIRES: &[Cow<'static, str>] = &[Cow::Borrowed("dep_base")];
    static MANIFEST: PluginManifest = PluginManifest {
      name: Cow::Borrowed("dep_user"),
      default_version: Cow::Borrowed("1.0"),
      comment: Cow::Borrowed("Depends on dep_base"),
      relocatable: true,
      superuser: false,
      schema: None,
      require_li: Cow::Borrowed(REQUIRES),
      module_pathname: None,
      feature_name: None,
    };
    &MANIFEST
  }

  fn invoke_scalar<H: PluginHost + ?Sized>(
    &self,
    _name: &str,
    _arg_li: &[Datum<'_>],
    _host: &mut H,
  ) -> anydb_spi_plugin::PluginResult<OwnedDatum> {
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

#[cfg(feature = "builtin_all")]
pub(super) async fn ext_count(
  session: &mut anydb_pg_engine::SessionHandle<ScopedMemKvStore>,
  name: &str,
) -> Result<usize, Box<dyn error::Error>> {
  let out = sql(
    session
      .execute(&format!(
        "SELECT count(*) FROM pg_extension WHERE extname = '{name}'"
      ))
      .await,
  )?;
  Ok(cell_text(&out, 0, 0).parse()?)
}

#[cfg(feature = "builtin_all")]
pub(super) fn assert_undefined(out: PgResult<QueryOutcome>) -> TestResult {
  let diag = out.err().ok_or("statement unexpectedly succeeded")?;
  assert!(
    matches!(diag.sqlstate, "42704" | "42883"),
    "unexpected sqlstate {}: {}",
    diag.sqlstate,
    diag.message
  );
  Ok(())
}

#[cfg(feature = "builtin_all")]
pub(super) fn assert_feature_not_supported(
  out: PgResult<QueryOutcome>,
  context: &str,
) -> TestResult {
  let diag = out
    .err()
    .ok_or_else(|| format!("{context}: statement unexpectedly succeeded"))?;
  assert_eq!(
    diag.sqlstate, "0A000",
    "{context}: expected 0A000, got {}: {}",
    diag.sqlstate, diag.message
  );
  Ok(())
}
