//! Persisted extension and C-function records per database scope.

use anydb_spi_type::SqlType;

use super::*;

/// Persisted `(schema, object)` locator of one extension object.
pub(crate) type MetaLoc = (SchemaId, u64);
/// Extension records of one database keyed by lower-case extension name.
pub(crate) type ExtMap = HashMap<String, PersistedExtension>;
/// Extension locators of one database keyed by lower-case object name.
pub(crate) type MetaLocMap = HashMap<String, MetaLoc>;
/// Runtime extension state owned by exactly one [`PluginScope`].
///
/// The compiled-in [`anydb_plugin_core::BuiltinCatalog`] is shared by every
/// database on a worker core; everything that can differ per database lives
/// here so no record, locator or loaded C function leaks across scopes.
#[derive(Default, Clone)]
pub(crate) struct EmbedDbState {
  /// Full local installation records.
  pub(crate) ext_map: ExtMap,
  /// Persisted extension locators.
  pub(crate) ext_meta_map: MetaLocMap,
  /// Persisted C-function locators.
  pub(crate) c_func_meta_map: MetaLocMap,
  /// C-language functions loaded by this database.
  pub(crate) c_func_li: Vec<PersistedCFunc>,
}

impl EmbedDbState {
  /// Whether this scope holds no extension or C-function state.
  pub(crate) fn is_empty(&self) -> bool {
    self.ext_map.is_empty()
      && self.ext_meta_map.is_empty()
      && self.c_func_meta_map.is_empty()
      && self.c_func_li.is_empty()
  }

  /// Inserts or replaces one loaded C-function record.
  pub(crate) fn record_c_func(&mut self, cf: PersistedCFunc) {
    self.c_func_li.retain(|item| item.name != cf.name);
    self.c_func_li.push(cf);
  }

  /// Removes one loaded C-function record by lower-case name.
  pub(crate) fn remove_c_func(&mut self, name: &str) {
    let lower = name.to_ascii_lowercase();
    self.c_func_li.retain(|item| item.name != lower);
  }

  /// Returns one loaded C-function record by name.
  pub(crate) fn c_func_record(&self, name: &str) -> Option<PersistedCFunc> {
    let lower = name.to_ascii_lowercase();
    self
      .c_func_li
      .iter()
      .find(|item| item.name == lower)
      .cloned()
  }
}

/// Persistent record of an installed extension stored inside `SYS_META_EXT`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PersistedExtension {
  /// Extension name.
  pub name: String,
  /// Target schema name.
  pub schema: String,
  /// Extension version string.
  pub version: String,
  /// Whether schema relocation is permitted.
  pub relocatable: bool,
  /// Description string.
  pub comment: String,
  /// Whether installed via native C `.control`/`.so` ABI.
  pub from_native_abi: bool,
}

/// Persistent record of a loaded C-language function stored inside `SYS_META_EXT`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PersistedCFunc {
  /// SQL function name.
  pub name: String,
  /// Shared object path or `$libdir/...` spec.
  pub module_path: String,
  /// Exported C symbol name.
  pub symbol: String,
  /// Positional SQL parameter types.
  pub arg_ty_li: Vec<SqlType>,
  /// Return SQL type.
  pub ret_ty: SqlType,
  /// Whether `RETURNS SETOF` is enabled.
  pub returns_set: bool,
  /// `STRICT` (`RETURNS NULL ON NULL INPUT`).
  pub strict: bool,
  /// Execution volatility (`0` immutable, `1` stable, `2` volatile).
  pub volatility: u8,
}
