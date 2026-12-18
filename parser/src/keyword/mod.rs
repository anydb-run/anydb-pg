//! PostgreSQL 19 keyword table and classification.

use strum::{Display, EnumString};

use crate::keyword_table::KEYWORD_MAP;

/// Parser-relevant keyword spellings.
pub mod word;

/// Grammar class of a PostgreSQL keyword.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Display, EnumString)]
#[strum(serialize_all = "snake_case")]
pub enum KeywordCategory {
  /// Usable as an identifier and as a function or type name.
  Unreserved,
  /// Usable as a column name but not as a function or type name.
  ColName,
  /// Usable as a function or type name but not as a column name.
  TypeFuncName,
  /// Cannot be used as a bare identifier.
  Reserved,
}

/// One keyword entry: grammar class plus the bare-label flag.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct KeywordInfo {
  /// Grammar class.
  pub category: KeywordCategory,
  /// Whether the keyword may be used as a bare column label (`SELECT 1 foo`).
  pub bare_label: bool,
}

impl KeywordInfo {
  /// Builds an entry in a `const` context for the generated table.
  #[inline]
  pub const fn new(category: KeywordCategory, bare_label: bool) -> Self {
    Self {
      category,
      bare_label,
    }
  }

  /// Whether the keyword may appear where a column name is expected.
  #[inline]
  pub const fn is_col_id(self) -> bool {
    matches!(
      self.category,
      KeywordCategory::Unreserved | KeywordCategory::ColName
    )
  }

  /// Whether the keyword may name a function or a type.
  #[inline]
  pub const fn is_type_func_name(self) -> bool {
    !matches!(self.category, KeywordCategory::Reserved)
  }
}

/// Looks up a lower-case keyword without allocating.
///
/// Returns the interned spelling together with its grammar class.
#[inline]
pub fn lookup(text: &str) -> Option<(&'static str, KeywordInfo)> {
  KEYWORD_MAP
    .get_entry(text)
    .map(|(&spelling, &info)| (spelling, info))
}
