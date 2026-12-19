//! Savepoint mark shared by transaction, GIN and notice state.

use ihash::HashMap;

/// One open savepoint mark shared by transaction, GIN and notice state.
#[derive(Clone)]
pub(crate) struct SpMark {
  pub(crate) name: String,
  pub(crate) notice_len: usize,
  pub(crate) notify_len: usize,
  pub(crate) guc_update_len: usize,
  /// Local GUC map captured at savepoint creation.
  pub(crate) guc: HashMap<String, String>,
}
