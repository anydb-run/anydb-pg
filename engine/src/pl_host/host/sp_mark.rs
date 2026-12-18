//! Savepoint mark shared by transaction, GIN and notice state.

/// One open savepoint mark shared by transaction, GIN and notice state.
#[derive(Clone)]
pub(crate) struct SpMark {
  pub(crate) name: String,
  pub(crate) notice_len: usize,
}
