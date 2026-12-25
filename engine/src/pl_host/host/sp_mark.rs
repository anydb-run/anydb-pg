//! Savepoint mark shared by transaction, GIN, HNSW, catalog, index and plugin state.

use std::rc::Rc;

use ihash::HashMap;

use crate::engine::EmbedCatalog;

/// One open savepoint mark capturing subtransaction rollback snapshots.
#[derive(Clone)]
pub(crate) struct SpMark {
  pub(crate) name: String,
  pub(crate) notice_len: usize,
  pub(crate) notify_len: usize,
  pub(crate) guc_update_len: usize,
  /// Local GUC map captured at savepoint creation.
  pub(crate) guc: HashMap<String, String>,
  /// Plugin undo watermark captured at savepoint creation.
  pub(crate) plugin_mark: usize,
  /// Staged in-transaction index overlay length at savepoint creation.
  pub(crate) index_mark: usize,
  /// Bound base catalog snapshot at savepoint creation.
  pub(crate) base_catalog: Rc<EmbedCatalog>,
  /// Active view catalog snapshot at savepoint creation.
  pub(crate) catalog: Rc<EmbedCatalog>,
  /// Whether any utility DDL invalidated cached snapshots prior to this savepoint.
  pub(crate) ddl_changed: bool,
}
