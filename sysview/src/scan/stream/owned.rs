use super::*;

use anydb_exec::{
  DEFAULT_CHUNK_ROW_CNT, Error as ExecError, Result as ExecResult, RowChunkSource, SysViewError,
};

use crate::source::SnapshotSource;

/// Streaming scan that owns its source and session context.
///
/// Production hosts box this cursor and pull bounded chunks without retaining
/// the materialized result set of a virtual relation.
pub struct OwnedVirtualSysTableScan<S: MetaSource> {
  source: S,
  ctx: SysContext,
  spec: &'static RelationSpec,
  scope_li: Vec<Scope>,
  lookup: Lookup,
  state: State,
  point: bool,
  oid_map: Rc<DerivedOidMap>,
}

impl<S: MetaSource> OwnedVirtualSysTableScan<S> {
  /// Builds an owning scan over one relation.
  pub fn new(
    spec: &'static RelationSpec,
    source: S,
    ctx: SysContext,
    lookup: Lookup,
  ) -> Self {
    let (scope_li, point, state, oid_map) = scan_parts(spec, &source, &ctx, lookup.clone());
    Self {
      source,
      ctx,
      spec,
      scope_li,
      lookup,
      state,
      point,
      oid_map,
    }
  }

  /// Yields up to `chunk_size` rows, propagating any render error.
  pub fn next_chunk(&mut self, chunk_size: usize) -> Result<Option<Vec<Row>>> {
    let (out, error, scope_li, state) = {
      let mut view = VirtualSysTableScan {
        source: &self.source,
        ctx: &self.ctx,
        spec: self.spec,
        scope_li: take(&mut self.scope_li),
        lookup: self.lookup.clone(),
        state: replace(&mut self.state, State::Done),
        error: None,
        point: self.point,
        oid_map: Rc::clone(&self.oid_map),
      };
      let out = view.next_chunk(chunk_size);
      let error = view.error.take();
      (out, error, view.scope_li, view.state)
    };
    self.scope_li = scope_li;
    self.state = state;
    if let Some(err) = error {
      self.state = State::Done;
      return Err(err);
    }
    Ok(out)
  }
}

impl<S: MetaSource> RowChunkSource for OwnedVirtualSysTableScan<S> {
  fn next_chunk(&mut self) -> ExecResult<Option<Vec<Row>>> {
    self
      .next_chunk(DEFAULT_CHUNK_ROW_CNT)
      .map_err(owned_exec_error)
  }
}

fn owned_exec_error(err: Error) -> ExecError {
  match err {
    Error::LockNotAvailable(_) => ExecError::AdvisoryLockWait,
    Error::SequenceRefill => ExecError::SequenceRefill,
    _ => ExecError::SysView(Box::new(SysViewError {
      sqlstate: err.sqlstate(),
      message: err.to_string().into(),
    })),
  }
}

impl VirtualSysTableScan<'static, SnapshotSource> {
  /// Builds an owning streaming cursor for the PostgreSQL provider.
  pub fn open_owned(
    spec: &'static RelationSpec,
    source: SnapshotSource,
    ctx: SysContext,
    lookup: Lookup,
  ) -> impl RowChunkSource {
    OwnedVirtualSysTableScan::new(spec, source, ctx, lookup)
  }
}

