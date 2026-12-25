use anydb_exec::{
  DEFAULT_CHUNK_ROW_CNT, Error as ExecError, Result as ExecResult, RowChunkSource, SysViewError,
};

use super::*;

/// Streaming scan that owns its source and session context.
///
/// Production hosts wrap this cursor without boxing or deep-cloning snapshots,
/// pulling bounded chunks on demand.
pub struct OwnedVirtualSysTableScan<S: MetaSource> {
  source: S,
  ctx: SysContext,
  spec: &'static RelationSpec,
  scope_li: Vec<Scope>,
  lookup: Lookup,
  state: State,
  point: bool,
  oid_map: Option<ScopeOidMap>,
}

impl<S: MetaSource> OwnedVirtualSysTableScan<S> {
  /// Builds an owning scan over one relation.
  pub fn new(spec: &'static RelationSpec, source: S, ctx: SysContext, lookup: Lookup) -> Self {
    let (scope_li, point, state) = scan_parts(spec, &source, &ctx, lookup.clone());
    Self {
      source,
      ctx,
      spec,
      scope_li,
      lookup,
      state,
      point,
      oid_map: None,
    }
  }

  /// Yields up to `chunk_size` rows, propagating any render error.
  pub fn next_chunk(&mut self, chunk_size: usize) -> Result<Option<Vec<Row>>> {
    let (out, error, scope_li, state, oid_map) = {
      let mut view = VirtualSysTableScan {
        source: &self.source,
        ctx: &self.ctx,
        spec: self.spec,
        scope_li: take(&mut self.scope_li),
        lookup: self.lookup.clone(),
        state: replace(&mut self.state, State::Done),
        error: None,
        point: self.point,
        oid_map: RefCell::new(self.oid_map.take()),
      };
      let out = view.next_chunk(chunk_size);
      let error = view.error.take();
      let oid_map = view.oid_map.into_inner();
      (out, error, view.scope_li, view.state, oid_map)
    };
    self.scope_li = scope_li;
    self.state = state;
    self.oid_map = oid_map;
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

/// Converts a sysview scan error into an executor error.
pub(crate) fn owned_exec_error(err: Error) -> ExecError {
  match err {
    Error::LockNotAvailable(_) => ExecError::AdvisoryLockWait,
    Error::SequenceRefill => ExecError::SequenceRefill,
    _ => ExecError::SysView(Box::new(SysViewError {
      sqlstate: err.sqlstate(),
      message: err.to_string().into(),
    })),
  }
}

impl<S: MetaSource> VirtualSysTableScan<'static, S> {
  /// Builds an owning streaming cursor for the PostgreSQL provider.
  pub fn open_owned(
    spec: &'static RelationSpec,
    source: S,
    ctx: SysContext,
    lookup: Lookup,
  ) -> OwnedVirtualSysTableScan<S> {
    OwnedVirtualSysTableScan::new(spec, source, ctx, lookup)
  }
}
