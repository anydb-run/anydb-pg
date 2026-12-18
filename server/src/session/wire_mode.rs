//! Protocol wire state of one active session.
//!
//! The front end used to keep `in_pipeline`, `pipeline_batch` and
//! `skip_until_sync` as independent booleans next to `copy_in: Option<bool>`.
//! The combinations were not all reachable, so the state machine relied on
//! convention instead of the type system. [`WireMode`] makes the reachable
//! modes explicit and carries the extended-query state across an open
//! `COPY FROM STDIN` stream so `Sync` still closes the implicit transaction.

/// Extended-query series state carried while a pipeline is active.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct PipelineState {
  /// Whether the series opened an implicit transaction at its first command.
  pub batch: bool,
  /// Whether every following frame is discarded until `Sync`.
  pub skip_until_sync: bool,
}

/// Open `COPY FROM STDIN` state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CopyInState {
  /// Whether the copy was started by the extended protocol.
  pub extended: bool,
  /// Pipeline state to restore once the stream ends.
  pipeline: PipelineState,
}

/// One reachable front-end protocol mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum WireMode {
  /// No extended series and no copy stream; the session may park.
  #[default]
  Idle,
  /// An extended-query series is in progress until `Sync`.
  Pipeline(PipelineState),
  /// A `COPY FROM STDIN` stream owns the front end.
  CopyIn(CopyInState),
}

/// Implicit-transaction facts consumed by `Sync`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SyncBatch {
  /// Whether this series opened an implicit transaction.
  pub batch: bool,
  /// Whether that transaction commits instead of rolling back.
  pub commit: bool,
}

impl WireMode {
  /// Whether the session is at a parkable protocol boundary.
  #[inline]
  pub const fn is_idle(self) -> bool {
    matches!(self, Self::Idle)
  }

  /// Whether responses may accumulate until `Sync` or `Flush`.
  ///
  /// A discard window still flushes its diagnostic immediately, so it does not
  /// coalesce.
  #[inline]
  pub fn is_coalescing(self) -> bool {
    matches!(self, Self::Pipeline(p) if !p.skip_until_sync)
  }

  /// Whether the current series already opened its implicit transaction.
  #[inline]
  pub fn batch_open(self) -> bool {
    matches!(self, Self::Pipeline(p) if p.batch)
  }

  /// Whether frames are discarded until `Sync`.
  #[inline]
  pub fn skip_until_sync(self) -> bool {
    matches!(self, Self::Pipeline(p) if p.skip_until_sync)
  }

  /// Whether a `COPY FROM STDIN` stream is open and whether it is extended.
  #[inline]
  pub const fn copy_in_extended(self) -> Option<bool> {
    match self {
      Self::CopyIn(c) => Some(c.extended),
      Self::Idle | Self::Pipeline(_) => None,
    }
  }

  /// Enters or keeps an extended-query series.
  pub fn enter_pipeline(&mut self) {
    if matches!(self, Self::Idle) {
      *self = Self::Pipeline(PipelineState::default());
    }
  }

  /// Marks the implicit transaction of the current series as open.
  pub fn begin_batch(&mut self) {
    if let Self::Pipeline(p) = self {
      p.batch = true;
    }
  }

  /// Arms the discard window until `Sync`.
  ///
  /// A protocol violation outside an extended series also enters the discard
  /// window without opening a transaction, so the next `Sync` is still
  /// consumed by the same state machine.
  pub fn arm_skip(&mut self) {
    match self {
      Self::Pipeline(p) => p.skip_until_sync = true,
      Self::Idle | Self::CopyIn(_) => {
        *self = Self::Pipeline(PipelineState {
          batch: false,
          skip_until_sync: true,
        });
      }
    }
  }

  /// Opens a `COPY FROM STDIN` stream, remembering the pipeline to restore.
  pub fn enter_copy_in(&mut self, extended: bool) {
    let pipeline = match *self {
      Self::Pipeline(p) => p,
      Self::Idle | Self::CopyIn(_) => PipelineState::default(),
    };
    *self = Self::CopyIn(CopyInState { extended, pipeline });
  }

  /// Leaves the copy stream and restores the protocol mode that framed it.
  ///
  /// An extended copy that failed re-arms the discard window on the restored
  /// pipeline so later frames are ignored until `Sync`.
  pub fn leave_copy_in(&mut self, skip: bool) {
    *self = match *self {
      Self::CopyIn(c) if c.extended => {
        let mut pipeline = c.pipeline;
        pipeline.skip_until_sync = skip;
        Self::Pipeline(pipeline)
      }
      Self::Idle | Self::Pipeline(_) | Self::CopyIn(_) => Self::Idle,
    };
  }

  /// Ends the series at `Sync` and reports how the implicit transaction closes.
  pub fn take_sync(&mut self) -> SyncBatch {
    let (batch, commit) = match *self {
      Self::Pipeline(p) => (p.batch, !p.skip_until_sync),
      Self::Idle | Self::CopyIn(_) => (false, true),
    };
    *self = Self::Idle;
    SyncBatch { batch, commit }
  }
}
