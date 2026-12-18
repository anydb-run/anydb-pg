//! Disk-backed transition spill device.

use anydb_trigger::TransitionBuffer;

use super::*;

thread_local! {
  /// Monotonic tag separating spill files of instances on one core.
  static SPILL_TAG: Cell<u64> = const { Cell::new(1) };
}

/// Allocates one instance tag unique on this core.
fn next_spill_tag() -> u64 {
  SPILL_TAG.with(|tag| {
    let next = tag.get() & u64::from(u32::MAX);
    tag.set(next.saturating_add(1));
    next
  })
}

/// One sealed transition segment stored in RAM or on disk.
enum SpillLoc {
  /// Segment kept below the transition buffer's `work_mem`.
  Memory(Rc<Vec<u8>>),
  /// Segment written under the spill root.
  Disk(PathBuf),
}

/// Disk-backed transition and COPY staging spill.
///
/// `TransitionBuffer` keeps rows in RAM until its `work_mem` is reached and
/// only then seals a segment, so every segment handed to this device is already
/// above the budget. A configured spill root always writes a real file: through
/// the `hio` driver inside a runtime and through the standard filesystem
/// outside one, including embedded and mock runtimes. Only an explicit `None`
/// root keeps segments in memory. A handle carries the writer's instance tag
/// and local sequence, so a reader on the same core derives the file name even
/// when the capture writer and the trigger reader are distinct instances.
pub struct HioSpill {
  /// Root directory of spill files; `None` keeps every segment in RAM.
  dir: Option<PathBuf>,
  /// Whether an `hio` runtime filesystem driver is active for this instance.
  hio: bool,
  /// Instance tag embedded in every handle.
  tag: u64,
  /// Next local segment index.
  next: u64,
  /// Segments written by this instance.
  page_map: HashMap<u64, SpillLoc>,
}

impl Default for HioSpill {
  fn default() -> Self {
    Self::new(default_spill_dir())
  }
}

impl HioSpill {
  /// Creates a spill device rooted at `dir`; `None` keeps segments in RAM.
  ///
  /// Outside an `hio` runtime the same directory is reached through the
  /// standard filesystem, so an embedded or mock runtime still writes every
  /// sealed segment to disk and bounds memory. Only an explicit `None` root
  /// keeps segments in memory.
  pub fn new(dir: Option<PathBuf>) -> Self {
    let hio = dir.is_some() && hio::try_current_driver().is_some();
    Self {
      dir,
      hio,
      tag: next_spill_tag(),
      next: 0,
      page_map: HashMap::default(),
    }
  }

  /// Number of segments written by this instance.
  pub fn segment_cnt(&self) -> usize {
    self.page_map.len()
  }

  /// Allocates the next handle of this instance.
  fn next_handle(&mut self) -> u64 {
    let local = self.next & u64::from(u32::MAX);
    self.next = self.next.saturating_add(1);
    (self.tag << 32) | local
  }

  /// File holding one sealed segment, when a spill root is configured.
  fn path_of(&self, handle: u64) -> Option<PathBuf> {
    let dir = self.dir.as_ref()?;
    let tag = handle >> 32;
    let local = handle & u64::from(u32::MAX);
    Some(dir.join(format!(
      "transition-{}-{:?}-{tag}-{local}.spill",
      process::id(),
      thread::current().id()
    )))
  }

  /// Synchronously reads one framed segment for pull-based transition scans.
  pub(crate) fn read_sync(&self, handle: SpillHandle) -> Result<Rc<Vec<u8>>, Tier2Error> {
    if let Some(path) = self.path_of(handle.0) {
      return std_fs::read(path)
        .map(Rc::new)
        .map_err(|err| Tier2Error::message(err.to_string()));
    }
    match self.page_map.get(&handle.0) {
      Some(SpillLoc::Memory(raw)) => Ok(Rc::clone(raw)),
      Some(SpillLoc::Disk(path)) => std_fs::read(path)
        .map(Rc::new)
        .map_err(|err| Tier2Error::message(err.to_string())),
      None => Err(Tier2Error::message("unknown transition spill segment")),
    }
  }
}

/// Cached decoded segment `(seg_idx, rows)` kept within one `work_mem` segment.
type CachedSegment = (usize, Rc<Vec<RowImage>>);

/// Read-only transition table source shared across all `AFTER` triggers of one
/// statement.
///
/// Spilled segments remain on disk and are decoded on demand one segment at a
/// time (bounded by `work_mem`), so neither `AFTER ROW` nor `AFTER STATEMENT`
/// materializes the whole transition relation into RAM.
pub(crate) struct SharedTransitionSource {
  buffer: TransitionBuffer,
  spill: Rc<RefCell<HioSpill>>,
  /// Single-segment decoded cache bounded by one `work_mem` segment.
  cached_seg: RefCell<Option<CachedSegment>>,
}

impl SharedTransitionSource {
  /// Wraps a completed `TransitionBuffer` and its backing spill device.
  pub(crate) fn new(buffer: TransitionBuffer, spill: Rc<RefCell<HioSpill>>) -> Self {
    Self {
      buffer,
      spill,
      cached_seg: RefCell::new(None),
    }
  }

  /// Number of sealed spill segments.
  pub(crate) fn segment_cnt(&self) -> usize {
    self.buffer.segment_cnt()
  }

  /// Resident unspilled tail rows kept in RAM.
  pub(crate) fn ram_li(&self) -> &[RowImage] {
    self.buffer.ram_li()
  }

  /// Reads and decodes one spill segment, caching at most one segment in RAM.
  pub(crate) fn read_segment(&self, seg_idx: usize) -> Result<Rc<Vec<RowImage>>, Tier2Error> {
    if let Some((cached_idx, rows)) = self.cached_seg.borrow().as_ref()
      && *cached_idx == seg_idx
    {
      return Ok(Rc::clone(rows));
    }
    let handle = self
      .buffer
      .handle_li()
      .get(seg_idx)
      .copied()
      .ok_or_else(|| Tier2Error::message("transition segment index out of bounds"))?;
    let raw = self.spill.borrow().read_sync(handle)?;
    let rows = TransitionBuffer::decode_segment_raw(raw.as_ref())
      .map_err(|err| Tier2Error::sql(err.sqlstate(), err.to_string()))?;
    let rc = Rc::new(rows);
    *self.cached_seg.borrow_mut() = Some((seg_idx, Rc::clone(&rc)));
    Ok(rc)
  }

  /// Discards all sealed spill segments when this source is exclusively owned.
  pub(crate) async fn clear_owned(rc: Rc<Self>) -> Result<(), String> {
    let Ok(mut inner) = Rc::try_unwrap(rc) else {
      return Ok(());
    };
    *inner.cached_seg.borrow_mut() = None;
    let mut spill = take(&mut *inner.spill.borrow_mut());
    let res = inner.buffer.clear(&mut spill).await;
    *inner.spill.borrow_mut() = spill;
    res.map_err(|err| err.to_string())
  }
}

impl TransitionSpill for HioSpill {
  type Error = Tier2Error;

  async fn write(&mut self, raw: Vec<u8>) -> Result<SpillHandle, Self::Error> {
    let handle = self.next_handle();
    match self.path_of(handle) {
      Some(path) => {
        if let Some(dir) = path.parent() {
          if self.hio {
            hio_fs::create_dir_all(dir)
              .await
              .map_err(|err| Tier2Error::message(err.to_string()))?;
          } else {
            std_fs::create_dir_all(dir).map_err(|err| Tier2Error::message(err.to_string()))?;
          }
        }
        if self.hio {
          hio_fs::write(&path, &raw)
            .await
            .map_err(|err| Tier2Error::message(err.to_string()))?;
        } else {
          std_fs::write(&path, &raw).map_err(|err| Tier2Error::message(err.to_string()))?;
        }
        self.page_map.insert(handle, SpillLoc::Disk(path));
      }
      None => {
        self.page_map.insert(handle, SpillLoc::Memory(Rc::new(raw)));
      }
    }
    Ok(SpillHandle(handle))
  }

  async fn read(&self, handle: SpillHandle) -> Result<Vec<u8>, Self::Error> {
    if let Some(path) = self.path_of(handle.0) {
      return if self.hio {
        hio_fs::read(path)
          .await
          .map_err(|err| Tier2Error::message(err.to_string()))
      } else {
        std_fs::read(path).map_err(|err| Tier2Error::message(err.to_string()))
      };
    }
    match self.page_map.get(&handle.0) {
      Some(SpillLoc::Memory(raw)) => Ok((**raw).clone()),
      Some(SpillLoc::Disk(path)) => {
        if self.hio {
          hio_fs::read(path)
            .await
            .map_err(|err| Tier2Error::message(err.to_string()))
        } else {
          std_fs::read(path).map_err(|err| Tier2Error::message(err.to_string()))
        }
      }
      None => Err(Tier2Error::message("unknown transition spill segment")),
    }
  }

  async fn discard(&mut self, handle: SpillHandle) -> Result<(), Self::Error> {
    if let Some(path) = self.path_of(handle.0) {
      // Cleanup is best-effort: the original trigger failure is more useful
      // than a removal error.
      let removed = if self.hio {
        hio_fs::remove_file(&path)
          .await
          .map_err(|err| err.to_string())
      } else {
        std_fs::remove_file(&path).map_err(|err| err.to_string())
      };
      if let Err(err) = removed {
        log::warn!("transition spill cleanup failed for {path:?}: {err}");
      }
    }
    self.page_map.remove(&handle.0);
    Ok(())
  }
}

impl Drop for HioSpill {
  fn drop(&mut self) {
    for loc in self.page_map.values() {
      if let SpillLoc::Disk(path) = loc {
        // The async removal may not have run for an aborted statement; a
        // synchronous best-effort sweep keeps the spill root clean.
        if let Err(err) = std_fs::remove_file(path) {
          log::warn!("transition spill sweep failed for {path:?}: {err}");
        }
      }
    }
  }
}

/// Default spill root of this process.
fn default_spill_dir() -> Option<PathBuf> {
  Some(env::temp_dir().join("anydb-spill"))
}
