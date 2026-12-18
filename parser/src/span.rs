//! Byte-offset source span shared by every AST node.

/// Half-open byte range `[start, end)` into the original SQL text.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, PartialOrd, Ord)]
#[repr(C)]
pub struct Span(pub u32, pub u32);

impl Span {
  /// Creates a span from two byte offsets.
  #[inline]
  pub const fn new(start: u32, end: u32) -> Self {
    Self(start, end)
  }

  /// Start byte offset.
  #[inline]
  pub const fn start(self) -> u32 {
    self.0
  }

  /// End byte offset, exclusive.
  #[inline]
  pub const fn end(self) -> u32 {
    self.1
  }

  /// Byte length.
  #[inline]
  pub const fn len(self) -> u32 {
    self.1 - self.0
  }

  /// Whether the span covers no bytes.
  #[inline]
  pub const fn is_empty(self) -> bool {
    self.0 == self.1
  }

  /// Smallest span covering both inputs.
  #[inline]
  pub fn join(self, other: Self) -> Self {
    Self(self.0.min(other.0), self.1.max(other.1))
  }

  /// Borrows the covered source text.
  ///
  /// Spans always come from the lexer, so the range is a valid char boundary.
  #[inline]
  pub fn slice(self, src: &str) -> &str {
    &src[self.0 as usize..self.1 as usize]
  }
}

impl From<(u32, u32)> for Span {
  #[inline]
  fn from((start, end): (u32, u32)) -> Self {
    Self(start, end)
  }
}
