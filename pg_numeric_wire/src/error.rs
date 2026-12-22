use thiserror::Error;

/// Invalid input never appends a partial value.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum Error {
  #[error("expected {need} bytes, received {got}")]
  Length { need: usize, got: usize },
  #[error("invalid numeric group count {0}")]
  Count(i64),
  #[error("invalid numeric scale {0}")]
  Scale(i64),
  #[error("numeric weight out of range")]
  Weight,
  #[error("invalid sign or special value")]
  Sign,
  #[error("invalid digit")]
  Digit,
  #[error("nonzero digits beyond the display scale")]
  Precision,
}
