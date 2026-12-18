use std::error;

/// Runs one test body directly on the calling test thread.
pub(super) fn on_test_stack<F>(body: F) -> Result<(), Box<dyn error::Error>>
where
  F: FnOnce() -> Result<(), String>,
{
  body().map_err(Into::into)
}
