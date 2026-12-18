//! Shared helpers for parser integration tests.

#[ctor::ctor(unsafe)]
fn init() {
  log_init::init();
}
