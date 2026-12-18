//! Shared test initialization.

#[ctor::ctor(unsafe)]
fn init() {
  log_init::init();
}
