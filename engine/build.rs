//! Exports host ABI symbols from test binaries for dynamically loaded `.so` extensions.

use std::io::{Write, stdout};

fn main() {
  if cfg!(target_os = "linux") {
    let _ = writeln!(
      stdout().lock(),
      "cargo:rustc-link-arg-tests=-Wl,--export-dynamic"
    );
  }
  if cfg!(target_os = "macos") {
    // ld64 keeps `dlsym` visible host shims only when the executable exports its symbols.
    let _ = writeln!(
      stdout().lock(),
      "cargo:rustc-link-arg-tests=-Wl,-export_dynamic"
    );
  }
}
