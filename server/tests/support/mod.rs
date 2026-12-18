//! Shared mocks and loopback client used by the integration tests.

/// Login role of the mock org.
pub const USER: &str = "alice";
/// Org of the mock catalog.
pub const ORG: &str = "acme";
/// Database of the mock catalog.
pub const DATABASE: &str = "appdb";
/// Password of the mock role.
pub const PASSWORD: &str = "secret";
/// Salt used by the deterministic mock verifier.
const SALT: &[u8] = b"0123456789abcdef";
/// Row values returned by the suspended-portal statement.
const MANY_ROW_LI: [&str; 3] = ["0", "1", "2"];
/// Row count of the wide `SELECT BIGROWS` result.
pub const BIG_ROW_CNT: usize = 4_096;

/// Text of one wide-result row, sized past the default 64 KiB flush threshold
/// once the whole set is encoded.
pub fn big_row(idx: usize) -> String {
  format!("row-{idx:05}-0123456789abcdefghijklmnopqrstuv")
}

pub mod auth;
pub mod client;
pub mod harness;
pub mod hook;
pub mod repl;
pub mod session;
pub mod wire;
