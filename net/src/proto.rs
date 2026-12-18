//! PostgreSQL startup negotiation reply bytes shared with the frame channel.

/// Single-byte reply that accepts the TLS upgrade.
pub const TLS_ACCEPT: u8 = b'S';
/// Single-byte reply that declines the TLS upgrade.
pub const TLS_REJECT: u8 = b'N';
