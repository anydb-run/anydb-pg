//! Protocol limits that keep a hostile peer from exhausting memory.

/// Largest startup packet PostgreSQL accepts.
pub const MAX_STARTUP_PACKET_LEN: usize = 10_000;

/// Default cap on one tagged wire frame, including its tag and length field.
pub const MAX_FRAME_LEN: usize = 64 * 1024 * 1024;

/// Cap on one frame received before authentication completes.
///
/// Startup, password and SASL messages are tiny, so an unauthenticated peer
/// must not be able to make the server buffer an arbitrarily large frame.
pub const MAX_UNAUTH_FRAME_LEN: usize = 16 * 1024;

/// Cap on parameters in one `Parse` or `Bind` message.
///
/// PostgreSQL decodes the parameter and format counts as unsigned 16-bit
/// integers, so the upper bound is 65,535 rather than `i16::MAX`.
pub const MAX_PARAM_COUNT: usize = u16::MAX as usize;

/// Cap on columns in one `RowDescription` or `DataRow` message.
pub const MAX_FIELD_COUNT: usize = 1_664;

/// Cap on elements in one decoded array.
pub const MAX_ARRAY_LEN: usize = 1 << 20;

/// Cap on SASL mechanisms advertised in one authentication request.
pub const MAX_SASL_METHOD: usize = 16;
