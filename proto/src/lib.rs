//! PostgreSQL v3 wire protocol, SCRAM-SHA-256 authentication and `Datum`
//! codecs.
//!
//! The crate is a pure byte and slice codec: it never performs IO and does not
//! depend on an async runtime. Frontend and backend messages decode from
//! `&[u8]` and encode into `Vec<u8>`, with borrowed payloads wherever the
//! protocol allows it. The network layer owns frame splitting; this crate only
//! validates the declared frame and parameter limits.
//!
//! [`encode_datum_text`] writes integers with [`itoa`] and floats with
//! [`zmij`] straight into the output buffer. Extension and array OIDs come
//! from [`anydb_base::SqlType`] through [`anydb_pg_err::OidMap`].
//!
//! [`ServerExchange`] and [`ClientExchange`] implement both sides of
//! `SCRAM-SHA-256`, and [`md5_password`] produces the legacy PostgreSQL MD5
//! response.
//!
//! The `spi` module owns the static-dispatch session and replication boundary
//! shared by `db/pg/server`, `db/pg/repl` and the embedded engine. The traits
//! are async but perform no IO themselves, so the crate still has no runtime
//! dependency.

mod auth;
mod be;
mod buf;
mod error;
mod fe;
mod ident;
mod limit;
mod oid;
mod repl;
mod scram;
mod spi;
mod sqlstate;
mod startup;
mod value;

pub use auth::{MD5_PASSWORD_LEN, Md5Password, md5_password};
pub use be::{
  BeMessage, CopyResponse, DataRowFieldList, ErrorResponse, FieldDescription, Severity,
  TransactionStatus,
};
pub use buf::WireBuf;
pub use error::{ProtoError, Result};
pub use fe::{
  AuthKind, BindBody, BindMessage, BindValueList, CloseMessage, DescribeMessage, ExecuteMessage,
  FeMessage, ParseBody, ParseMessage, PasswordMessage, SaslInitialResponse, SaslResponse,
  StatementOrPortal,
};
pub use ident::quote_ident;
pub use limit::{
  MAX_ARRAY_LEN, MAX_FIELD_COUNT, MAX_FRAME_LEN, MAX_PARAM_COUNT, MAX_SASL_METHOD,
  MAX_STARTUP_PACKET_LEN, MAX_UNAUTH_FRAME_LEN,
};
pub use oid::{
  DynamicOidMap, FormatCode, array_oid, element_oid, extension_array_element, extension_type,
  is_array_oid, type_from_oid, type_len, type_oid,
};
pub use repl::{
  COLUMN_FLAG_PART_OF_KEY, OldTuple, PgLsn, PgOutputColumn, PgOutputMsg, PgOutputVersion, ReplMsg,
  TupleData, TupleValue,
};
pub use scram::{
  ClientExchange, ClientFinalMessage, ClientFirstMessage, SCRAM_DEFAULT_ITERATION, SCRAM_KEY_LEN,
  SCRAM_MAX_ITERATION, SCRAM_MAX_NONCE_LEN, SCRAM_MAX_SALT_LEN, SCRAM_METHOD_LI,
  SCRAM_RAW_NONCE_LEN, SCRAM_SALT_LEN, SCRAM_SHA_256, ScramError, ScramResult, ServerExchange,
  ServerFirstMessage, ServerSecret, random_nonce, random_salt,
};
pub use spi::{
  AuthLookup, BindReq, CopyOutStart, CopyOutStep, ExecOutput, GucDelta, GucSetting,
  NotificationItem, PgResult, ReplFrame, ReplHandlerSpi, ReplOutcome, ReplStreamSpi, RowBatch,
  SessionCopySpi, SessionExecSpi, SessionGucSpi, SessionLifecycleSpi, SessionNotifySpi,
  SimpleStreamChunk, SimpleStreamStart, SqlSessionSpi, StmtDescription, conn_limit_exceeded,
  is_repl_cmd, pg_error,
};
pub use sqlstate::SqlState;
pub use startup::{
  CANCEL_REQUEST_CODE, CLIENT_ENCODING, DATE_STYLE, FeStartupPacket, GSSENC_REQUEST_CODE,
  INTEGER_DATETIMES, MAX_CANCEL_SECRET_LEN, MIN_CANCEL_SECRET_LEN, PG19_PARAMETER_STATUS,
  PROTOCOL_VERSION_3, PROTOCOL_VERSION_3_2, ProtocolVersion, SERVER_ENCODING, SERVER_VERSION,
  SERVER_VERSION_NUM, SSL_REQUEST_CODE, STANDARD_CONFORMING_STRINGS, StartupParam,
  StartupParamBuilder, TIME_ZONE,
};
pub use value::{
  ArrayDimHead, ArrayHead, DecodeBuf, PG_EPOCH_UNIX_DAY, PG_EPOCH_UNIX_MICRO, RECORD_ARRAY_OID,
  RECORD_OID, RecordArrayData, RecordField, RecordFieldHead, RecordFieldValue, RecordHead,
  TimeZoneSpec, UNKNOWN_OID, datum_matches, decode_array_binary, decode_array_text,
  decode_jsonb_binary, decode_jsonb_text, decode_pg_array_binary, decode_pg_array_binary_with,
  decode_pg_array_text, decode_record_array_binary, decode_record_binary, encode_array_binary,
  encode_array_text, encode_datum, encode_datum_binary, encode_datum_text, encode_datum_typed,
  encode_datum_typed_tz, encode_record_array_binary, encode_record_array_shaped,
  encode_record_binary, write_pg_array_binary, write_pg_array_binary_oid,
};
