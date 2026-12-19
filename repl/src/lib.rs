//! PostgreSQL 19 bidirectional logical replication over TiKV CDC.
//!
//! The outbound half is a concrete [`anydb_engine_spi::ReplSinkSpi`] client of
//! `engine/cdc`: it subscribes to the shared ordered `LogicalBatch`, maps a TiKV
//! commit timestamp to a monotonic PostgreSQL LSN, and emits `pgoutput` v1-v4
//! frames for a standard PostgreSQL 19 subscriber. The inbound half consumes a
//! standard publisher over [`PgReplClient`] and applies decoded
//! batches through [`anydb_engine_spi::ReplSourceSpi`] with
//! [`anydb_engine_spi::CdcOrigin::Replica`] tagging.
//!
//! [`PgReplService`] implements [`anydb_pg_proto::ReplHandlerSpi`], so `db/pg/server`
//! owns the socket and routes only replication commands here; the two crates
//! never depend on each other.
//!
//! ```text
//! engine/cdc ──► LogicalBatch ──► PgReplSink ──► PgOutputMsg
//!                                                   │
//!                                        ReplHandlerSpi / pg/server
//!                                                   │
//! PostgreSQL 19 subscriber ◄── pgoutput v1-v4 ◄────┘
//! ```

mod backend;
mod command;
mod error;
mod lsn;
mod pgoutput;
mod publisher;
mod reader;
mod repl_client;
mod service;
mod sink;
mod slot;
mod snapshot;
mod source;
mod subscriber;

pub use backend::{
  ChangeBatch, EventKey, MAX_SLOT_BUFFER_LEN, MetaEvent, ReplBackend, ReplConfig, ReplGuard,
  ReplWrite, SCOPE_LEN, SCOPE_TAG, fresh_owner_id, in_scope, parse_event_key,
};
pub use command::{
  CreateSlotReq, Origin, ReplCommand, SlotOption, StartOption, StartReplReq, StreamingMode, parse,
};
pub use error::{Error, Result};
pub use lsn::{LsnTsoCodec, TSO_ORDER_BIT_CNT, TSO_ORDER_MASK, lsn_split, lsn_text, system_id};
pub use pgoutput::{
  EXTENSION_NAMESPACE, EncodedCell, EncodedValue, TRUNCATE_CASCADE, TRUNCATE_RESTART_IDENTITY,
  TypeAnnouncer, encode_row_cell_li, encode_row_cell_with, encode_value_li, key_col_li, relation,
  stream_abort, truncate, tuple_data, tuple_data_mixed,
};
pub use publisher::{PgReplStream, StreamSetup};
pub use repl_client::{OwnedReplMsg, PgReplClient, ReplCfg};
pub use service::PgReplService;
pub use sink::{OutboundTxnState, PgReplSink, RowChange, RowOp, owns_lease};
pub use slot::{
  MAX_IDENT_LEN, SlotState, safe_point, service_id, slot_id, slot_key, validate_ident,
};
pub use snapshot::{SnapshotAction, SnapshotRecord, snapshot_key};
pub use source::{
  PgOwnedReplSource, PgReplBatch, PgReplSource, REPL_INBOUND_SOURCE, REPL_SOURCE_TAG,
};
pub use subscriber::{
  cfg::{SslMode, SubscriberCfg},
  client::{
    PgReplSubscriber, PublishedRowFilter, PublishedTable, SlotCreated, SystemIdentity,
    standby_status,
  },
  decode::{
    InboundColumn, InboundRelation, InboundRow, InboundSink, InboundValue, decode_inbound_row,
    parse_text_copy_line,
  },
  state::InboundState,
};
