//! Inbound subscriber: standard PostgreSQL 19 `pgoutput` to TiKV.
//!
//! The subscriber dials a PostgreSQL publisher through [`PgReplClient`],
//! performs `IDENTIFY_SYSTEM`, creates the slot, streams the initial `COPY`,
//! and then applies `pgoutput` v1-v4 messages. Every write reaches the sink with
//! `txn_source = REPL_INBOUND_SOURCE` so the outbound CDC feeds can filter
//! the echo, and `session_replication_role` is switched to `replica` before
//! the first row is applied.

pub(crate) mod cfg;
pub(crate) mod client;
mod copy;
pub(crate) mod decode;
pub(crate) mod state;
