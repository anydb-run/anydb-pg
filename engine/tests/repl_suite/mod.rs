//! Replication backend storage contract over the mock catalog.

use core::time::Duration;
use std::{error, rc::Rc, time::Instant};

use anydb_base::{ColId, SqlType, TimeoutBudget, TimeoutCeiling, Tso};
use anydb_fts::store::KvGinStore;
use anydb_fts_core::TsQuery;
use anydb_index::Handle;
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_spi_kv::KvStore;
use anydb_pg_engine::{
  EmbedInboundSink, EmbedSqlSession, EngineCtx, InboundSinkStorage, auth::auth_lookup,
  parse_conninfo,
};
use anydb_pg_proto::{
  COLUMN_FLAG_PART_OF_KEY, ExecOutput, OldTuple, PgOutputColumn, PgOutputMsg, PgOutputVersion,
  ReplFrame, ReplMsg, ReplStreamSpi, SqlSessionSpi, TupleData, TupleValue,
};
use anydb_pg_repl::{
  InboundColumn, InboundRelation, InboundRow, InboundSink, InboundState, Origin, PgReplStream,
  ReplBackend, ReplConfig, SlotState, SnapshotRecord, SslMode, StreamSetup, StreamingMode,
  slot_key, snapshot_key,
};
use anydb_pg_engine::AnyDbConfig;
use anydb_pg_engine::cdc_feed::BackgroundCdcFeed;
use hio::MockRuntime;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Searches one committed GIN index through an independent snapshot.
async fn gin_hit_li(
  engine: &EngineCtx<ScopedMemKvStore>,
  parent_id: u64,
  col_id: ColId,
  query: &TsQuery,
) -> Result<Vec<Handle>, Box<dyn error::Error>> {
  let mut txn = engine.begin_aux_txn(TimeoutBudget::empty()).await?;
  let budget = txn.budget();
  let mut store = KvGinStore::new(&mut txn);
  engine
    .tier2
    .gin_search(&mut store, parent_id, col_id, query, budget)
    .await?
    .ok_or("missing gin")
    .map_err(Into::into)
}

fn cell_txt(row: &[Option<Vec<u8>>], idx: usize) -> String {
  row[idx]
    .as_deref()
    .map(|b| String::from_utf8_lossy(b).into_owned())
    .unwrap_or_default()
}

async fn run_sql<B: KvStore + Clone + 'static>(
  session: &mut EmbedSqlSession<B>,
  sql: &str,
) -> Result<Vec<Vec<Option<Vec<u8>>>>, Box<dyn error::Error>> {
  let budget = TimeoutBudget::new(Some(Instant::now() + Duration::from_secs(5)), None, None);
  let abort = AbortSource::new().token();
  let out_li = session
    .execute_simple(sql, budget, &abort)
    .await
    .map_err(|d| format!("{} ({})", d.message, d.sqlstate))?;
  let mut row_li = Vec::new();
  for out in out_li {
    if let ExecOutput::RowSet(batch) = out {
      for row in batch.row_li {
        row_li.push(row.iter().map(|c| c.map(|b| b.to_vec())).collect());
      }
    }
  }
  Ok(row_li)
}

fn push_pgoutput_frame(msg: &PgOutputMsg<'_>) -> Vec<u8> {
  let mut out = Vec::new();
  msg.encode(PgOutputVersion::V4, &mut out).expect("encode");
  out
}

#[path = "../support/probe_store.rs"]
mod probe_store;

mod backend;
mod copy_publisher;
mod inbound;
mod partition;
mod pgadmin;
mod publisher;

mod r11p12_undetermined_commit;
mod r11p3_stream_disconnect;
mod r31p18_lifecycle;
mod r31p28_publisher;
mod r36p12_pubsub;
mod r36p13_sub_rebuild;
mod r9p7_sub_state;
mod r9p7b_hnsw_sync;
mod repl_trigger;
