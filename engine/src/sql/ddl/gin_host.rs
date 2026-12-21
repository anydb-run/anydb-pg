//! GIN backfill host for the online `engine/ddl` index executor.
//!
//! The executor owns paging, deadlines and the durable job cursor; this host
//! turns one page of encoded table rows into sharded posting writes, committing
//! them on a dedicated auxiliary transaction before the executor marks the
//! descriptor `Public`.

use anydb_base::{
  ColId, DatabaseId, IndexId, OrgId, OwnedDatum, ScopeId, TimeoutKind, cas_backoff_wait,
};
use anydb_catalog::is_cas_conflict;
use anydb_ddl::{Error as DdlError, GinBackfillHost, GinPage, Result as DdlResult};
use anydb_fts::{GinConfig, GinDocAlloc, GinDocKey, GinWriteKey, ShardedGin, TiKvGinStore};
use anydb_fts_core::{TsConfig, TsVector, parse_or_tokenize_vector};
use anydb_kv::KvClient;
use anydb_runtime::Error as EmbedError;
use hio::sync::AbortToken;

use crate::engine::EngineCtx;

/// Conditional-update attempts of one GIN page against concurrent DML.
const GIN_PAGE_RETRY_MAX: u32 = 16;

/// Catalog and clock facts of one GIN build.
pub(super) struct EmbedGinCfg {
  pub(super) phys_table_id: i64,
  pub(super) index_id: u64,
  pub(super) tokenizer: Option<TsConfig>,
  pub(super) expression: bool,
  pub(super) org_id: u64,
  pub(super) db_id: u64,
  pub(super) scope_id: Option<ScopeId>,
  pub(super) registrable: bool,
  pub(super) col_id: Option<ColId>,
  pub(super) now_ms: u64,
  /// Holder charged for newly created posting rows.
  pub(super) owner: Option<u64>,
}

/// GIN build bound to one engine core and one document allocator.
pub(super) struct EmbedGinHost<'a, A: GinDocAlloc, B: KvClient> {
  engine: &'a EngineCtx<B>,
  gin: Option<ShardedGin>,
  alloc: &'a A,
  org_id: u64,
  db_id: u64,
  col_id: Option<ColId>,
  expression: bool,
  registrable: bool,
  now_ms: u64,
  owner: Option<u64>,
}

impl<'a, A: GinDocAlloc, B: KvClient> EmbedGinHost<'a, A, B> {
  /// Builds a host over one index definition.
  pub(super) fn new(engine: &'a EngineCtx<B>, cfg: EmbedGinCfg, alloc: &'a A) -> DdlResult<Self> {
    let index_id = IndexId::new(cfg.index_id);
    let gin = match cfg.tokenizer {
      Some(tokenizer) => Some(ShardedGin::new(
        GinConfig::new(cfg.phys_table_id, index_id, cfg.scope_id).with_tokenizer(tokenizer),
      )?),
      None => {
        if cfg.registrable {
          return Err(DdlError::InvalidTable(
            "registrable GIN index requires a tokenizer",
          ));
        }
        anydb_index::index_prefix(cfg.phys_table_id, index_id, cfg.scope_id)
          .map_err(|err| DdlError::Index(Box::new(err)))?;
        None
      }
    };
    if gin.is_some() && cfg.registrable && cfg.col_id.is_none() {
      return Err(DdlError::InvalidTable(
        "registrable GIN index requires a key column",
      ));
    }
    Ok(Self {
      engine,
      gin,
      alloc,
      org_id: cfg.org_id,
      db_id: cfg.db_id,
      col_id: cfg.col_id,
      expression: cfg.expression,
      registrable: cfg.registrable,
      now_ms: cfg.now_ms,
      owner: cfg.owner,
    })
  }
}

/// Maps an embedded engine failure into a DDL host error.
fn embed_err(err: EmbedError) -> DdlError {
  match err {
    EmbedError::Store(store) => DdlError::Store(store),
    EmbedError::Kv(kv) => DdlError::Kv(*kv),
    _ => DdlError::Host("GIN backfill could not open an auxiliary transaction"),
  }
}

/// Whether one DDL host error is an optimistic conflict.
fn gin_conflict(err: &DdlError) -> bool {
  match err {
    DdlError::Kv(kv) => is_cas_conflict(kv),
    DdlError::Store(store) => matches!(
      store.as_ref(),
      anydb_store::Error::Kv(kv) if is_cas_conflict(kv)
    ),
    _ => false,
  }
}

impl<A: GinDocAlloc, B: KvClient> GinBackfillHost for EmbedGinHost<'_, A, B> {
  fn validate(&self) -> DdlResult<()> {
    // A non-registrable GIN family (`jsonb`, partition child) has no text
    // postings to build; the descriptor alone is the durable definition.
    Ok(())
  }

  async fn apply_page(
    &mut self,
    page: GinPage<'_>,
    budget: anydb_base::TimeoutBudget,
    abort: &AbortToken,
  ) -> DdlResult<usize> {
    if abort.is_aborted() {
      return Err(DdlError::Timeout(TimeoutKind::Statement));
    }
    if !self.registrable {
      return Ok(page.row_li.len());
    }
    let Some(gin) = &self.gin else {
      return Err(DdlError::InvalidTable(
        "registrable GIN index requires a tokenizer",
      ));
    };
    let Some(col_id) = self.col_id else {
      return Err(DdlError::InvalidTable(
        "registrable GIN index requires a key column",
      ));
    };
    let tokenizer = gin.config().tokenizer;
    let write = GinWriteKey::new(
      GinDocKey::new(OrgId::new(self.org_id), DatabaseId::new(self.db_id)),
      self.now_ms,
      budget,
    );
    // Postings must be durable before the executor publishes `Public`, so the
    // host owns and commits its own transaction instead of borrowing the
    // statement one.
    let mut attempt = 0_u32;
    loop {
      let result: DdlResult<()> = async {
        let mut txn = self
          .engine
          .begin_aux_txn_with_owner(budget, self.owner)
          .await
          .map_err(embed_err)?;
        txn.track_sidecar_prefix(gin.key().prefix());
        let keyspace_id = txn.keyspace_id();
        let mut row_li = Vec::with_capacity(page.row_li.len());
        for (key, snapshot) in page.row_li {
          // Validate the main row at this transaction's snapshot and stage a
          // same-value write as a conflict fence: either a concurrent DML
          // commits before us (write conflict, retried) or observes our
          // commit and maintains the index from the newer row.
          let Some(current) = txn.get(key).await? else {
            continue;
          };
          if current.as_slice() != snapshot.as_slice() {
            continue;
          }
          let handle = page.store.decode_row_handle(key)?;
          let value_li = page.store.decode_projected(
            &current,
            &[col_id],
            anydb_store::RowKeyAad::new(keyspace_id, key),
          )?;
          let vector = match value_li.first() {
            Some(OwnedDatum::Text(text)) => {
              // Expression indexes tokenize raw text; a stored `tsvector`
              // column already holds a serialized vector to parse.
              Some(if self.expression {
                TsVector::from_text(text.as_str(), tokenizer)
              } else {
                parse_or_tokenize_vector(text.as_str(), tokenizer)
              })
            }
            _ => None,
          };
          if let Some(vector) = vector {
            row_li.push((handle, vector));
            txn.put(key, &current)?;
          }
        }
        {
          let mut store = TiKvGinStore::new(&mut txn);
          for (handle, vector) in &row_li {
            gin
              .insert(&mut store, self.alloc, write, handle, vector)
              .await?;
          }
        }
        let outcome = txn.commit().await?;
        self.engine.record_sidecar_usage(
          OrgId::new(self.org_id),
          DatabaseId::new(self.db_id),
          &outcome.usage,
          outcome.commit_ts,
        );
        Ok(())
      }
      .await;
      match result {
        Ok(()) => return Ok(page.row_li.len()),
        Err(err) if gin_conflict(&err) && attempt + 1 < GIN_PAGE_RETRY_MAX => {
          cas_backoff_wait(attempt, budget).await?;
          attempt = attempt.saturating_add(1);
        }
        Err(err) => return Err(err),
      }
    }
  }
}
