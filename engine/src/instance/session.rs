//! Embedded SQL session handle owned by one worker reactor.

use core::{marker::PhantomData, result::Result as CoreResult};
use std::{rc::Rc, time::Instant};

use anydb_base::{DatabaseId, EffectiveTimeout, OrgId, RoleId, TimeoutCfg, Tso};
use anydb_pg_proto::{CopyOutStep, ExecOutput, PgResult, SqlSessionSpi, TransactionStatus};
use anydb_plan::rls::Cmd as RlsCmd;
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::SessionIdentity;
use hio_sync::AbortSource;

use crate::{
  engine::{EngineCtx, PendingKvStore},
  sql::{EmbedSqlSession, QueryOutcome, SessionStmtTriggerReq},
};

/// Builds one owned query outcome from a borrowed executor output.
pub fn own_output(out: ExecOutput<'_>) -> QueryOutcome {
  match out {
    ExecOutput::Command { cmd_tag } => QueryOutcome {
      col_li: Vec::new(),
      row_li: Vec::new(),
      tag: cmd_tag.into_owned(),
      suspended: false,
    },
    ExecOutput::RowSet(batch) => QueryOutcome {
      col_li: batch.col_li.iter().map(|col| col.name.to_owned()).collect(),
      row_li: batch
        .row_li
        .iter()
        .map(|row| row.iter().map(|value| value.map(<[u8]>::to_vec)).collect())
        .collect(),
      tag: batch.cmd_tag.into_owned(),
      suspended: batch.suspended,
    },
    ExecOutput::CopyIn { .. } => QueryOutcome {
      col_li: vec![String::from("COPY")],
      row_li: Vec::new(),
      tag: String::from("COPY 0"),
      suspended: false,
    },
    ExecOutput::CopyOut(_) => QueryOutcome {
      col_li: vec![String::from("COPY")],
      row_li: Vec::new(),
      tag: String::from("COPY 0"),
      suspended: false,
    },
  }
}

/// Embedded SQL handle pinned to one worker reactor.
///
/// The handle is `!Send`: a session buffer is borrowed by the executor and must
/// never move to another core.
pub struct SessionHandle<B: KvStore + Clone + 'static = PendingKvStore> {
  session: EmbedSqlSession<B>,
  _not_send: PhantomData<Rc<()>>,
}

impl<B: KvStore + Clone + 'static> SessionHandle<B> {
  /// Wraps one authenticated session.
  #[must_use]
  pub fn new(engine: Rc<EngineCtx<B>>, auth: SessionIdentity, bypass_rls: bool) -> Self {
    Self::admitted(engine, auth, bypass_rls, Tso::ZERO)
  }

  pub(super) fn admitted(
    engine: Rc<EngineCtx<B>>,
    auth: SessionIdentity,
    bypass_rls: bool,
    admitted: Tso,
  ) -> Self {
    Self {
      session: EmbedSqlSession::admitted(engine, auth, admitted).with_bypass_rls(bypass_rls),
      _not_send: PhantomData,
    }
  }

  /// Authentication facts of the bound session.
  #[inline]
  pub const fn auth(&self) -> &SessionIdentity {
    self.session.auth()
  }

  /// Current transaction status.
  #[inline]
  pub fn txn_status(&self) -> TransactionStatus {
    self.session.txn_status()
  }

  /// Session-requested timeouts before policy resolution.
  #[inline]
  pub fn timeout_cfg(&self) -> TimeoutCfg {
    self.session.timeout_cfg()
  }

  /// Effective timeouts after the four policy layers.
  #[inline]
  pub fn effective_timeout(&self) -> EffectiveTimeout {
    self.session.effective_timeout()
  }

  /// Org currently selected.
  #[inline]
  pub const fn org_id(&self) -> OrgId {
    OrgId::new(self.session.auth().tenant_id.get())
  }

  /// Database currently selected.
  #[inline]
  pub const fn database_id(&self) -> DatabaseId {
    DatabaseId::new(self.session.auth().db_id.get())
  }

  /// Role currently selected.
  #[inline]
  pub const fn role_id(&self) -> RoleId {
    RoleId::new(self.session.auth().principal_id.get())
  }

  /// Notifications delivered to this session by `NOTIFY`.
  pub fn take_notification_li(&mut self) -> Vec<(String, String)> {
    self.session.take_notification_li()
  }

  /// Routes one key through the hash partition directory of `table`.
  ///
  /// Returns `None` when the table is not declaratively partitioned.
  pub fn partition_for(&self, table: &str, key: i64) -> Option<CoreResult<i64, String>> {
    self.session.partition_for(table, key)
  }

  /// Evaluates the row-security policies of `table` for the session role.
  pub fn rls_visible(
    &self,
    table: &str,
    cmd: RlsCmd,
    pred_li: &[(&str, bool)],
  ) -> Option<CoreResult<bool, String>> {
    self.session.rls_visible(table, cmd, pred_li)
  }

  /// Fires statement triggers of `event` and `timing` against this session.
  ///
  /// # Errors
  ///
  /// Returns the trigger-engine or routine failure.
  pub async fn fire_statement(
    &mut self,
    table_id: u64,
    meta: &anydb_catalog::TableMeta,
    event: anydb_trigger::Event,
    timing: anydb_trigger::Timing,
  ) -> CoreResult<u64, String> {
    let budget = self.session.budget_at(Instant::now());
    let abort = AbortSource::new();
    let token = abort.token();
    self
      .session
      .fire_statement(SessionStmtTriggerReq {
        table_id,
        meta,
        event,
        timing,
        budget,
        abort: &token,
      })
      .await
  }

  /// Executes one statement and owns its result.
  ///
  /// # Errors
  ///
  /// Returns the PostgreSQL diagnostic of the statement.
  pub async fn execute(&mut self, sql: &str) -> PgResult<QueryOutcome> {
    Box::pin(async move {
      let budget = self.session.budget_at(Instant::now());
      let abort = AbortSource::new();
      let token = abort.token();
      let out = self.session.execute_simple(sql, budget, &token).await?;
      match out.into_iter().next() {
        Some(ExecOutput::CopyOut(start)) => {
          let binary = start.binary;
          let mut row_li = Vec::new();
          let tag = loop {
            match self.session.next_copy_out(budget, &token).await? {
              CopyOutStep::Chunk(mut chunk) => {
                if !binary && chunk.last() == Some(&b'\n') {
                  chunk.pop();
                }
                row_li.push(vec![Some(chunk)]);
              }
              CopyOutStep::Done(tag) => break tag,
            }
          };
          Ok(QueryOutcome {
            col_li: vec![String::from("COPY")],
            row_li,
            tag,
            suspended: false,
          })
        }
        other => Ok(other.map_or_else(QueryOutcome::default, own_output)),
      }
    })
    .await
  }
}
