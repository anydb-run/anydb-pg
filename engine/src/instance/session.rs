//! Embedded SQL session handle owned by one worker reactor.

use core::{marker::PhantomData, result::Result as CoreResult};
use std::{rc::Rc, time::Instant};

use anydb_base::{
  DatabaseId, Datum, EffectiveTimeout, Oid, OidMap, OrgId, RoleId, SqlType, TimeoutCfg, Tso,
};
use anydb_pg_proto::{
  BindReq, CopyOutStep, DecodeBuf, ExecOutput, FormatCode, PgResult, SqlSessionSpi,
  TransactionStatus, pg_error,
};
use anydb_plan::rls::Cmd as RlsCmd;
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::SessionIdentity;
use hio_sync::AbortSource;

use crate::{
  engine::EngineCtx,
  sql::{EmbedSqlSession, QueryOutcome, SessionStmtTriggerReq},
};

/// Structured parameter passed to [`SessionHandle::execute_params`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BindParam<'a> {
  /// PostgreSQL parameter type OID (`Oid::new(0)` lets the planner infer it).
  pub oid: Oid,
  /// Wire format of `val` (`true` for binary, `false` for text).
  pub binary: bool,
  /// Raw parameter bytes, or `None` for SQL `NULL`.
  pub val: Option<&'a [u8]>,
}

/// Owned result of one embedded statement carrying column type OIDs.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TypedQueryOutcome {
  /// Column names in result order.
  pub col_li: Vec<String>,
  /// Column PostgreSQL type OIDs in result order.
  pub col_oid_li: Vec<Oid>,
  /// Rows in record order; `None` is SQL `NULL`.
  pub row_li: Vec<Vec<Option<Vec<u8>>>>,
  /// Completion tag.
  pub tag: String,
  /// Whether a portal still holds unread rows.
  pub suspended: bool,
}

/// Decodes one PostgreSQL text-formatted `bytea` cell (`\x...` or escape syntax).
///
/// # Errors
///
/// Returns `22P02` when `raw` is not valid PostgreSQL `bytea` text.
pub fn decode_pg_bytea_text(raw: &[u8]) -> PgResult<Vec<u8>> {
  let mut buf = DecodeBuf::new();
  match buf
    .decode_text(SqlType::Bytea, raw)
    .map_err(|err| pg_error("22P02", err.to_string()))?
  {
    Datum::Bytea(bytes) => Ok(bytes.to_vec()),
    _ => Err(pg_error(
      "22P02",
      "unexpected non-bytea datum while decoding bytea",
    )),
  }
}

/// Builds one owned typed query outcome from a borrowed executor output.
pub fn own_typed_output(out: ExecOutput<'_>) -> TypedQueryOutcome {
  match out {
    ExecOutput::Command { cmd_tag } => TypedQueryOutcome {
      col_li: Vec::new(),
      col_oid_li: Vec::new(),
      row_li: Vec::new(),
      tag: cmd_tag.into_owned(),
      suspended: false,
    },
    ExecOutput::RowSet(batch) => TypedQueryOutcome {
      col_li: batch.col_li.iter().map(|col| col.name.to_owned()).collect(),
      col_oid_li: batch.col_li.iter().map(|col| col.type_oid).collect(),
      row_li: batch
        .row_li
        .iter()
        .map(|row| row.iter().map(|value| value.map(<[u8]>::to_vec)).collect())
        .collect(),
      tag: batch.cmd_tag.into_owned(),
      suspended: batch.suspended,
    },
    ExecOutput::CopyIn { .. } => TypedQueryOutcome {
      col_li: vec![String::from("COPY")],
      col_oid_li: vec![OidMap::oid(SqlType::Text)],
      row_li: Vec::new(),
      tag: String::from("COPY 0"),
      suspended: false,
    },
    ExecOutput::CopyOut(start) => TypedQueryOutcome {
      col_li: vec![String::from("COPY")],
      col_oid_li: vec![OidMap::oid(if start.binary {
        SqlType::Bytea
      } else {
        SqlType::Text
      })],
      row_li: Vec::new(),
      tag: String::from("COPY 0"),
      suspended: false,
    },
  }
}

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
pub struct SessionHandle<B: KvStore + Clone + 'static> {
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

  /// Locks this session into permanent read-only mode that SQL cannot disable.
  #[must_use]
  pub fn with_force_read_only(mut self, force_read_only: bool) -> Self {
    self.session.set_force_read_only(force_read_only);
    self
  }

  /// Updates the permanent host-enforced read-only lock on this session.
  #[inline]
  pub fn set_force_read_only(&mut self, force_read_only: bool) {
    self.session.set_force_read_only(force_read_only);
  }

  /// Whether this session is permanently locked read-only by its host.
  #[inline]
  #[must_use]
  pub const fn force_read_only(&self) -> bool {
    self.session.force_read_only()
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

  /// Executes one statement with structured parameter bindings and returns column OIDs.
  ///
  /// # Errors
  ///
  /// Returns the PostgreSQL diagnostic of preparing, binding, or executing the statement.
  pub async fn execute_params(
    &mut self,
    sql: &str,
    param_li: &[BindParam<'_>],
  ) -> PgResult<TypedQueryOutcome> {
    Box::pin(async move {
      let budget = self.session.budget_at(Instant::now());
      let abort = AbortSource::new();
      let token = abort.token();
      if param_li.is_empty() {
        let out = self.session.execute_simple(sql, budget, &token).await?;
        return match out.into_iter().last() {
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
            Ok(TypedQueryOutcome {
              col_li: vec![String::from("COPY")],
              col_oid_li: vec![OidMap::oid(if binary {
                SqlType::Bytea
              } else {
                SqlType::Text
              })],
              row_li,
              tag,
              suspended: false,
            })
          }
          other => Ok(other.map_or_else(TypedQueryOutcome::default, own_typed_output)),
        };
      }
      let param_oid_li: Vec<Oid> = param_li.iter().map(|p| p.oid).collect();
      let param_format_li: Vec<FormatCode> = param_li
        .iter()
        .map(|p| {
          if p.binary {
            FormatCode::Binary
          } else {
            FormatCode::Text
          }
        })
        .collect();
      let param_val_li: Vec<Option<&[u8]>> = param_li.iter().map(|p| p.val).collect();
      self
        .session
        .parse("", sql, &param_oid_li, budget, &token)
        .await?;
      let (required_cnt, desc_col_li, desc_oid_li) = match self.session.describe_stmt("").await {
        Ok(desc) => (
          desc.param_oid_li.len(),
          desc
            .field_li
            .iter()
            .map(|col| col.name.to_owned())
            .collect::<Vec<_>>(),
          desc
            .field_li
            .iter()
            .map(|col| col.type_oid)
            .collect::<Vec<_>>(),
        ),
        Err(err) => {
          let _ = self.session.close_stmt("").await;
          return Err(err);
        }
      };
      if param_li.len() != required_cnt {
        let _ = self.session.close_stmt("").await;
        return Err(pg_error(
          "08P01",
          format!(
            "bind message supplies {} parameters, but prepared statement requires {required_cnt}",
            param_li.len()
          ),
        ));
      }
      if let Err(err) = self
        .session
        .bind(BindReq {
          portal: "",
          stmt: "",
          param_format_li: &param_format_li,
          param_val_li: &param_val_li,
          result_format_li: &[],
        })
        .await
      {
        let _ = self.session.close_stmt("").await;
        return Err(err);
      }
      let out_res = match self.session.execute_portal("", 0, budget, &token).await {
        Ok(ExecOutput::CopyOut(start)) => {
          let binary = start.binary;
          let mut row_li = Vec::new();
          let mut copy_res = Ok(());
          let mut tag = String::new();
          loop {
            match self.session.next_copy_out(budget, &token).await {
              Ok(CopyOutStep::Chunk(mut chunk)) => {
                if !binary && chunk.last() == Some(&b'\n') {
                  chunk.pop();
                }
                row_li.push(vec![Some(chunk)]);
              }
              Ok(CopyOutStep::Done(done_tag)) => {
                tag = done_tag;
                break;
              }
              Err(err) => {
                copy_res = Err(err);
                break;
              }
            }
          }
          copy_res.map(|()| TypedQueryOutcome {
            col_li: vec![String::from("COPY")],
            col_oid_li: vec![OidMap::oid(if binary {
              SqlType::Bytea
            } else {
              SqlType::Text
            })],
            row_li,
            tag,
            suspended: false,
          })
        }
        Ok(other) => {
          let mut outcome = own_typed_output(other);
          if outcome.col_li.is_empty() && !desc_col_li.is_empty() {
            outcome.col_li = desc_col_li;
            outcome.col_oid_li = desc_oid_li;
          }
          Ok(outcome)
        }
        Err(err) => Err(err),
      };
      let _ = self.session.close_portal("").await;
      let _ = self.session.close_stmt("").await;
      out_res
    })
    .await
  }
}
