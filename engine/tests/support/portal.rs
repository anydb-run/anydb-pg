use std::{error, fmt::Display, rc::Rc, str::from_utf8};

use anydb_base::{PgDiag, TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{EmbedSqlSession, EngineCtx, auth::try_auth_lookup};
use anydb_pg_proto::{BindReq, ExecOutput, SqlSessionSpi};
use hio_sync::AbortSource;

pub(super) fn diag(error: Box<PgDiag>) -> Box<dyn error::Error> {
  format!("{} ({})", error.message, error.sqlstate).into()
}

fn boxed(error: impl Display) -> Box<dyn error::Error> {
  error.to_string().into()
}

pub(super) async fn exec(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  sql: &str,
) -> Result<String, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let out = session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(diag)?;
  let mut tag = String::new();
  for item in out {
    match item {
      ExecOutput::Command { cmd_tag } => tag = cmd_tag.to_string(),
      ExecOutput::RowSet(batch) => tag = batch.cmd_tag.to_string(),
      _ => {}
    }
  }
  Ok(tag)
}

pub(super) async fn query(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  sql: &str,
) -> Result<Vec<Vec<Option<Vec<u8>>>>, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let out = session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(diag)?;
  let mut row_li = Vec::new();
  for item in out {
    if let ExecOutput::RowSet(batch) = item {
      for row in batch.row_li {
        row_li.push(
          row
            .iter()
            .map(|cell| cell.as_ref().map(|raw| raw.to_vec()))
            .collect(),
        );
      }
    }
  }
  Ok(row_li)
}

pub(super) async fn text_li(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  sql: &str,
) -> Result<Vec<String>, Box<dyn error::Error>> {
  Ok(
    query(session, sql)
      .await?
      .into_iter()
      .map(|row| {
        row
          .first()
          .and_then(|cell| cell.as_deref())
          .map_or_else(String::new, |raw| {
            from_utf8(raw).unwrap_or_default().to_owned()
          })
      })
      .collect(),
  )
}

pub(super) async fn row_text_li(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  sql: &str,
) -> Result<Vec<Vec<String>>, Box<dyn error::Error>> {
  Ok(
    query(session, sql)
      .await?
      .into_iter()
      .map(|row| {
        row
          .into_iter()
          .map(|cell| {
            cell.map_or_else(String::new, |raw| {
              from_utf8(&raw).unwrap_or_default().to_owned()
            })
          })
          .collect()
      })
      .collect(),
  )
}

pub(super) async fn expect_sqlstate(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  sql: &str,
  sqlstate: &str,
) -> Result<(), Box<dyn error::Error>> {
  match session
    .execute_simple(sql, TimeoutBudget::empty(), &AbortSource::new().token())
    .await
  {
    Ok(_) => Err(format!("expected {sqlstate} from {sql}").into()),
    Err(error) if error.sqlstate == sqlstate => Ok(()),
    Err(error) => Err(
      format!(
        "expected {sqlstate}, got {} ({})",
        error.message, error.sqlstate
      )
      .into(),
    ),
  }
}

pub(super) async fn superuser_session(
  engine: &Rc<EngineCtx<ScopedMemKvStore>>,
) -> Result<EmbedSqlSession<ScopedMemKvStore>, Box<dyn error::Error>> {
  let (org, database, role) = engine
    .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
    .await
    .map_err(boxed)?;
  let auth = try_auth_lookup(org, database, role)
    .expect("auth lookup requires non-zero tenant and role ids")
    .identity
    .clone();
  Ok(EmbedSqlSession::new(Rc::clone(engine), auth))
}

pub(super) async fn portal_tag(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  name: &str,
  sql: &str,
) -> Result<String, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let token = abort.token();
  session
    .parse(name, sql, &[], TimeoutBudget::empty(), &token)
    .await
    .map_err(diag)?;
  session
    .bind(BindReq {
      portal: name,
      stmt: name,
      param_format_li: &[],
      param_val_li: &[],
      result_format_li: &[],
    })
    .await
    .map_err(diag)?;
  let out = session
    .execute_portal(name, 0, TimeoutBudget::empty(), &token)
    .await
    .map_err(|error| boxed(format!("portal {name} ({sql}): {}", error.message)))?;
  Ok(match out {
    ExecOutput::Command { cmd_tag } => cmd_tag.to_string(),
    ExecOutput::RowSet(batch) => batch.cmd_tag.to_string(),
    other => format!("{other:?}"),
  })
}
