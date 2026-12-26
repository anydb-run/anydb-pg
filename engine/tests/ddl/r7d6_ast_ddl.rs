//! Regression coverage for card `r7d6`: structured parser AST consumption for
//! partitions, ownership, default privileges, sequence options, operator class
//! names and grammar-positioned `session_user`.

use std::{error, fmt::Display, rc::Rc, str::from_utf8};

use anydb_base::{PgDiag, TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, auth::try_auth_lookup};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use hio::MockRuntime;
use hio_sync::AbortSource;

use crate::support;

type TestResult = Result<(), Box<dyn error::Error>>;

fn diag(error: Box<PgDiag>) -> Box<dyn error::Error> {
  format!("{} ({})", error.message, error.sqlstate).into()
}

fn boxed(error: impl Display) -> Box<dyn error::Error> {
  error.to_string().into()
}

async fn exec(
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

async fn query_text(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  sql: &str,
) -> Result<(Vec<String>, Vec<Vec<String>>), Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let out = session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(diag)?;
  for item in out {
    if let ExecOutput::RowSet(batch) = item {
      let name_li = batch.col_li.iter().map(|col| col.name.to_owned()).collect();
      let row_li = batch
        .row_li
        .iter()
        .map(|row| {
          row
            .iter()
            .map(|cell| {
              cell.map_or_else(String::new, |raw| {
                from_utf8(raw).unwrap_or_default().to_owned()
              })
            })
            .collect()
        })
        .collect();
      return Ok((name_li, row_li));
    }
  }
  Err(format!("expected a row set from {sql}").into())
}

async fn text_li(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  sql: &str,
) -> Result<Vec<String>, Box<dyn error::Error>> {
  Ok(
    query_text(session, sql)
      .await?
      .1
      .into_iter()
      .map(|row| row.into_iter().next().unwrap_or_default())
      .collect(),
  )
}

async fn expect_sqlstate(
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

async fn superuser_session(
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

#[test]
fn partition_list_bound_and_quoted_detach() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let mut session = superuser_session(&engine).await?;
    exec(&mut session, "CREATE SCHEMA s1").await?;
    exec(
      &mut session,
      "CREATE TABLE p_list (k text, v int) PARTITION BY LIST (k)",
    )
    .await?;
    exec(
      &mut session,
      "CREATE TABLE s1.\"p 1\" PARTITION OF p_list FOR VALUES IN ('a,b', 'TOMORROW')",
    )
    .await?;
    exec(
      &mut session,
      "INSERT INTO p_list VALUES ('a,b', 1), ('TOMORROW', 2)",
    )
    .await?;
    assert_eq!(
      text_li(&mut session, "SELECT v FROM p_list ORDER BY v").await?,
      vec![String::from("1"), String::from("2")]
    );
    exec(
      &mut session,
      "ALTER TABLE p_list DETACH PARTITION s1.\"p 1\";",
    )
    .await?;
    assert_eq!(
      text_li(&mut session, "SELECT count(*) FROM s1.\"p 1\"").await?,
      vec![String::from("2")]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn owner_default_privileges_and_sequence_options_accept_whitespace() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let mut session = superuser_session(&engine).await?;
    exec(&mut session, "CREATE ROLE bob").await?;
    exec(&mut session, "CREATE TABLE owner_t (id int)").await?;
    exec(
      &mut session,
      "CREATE FUNCTION public.owner_fn() RETURNS int LANGUAGE sql AS $$ SELECT 1 $$",
    )
    .await?;
    exec(
      &mut session,
      "/* c */
       ALTER
       FUNCTION public.owner_fn()
       OWNER
       TO bob;",
    )
    .await?;
    exec(
      &mut session,
      "ALTER
       TABLE owner_t
       OWNER
       TO
       bob",
    )
    .await?;
    exec(&mut session, "CREATE SEQUENCE seq_opt").await?;
    exec(&mut session, "CREATE TABLE seq_owner_t (id int)").await?;
    exec(
      &mut session,
      "ALTER SEQUENCE seq_opt
       INCREMENT
       BY
       2
       MINVALUE
       1
       RESTART
       WITH
       10",
    )
    .await?;
    exec(
      &mut session,
      "ALTER SEQUENCE seq_opt
       OWNED
       BY
       seq_owner_t.id",
    )
    .await?;
    let (_, seq_row_li) = query_text(
      &mut session,
      "SELECT seqincrement, seqmin FROM pg_sequence WHERE seqrelid = 'seq_opt'::regclass",
    )
    .await?;
    assert_eq!(seq_row_li, vec![vec![String::from("2"), String::from("1")]]);
    assert_eq!(
      text_li(&mut session, "SELECT nextval('seq_opt')").await?,
      vec![String::from("10")]
    );
    exec(
      &mut session,
      "ALTER DEFAULT PRIVILEGES
       FOR ROLE bob
       IN SCHEMA public
       GRANT SELECT
       ON TABLES
       TO PUBLIC",
    )
    .await?;
    exec(
      &mut session,
      "ALTER DEFAULT PRIVILEGES
       FOR ROLE bob
       IN SCHEMA public
       REVOKE SELECT
       ON TABLES
       FROM PUBLIC",
    )
    .await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn operator_class_resolves_the_qualified_schema() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let mut session = superuser_session(&engine).await?;
    expect_sqlstate(
      &mut session,
      "CREATE OPERATOR CLASS ghost_schema.ops FOR TYPE int USING btree AS STORAGE int",
      "3F000",
    )
    .await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn session_user_keyword_column_reference_and_alias() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let mut session = superuser_session(&engine).await?;
    exec(&mut session, "CREATE TABLE t (session_user text)").await?;
    exec(&mut session, "INSERT INTO t VALUES ('column-value')").await?;

    let (name_li, row_li) = query_text(&mut session, "SELECT session_user").await?;
    assert_eq!(name_li, vec![String::from("session_user")]);
    assert_eq!(row_li, vec![vec![String::from("alice")]]);

    let (name_li, row_li) = query_text(&mut session, "SELECT t.session_user FROM t").await?;
    assert_eq!(name_li, vec![String::from("session_user")]);
    assert_eq!(row_li, vec![vec![String::from("column-value")]]);

    let (name_li, row_li) = query_text(&mut session, "SELECT session_user FROM t").await?;
    assert_eq!(name_li, vec![String::from("session_user")]);
    assert_eq!(row_li, vec![vec![String::from("alice")]]);

    let (name_li, row_li) = query_text(
      &mut session,
      "SELECT t.session_user FROM (SELECT 1 AS session_user) t",
    )
    .await?;
    assert_eq!(name_li, vec![String::from("session_user")]);
    assert_eq!(row_li, vec![vec![String::from("1")]]);

    let (name_li, row_li) = query_text(&mut session, "SELECT 1 AS session_user").await?;
    assert_eq!(name_li, vec![String::from("session_user")]);
    assert_eq!(row_li, vec![vec![String::from("1")]]);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
