//! Multi-schema namespaces, `search_path` switching and user-defined enum types.

use std::{error, str::from_utf8};

use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{QueryOutcome, SessionHandle};
use anydb_pg_engine::AnyDbConfig;
use hio::MockRuntime;

use crate::support;

type TestResult = Result<(), Box<dyn error::Error>>;

fn diag(error: Box<anydb_base::PgDiag>) -> Box<dyn error::Error> {
  format!("{} ({})", error.message, error.sqlstate).into()
}

async fn session() -> Result<SessionHandle<ScopedMemKvStore>, Box<dyn error::Error>> {
  let instance = support::new_instance(AnyDbConfig::default()).await?;
  Ok(instance.session()?)
}

async fn exec(
  session: &mut SessionHandle<ScopedMemKvStore>,
  sql: &str,
) -> Result<QueryOutcome, Box<dyn error::Error>> {
  session.execute(sql).await.map_err(diag)
}

async fn row_text_li(
  session: &mut SessionHandle<ScopedMemKvStore>,
  sql: &str,
) -> Result<Vec<String>, Box<dyn error::Error>> {
  let out = exec(session, sql).await?;
  Ok(
    out
      .row_li
      .iter()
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

async fn expect_error(
  session: &mut SessionHandle<ScopedMemKvStore>,
  sql: &str,
  sqlstate: &str,
) -> Result<(), Box<dyn error::Error>> {
  match session.execute(sql).await {
    Ok(_) => Err(format!("expected {sqlstate} from {sql}").into()),
    Err(err) if err.sqlstate == sqlstate => Ok(()),
    Err(err) => Err(
      format!(
        "expected {sqlstate}, got {} ({})",
        err.message, err.sqlstate
      )
      .into(),
    ),
  }
}

#[test]
fn search_path_selects_between_same_named_tables() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut session = session().await?;
    exec(&mut session, "CREATE SCHEMA app").await?;
    exec(
      &mut session,
      "CREATE TABLE public.items (id int8, tag text)",
    )
    .await?;
    exec(&mut session, "CREATE TABLE app.items (id int8, tag text)").await?;
    exec(
      &mut session,
      "INSERT INTO public.items (id, tag) VALUES (1, 'public')",
    )
    .await?;
    exec(
      &mut session,
      "INSERT INTO app.items (id, tag) VALUES (2, 'app')",
    )
    .await?;

    exec(&mut session, "SET search_path TO app, public").await?;
    assert_eq!(
      row_text_li(&mut session, "SELECT tag FROM items").await?,
      vec![String::from("app")]
    );
    assert_eq!(
      row_text_li(&mut session, "SELECT current_schemas(false)").await?,
      vec![String::from("{app,public}")]
    );
    assert_eq!(
      row_text_li(
        &mut session,
        "SELECT nspname FROM pg_catalog.pg_namespace ORDER BY nspname",
      )
      .await?,
      vec![
        String::from("anydb"),
        String::from("app"),
        String::from("cron"),
        String::from("information_schema"),
        String::from("pg_catalog"),
        String::from("public"),
      ]
    );
    assert_eq!(
      row_text_li(
        &mut session,
        "SELECT schema_name FROM information_schema.schemata ORDER BY schema_name",
      )
      .await?,
      vec![
        String::from("anydb"),
        String::from("app"),
        String::from("cron"),
        String::from("information_schema"),
        String::from("pg_catalog"),
        String::from("public"),
      ]
    );
    exec(&mut session, "SET search_path = public").await?;
    assert_eq!(
      row_text_li(&mut session, "SELECT tag FROM items").await?,
      vec![String::from("public")]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn schema_ddl_moves_tables_and_drops_with_restrict_or_cascade() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut session = session().await?;
    exec(&mut session, "CREATE SCHEMA landing").await?;
    exec(&mut session, "CREATE TABLE app_items (id int8)").await?;
    exec(&mut session, "ALTER TABLE app_items SET SCHEMA landing").await?;
    exec(&mut session, "SET search_path TO landing").await?;
    exec(&mut session, "INSERT INTO app_items (id) VALUES (7)").await?;
    assert_eq!(
      row_text_li(&mut session, "SELECT id FROM app_items").await?,
      vec![String::from("7")]
    );

    expect_error(&mut session, "DROP SCHEMA landing RESTRICT", "2BP01").await?;
    exec(&mut session, "DROP SCHEMA landing CASCADE").await?;
    exec(&mut session, "SET search_path TO public").await?;
    expect_error(&mut session, "SELECT id FROM app_items", "42P01").await?;

    expect_error(&mut session, "CREATE SCHEMA pg_reserved", "42939").await?;
    exec(&mut session, "CREATE SCHEMA app").await?;
    expect_error(&mut session, "CREATE SCHEMA app", "42P06").await?;
    exec(&mut session, "CREATE SCHEMA IF NOT EXISTS app").await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn enum_lifecycle_validates_labels_and_catalog_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut session = session().await?;
    exec(&mut session, "CREATE TYPE mood AS ENUM ('sad', 'ok')").await?;
    exec(&mut session, "CREATE TABLE feeling (id int8, m mood)").await?;
    exec(&mut session, "INSERT INTO feeling (id, m) VALUES (1, 'ok')").await?;
    expect_error(
      &mut session,
      "INSERT INTO feeling (id, m) VALUES (2, 'angry')",
      "22P02",
    )
    .await?;

    exec(&mut session, "ALTER TYPE mood ADD VALUE 'happy'").await?;
    exec(&mut session, "ALTER TYPE mood ADD VALUE 'meh' BEFORE 'ok'").await?;
    exec(&mut session, "ALTER TYPE mood RENAME VALUE 'sad' TO 'blue'").await?;
    exec(
      &mut session,
      "INSERT INTO feeling (id, m) VALUES (3, 'blue')",
    )
    .await?;
    expect_error(
      &mut session,
      "INSERT INTO feeling (id, m) VALUES (4, 'sad')",
      "22P02",
    )
    .await?;

    assert_eq!(
      row_text_li(
        &mut session,
        "SELECT enumlabel FROM pg_catalog.pg_enum ORDER BY enumsortorder",
      )
      .await?,
      vec![
        String::from("blue"),
        String::from("meh"),
        String::from("ok"),
        String::from("happy"),
      ]
    );
    assert_eq!(
      row_text_li(
        &mut session,
        "SELECT typname FROM pg_catalog.pg_type WHERE typname = 'mood'",
      )
      .await?,
      vec![String::from("mood")]
    );

    let table_oid = row_text_li(
      &mut session,
      "SELECT oid FROM pg_catalog.pg_class WHERE relname = 'feeling'",
    )
    .await?;
    assert_eq!(table_oid.len(), 1);
    let joined = row_text_li(
      &mut session,
      &format!(
        "SELECT t.typname FROM pg_catalog.pg_attribute a \
         JOIN pg_catalog.pg_type t ON a.atttypid = t.oid \
         WHERE a.attname = 'm' AND a.attrelid = {}",
        table_oid[0]
      ),
    )
    .await?;
    assert_eq!(joined, vec![String::from("mood")]);

    expect_error(&mut session, "DROP TYPE mood RESTRICT", "2BP01").await?;
    exec(&mut session, "DROP TYPE mood CASCADE").await?;
    exec(&mut session, "SET search_path TO public").await?;
    exec(&mut session, "DROP TABLE feeling").await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
