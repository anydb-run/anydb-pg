//! `07g2a`: type modifiers, catalog vector arrays and introspection built-ins.

use std::{error, fmt::Display, rc::Rc, str::from_utf8};

use anydb_base::{PgDiag, TimeoutBudget};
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
) -> Result<(), Box<dyn error::Error>> {
  session
    .execute_simple(sql, TimeoutBudget::empty(), &AbortSource::new().token())
    .await
    .map(|_| ())
    .map_err(diag)
}

async fn text_li(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  sql: &str,
) -> Result<Vec<String>, Box<dyn error::Error>> {
  let out = session
    .execute_simple(sql, TimeoutBudget::empty(), &AbortSource::new().token())
    .await
    .map_err(diag)?;
  let mut row_li = Vec::new();
  for item in out {
    let ExecOutput::RowSet(batch) = item else {
      continue;
    };
    for row in batch.row_li {
      row_li.push(
        row
          .iter()
          .map(|cell| {
            cell.as_deref().map_or_else(String::new, |raw| {
              from_utf8(raw).unwrap_or_default().to_owned()
            })
          })
          .collect::<Vec<_>>()
          .join("|"),
      );
    }
  }
  Ok(row_li)
}

async fn session_of(
  engine: &Rc<EngineCtx<ScopedMemKvStore>>,
) -> Result<EmbedSqlSession<ScopedMemKvStore>, Box<dyn error::Error>> {
  let (org, database, role) = engine
    .seed("acme", "acme_db", "alice", Default::default())
    .await
    .map_err(boxed)?;
  let auth = try_auth_lookup(org, database, role)
    .expect("auth lookup requires non-zero tenant and role ids")
    .identity
    .clone();
  Ok(EmbedSqlSession::new(Rc::clone(engine), auth))
}

#[test]
fn declared_type_modifiers_round_trip_through_introspection() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let mut s = session_of(&engine).await?;
    exec(
      &mut s,
      "CREATE TABLE t (
         a varchar(12),
         b char(3),
         c numeric(19,4),
         d timestamp(6) with time zone,
         e time(2),
         f bytea,
         g bit(8)[],
         h varchar(3)[]
       )",
    )
    .await?;
    assert_eq!(
      text_li(
        &mut s,
        "SELECT format_type(atttypid, atttypmod) FROM pg_attribute
         WHERE attrelid = (SELECT oid FROM pg_class WHERE relname = 't')
           AND attnum > 0 ORDER BY attnum",
      )
      .await?,
      vec![
        String::from("character varying(12)"),
        String::from("character(3)"),
        String::from("numeric(19,4)"),
        String::from("timestamp(6) with time zone"),
        String::from("time(2) without time zone"),
        String::from("bytea"),
        String::from("bit(8)[]"),
        String::from("character varying(3)[]"),
      ]
    );
    assert_eq!(
      text_li(
        &mut s,
        "SELECT column_name, character_maximum_length, numeric_precision,
                numeric_scale, datetime_precision
         FROM information_schema.columns WHERE table_name = 't'
         ORDER BY ordinal_position",
      )
      .await?,
      vec![
        String::from("a|12|||"),
        String::from("b|3|||"),
        String::from("c||19|4|"),
        String::from("d||||6"),
        String::from("e||||2"),
        String::from("f||||"),
        String::from("g||||"),
        String::from("h||||"),
      ]
    );
    exec(
      &mut s,
      "ALTER TABLE t ALTER COLUMN a TYPE varchar(30);
       ALTER TABLE t ALTER COLUMN c TYPE numeric(10,2)",
    )
    .await?;
    assert_eq!(
      text_li(
        &mut s,
        "SELECT character_maximum_length, numeric_precision, numeric_scale
         FROM information_schema.columns
         WHERE table_name = 't' AND column_name IN ('a', 'c')
         ORDER BY column_name",
      )
      .await?,
      vec![String::from("30||"), String::from("|10|2")]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn unsigned_oid_comparisons_do_not_narrow() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let mut s = session_of(&engine).await?;
    exec(&mut s, "CREATE TABLE oid_t (a int)").await?;
    assert_eq!(
      text_li(
        &mut s,
        "SELECT 2147500321::oid > 0,
                (SELECT reltype > 0 FROM pg_class WHERE relname = 'oid_t')",
      )
      .await?,
      vec![String::from("t|t")]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn md5_matches_rfc1321() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let mut s = session_of(&engine).await?;
    assert_eq!(
      text_li(&mut s, "SELECT md5('abc'), md5('')").await?,
      vec![String::from(
        "900150983cd24fb0d6963f7d28e17f72|d41d8cd98f00b204e9800998ecf8427e"
      )]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn catalog_vectors_expand_in_target_lists() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let mut s = session_of(&engine).await?;
    exec(
      &mut s,
      "CREATE TABLE v (a int, b int, PRIMARY KEY (a, b));
       CREATE INDEX v_a_idx ON v (a)",
    )
    .await?;
    assert_eq!(
      text_li(&mut s, "SELECT generate_subscripts('1 2'::int2vector, 1)").await?,
      vec![String::from("0"), String::from("1")]
    );
    assert_eq!(
      text_li(
        &mut s,
        "SELECT generate_subscripts('{{1,2},{3,4}}'::int4[], 2)",
      )
      .await?,
      vec![String::from("1"), String::from("2")]
    );
    assert!(
      text_li(&mut s, "SELECT generate_subscripts(NULL::int4[], 1)")
        .await?
        .is_empty()
    );
    assert_eq!(
      text_li(
        &mut s,
        "SELECT unnest(indkey) FROM pg_index
         WHERE indexrelid = (SELECT oid FROM pg_class WHERE relname = 'v_a_idx')",
      )
      .await?,
      vec![String::from("1")]
    );
    assert_eq!(
      text_li(&mut s, "SELECT pg_catalog.generate_series(1, 3)").await?,
      vec![String::from("1"), String::from("2"), String::from("3")]
    );
    assert_eq!(
      text_li(
        &mut s,
        "SELECT pg_catalog.unnest(ARRAY(SELECT pg_catalog.generate_series(1, 3) AS n))"
      )
      .await?,
      vec![String::from("1"), String::from("2"), String::from("3")]
    );
    assert_eq!(
      text_li(
        &mut s,
        "SELECT pg_typeof(conkey)::text FROM pg_constraint
         WHERE conname = 'v_pkey'",
      )
      .await?,
      vec![String::from("int2[]")]
    );
    assert_eq!(
      text_li(
        &mut s,
        "SELECT unnest(conkey) FROM pg_constraint WHERE conname = 'v_pkey'",
      )
      .await?,
      vec![String::from("1"), String::from("2")]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
