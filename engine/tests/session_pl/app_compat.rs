//! Generic compatibility fixes required by the Miniflux E2E adapter.
//!
//! One embedded instance is process-wide, so the whole suite shares one
//! session and runs its sections sequentially.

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

async fn exec(
  session: &mut SessionHandle<ScopedMemKvStore>,
  sql: &str,
) -> Result<QueryOutcome, Box<dyn error::Error>> {
  session.execute(sql).await.map_err(diag)
}

async fn exec_all(
  session: &mut SessionHandle<ScopedMemKvStore>,
  sql_li: &[&str],
) -> Result<(), Box<dyn error::Error>> {
  for sql in sql_li {
    exec(session, sql).await?;
  }
  Ok(())
}

async fn first_col(
  session: &mut SessionHandle<ScopedMemKvStore>,
  sql: &str,
) -> Result<Vec<String>, Box<dyn error::Error>> {
  let out = exec(session, sql).await?;
  Ok(
    out
      .row_li
      .iter()
      .filter_map(|row| row.first())
      .map(|cell| {
        cell.as_deref().map_or_else(String::new, |raw| {
          from_utf8(raw).unwrap_or_default().to_owned()
        })
      })
      .collect(),
  )
}

async fn scalar(
  session: &mut SessionHandle<ScopedMemKvStore>,
  sql: &str,
) -> Result<String, Box<dyn error::Error>> {
  let out = exec(session, sql).await?;
  Ok(
    out
      .row_li
      .first()
      .and_then(|row| row.first())
      .and_then(|cell| cell.as_deref())
      .map_or_else(String::new, |raw| {
        from_utf8(raw).unwrap_or_default().to_owned()
      }),
  )
}

#[test]
fn miniflux_compat_suite() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    // ALTER TABLE ... RENAME TO followed by ADD COLUMN ... DEFAULT.
    exec_all(
      &mut session,
      &[
        "CREATE TABLE app_rename (id int8, label text)",
        "ALTER TABLE app_rename RENAME TO app_rename2",
        "ALTER TABLE app_rename2 ADD COLUMN extra text NOT NULL DEFAULT 'x'",
      ],
    )
    .await?;
    assert_eq!(
      scalar(
        &mut session,
        "INSERT INTO app_rename2 (id, label) VALUES (1, 'a') RETURNING extra",
      )
      .await?,
      "x"
    );

    // RENAME [COLUMN] old TO new and ALTER COLUMN SET DEFAULT / SET NOT NULL.
    exec_all(
      &mut session,
      &[
        "CREATE TABLE app_column (id int8, old_name text DEFAULT 'a')",
        "INSERT INTO app_column (id) VALUES (1)",
        "ALTER TABLE app_column RENAME old_name TO new_name",
        "ALTER TABLE app_column ALTER COLUMN new_name SET DEFAULT 'b'",
        "ALTER TABLE app_column ALTER COLUMN new_name SET NOT NULL",
      ],
    )
    .await?;
    assert_eq!(
      scalar(&mut session, "SELECT new_name FROM app_column WHERE id = 1").await?,
      "a"
    );
    assert_eq!(
      scalar(
        &mut session,
        "INSERT INTO app_column (id) VALUES (2) RETURNING new_name",
      )
      .await?,
      "b"
    );

    // A numeric column default must be stored with the column type.
    exec_all(
      &mut session,
      &[
        "CREATE TABLE app_numeric (id int8, amount numeric DEFAULT 1)",
        "INSERT INTO app_numeric (id) VALUES (1)",
      ],
    )
    .await?;
    assert_eq!(
      scalar(
        &mut session,
        "SELECT amount::text FROM app_numeric WHERE id = 1"
      )
      .await?,
      "1"
    );

    // `substring(text FOR count)` and `extract(epoch FROM interval)`.
    assert_eq!(
      scalar(&mut session, "SELECT substring('abcdef' for 3)").await?,
      "abc"
    );
    assert_eq!(
      scalar(
        &mut session,
        "SELECT (extract(epoch from now() - now()) = 0)::text",
      )
      .await?,
      "true"
    );

    // `encode`, `sha256` and `convert_to`/`convert_from`.
    assert_eq!(
      scalar(
        &mut session,
        "SELECT encode(sha256(convert_to('abc', 'UTF8')), 'hex')",
      )
      .await?,
      "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    );
    assert_eq!(
      scalar(
        &mut session,
        "SELECT convert_from(convert_to('中文', 'UTF8'), 'UTF8')",
      )
      .await?,
      "中文"
    );
    assert_eq!(
      scalar(
        &mut session,
        "SELECT encode(decode('00ff', 'hex'), 'base64')"
      )
      .await?,
      "AP8="
    );

    // SQL cursors opened with DECLARE and consumed with FETCH.
    exec_all(
      &mut session,
      &[
        "CREATE TABLE app_cursor (id int8)",
        "INSERT INTO app_cursor VALUES (1), (2), (3)",
        "BEGIN",
        "DECLARE app_cur CURSOR FOR SELECT id FROM app_cursor ORDER BY id",
      ],
    )
    .await?;
    assert_eq!(scalar(&mut session, "FETCH NEXT FROM app_cur").await?, "1");
    assert_eq!(scalar(&mut session, "FETCH NEXT FROM app_cur").await?, "2");
    exec_all(&mut session, &["CLOSE app_cur", "COMMIT"]).await?;

    // Data-modifying CTEs feeding INSERT ... SELECT and a counting SELECT.
    exec_all(
      &mut session,
      &[
        "CREATE TABLE app_cte_src (id int8 primary key, label text, keep bool)",
        "CREATE TABLE app_cte_dst (id int8 primary key, label text)",
        "INSERT INTO app_cte_src VALUES (1, 'one', false), (2, 'two', true), (3, 'three', false)",
      ],
    )
    .await?;
    exec(
      &mut session,
      "WITH moved AS (DELETE FROM app_cte_src WHERE keep IS FALSE RETURNING id, label) \
       INSERT INTO app_cte_dst (id, label) SELECT id, label FROM moved ON CONFLICT (id) DO NOTHING",
    )
    .await?;
    assert_eq!(
      scalar(&mut session, "SELECT count(*) FROM app_cte_dst").await?,
      "2"
    );
    assert_eq!(
      scalar(
        &mut session,
        "WITH updated AS (UPDATE app_cte_dst SET label = upper(label) RETURNING id) \
         SELECT count(*) FROM updated",
      )
      .await?,
      "2"
    );

    // `USING` after `ALTER COLUMN ... TYPE` is case-insensitive, and the
    // trailing expression must not be folded into the target type. Each
    // expression names a different scalar type than the `text` target, so a
    // case-sensitive split would misclassify the column.
    exec_all(
      &mut session,
      &[
        "CREATE TABLE app_using (id int8, label text)",
        "ALTER TABLE app_using ALTER COLUMN id TYPE text USING (id::bigint)::text",
        "ALTER TABLE app_using ALTER COLUMN label SET DATA TYPE text USING (label::int4)::text",
      ],
    )
    .await?;
    for column in ["id", "label"] {
      let sql = format!(
        "SELECT data_type FROM information_schema.columns \
         WHERE table_name = 'app_using' AND column_name = '{column}'"
      );
      assert_eq!(scalar(&mut session, &sql).await?, "text");
    }
    exec(
      &mut session,
      "ALTER TABLE app_using ALTER COLUMN id SET DATA TYPE text Using (id::int8)::text",
    )
    .await?;
    assert_eq!(
      scalar(
        &mut session,
        "SELECT data_type FROM information_schema.columns \
         WHERE table_name = 'app_using' AND column_name = 'id'",
      )
      .await?,
      "text"
    );

    // PostgreSQL 19 `extract(hour from interval)` keeps the hour carry.
    for (sql, want) in [
      (
        "SELECT (extract(hour from interval '2 days 03:00:00') = 3)::text",
        "true",
      ),
      (
        "SELECT (extract(hour from interval '27 hours') = 27)::text",
        "true",
      ),
      (
        "SELECT (extract(hour from timestamp '2026-01-03 03:00:00' \
         - timestamp '2026-01-01 00:00:00') = 3)::text",
        "true",
      ),
    ] {
      assert_eq!(scalar(&mut session, sql).await?, want);
    }

    // `now()` is fixed for every row of one statement.
    exec_all(
      &mut session,
      &[
        "CREATE TABLE app_now (id int8)",
        "INSERT INTO app_now VALUES (1), (2), (3), (4)",
      ],
    )
    .await?;
    assert_eq!(
      scalar(
        &mut session,
        "SELECT count(DISTINCT ts) FROM (SELECT now() AS ts FROM app_now) t",
      )
      .await?,
      "1"
    );

    // Multi-row `INSERT`/`UPDATE ... RETURNING now()` reuses one timestamp.
    exec_all(
      &mut session,
      &[
        "CREATE TABLE app_now_multi (id int8)",
        "INSERT INTO app_now_multi (id) VALUES (1), (2), (3)",
      ],
    )
    .await?;
    for sql in [
      "INSERT INTO app_now_multi (id) VALUES (4), (5), (6) RETURNING now()",
      "UPDATE app_now_multi SET id = id + 10 WHERE id <= 3 RETURNING now()",
    ] {
      let ts_li = first_col(&mut session, sql).await?;
      assert_eq!(ts_li.len(), 3);
      assert!(ts_li.iter().all(|ts| ts == &ts_li[0]));
    }
    for sql in [
      "WITH ins AS (INSERT INTO app_now_multi (id) VALUES (7), (8), (9) \
       RETURNING now() AS ts) SELECT count(DISTINCT ts) FROM ins",
      "WITH upd AS (UPDATE app_now_multi SET id = id + 100 \
       RETURNING now() AS ts) SELECT count(DISTINCT ts) FROM upd",
    ] {
      assert_eq!(scalar(&mut session, sql).await?, "1");
    }

    // `TYPE ... USING` accepts newlines, tabs and a directly adjacent `(`,
    // and never folds the conversion expression into the target type.
    exec_all(
      &mut session,
      &[
        "CREATE TABLE app_using_ws (id int8, val text, col_using text)",
        "ALTER TABLE app_using_ws ALTER COLUMN val TYPE text\nUSING(val::bigint)::text",
        "ALTER TABLE app_using_ws ALTER COLUMN id TYPE text\tUSING (id::bigint)::text",
        "ALTER TABLE app_using_ws ALTER COLUMN col_using SET DATA TYPE varchar(32) USING (col_using::int4)::text",
      ],
    )
    .await?;
    for (column, want) in [("id", "text"), ("val", "text"), ("col_using", "character varying")] {
      let sql = format!(
        "SELECT data_type FROM information_schema.columns \
         WHERE table_name = 'app_using_ws' AND column_name = '{column}'"
      );
      assert_eq!(scalar(&mut session, &sql).await?, want);
    }

    // A multi-row `INSERT` evaluates `DEFAULT now()` once for the statement.
    exec_all(
      &mut session,
      &[
        "CREATE TABLE app_now_default (id int8, ts timestamptz DEFAULT now())",
      ],
    )
    .await?;
    let default_ts_li = first_col(
      &mut session,
      "INSERT INTO app_now_default (id) VALUES (1), (2), (3) RETURNING ts",
    )
    .await?;
    assert_eq!(default_ts_li.len(), 3);
    assert!(default_ts_li.iter().all(|ts| ts == &default_ts_li[0]));
    assert_eq!(
      scalar(&mut session, "SELECT count(DISTINCT ts) FROM app_now_default").await?,
      "1"
    );

    // `ON CONFLICT ... DO UPDATE SET ts = now()` reuses one timestamp.
    exec_all(
      &mut session,
      &[
        "CREATE TABLE app_now_conflict (id int8 primary key, ts timestamptz)",
        "INSERT INTO app_now_conflict VALUES \
         (1, '2000-01-01 00:00:00+00'::timestamptz), \
         (2, '2000-01-01 00:00:00+00'::timestamptz)",
      ],
    )
    .await?;
    let conflict_ts_li = first_col(
      &mut session,
      "INSERT INTO app_now_conflict (id) VALUES (1), (2) \
       ON CONFLICT (id) DO UPDATE SET ts = now() RETURNING ts",
    )
    .await?;
    assert_eq!(conflict_ts_li.len(), 2);
    assert!(conflict_ts_li.iter().all(|ts| ts == &conflict_ts_li[0]));
    assert_eq!(
      scalar(
        &mut session,
        "SELECT count(DISTINCT ts) FROM app_now_conflict"
      )
      .await?,
      "1"
    );

    // `MERGE` update and insert branches share the statement timestamp.
    exec_all(
      &mut session,
      &[
        "CREATE TABLE app_now_merge_src (id int8, ts timestamptz)",
        "CREATE TABLE app_now_merge_dst (id int8 primary key, ts timestamptz)",
        "INSERT INTO app_now_merge_dst VALUES (1, '2000-01-01 00:00:00+00'::timestamptz)",
        "INSERT INTO app_now_merge_src VALUES (1, now()), (2, now())",
      ],
    )
    .await?;
    exec(
      &mut session,
      "MERGE INTO app_now_merge_dst AS tgt USING app_now_merge_src AS src \
       ON tgt.id = src.id \
       WHEN MATCHED THEN UPDATE SET ts = now() \
       WHEN NOT MATCHED THEN INSERT (id, ts) VALUES (src.id, now())",
    )
    .await?;
    assert_eq!(
      scalar(
        &mut session,
        "SELECT count(DISTINCT ts) FROM app_now_merge_dst"
      )
      .await?,
      "1"
    );

    // Statement time stays consistent between scan bounds and residual
    // predicates: the row written earlier in the same statement is exactly
    // `now()`, so a `>= now()` primary-key range must keep it.
    exec_all(
      &mut session,
      &["CREATE TABLE app_now_pk (ts timestamptz primary key)"],
    )
    .await?;
    assert_eq!(
      scalar(
        &mut session,
        "WITH ins AS (INSERT INTO app_now_pk (ts) VALUES (now()) RETURNING ts) \
         SELECT count(*) FROM app_now_pk WHERE ts >= now()",
      )
      .await?,
      "1"
    );

    // SQL and PL/pgSQL routines returning `now()` observe the caller's
    // statement timestamp across every row of one query.
    exec_all(
      &mut session,
      &[
        "CREATE TABLE app_now_rows (id int8)",
        "INSERT INTO app_now_rows VALUES (1), (2), (3)",
        "CREATE FUNCTION app_now_sql() RETURNS timestamptz LANGUAGE sql AS 'SELECT now()'",
        "CREATE FUNCTION app_now_pl() RETURNS text LANGUAGE plpgsql AS \
         $$ DECLARE same text; BEGIN \
              SELECT (min(now()) = max(now()))::text INTO same FROM app_now_rows; \
              RETURN same; END; $$",
      ],
    )
    .await?;
    for (sql, want) in [
      ("SELECT count(DISTINCT app_now_sql()) FROM app_now_rows", "1"),
      ("SELECT app_now_pl()", "true"),
      (
        "SELECT count(DISTINCT (SELECT app_now_sql())) FROM app_now_rows",
        "1",
      ),
    ] {
      assert_eq!(scalar(&mut session, sql).await?, want);
    }

    Ok(())
  }))
}
