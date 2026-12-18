//! pgAdmin 4 introspection queries that the live GUI suite depends on.

use std::str::from_utf8;

use hio::MockRuntime;
use session::{new_session, sql};

use crate::session;

type TestResult = Result<(), String>;
type RawRow = Vec<Option<Vec<u8>>>;

fn cell_li(row: &RawRow) -> Vec<Option<String>> {
  row
    .iter()
    .map(|cell| {
      cell
        .as_deref()
        .map(|raw| String::from_utf8_lossy(raw).into_owned())
    })
    .collect()
}

fn scalar(row_li: &[RawRow], index: usize) -> Option<String> {
  row_li
    .first()
    .and_then(|row| row.get(index))
    .and_then(|cell| cell.as_deref())
    .map(|raw| from_utf8(raw).unwrap_or_default().to_owned())
}

#[test]
fn pgadmin_introspection_queries_work_end_to_end() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let (_instance, mut session) = new_session().await?;

    sql(
      session
        .execute(
          "CREATE TABLE admin_item (id bigint PRIMARY KEY, label text, \
           qty integer DEFAULT 7, \
           created timestamptz DEFAULT '2024-01-01 00:00:00+00')",
        )
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO admin_item (id, label) VALUES (1, 'a'), (2, 'b')")
        .await,
    )?;

    // `ARRAY(SELECT ...)` and the quantified forms pgAdmin builds for role
    // membership and catalog filters.
    let array = sql(
      session
        .execute("SELECT ARRAY(SELECT id FROM admin_item ORDER BY id)")
        .await,
    )?;
    assert_eq!(scalar(&array.row_li, 0).as_deref(), Some("{1,2}"));
    let any = sql(
      session
        .execute("SELECT 2 = ANY(ARRAY(SELECT id FROM admin_item))")
        .await,
    )?;
    assert_eq!(scalar(&any.row_li, 0).as_deref(), Some("t"));
    let all = sql(
      session
        .execute("SELECT 9 <> ALL(ARRAY(SELECT id FROM admin_item))")
        .await,
    )?;
    assert_eq!(scalar(&all.row_li, 0).as_deref(), Some("t"));
    let literal = sql(session.execute("SELECT 1 = ANY('{1,3}') AS hit").await)?;
    assert_eq!(scalar(&literal.row_li, 0).as_deref(), Some("t"));
    let hex = sql(
      session
        .execute("SELECT to_hex(255::bigint), lpad(to_hex(255::bigint), 4, '0')")
        .await,
    )?;
    assert_eq!(
      cell_li(&hex.row_li[0]),
      vec![Some(String::from("ff")), Some(String::from("00ff"))]
    );
    let decoded = sql(
      session
        .execute("SELECT decode('00ff', 'hex') = '\\x00ff'::bytea")
        .await,
    )?;
    assert_eq!(scalar(&decoded.row_li, 0).as_deref(), Some("t"));
    let stamp = sql(
      session
        .execute(
          "SELECT to_timestamp(1704067200) = \
           '2024-01-01 00:00:00+00'::timestamptz",
        )
        .await,
    )?;
    assert_eq!(scalar(&stamp.row_li, 0).as_deref(), Some("t"));

    // Omitted columns take their declared defaults, including a timestamptz
    // literal that must be evaluated rather than stored as text.
    let default_row_li = sql(
      session
        .execute(
          "SELECT count(*) FROM admin_item \
           WHERE qty = 7 AND created = '2024-01-01 00:00:00+00'::timestamptz",
        )
        .await,
    )?;
    assert_eq!(scalar(&default_row_li.row_li, 0).as_deref(), Some("2"));

    // The table-function form must expose the same columns as `pg_settings`.
    let setting = sql(
      session
        .execute(
          "SELECT name, setting FROM pg_catalog.pg_show_all_settings() \
           WHERE name = 'server_version'",
        )
        .await,
    )?;
    assert_eq!(
      cell_li(&setting.row_li[0]),
      vec![
        Some(String::from("server_version")),
        Some(String::from("19.0"))
      ]
    );

    // pgAdmin reads per-index I/O rows; a primary key must produce one even
    // when the catalog stores no explicit IndexMeta.
    let statio = sql(
      session
        .execute(
          "SELECT count(*) FROM pg_statio_all_indexes \
           WHERE relid = 'public.admin_item'::regclass",
        )
        .await,
    )?;
    assert_eq!(scalar(&statio.row_li, 0).as_deref(), Some("1"));

    // The primary-key index has an internal dependency on its constraint,
    // which pgAdmin joins to classify it under Constraints.
    let depend = sql(
      session
        .execute(
          "SELECT count(*) FROM pg_depend d \
           JOIN pg_constraint c ON c.oid = d.refobjid \
           JOIN pg_class i ON i.oid = d.objid \
           WHERE c.conrelid = 'public.admin_item'::regclass AND d.deptype = 'i'",
        )
        .await,
    )?;
    assert_eq!(scalar(&depend.row_li, 0).as_deref(), Some("1"));
    let system_class = sql(
      session
        .execute(
          "SELECT count(*) FROM pg_class \
           WHERE relname = 'pg_constraint' AND oid = 2606",
        )
        .await,
    )?;
    assert_eq!(scalar(&system_class.row_li, 0).as_deref(), Some("1"));
    // The exact join pgAdmin runs to classify a primary-key index.
    let constraint_join = sql(
      session
        .execute(
          "SELECT count(*) FROM pg_index idx \
           JOIN pg_class cls ON cls.oid = indexrelid \
           LEFT JOIN pg_depend dep ON (dep.classid = cls.tableoid \
             AND dep.objid = cls.oid AND dep.refobjsubid = 0 \
             AND dep.refclassid = (SELECT oid FROM pg_class \
               WHERE relname = 'pg_constraint') AND dep.deptype = 'i') \
           LEFT OUTER JOIN pg_constraint con \
             ON (con.tableoid = dep.refclassid AND con.oid = dep.refobjid) \
           WHERE indrelid = 'public.admin_item'::regclass AND contype = 'p'",
        )
        .await,
    )?;
    assert_eq!(scalar(&constraint_join.row_li, 0).as_deref(), Some("1"));

    // `pg_trigger.tgfoid` must join `pg_proc`, which pgAdmin uses to render
    // the trigger function child node.
    sql(
      session
        .execute("CREATE TABLE admin_trigger_t (id int)")
        .await,
    )?;
    sql(
      session
        .execute(
          "CREATE FUNCTION admin_trigger_fn() RETURNS trigger LANGUAGE plpgsql \
           AS $$ BEGIN RETURN NEW; END $$",
        )
        .await,
    )?;
    sql(
      session
        .execute(
          "CREATE TRIGGER admin_trigger BEFORE INSERT ON admin_trigger_t \
           FOR EACH ROW EXECUTE FUNCTION admin_trigger_fn()",
        )
        .await,
    )?;
    let trigger = sql(
      session
        .execute(
          "SELECT count(*) FROM pg_trigger t JOIN pg_proc p ON p.oid = t.tgfoid \
           WHERE t.tgname = 'admin_trigger' AND p.proname = 'admin_trigger_fn'",
        )
        .await,
    )?;
    assert_eq!(scalar(&trigger.row_li, 0).as_deref(), Some("1"));

    // `DROP ROLE` must remove the role so an idempotent setup can recreate it.
    sql(session.execute("CREATE ROLE admin_drop_role LOGIN").await)?;
    sql(session.execute("DROP ROLE admin_drop_role").await)?;
    sql(session.execute("DROP ROLE IF EXISTS admin_drop_role").await)?;
    let role = sql(
      session
        .execute("SELECT count(*) FROM pg_roles WHERE rolname = 'admin_drop_role'")
        .await,
    )?;
    assert_eq!(scalar(&role.row_li, 0).as_deref(), Some("0"));

    // A database-scoped role still sees sibling database names through
    // `pg_database`; pgAdmin's org browser relies on that listing.
    sql(session.execute("CREATE DATABASE admin_other_db").await)?;
    let database_row_li = sql(
      session
        .execute(
          "SELECT count(*) FROM pg_database \
           WHERE datname IN ('anydb', 'admin_other_db')",
        )
        .await,
    )?;
    assert_eq!(scalar(&database_row_li.row_li, 0).as_deref(), Some("2"));
    // Publications are database-local even when a sibling database is in the
    // visible scope list; they must not be emitted once per scope.
    sql(
      session
        .execute("CREATE PUBLICATION admin_pub FOR TABLE public.admin_item")
        .await,
    )?;
    let publication = sql(
      session
        .execute("SELECT count(*) FROM pg_publication WHERE pubname = 'admin_pub'")
        .await,
    )?;
    assert_eq!(scalar(&publication.row_li, 0).as_deref(), Some("1"));
    let publication_table = sql(
      session
        .execute(
          "SELECT count(*) FROM pg_publication_tables \
           WHERE pubname = 'admin_pub' AND tablename = 'admin_item'",
        )
        .await,
    )?;
    assert_eq!(scalar(&publication_table.row_li, 0).as_deref(), Some("1"));
    sql(session.execute("DROP PUBLICATION admin_pub").await)?;
    sql(session.execute("DROP DATABASE admin_other_db").await)?;

    Ok::<(), String>(())
  })?;
  Ok(())
}
