#[cfg(feature = "builtin_all")]
use anydb_pg_engine::AnyDbConfig;
#[cfg(feature = "builtin_all")]
use hio::MockRuntime;

#[cfg(feature = "builtin_all")]
use super::{TestResult, assert_feature_not_supported, cell_text, sql, support};

#[cfg(feature = "builtin_all")]
#[test]
fn hstore_srf_projection_and_scalar_contexts() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;
    sql(session.execute("CREATE EXTENSION hstore").await)?;

    // Single-column projection SRF: skeys(h)
    let skeys_proj = sql(
      session
        .execute("SELECT skeys('\"b\"=>\"2\", \"a\"=>\"1\"'::hstore)")
        .await,
    )?;
    assert_eq!(skeys_proj.row_li.len(), 2);
    assert_eq!(cell_text(&skeys_proj, 0, 0), "a");
    assert_eq!(cell_text(&skeys_proj, 1, 0), "b");

    // Single-column FROM SRF: FROM skeys(h)
    let skeys_from = sql(
      session
        .execute("SELECT k FROM skeys('\"b\"=>\"2\", \"a\"=>\"1\"'::hstore) AS k")
        .await,
    )?;
    assert_eq!(skeys_from.row_li.len(), 2);
    assert_eq!(cell_text(&skeys_from, 0, 0), "a");
    assert_eq!(cell_text(&skeys_from, 1, 0), "b");

    // Multi-column projection SRF: each(h) encoded as Record and rendered as text
    let each_raw = sql(
      session
        .execute("SELECT each('\"b\"=>\"world\", \"a\"=>\"hi\"'::hstore)")
        .await,
    )?;
    assert_eq!(each_raw.row_li.len(), 2);

    let each_proj = sql(
      session
        .execute(
          "SELECT d::text FROM (SELECT each('\"b\"=>\"world\", \"a\"=>\"hi\"'::hstore) AS d) s",
        )
        .await,
    )?;
    assert_eq!(each_proj.row_li.len(), 2);
    assert_eq!(cell_text(&each_proj, 0, 0), "(a,hi)");
    assert_eq!(cell_text(&each_proj, 1, 0), "(b,world)");

    // Multi-column FROM SRF: FROM each(h)
    let each_from = sql(
      session
        .execute("SELECT key, value FROM each('\"b\"=>\"world\", \"a\"=>\"hi\"'::hstore) ORDER BY key")
        .await,
    )?;
    assert_eq!(each_from.row_li.len(), 2);
    assert_eq!(cell_text(&each_from, 0, 0), "a");
    assert_eq!(cell_text(&each_from, 0, 1), "hi");
    assert_eq!(cell_text(&each_from, 1, 0), "b");
    assert_eq!(cell_text(&each_from, 1, 1), "world");

    // Empty and NULL inputs yield zero rows in both SELECT and FROM
    let empty_proj = sql(session.execute("SELECT skeys(''::hstore)").await)?;
    assert!(empty_proj.row_li.is_empty());
    let null_proj = sql(session.execute("SELECT skeys(NULL::hstore)").await)?;
    assert!(null_proj.row_li.is_empty());
    let empty_each = sql(session.execute("SELECT each(''::hstore)").await)?;
    assert!(empty_each.row_li.is_empty());
    let null_each = sql(session.execute("SELECT each(NULL::hstore)").await)?;
    assert!(null_each.row_li.is_empty());
    let empty_from = sql(session.execute("SELECT * FROM each(''::hstore)").await)?;
    assert!(empty_from.row_li.is_empty());
    let null_from = sql(session.execute("SELECT * FROM each(NULL::hstore)").await)?;
    assert!(null_from.row_li.is_empty());

    // Unequal-length set-returning calls align row-by-row with NULL padding
    let aligned = sql(
      session
        .execute(
          "SELECT skeys('\"a\"=>\"1\", \"b\"=>\"2\"'::hstore), skeys('\"x\"=>\"9\"'::hstore)",
        )
        .await,
    )?;
    assert_eq!(aligned.row_li.len(), 2);
    assert_eq!(cell_text(&aligned, 0, 0), "a");
    assert_eq!(cell_text(&aligned, 0, 1), "x");
    assert_eq!(cell_text(&aligned, 1, 0), "b");
    assert!(aligned.row_li[1][1].is_none());

    // LIMIT truncates SRF output early
    let limited = sql(
      session
        .execute("SELECT skeys('\"a\"=>\"1\", \"b\"=>\"2\", \"c\"=>\"3\"'::hstore) LIMIT 2")
        .await,
    )?;
    assert_eq!(limited.row_li.len(), 2);
    assert_eq!(cell_text(&limited, 0, 0), "a");
    assert_eq!(cell_text(&limited, 1, 0), "b");

    // Host/plugin error propagates instead of being swallowed
    let bad = session
      .execute("SELECT skeys('\"unclosed'::hstore)")
      .await;
    assert!(bad.is_err(), "invalid hstore syntax must fail");

    // Non-projection scalar contexts (WHERE / HAVING / ORDER BY) keep 0A000
    sql(
      session
        .execute("CREATE TABLE hs_tbl (id int4 PRIMARY KEY, h hstore)")
        .await,
    )?;
    // Empty table scan produces zero rows without failing
    let empty_tbl = sql(session.execute("SELECT skeys(h) FROM hs_tbl").await)?;
    assert!(empty_tbl.row_li.is_empty());

    sql(
      session
        .execute(
          "INSERT INTO hs_tbl VALUES (1, '\"a\"=>\"1\"'::hstore), (2, NULL), (3, ''::hstore), (4, '\"c\"=>\"3\", \"b\"=>\"2\"'::hstore)",
        )
        .await,
    )?;
    let tbl_proj = sql(
      session
        .execute("SELECT id, skeys(h) FROM hs_tbl ORDER BY id")
        .await,
    )?;
    assert_eq!(tbl_proj.row_li.len(), 3);
    assert_eq!(cell_text(&tbl_proj, 0, 0), "1");
    assert_eq!(cell_text(&tbl_proj, 0, 1), "a");
    assert_eq!(cell_text(&tbl_proj, 1, 0), "4");
    assert_eq!(cell_text(&tbl_proj, 1, 1), "b");
    assert_eq!(cell_text(&tbl_proj, 2, 0), "4");
    assert_eq!(cell_text(&tbl_proj, 2, 1), "c");

    let tbl_each = sql(
      session
        .execute("SELECT id, d::text FROM (SELECT id, each(h) AS d FROM hs_tbl) s ORDER BY id, d::text")
        .await,
    )?;
    assert_eq!(tbl_each.row_li.len(), 3);
    assert_eq!(cell_text(&tbl_each, 0, 1), "(a,1)");
    assert_eq!(cell_text(&tbl_each, 1, 1), "(b,2)");
    assert_eq!(cell_text(&tbl_each, 2, 1), "(c,3)");

    assert_feature_not_supported(
      session
        .execute("SELECT id FROM hs_tbl WHERE skeys(h) = 'a'")
        .await,
      "WHERE skeys",
    )?;
    assert_feature_not_supported(
      session
        .execute("SELECT id FROM hs_tbl GROUP BY id, h HAVING skeys(h) = 'a'")
        .await,
      "HAVING skeys",
    )?;
    assert_feature_not_supported(
      session
        .execute("SELECT id FROM hs_tbl ORDER BY skeys(h)")
        .await,
      "ORDER BY skeys",
    )?;
    assert_feature_not_supported(
      session
        .execute("SELECT id FROM hs_tbl ORDER BY each(h)")
        .await,
      "ORDER BY each",
    )?;
    assert_feature_not_supported(
      session
        .execute("SELECT id FROM hs_tbl WHERE each(h) IS NOT NULL")
        .await,
      "WHERE each",
    )?;

    Ok(())
  })
}
