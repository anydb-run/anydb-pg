use super::*;
use crate::support;

#[test]
fn pg19_sys_functions_regclass_and_catalog_metadata_work_end_to_end() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(
      session
        .execute("CREATE TABLE compat_items (id int8 PRIMARY KEY, name varchar, ok bool)")
        .await,
    )?;
    sql(
      session
        .execute("CREATE VIEW compat_items_v AS SELECT id, name FROM compat_items")
        .await,
    )?;

    let ident_out = sql(
      session
        .execute(
          "SELECT version(), current_database(), current_schema(), current_user, session_user, current_catalog",
        )
        .await,
    )
    .map_err(|err| format!("ident_out: {err}"))?;
    let ident_row_li = row_text_li(&ident_out.row_li);
    let ident_row = &ident_row_li[0];
    assert!(
      ident_row[0]
        .as_deref()
        .is_some_and(|s| s.contains("PostgreSQL 19.0")),
      "{ident_row:?}"
    );
    assert_eq!(ident_row[1].as_deref(), Some("anydb"));
    assert_eq!(ident_row[2].as_deref(), Some("public"));
    assert_eq!(ident_row[3].as_deref(), Some("anydb"));
    assert_eq!(ident_row[4].as_deref(), Some("anydb"));
    assert_eq!(ident_row[5].as_deref(), Some("anydb"));

    let show_num = sql(session.execute("SHOW server_version_num").await)
      .map_err(|err| format!("show_num: {err}"))?;
    assert_eq!(
      row_text_li(&show_num.row_li),
      vec![vec![Some("190000".to_owned())]]
    );
    let settings_num = sql(
      session
        .execute("SELECT setting FROM pg_settings WHERE name = 'server_version_num'")
        .await,
    )
    .map_err(|err| format!("settings_num: {err}"))?;
    assert_eq!(
      row_text_li(&settings_num.row_li),
      vec![vec![Some("190000".to_owned())]]
    );

    let attr_out = sql(
      session
        .execute(
          "SELECT a.attname, format_type(a.atttypid, a.atttypmod), pg_get_expr(d.adbin, d.adrelid) \
           FROM pg_attribute a \
           LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum \
           WHERE a.attrelid = 'public.compat_items'::regclass AND a.attnum > 0 AND NOT a.attisdropped \
           ORDER BY a.attnum",
        )
        .await,
    )
    .map_err(|err| format!("attr_out: {err}"))?;
    assert_eq!(
      row_text_li(&attr_out.row_li),
      vec![
        vec![Some("id".to_owned()), Some("bigint".to_owned()), None],
        vec![
          Some("name".to_owned()),
          Some("character varying".to_owned()),
          None
        ],
        vec![Some("ok".to_owned()), Some("boolean".to_owned()), None],
      ]
    );

    let idx_out = sql(
      session
        .execute(
          "SELECT ic.relname, i.indisprimary, pg_get_indexdef(i.indexrelid) \
           FROM pg_index i \
           JOIN pg_class ic ON ic.oid = i.indexrelid \
           WHERE i.indrelid = 'public.compat_items'::regclass",
        )
        .await,
    )
    .map_err(|err| format!("idx_out: {err}"))?;
    let idx_row_li = row_text_li(&idx_out.row_li);
    assert_eq!(idx_row_li.len(), 1, "{idx_row_li:?}");
    assert_eq!(idx_row_li[0][0].as_deref(), Some("compat_items_pkey"));
    assert_eq!(idx_row_li[0][1].as_deref(), Some("t"));
    assert!(
      idx_row_li[0][2]
        .as_deref()
        .is_some_and(|s| s.contains("CREATE UNIQUE INDEX") && s.contains("compat_items")),
      "{idx_row_li:?}"
    );

    let view_out = sql(
      session
        .execute(
          "SELECT c.relname, pg_get_viewdef(c.oid), obj_description(c.oid, 'pg_class'), pg_table_size(c.oid), pg_size_pretty(pg_total_relation_size(c.oid)) \
           FROM pg_class c \
           WHERE c.relname = 'compat_items_v'",
        )
        .await,
    )
    .map_err(|err| format!("view_out: {err}"))?;
    let view_row_li = row_text_li(&view_out.row_li);
    assert_eq!(view_row_li.len(), 1, "{view_row_li:?}");
    assert!(
      view_row_li[0][1]
        .as_deref()
        .is_some_and(|s| s.to_ascii_lowercase().contains("select")),
      "{view_row_li:?}"
    );
    assert_eq!(view_row_li[0][2], None);
    assert!(view_row_li[0][4].is_some());

    let info_out = sql(
      session
        .execute(
          "SELECT column_name, data_type, udt_name \
           FROM information_schema.columns \
           WHERE table_name = 'compat_items' \
           ORDER BY ordinal_position",
        )
        .await,
    )?;
    assert_eq!(
      row_text_li(&info_out.row_li),
      vec![
        vec![
          Some("id".to_owned()),
          Some("bigint".to_owned()),
          Some("int8".to_owned())
        ],
        vec![
          Some("name".to_owned()),
          Some("character varying".to_owned()),
          Some("varchar".to_owned())
        ],
        vec![
          Some("ok".to_owned()),
          Some("boolean".to_owned()),
          Some("bool".to_owned())
        ],
      ]
    );

    let sys_view_col_out = sql(
      session
        .execute(
          "SELECT a.attname FROM pg_attribute a \
           WHERE a.attrelid = 'pg_catalog.pg_user'::regclass AND a.attnum > 0 AND NOT a.attisdropped \
           ORDER BY a.attnum",
        )
        .await,
    )
    .map_err(|err| format!("sys_view_col_out: {err}"))?;
    let pg_user_col_li: Vec<Option<String>> = row_text_li(&sys_view_col_out.row_li)
      .into_iter()
      .map(|row| row.into_iter().next().flatten())
      .collect();
    assert!(
      pg_user_col_li.contains(&Some("usename".to_owned()))
        && pg_user_col_li.contains(&Some("usesysid".to_owned())),
      "{pg_user_col_li:?}"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
