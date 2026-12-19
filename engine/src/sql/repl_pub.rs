//! PostgreSQL 19 `CREATE SUBSCRIPTION` / `tablesync` publisher catalog query responders.

use anydb_base::{ColId, SqlType};
use anydb_catalog::{GeneratedKind, ReplicaIdentity, TableMeta};
use anydb_engine_spi::SessionIdentity;
use anydb_kv::KvClient;
use anydb_pg_err::OidMap;
use anydb_pg_proto::FormatCode;
use ihash::{HashSet, HashSetExt};

use crate::engine::EngineCtx;

/// Synthetic catalog response consumed by [`super::EmbedSqlSession`].
pub(crate) struct ReplPubResult {
  pub col_name_li: Vec<String>,
  pub col_ty_li: Vec<SqlType>,
  pub col_fmt_li: Vec<FormatCode>,
  pub row_li: Vec<Vec<Option<Vec<u8>>>>,
  pub tag: String,
}

/// Intercepts PostgreSQL 19 `subscriptioncmds.c` / `tablesync.c` `walrcv_exec` queries.
pub(crate) fn try_exec_repl_pub_query<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  sql: &str,
) -> Option<ReplPubResult> {
  let trimmed = sql.trim_start();
  if !trimmed
    .get(..6)
    .is_some_and(|head| head.eq_ignore_ascii_case("select"))
  {
    return None;
  }
  let trimmed = sql.trim();
  let flat: String = trimmed.split_whitespace().collect::<Vec<_>>().join(" ");
  let lower = flat.to_ascii_lowercase();

  // 1. `SELECT pg_is_in_recovery()`
  if lower == "select pg_is_in_recovery()" || lower == "select pg_catalog.pg_is_in_recovery()" {
    return Some(ReplPubResult {
      col_name_li: vec![String::from("pg_is_in_recovery")],
      col_ty_li: vec![SqlType::Bool],
      col_fmt_li: vec![FormatCode::Text],
      row_li: vec![vec![Some(b"f".to_vec())]],
      tag: String::from("SELECT 1"),
    });
  }

  // 2. `check_publications_exist`: `SELECT t.pubname FROM pg_catalog.pg_publication t WHERE t.pubname IN (...)`
  if lower.contains("pg_catalog.pg_publication t") && lower.contains("t.pubname in") {
    let req_li = extract_in_literal_li(&flat);
    let dir = engine.catalog.dir.borrow();
    let mut row_li = Vec::new();
    for entry in dir.publication_li(auth.org_id, auth.db_id) {
      if req_li.is_empty()
        || req_li
          .iter()
          .any(|req| req.eq_ignore_ascii_case(&entry.name))
      {
        row_li.push(vec![Some(entry.name.as_bytes().to_vec())]);
      }
    }
    let tag = format!("SELECT {}", row_li.len());
    return Some(ReplPubResult {
      col_name_li: vec![String::from("pubname")],
      col_ty_li: vec![SqlType::Text],
      col_fmt_li: vec![FormatCode::Text],
      row_li,
      tag,
    });
  }

  // 3. `check_publications_origin`: origin-forwarding hazard check (`pg_subscription_rel`).
  if lower.contains("pg_subscription_rel") && lower.contains("pg_get_publication_tables") {
    return Some(ReplPubResult {
      col_name_li: vec![String::from("pubname")],
      col_ty_li: vec![SqlType::Text],
      col_fmt_li: vec![FormatCode::Text],
      row_li: Vec::new(),
      tag: String::from("SELECT 0"),
    });
  }

  // 3b. PG 19 `check_publications_sequences`: anydb publications carry no
  // sequence list, so report that no publication has replicated sequences.
  if lower.contains("pg_get_publication_sequences") {
    return Some(ReplPubResult {
      col_name_li: vec![String::from("pubname")],
      col_ty_li: vec![SqlType::Text],
      col_fmt_li: vec![FormatCode::Text],
      row_li: Vec::new(),
      tag: String::from("SELECT 0"),
    });
  }

  // 4a. PG 19 `fetch_relation_list`: publications -> `(nspname, relname, relkind, attrs)`.
  if (lower.contains("pg_get_publication_tables") && lower.contains("array_agg"))
    || lower.contains("pg_catalog.pg_publication_tables t")
  {
    let req_li = extract_in_literal_li(&flat);
    let table_li = pub_included_table_li(engine, auth, &req_li);
    let row_li: Vec<_> = table_li
      .into_iter()
      .map(|(schema, table_name)| {
        vec![
          Some(schema.into_bytes()),
          Some(table_name.into_bytes()),
          Some(b"r".to_vec()),
          None,
        ]
      })
      .collect();
    let tag = format!("SELECT {}", row_li.len());
    return Some(ReplPubResult {
      col_name_li: vec![
        String::from("nspname"),
        String::from("relname"),
        String::from("relkind"),
        String::from("attrs"),
      ],
      col_ty_li: vec![
        SqlType::Text,
        SqlType::Text,
        SqlType::Char,
        SqlType::Int2Vector,
      ],
      col_fmt_li: vec![FormatCode::Text; 4],
      row_li,
      tag,
    });
  }

  // 4b. `PgReplSubscriber::discover_publication_tables`:
  // `(schemaname, tablename[, rowfilter])`.
  if lower.contains("pg_catalog.pg_publication_tables")
    && lower.contains("schemaname")
    && lower.contains("tablename")
  {
    let want_rowfilter = lower.contains("rowfilter");
    let req_li = extract_in_literal_li(&flat);
    let mut table_li = pub_included_table_li(engine, auth, &req_li);
    table_li.sort();
    let row_li: Vec<_> = table_li
      .into_iter()
      .map(|(schema, table_name)| {
        let mut row = vec![Some(schema.into_bytes()), Some(table_name.into_bytes())];
        if want_rowfilter {
          // Local publications do not store row filters yet; `NULL` is the
          // proven unrestricted value of `pg_publication_tables.rowfilter`.
          row.push(None);
        }
        row
      })
      .collect();
    let tag = format!("SELECT {}", row_li.len());
    let mut col_name_li = vec![String::from("schemaname"), String::from("tablename")];
    let mut col_ty_li = vec![SqlType::Text, SqlType::Text];
    if want_rowfilter {
      col_name_li.push(String::from("rowfilter"));
      col_ty_li.push(SqlType::Text);
    }
    let col_cnt = col_name_li.len();
    return Some(ReplPubResult {
      col_name_li,
      col_ty_li,
      col_fmt_li: vec![FormatCode::Text; col_cnt],
      row_li,
      tag,
    });
  }

  // 5. `fetch_remote_table_info` step 1: `(c.oid, c.relreplident, c.relkind)`.
  if lower.contains("c.relreplident")
    && lower.contains("c.relkind")
    && lower.contains("pg_catalog.pg_class")
  {
    let relname = extract_eq_literal(&flat, "c.relname =").unwrap_or_default();
    let dir = engine.catalog.dir.borrow();
    let mut row_li = Vec::new();
    if let Some(tbl) = dir.table(auth.org_id, auth.db_id, &relname) {
      row_li.push(vec![
        Some(tbl.meta.pg_oid.to_string().into_bytes()),
        Some(vec![tbl.meta.replica_identity.as_char() as u8]),
        Some(b"r".to_vec()),
      ]);
    }
    let tag = format!("SELECT {}", row_li.len());
    return Some(ReplPubResult {
      col_name_li: vec![
        String::from("oid"),
        String::from("relreplident"),
        String::from("relkind"),
      ],
      col_ty_li: vec![SqlType::Oid, SqlType::Char, SqlType::Char],
      col_fmt_li: vec![FormatCode::Text; 3],
      row_li,
      tag,
    });
  }

  // 6. `fetch_remote_table_info` step 2: publication column list filter -> `[NULL]` (all cols).
  if lower.contains("pg_get_publication_tables")
    && lower.contains("gpt.attrs")
    && lower.contains("c.relnatts")
  {
    return Some(ReplPubResult {
      col_name_li: vec![String::from("attrs")],
      col_ty_li: vec![SqlType::Int2Vector],
      col_fmt_li: vec![FormatCode::Text],
      row_li: vec![vec![None]],
      tag: String::from("SELECT 1"),
    });
  }

  // 7a. `PgReplSubscriber::copy_initial_table`:
  // `(c.oid, c.relreplident, a.attname, a.atttypid[, a.atttypmod], is_key)`.
  if lower.contains("pg_catalog.pg_attribute")
    && lower.contains("pg_get_replica_identity_index")
    && lower.contains("c.relreplident")
    && lower.contains("c.relname =")
  {
    let want_typmod = lower.contains("atttypmod");
    let relname = extract_eq_literal(&flat, "c.relname =").unwrap_or_default();
    let dir = engine.catalog.dir.borrow();
    let mut row_li = Vec::new();
    if let Some(tbl) = dir.table(auth.org_id, auth.db_id, &relname) {
      let key_li = replica_key_col_li(&tbl.meta);
      let oid_raw = tbl.meta.pg_oid.to_string().into_bytes();
      let replident_raw = vec![tbl.meta.replica_identity.as_char() as u8];
      for col in &tbl.meta.column_li {
        if col.dropped || col.attgenerated != GeneratedKind::None {
          continue;
        }
        let is_key = key_li.contains(&col.col_id);
        let mut row = vec![
          Some(oid_raw.clone()),
          Some(replident_raw.clone()),
          Some(col.name.as_str().as_bytes().to_vec()),
          Some(
            OidMap::wire_oid(col.pg_type, col.elem_type)
              .0
              .to_string()
              .into_bytes(),
          ),
        ];
        if want_typmod {
          row.push(Some(col.typmod.to_string().into_bytes()));
        }
        row.push(Some(if is_key { b"t".to_vec() } else { b"f".to_vec() }));
        row_li.push(row);
      }
    }
    let tag = format!("SELECT {}", row_li.len());
    let mut col_name_li = vec![
      String::from("oid"),
      String::from("relreplident"),
      String::from("attname"),
      String::from("atttypid"),
    ];
    let mut col_ty_li = vec![SqlType::Oid, SqlType::Char, SqlType::Text, SqlType::Oid];
    if want_typmod {
      col_name_li.push(String::from("atttypmod"));
      col_ty_li.push(SqlType::Int4);
    }
    col_name_li.push(String::from("indkey"));
    col_ty_li.push(SqlType::Bool);
    let col_cnt = col_name_li.len();
    return Some(ReplPubResult {
      col_name_li,
      col_ty_li,
      col_fmt_li: vec![FormatCode::Text; col_cnt],
      row_li,
      tag,
    });
  }

  // 7b. PG 19 `fetch_remote_table_info` step 3: columns `(attnum, attname, atttypid, key, attgenerated)`.
  if lower.contains("pg_catalog.pg_attribute")
    && lower.contains("pg_get_replica_identity_index")
    && let Some(relid) = extract_u32_after(&lower, "a.attrelid =")
  {
    let dir = engine.catalog.dir.borrow();
    let table_opt = dir
      .table_li(auth.org_id, auth.db_id)
      .find(|(_, tbl)| tbl.meta.pg_oid == relid)
      .map(|(_, tbl)| tbl.meta.clone());
    let mut row_li = Vec::new();
    if let Some(meta) = table_opt {
      let key_li = replica_key_col_li(&meta);
      let include_gen = lower.contains("attgenerated != ''");
      for col in &meta.column_li {
        if col.dropped {
          continue;
        }
        let is_key = key_li.contains(&col.col_id);
        let is_gen = col.attgenerated != GeneratedKind::None;
        let mut row = vec![
          Some(col.col_id.get().to_string().into_bytes()),
          Some(col.name.as_str().as_bytes().to_vec()),
          Some(
            OidMap::wire_oid(col.pg_type, col.elem_type)
              .0
              .to_string()
              .into_bytes(),
          ),
          Some(if is_key { b"t".to_vec() } else { b"f".to_vec() }),
        ];
        if include_gen {
          row.push(Some(if is_gen { b"t".to_vec() } else { b"f".to_vec() }));
        }
        row_li.push(row);
      }
      let mut col_name_li = vec![
        String::from("attnum"),
        String::from("attname"),
        String::from("atttypid"),
        String::from("indkey"),
      ];
      let mut col_ty_li = vec![SqlType::Int2, SqlType::Text, SqlType::Oid, SqlType::Bool];
      if include_gen {
        col_name_li.push(String::from("attgenerated"));
        col_ty_li.push(SqlType::Bool);
      }
      let col_cnt = col_name_li.len();
      let tag = format!("SELECT {}", row_li.len());
      return Some(ReplPubResult {
        col_name_li,
        col_ty_li,
        col_fmt_li: vec![FormatCode::Text; col_cnt],
        row_li,
        tag,
      });
    }
  }

  // 8. `fetch_remote_table_info` step 4: publication row filter `pg_get_expr(gpt.qual, gpt.relid)`.
  if lower.contains("pg_get_publication_tables") && lower.contains("pg_get_expr") {
    return Some(ReplPubResult {
      col_name_li: vec![String::from("pg_get_expr")],
      col_ty_li: vec![SqlType::Text],
      col_fmt_li: vec![FormatCode::Text],
      row_li: vec![vec![None]],
      tag: String::from("SELECT 1"),
    });
  }

  None
}

fn pub_included_table_li<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  req_li: &[String],
) -> Vec<(String, String)> {
  let dir = engine.catalog.dir.borrow();
  let mut pub_li = Vec::new();
  for entry in dir.publication_li(auth.org_id, auth.db_id) {
    if req_li.is_empty()
      || req_li
        .iter()
        .any(|req| req.eq_ignore_ascii_case(&entry.name))
    {
      pub_li.push(entry);
    }
  }
  let mut seen = HashSet::new();
  let mut table_li = Vec::new();
  for (table_name, table) in dir.table_li(auth.org_id, auth.db_id) {
    if engine
      .tier2
      .is_partitioned(auth.org_id, auth.db_id, table.meta.table_id)
    {
      continue;
    }
    let schema = dir
      .schema_by_id(auth.org_id, auth.db_id, table.meta.schema_id)
      .map_or_else(|| String::from("public"), |meta| meta.name.to_string());
    let qualified = format!("{schema}.{table_name}");
    let included = pub_li.iter().any(|pub_entry| {
      pub_entry.all_table
        || pub_entry.table_name_li.iter().any(|name| {
          name.eq_ignore_ascii_case(&qualified) || name.eq_ignore_ascii_case(table_name)
        })
    });
    if included && seen.insert(qualified.clone()) {
      table_li.push((schema, table_name.to_owned()));
    }
  }
  table_li
}

fn replica_key_col_li(meta: &TableMeta) -> Vec<ColId> {
  match meta.replica_identity {
    ReplicaIdentity::Full | ReplicaIdentity::Nothing => Vec::new(),
    ReplicaIdentity::Default | ReplicaIdentity::Index => meta
      .pk_col_li()
      .ok()
      .flatten()
      .map(<[ColId]>::to_vec)
      .or_else(|| {
        meta
          .index_li
          .iter()
          .find(|index| index.unique && index.expr_raw.is_none())
          .map(|index| index.key_col_li.clone())
      })
      .unwrap_or_default(),
  }
}

fn extract_in_literal_li(sql: &str) -> Vec<String> {
  let lower = sql.to_ascii_lowercase();
  let Some(pos) = lower.find(" in (").or_else(|| lower.find(" in(")) else {
    return Vec::new();
  };
  let Some(open) = sql[pos..].find('(') else {
    return Vec::new();
  };
  let rest = &sql[pos + open + 1..];
  parse_quoted_list_until_close(rest)
}

fn parse_quoted_list_until_close(rest: &str) -> Vec<String> {
  let mut out = Vec::new();
  let mut iter = rest.char_indices();
  while let Some((idx, ch)) = iter.next() {
    if ch == ')' {
      break;
    }
    if ch == '\'' {
      let mut val = String::new();
      while let Some((_, inner_ch)) = iter.next() {
        if inner_ch == '\'' {
          if let Some((_, next_ch)) = iter.clone().next()
            && next_ch == '\''
          {
            let _ = iter.next();
            val.push('\'');
            continue;
          }
          break;
        }
        val.push(inner_ch);
      }
      out.push(val);
    } else if idx > 4096 {
      break;
    }
  }
  out
}

fn extract_eq_literal(sql: &str, prefix: &str) -> Option<String> {
  let lower = sql.to_ascii_lowercase();
  let pos = lower.find(prefix)?;
  let rest = sql[pos + prefix.len()..].trim_start();
  let after_quote = rest.strip_prefix('\'')?;
  let mut val = String::new();
  let mut char_li = after_quote.chars();
  while let Some(ch) = char_li.next() {
    if ch == '\'' {
      if char_li.clone().next() == Some('\'') {
        let _ = char_li.next();
        val.push('\'');
        continue;
      }
      return Some(val);
    }
    val.push(ch);
  }
  None
}

fn extract_u32_after(lower: &str, prefix: &str) -> Option<u32> {
  let pos = lower.find(prefix)?;
  let rest = lower[pos + prefix.len()..].trim_start();
  let end = rest
    .find(|ch: char| !ch.is_ascii_digit())
    .unwrap_or(rest.len());
  rest[..end].parse::<u32>().ok()
}
