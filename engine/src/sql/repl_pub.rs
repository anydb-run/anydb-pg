//! PostgreSQL 19 `CREATE SUBSCRIPTION` / `tablesync` publisher catalog query responders.

use anydb_base::{ColId, DatabaseId, OidMap, SqlType};
use anydb_catalog::{GeneratedKind, ReplicaIdentity, TableMeta};
use anydb_pg_proto::FormatCode;
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::SessionIdentity;
use ihash::{HashSet, HashSetExt};

use crate::engine::{EngineCtx, OrgId};

/// Synthetic catalog response consumed by [`super::EmbedSqlSession`].
pub(crate) struct ReplPubResult {
  pub col_name_li: Vec<String>,
  pub col_ty_li: Vec<SqlType>,
  pub col_fmt_li: Vec<FormatCode>,
  pub row_li: Vec<Vec<Option<Vec<u8>>>>,
  pub tag: String,
}

/// Intercepts PostgreSQL 19 `subscriptioncmds.c` / `tablesync.c` `walrcv_exec` queries.
pub(crate) fn try_exec_repl_pub_query<B: KvStore + Clone + 'static>(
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
    for entry in dir.publication_li(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
    ) {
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
  // `(schemaname, tablename[, attnames][, rowfilter][, pubgencols])`.
  if lower.contains("pg_catalog.pg_publication_tables")
    && lower.contains("schemaname")
    && lower.contains("tablename")
  {
    let expr_li = select_expr_li(&flat);
    let mut field_li = Vec::with_capacity(expr_li.len());
    for expr in &expr_li {
      let name = expr.rsplit('.').next().unwrap_or(expr).trim();
      let kind = match name {
        "schemaname" => PublishedTableField::Schema,
        "tablename" => PublishedTableField::Table,
        "attnames" => PublishedTableField::AttNames,
        "rowfilter" => PublishedTableField::RowFilter,
        "pubgencols" => PublishedTableField::PubGenCols,
        _ => return None,
      };
      field_li.push(kind);
    }
    if field_li.is_empty() {
      field_li.push(PublishedTableField::Schema);
      field_li.push(PublishedTableField::Table);
      if lower.contains("rowfilter") {
        field_li.push(PublishedTableField::RowFilter);
      }
    }
    let req_li = extract_in_literal_li(&flat);
    let mut table_li = pub_included_table_li(engine, auth, &req_li);
    table_li.sort();
    let row_li: Vec<_> = table_li
      .into_iter()
      .map(|(schema, table_name)| {
        field_li
          .iter()
          .map(|field| match field {
            PublishedTableField::Schema => Some(schema.as_bytes().to_vec()),
            PublishedTableField::Table => Some(table_name.as_bytes().to_vec()),
            // Local publications neither restrict columns nor carry filters.
            PublishedTableField::AttNames | PublishedTableField::RowFilter => None,
            PublishedTableField::PubGenCols => Some(b"n".to_vec()),
          })
          .collect()
      })
      .collect();
    let tag = format!("SELECT {}", row_li.len());
    let mut col_name_li = Vec::with_capacity(field_li.len());
    let mut col_ty_li = Vec::with_capacity(field_li.len());
    for field in &field_li {
      let (name, ty) = match field {
        PublishedTableField::Schema => ("schemaname", SqlType::Text),
        PublishedTableField::Table => ("tablename", SqlType::Text),
        PublishedTableField::AttNames => ("attnames", SqlType::Text),
        PublishedTableField::RowFilter => ("rowfilter", SqlType::Text),
        PublishedTableField::PubGenCols => ("pubgencols", SqlType::Char),
      };
      col_name_li.push(String::from(name));
      col_ty_li.push(ty);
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
    if let Some(tbl) = dir.table(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      &relname,
    ) {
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

  // 6. `fetch_remote_table_info` step 2: publication column list filter.
  if lower.contains("pg_get_publication_tables")
    && lower.contains("gpt.attrs")
    && lower.contains("c.relnatts")
  {
    let (req_pub_li, rel_id_opt) = parse_attrs_request(&flat);
    let included = rel_id_opt.is_some_and(|rel_id| {
      let table_li = pub_included_table_li(engine, auth, &req_pub_li);
      let dir = engine.catalog.dir.borrow();
      dir
        .table_li(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
        )
        .find(|(_, tbl)| tbl.meta.pg_oid == rel_id)
        .is_some_and(|(table_name, tbl)| {
          let schema = dir
            .schema_by_id(
              OrgId::new(auth.tenant_id.get()),
              DatabaseId::new(auth.db_id.get()),
              tbl.meta.schema_id,
            )
            .map_or_else(|| String::from("public"), |meta| meta.name.to_string());
          table_li
            .iter()
            .any(|(s, t)| s == &schema && t.as_str() == table_name)
        })
    });
    // Local publications publish every ordinary column, so the normalized
    // attribute description is SQL `NULL`. An unpublished relation has no row.
    let row_li = if included {
      vec![vec![None]]
    } else {
      Vec::new()
    };
    let tag = format!("SELECT {}", row_li.len());
    return Some(ReplPubResult {
      col_name_li: vec![String::from("attrs")],
      col_ty_li: vec![SqlType::Int2Vector],
      col_fmt_li: vec![FormatCode::Text],
      row_li,
      tag,
    });
  }

  // 7a. `PgReplSubscriber::copy_initial_table`:
  // `(c.oid, c.relreplident, a.attnum, a.attname, a.atttypid[, a.atttypmod], is_key)`.
  if lower.contains("pg_catalog.pg_attribute")
    && lower.contains("pg_get_replica_identity_index")
    && lower.contains("c.relreplident")
    && lower.contains("c.relname =")
  {
    let field_li = metadata_field_li(&flat)?;
    let relname = extract_eq_literal(&flat, "c.relname =").unwrap_or_default();
    let dir = engine.catalog.dir.borrow();
    let mut row_li = Vec::new();
    if let Some(tbl) = dir.table(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      &relname,
    ) {
      let key_li = replica_key_col_li(&tbl.meta);
      let oid_raw = tbl.meta.pg_oid.to_string().into_bytes();
      let replident_raw = vec![tbl.meta.replica_identity.as_char() as u8];
      for col in &tbl.meta.column_li {
        if col.dropped || col.attgenerated != GeneratedKind::None {
          continue;
        }
        let is_key = key_li.contains(&col.col_id);
        let mut row = Vec::with_capacity(field_li.len());
        for field in &field_li {
          let cell = match field {
            MetadataField::Oid => oid_raw.clone(),
            MetadataField::ReplIdent => replident_raw.clone(),
            MetadataField::AttNum => col.col_id.get().to_string().into_bytes(),
            MetadataField::AttName => col.name.as_str().as_bytes().to_vec(),
            MetadataField::AttTypId => OidMap::wire_oid(col.pg_type, col.elem_type)
              .0
              .to_string()
              .into_bytes(),
            MetadataField::AttTypMod => col.typmod.to_string().into_bytes(),
            MetadataField::IsKey => if is_key { b"t" } else { b"f" }.to_vec(),
          };
          row.push(Some(cell));
        }
        row_li.push(row);
      }
    }
    let tag = format!("SELECT {}", row_li.len());
    let mut col_name_li = Vec::with_capacity(field_li.len());
    let mut col_ty_li = Vec::with_capacity(field_li.len());
    for field in &field_li {
      let (name, ty) = match field {
        MetadataField::Oid => ("oid", SqlType::Oid),
        MetadataField::ReplIdent => ("relreplident", SqlType::Char),
        MetadataField::AttNum => ("attnum", SqlType::Int2),
        MetadataField::AttName => ("attname", SqlType::Text),
        MetadataField::AttTypId => ("atttypid", SqlType::Oid),
        MetadataField::AttTypMod => ("atttypmod", SqlType::Int4),
        MetadataField::IsKey => ("indkey", SqlType::Bool),
      };
      col_name_li.push(String::from(name));
      col_ty_li.push(ty);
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

  // 7b. PG 19 `fetch_remote_table_info` step 3: columns `(attnum, attname, atttypid, key, attgenerated)`.
  if lower.contains("pg_catalog.pg_attribute")
    && lower.contains("pg_get_replica_identity_index")
    && let Some(relid) = extract_u32_after(&lower, "a.attrelid =")
  {
    let dir = engine.catalog.dir.borrow();
    let table_opt = dir
      .table_li(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
      )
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

fn pub_included_table_li<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  req_li: &[String],
) -> Vec<(String, String)> {
  let dir = engine.catalog.dir.borrow();
  let mut pub_li = Vec::new();
  for entry in dir.publication_li(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
  ) {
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
  for (table_name, table) in dir.table_li(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
  ) {
    if engine.tier2.is_partitioned(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      table.meta.table_id,
    ) {
      continue;
    }
    let schema = dir
      .schema_by_id(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        table.meta.schema_id,
      )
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

/// Requested columns of one `pg_publication_tables` metadata query.
enum PublishedTableField {
  Schema,
  Table,
  AttNames,
  RowFilter,
  PubGenCols,
}

/// Requested columns of one initial-copy attribute metadata query.
enum MetadataField {
  Oid,
  ReplIdent,
  AttNum,
  AttName,
  AttTypId,
  AttTypMod,
  IsKey,
}

/// Splits the `SELECT [DISTINCT] ... FROM` projection on top-level commas.
fn select_expr_li(flat: &str) -> Vec<String> {
  let lower = flat.to_ascii_lowercase();
  let Some(select_at) = lower.find("select") else {
    return Vec::new();
  };
  let mut start = select_at + "select".len();
  let after = flat[start..].trim_start();
  if after
    .as_bytes()
    .get(..8)
    .is_some_and(|head| head.eq_ignore_ascii_case(b"distinct"))
  {
    start = flat.len() - after.len() + 8;
  }
  let Some(from_rel) = flat[start..].to_ascii_lowercase().find(" from ") else {
    return Vec::new();
  };
  split_top_level_comma(&flat[start..start + from_rel])
}

/// Splits a comma-separated text on commas outside parentheses.
fn split_top_level_comma(body: &str) -> Vec<String> {
  let mut out = Vec::new();
  let mut depth = 0_i32;
  let mut begin = 0_usize;
  for (idx, ch) in body.char_indices() {
    match ch {
      '(' => depth += 1,
      ')' => depth -= 1,
      ',' if depth == 0 => {
        out.push(body[begin..idx].trim().to_owned());
        begin = idx + 1;
      }
      _ => {}
    }
  }
  let last = body[begin..].trim();
  if !last.is_empty() {
    out.push(last.to_owned());
  }
  out
}

/// Maps one attribute metadata projection to response fields in request order.
fn metadata_field_li(flat: &str) -> Option<Vec<MetadataField>> {
  let expr_li = select_expr_li(flat);
  if expr_li.is_empty() {
    return None;
  }
  let mut out = Vec::with_capacity(expr_li.len());
  for expr in expr_li {
    let low = expr.to_ascii_lowercase();
    let field = if low.contains("indkey") {
      MetadataField::IsKey
    } else {
      let name = low.rsplit('.').next().unwrap_or(&low).trim();
      match name {
        "oid" => MetadataField::Oid,
        "relreplident" => MetadataField::ReplIdent,
        "attnum" => MetadataField::AttNum,
        "attname" => MetadataField::AttName,
        "atttypid" => MetadataField::AttTypId,
        "atttypmod" => MetadataField::AttTypMod,
        _ => return None,
      }
    };
    out.push(field);
  }
  Some(out)
}

/// Extracts the publication names and relation OID from the attrs query.
fn parse_attrs_request(flat: &str) -> (Vec<String>, Option<u32>) {
  let lower = flat.to_ascii_lowercase();
  let mut pub_li = Vec::new();
  let mut rel_id = None;
  if let Some(name_pos) = lower.find("pg_get_publication_tables") {
    let after_name = name_pos + "pg_get_publication_tables".len();
    if let Some(open_rel) = flat[after_name..].find('(') {
      let open = after_name + open_rel;
      let mut depth = 0_i32;
      let mut end = None;
      for (off, ch) in flat[open..].char_indices() {
        match ch {
          '(' => depth += 1,
          ')' => {
            depth -= 1;
            if depth == 0 {
              end = Some(open + off);
              break;
            }
          }
          _ => {}
        }
      }
      if let Some(end) = end {
        let arg_li = split_top_level_comma(&flat[open + 1..end]);
        if arg_li.len() >= 2 {
          let first = &arg_li[0];
          if let (Some(left), Some(right)) = (first.find('['), first.rfind(']')) {
            pub_li = parse_quoted_literals(&first[left + 1..right]);
          }
          rel_id = arg_li[1..].join(",").trim().parse::<u32>().ok();
        }
      }
    }
  }
  if rel_id.is_none() {
    rel_id = extract_u32_after(&lower, "gpt.relid =");
  }
  if pub_li.is_empty() {
    pub_li = extract_in_literal_li(flat);
  }
  (pub_li, rel_id)
}

/// Parses single-quoted SQL literals with doubled-quote escapes.
fn parse_quoted_literals(rest: &str) -> Vec<String> {
  let mut out = Vec::new();
  let mut iter = rest.char_indices();
  while let Some((idx, ch)) = iter.next() {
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
