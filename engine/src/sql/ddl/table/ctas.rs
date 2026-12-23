//! `CREATE TABLE ... AS SELECT` column derivation.

use anydb_base::DatabaseId;
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::CapMask;

use super::super::{parse_table::ParsedTable, parse_util::collect_ident_list, prelude::*};
use crate::{engine::OrgId, sql::dml_host::require_persistable_column_type};

/// Parameters of one `CREATE TABLE ... AS SELECT` column derivation.
pub(super) struct CtasParseReq<'a, 'ast, B: KvStore + Clone + 'static> {
  pub(super) engine: &'a EngineCtx<B>,
  pub(super) auth: &'a SessionIdentity,
  pub(super) arena: &'a AstArena<'ast>,
  pub(super) def: &'a TableDef,
  pub(super) sql: &'a str,
  pub(super) search_li: &'a [String],
  pub(super) temp_owner: Option<u32>,
}

/// Derives the output columns of `CREATE TABLE ... AS SELECT`.
pub(super) fn ctas_parsed_table<B: KvStore + Clone + 'static>(
  req: CtasParseReq<'_, '_, B>,
) -> PgResult<ParsedTable> {
  let CtasParseReq {
    engine,
    auth,
    arena,
    def,
    sql,
    search_li,
    temp_owner,
  } = req;
  if !def.element_li.is_empty() {
    return Err(pg_error(
      SQLSTATE_SYNTAX_ERROR,
      "CREATE TABLE AS cannot specify column definitions",
    ));
  }
  let query_id = def
    .query
    .ok_or_else(|| internal("CREATE TABLE AS query is missing"))?;
  if !matches!(arena.stmt(query_id), Stmt::Select(_)) {
    return Err(pg_error(
      SQLSTATE_FEATURE_NOT_SUPPORTED,
      "CREATE TABLE AS requires a SELECT query",
    ));
  }
  let query_sql = arena.stmt(query_id).span().slice(sql);
  let database = engine
    .catalog
    .dir
    .borrow()
    .database_meta(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
    )
    .cloned()
    .ok_or_else(|| {
      pg_error(
        SQLSTATE_UNDEFINED_DATABASE,
        format!("database \"{}\" does not exist", auth.db_name),
      )
    })?;
  let org_id = OrgId::new(auth.tenant_id.get());
  let role_id = RoleId::new(auth.principal_id.get());
  let catalog = engine.build_catalog_snapshot(
    org_id,
    DatabaseId::new(auth.db_id.get()),
    database,
    role_id,
    temp_owner,
  );
  let path_ref_li: Vec<&str> = search_li.iter().map(String::as_str).collect();
  let bind_ctx = BindContext::new(
    org_id,
    DatabaseId::new(auth.db_id.get()),
    auth.db_name.as_ref(),
    auth.principal_name.as_ref(),
  )
  .with_search_path(&path_ref_li);
  let role_ctx = RoleContext {
    role_id,
    is_superuser: auth.is_superuser,
    bypass_rls: auth.is_superuser,
    cap_mask: if auth.is_superuser {
      CapMask::ALL
    } else {
      CapMask::from_raw(0)
    },
  };
  let plan = bind_sql(&catalog, bind_ctx, role_ctx, query_sql).map_err(|err| err.to_diag())?;
  let explicit_li = collect_ident_list(arena, def.column_li);
  let output_li = plan.output_li();
  if explicit_li.len() > output_li.len() {
    return Err(pg_error(
      SQLSTATE_SYNTAX_ERROR,
      "too many column names were specified",
    ));
  }
  let name_li = plan.name_li();
  let mut seen = HashSet::default();
  let mut column_li = Vec::with_capacity(output_li.len());
  for (index, out) in output_li.iter().enumerate() {
    let name = explicit_li
      .get(index)
      .map(String::as_str)
      .or_else(|| {
        name_li
          .get(out.name_id as usize)
          .map(|name| name.as_str())
          .filter(|name| !name.is_empty())
      })
      .unwrap_or("?column?");
    if !seen.insert(name.to_owned()) {
      return Err(pg_error(
        SQLSTATE_DUPLICATE_COLUMN,
        format!("column \"{name}\" specified more than once"),
      ));
    }
    let col_id = ColId::new(u32::try_from(index + 1).unwrap_or(u32::MAX));
    let mut sql_type = if out.sql_type == SqlType::Unknown {
      SqlType::Text
    } else {
      out.sql_type
    };
    let elem_type = out.elem_type.or_else(|| sql_type.array_element());
    if sql_type == SqlType::AnyArray
      && let Some(elem) = elem_type
    {
      sql_type = elem.array_of();
    }
    require_persistable_column_type(sql_type, elem_type)?;
    let mut meta = ColumnMeta::new(col_id, name, sql_type);
    meta.typmod = out.type_mod;
    if let Some(elem) = elem_type {
      meta = meta.with_elem_type(elem);
    }
    meta.enum_type_oid = out.enum_type_oid;
    column_li.push(meta);
  }
  Ok(ParsedTable {
    name: String::new(),
    column_li,
    constraint_li: Vec::new(),
    index_li: Vec::new(),
    identity_col: None,
    fk_li: Vec::new(),
  })
}
