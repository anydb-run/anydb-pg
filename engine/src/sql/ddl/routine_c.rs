//! C-language `CREATE FUNCTION` DDL execution.

use anydb_base::DatabaseId;
use anydb_spi_kv::KvStore;

use super::{
  context::{DdlCtx, node_list_part_li, resolve_create_schema},
  extension::record_c_func_meta_scope,
  parse_util::{column_type, node_list_name},
  prelude::*,
  routine::{expr_unquoted_text, require_schema_create, require_schema_owner},
};
use crate::{engine::OrgId, static_rel::base_to_spi_sql_type};

pub(super) async fn exec_create_c_function<B: KvStore + Clone + 'static>(
  ctx: &DdlCtx<'_, '_, B>,
  def: &FunctionDef,
  plugin_txn: Option<&Rc<RefCell<PluginTxnState>>>,
) -> PgResult<Option<String>> {
  let DdlCtx {
    engine,
    auth,
    arena,
    sql,
    search_li,
    budget,
    ..
  } = *ctx;
  let lang = node_list_name(arena, def.language).unwrap_or_default();
  if !lang.eq_ignore_ascii_case("c") {
    return Ok(None);
  }
  let part_li = node_list_part_li(arena, def.name);
  let (schema_id, sql_name) = resolve_create_schema(engine, auth, &part_li, search_li)?;
  let schema_name = engine
    .catalog
    .dir
    .borrow()
    .schema_by_id(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      schema_id,
    )
    .map_or_else(|| String::from("public"), |s| s.name.to_string());
  require_schema_create(engine, auth, schema_id, &schema_name, budget).await?;
  let module_path = expr_unquoted_text(arena, def.body, sql).ok_or_else(|| {
    PgDiag::new(
      SQLSTATE_INVALID_OBJECT_DEFINITION,
      "C function requires AS 'obj_file', 'link_symbol'",
    )
  })?;
  let link_symbol =
    expr_unquoted_text(arena, def.link_symbol, sql).unwrap_or_else(|| sql_name.clone());
  let replace = has_kw_prefix(sql, &["CREATE", "OR", "REPLACE"]);
  let existing_meta = engine.plugin.host.c_func_meta_of(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    &sql_name,
  );
  let local_exists = existing_meta.is_some();
  let live_object_id = if local_exists {
    None
  } else {
    catalog_store::live_c_func_id(
      &engine.catalog.kv,
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      schema_id,
      &sql_name,
      budget,
    )
    .await
    .map_err(store_diag)?
  };
  if !replace && (local_exists || live_object_id.is_some()) {
    return Err(pg_error(
      "42723",
      format!("function \"{sql_name}\" already exists"),
    ));
  }
  if replace && (local_exists || live_object_id.is_some()) {
    // A C function directory has no per-object owner column; the owner of the
    // schema that holds the existing function is the privilege boundary. The
    // target schema check above is not enough when the name already lives in a
    // different schema.
    let existing_schema_id = existing_meta.map_or(schema_id, |(existing, _)| existing);
    require_schema_owner(engine, auth, existing_schema_id, budget).await?;
  }
  let (arg_ty_li, ret_ty) = {
    let reg = engine.plugin.reg.borrow();
    let mut arg_ty_li = Vec::new();
    for &arg_id in arena.list_slice(def.arg_li) {
      if let Node::FuncArg(farg) = arena.node(arg_id) {
        if farg
          .mode
          .as_ref()
          .is_some_and(|m| m.name.as_str().eq_ignore_ascii_case("out"))
        {
          continue;
        }
        let ty = match arena.node(farg.type_name) {
          Node::Type(tn) => column_type(arena, tn, Some(&reg))?.0,
          _ => SqlType::Unknown,
        };
        arg_ty_li.push(ty);
      }
    }
    let ret_ty = match def.return_type.map(|id| arena.node(id)) {
      Some(Node::Type(tn)) => column_type(arena, tn, Some(&reg))?.0,
      _ => SqlType::Unknown,
    };
    (arg_ty_li, ret_ty)
  };
  let persisted = PersistedCFunc {
    name: sql_name.to_ascii_lowercase(),
    module_path: module_path.clone(),
    symbol: link_symbol.clone(),
    arg_ty_li: arg_ty_li.clone(),
    ret_ty,
    returns_set: def.returns_set,
    strict: def.strict,
    volatility: def.volatility,
  };
  let prev_c_func = engine.plugin.host.c_func_record_of(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    &persisted.name,
  );
  let scope = engine.plugin_scope(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
  );
  let prev_func = prev_c_func.as_ref().and_then(|record| {
    let arg_li: Vec<_> = record
      .arg_ty_li
      .iter()
      .copied()
      .map(base_to_spi_sql_type)
      .collect();
    engine
      .plugin
      .reg
      .borrow()
      .resolve_func_typed_in(scope, &record.name, &arg_li)
      .cloned()
  });
  // Resolve the locator before loading so an existing live row is reused.
  let object_id = match live_object_id.or_else(|| existing_meta.map(|(_, oid)| oid)) {
    Some(oid) => oid,
    None => u64::from(
      engine
        .alloc_oid(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          budget,
        )
        .await
        .map_err(store_diag)?,
    ),
  };
  // Resolve and validate the C symbol before writing the catalog row: a
  // missing symbol must not leave `SYS_META_EXT` or host state behind.
  {
    let mut reg = engine.plugin.reg.borrow_mut();
    engine.plugin.host.load_c_func(
      CFuncLoadReq {
        sql_name: sql_name.clone(),
        module_path,
        link_symbol,
        arg_ty_li,
        ret_ty,
        strict: def.strict,
        returns_set: def.returns_set,
        volatility: def.volatility,
        db_scope: scope,
        #[cfg(feature = "pg_abi")]
        scope: AbiScope::from_plugin(scope),
      },
      &mut reg,
      true,
    )?;
  }
  if let Err(err) = catalog_store::persist_c_func_row(
    &engine.catalog.kv,
    catalog_store::MetaKey {
      org_id: OrgId::new(auth.tenant_id.get()),
      db_id: DatabaseId::new(auth.db_id.get()),
      schema_id,
      object_id,
    },
    &persisted,
    budget,
  )
  .await
  .map_err(store_diag)
  {
    // The loaded handler has no durable row now, so undo both in-memory
    // mutations before reporting the persistence failure.
    let undo_li = match &prev_func {
      Some(func) => vec![PluginUndoOp::RestoreFunc(func.clone())],
      None => {
        let arg_li: Vec<_> = persisted
          .arg_ty_li
          .iter()
          .copied()
          .map(base_to_spi_sql_type)
          .collect();
        engine
          .plugin
          .reg
          .borrow()
          .resolve_func_typed_in(scope, &persisted.name, &arg_li)
          .cloned()
          .map(|func| vec![PluginUndoOp::RemoveFunc(func)])
          .unwrap_or_default()
      }
    };
    engine
      .plugin
      .reg
      .borrow_mut()
      .apply_undo_li_in(scope, undo_li);
    engine
      .plugin
      .host
      .restore_c_func_record(scope, &persisted.name, prev_c_func.clone());
    return Err(err);
  }
  record_c_func_meta_scope(
    engine,
    auth,
    plugin_txn,
    &persisted.name,
    schema_id,
    object_id,
  );
  if let Some(state_rc) = plugin_txn {
    let mut state = state_rc.borrow_mut();
    state.push(DbUndoOp::CFuncLoaded {
      scope,
      name: persisted.name.clone(),
      prev: prev_c_func,
    });
    match prev_func {
      Some(func) => state.push(DbUndoOp::Registry(PluginUndoOp::RestoreFunc(func))),
      None => {
        let arg_li: Vec<_> = persisted
          .arg_ty_li
          .iter()
          .copied()
          .map(base_to_spi_sql_type)
          .collect();
        if let Some(func) = engine
          .plugin
          .reg
          .borrow()
          .resolve_func_typed_in(scope, &persisted.name, &arg_li)
          .cloned()
        {
          state.push(DbUndoOp::Registry(PluginUndoOp::RemoveFunc(func)));
        }
      }
    }
  }
  Ok(Some(String::from("CREATE FUNCTION")))
}
