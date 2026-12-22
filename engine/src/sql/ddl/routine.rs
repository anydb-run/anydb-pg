//! Function and routine DDL.

use anydb_kv_spi::KvStore;
use anydb_pg_err::SQLSTATE_OBJECT_NOT_IN_PREREQUISITE_STATE;

use super::{
  context::{
    DdlCtx, PluginDdl, enum_oid_of, node_id_part_li, node_list_part_li, resolve_create_schema,
  },
  extension::record_c_func_meta_scope,
  parse_util::{column_type, node_list_name},
  prelude::*,
};
#[cfg(feature = "pg_abi")]
use crate::plugin_txn::revert_plugin_undo;
use crate::tier2::{drop_acl, ensure_default_acl, require_routine_owner};

mod resolve;

pub(in crate::sql::ddl) use resolve::expr_unquoted_text;
pub(crate) use resolve::schema_id_for_name;

pub(crate) fn default_routine_schema<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  search_li: &[String],
) -> PgResult<String> {
  let dir = engine.catalog.dir.borrow();
  for entry in search_li {
    let candidate = if entry == "$user" {
      auth.role_name.as_str()
    } else {
      entry.as_str()
    };
    if let Some(schema) = dir.schema(auth.org_id, auth.db_id, candidate) {
      return Ok(schema.name.as_str().to_owned());
    }
  }
  Err(pg_error(
    "3F000",
    "no schema has been selected to create the routine in",
  ))
}

pub(super) fn parse_drop_func_sig<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  search_li: &[String],
  arena: &AstArena<'_>,
  arg_li: Option<NodeList>,
) -> PgResult<Option<Vec<SigArgTy>>> {
  let Some(arg_li) = arg_li else {
    return Ok(None);
  };
  let mut out = Vec::new();
  for &id in arena.list_slice(arg_li) {
    let Node::FuncArg(arg) = arena.node(id) else {
      continue;
    };
    if arg
      .mode
      .as_ref()
      .is_some_and(|mode| mode.name.as_str().eq_ignore_ascii_case("out"))
    {
      continue;
    }
    out.push(resolve_routine_arg_type(
      engine,
      auth,
      search_li,
      arena,
      arg.type_name,
    )?);
  }
  Ok(Some(out))
}

/// Resolves one parsed routine argument type against enums, plugins and
/// built-in scalar types.
fn resolve_routine_arg_type<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  search_li: &[String],
  arena: &AstArena<'_>,
  type_node: NodeId,
) -> PgResult<SigArgTy> {
  let Node::Type(tn) = arena.node(type_node) else {
    return Err(pg_error("42704", "type does not exist"));
  };
  let part_li = node_list_part_li(arena, tn.name);
  let ref_li: Vec<&str> = part_li.iter().map(String::as_str).collect();
  if enum_oid_of(engine, auth, &ref_li, search_li).is_some() {
    return Ok(if tn.array_dim > 0 {
      (SqlType::AnyArray, Some(SqlType::Text))
    } else {
      (SqlType::Text, None)
    });
  }
  let reg = engine.plugin.reg.borrow();
  let (ty, elem, _) = column_type(arena, tn, Some(&reg))?;
  Ok((ty, elem))
}

/// Requires the caller to hold schema creation privileges (`owner`, `CREATE`, or superuser).
pub(crate) async fn require_schema_create<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  schema_id: SchemaId,
  _schema_name: &str,
  budget: TimeoutBudget,
) -> PgResult<()> {
  super::acl_object::require_schema_create_strict(engine, auth, schema_id, budget).await
}

/// Requires caller ownership before `CREATE OR REPLACE` overwrites an existing routine.
pub(crate) async fn require_routine_replace_owner<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  sig_text: &str,
  owner_role_id: Option<RoleId>,
  budget: TimeoutBudget,
) -> PgResult<()> {
  require_routine_owner(engine, auth, sig_text, owner_role_id, budget).await
}

/// Persists one routine row and records its in-memory identity.
/// The caller decides `owner_role_id`; the catalog row is written first.
pub(crate) async fn persist_routine_obj<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  sig_text: &str,
  src: &str,
  owner_role_id: RoleId,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let schema_name = sig_text.split('.').next().unwrap_or("public");
  let schema_id = schema_id_for_name(engine, auth, schema_name)?;
  let existing = engine
    .tier2
    .routine_meta_of(auth.org_id, auth.db_id, sig_text);
  let fresh = existing.is_none();
  let object_id = match existing {
    Some((_, object_id)) => object_id,
    None => u64::from(
      engine
        .alloc_oid(auth.org_id, auth.db_id, budget)
        .await
        .map_err(store_diag)?,
    ),
  };
  let obj = catalog_store::routine_object(
    catalog_store::MetaKey {
      org_id: auth.org_id,
      db_id: auth.db_id,
      schema_id,
      object_id,
    },
    sig_text,
    src,
    Some(owner_role_id),
  );
  if let Some((old_schema, old_oid)) = existing
    && old_schema != schema_id
  {
    catalog_store::delete_routine_row(
      &engine.catalog.kv,
      auth.org_id,
      auth.db_id,
      old_schema,
      old_oid,
      budget,
    )
    .await
    .map_err(store_diag)?;
  }
  catalog_store::persist_routine_row(&engine.catalog.kv, &obj, sig_text, budget)
    .await
    .map_err(store_diag)?;
  // The catalog row is durable now; only then may the in-memory identity move.
  engine
    .tier2
    .record_routine_meta(auth.org_id, auth.db_id, sig_text, schema_id, object_id);
  engine
    .tier2
    .record_routine_owner(auth.org_id, auth.db_id, sig_text, owner_role_id);
  // A fresh routine starts with PostgreSQL's implicit `PUBLIC` execute grant.
  ensure_default_acl(engine, auth.org_id, auth.db_id, sig_text, fresh, budget).await?;
  Ok(())
}

/// Requires the caller to own the schema identified by `schema_id`.
async fn require_schema_owner<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  schema_id: SchemaId,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let exists = engine
    .catalog
    .dir
    .borrow()
    .schema_by_id(auth.org_id, auth.db_id, schema_id)
    .is_some();
  if !exists {
    return Err(
      PgDiag::new(
        SQLSTATE_OBJECT_NOT_IN_PREREQUISITE_STATE,
        format!(
          "schema {} of the C function does not exist",
          schema_id.get()
        ),
      )
      .into(),
    );
  }
  super::acl_object::require_schema_owner_strict(engine, auth, schema_id, budget).await
}

pub(super) async fn exec_drop_function<B: KvStore + Clone + 'static>(
  plugin: PluginDdl<'_, B>,
  arena: &AstArena<'_>,
  drop: &DropStmt,
  _sql: &str,
  search_li: &[String],
) -> PgResult<()> {
  let PluginDdl {
    engine,
    auth,
    txn: plugin_txn,
    budget,
  } = plugin;
  for &id in arena.list_slice(drop.name_li) {
    let part_li = node_id_part_li(arena, id);
    let name = part_li.last().map(String::as_str).unwrap_or_default();
    let display = part_li.join(".");
    let arg_li = match arena.node(id) {
      Node::RoutineName { arg_li, .. } => *arg_li,
      _ => None,
    };
    let arg_sig = parse_drop_func_sig(engine, auth, search_li, arena, arg_li)?;
    let c_meta = engine
      .plugin
      .host
      .c_func_meta_of(auth.org_id, auth.db_id, name);
    let c_in_schema = |schema_name: &str| {
      c_meta.filter(|(schema_id, _)| {
        engine
          .catalog
          .dir
          .borrow()
          .schema_by_id(auth.org_id, auth.db_id, *schema_id)
          .is_some_and(|schema| schema.name.as_str().eq_ignore_ascii_case(schema_name))
      })
    };
    // An unqualified `DROP FUNCTION` resolves the first schema along the
    // session `search_path` that defines a matching routine. Deleting every
    // same-named routine in every schema would drop unrelated overloads.
    let (schema, sig_li, c_func) = match part_li
      .len()
      .checked_sub(2)
      .map(|idx| part_li[idx].as_str())
    {
      Some(qualifier) => {
        let sig_li = engine
          .tier2
          .matching_function_sig_li(
            auth.org_id,
            auth.db_id,
            Some(qualifier),
            name,
            arg_sig.as_deref(),
          )
          .map_err(|err| pg_error("42725", err))?;
        (
          Some(qualifier.to_ascii_lowercase()),
          sig_li,
          c_in_schema(qualifier),
        )
      }
      None => {
        let mut resolved = None;
        let mut sig_li = Vec::new();
        let mut c_func = None;
        for entry in search_li {
          let candidate = if entry == "$user" {
            auth.role_name.as_str()
          } else {
            entry.as_str()
          };
          if engine
            .catalog
            .dir
            .borrow()
            .schema(auth.org_id, auth.db_id, candidate)
            .is_none()
          {
            continue;
          }
          let candidate_sig_li = engine
            .tier2
            .matching_function_sig_li(
              auth.org_id,
              auth.db_id,
              Some(candidate),
              name,
              arg_sig.as_deref(),
            )
            .map_err(|err| pg_error("42725", err))?;
          let candidate_c = c_in_schema(candidate);
          if !candidate_sig_li.is_empty() || candidate_c.is_some() {
            resolved = Some(candidate.to_ascii_lowercase());
            sig_li = candidate_sig_li;
            c_func = candidate_c;
            break;
          }
        }
        (resolved, sig_li, c_func)
      }
    };
    if sig_li.is_empty() && c_func.is_none() && !drop.if_exists {
      return Err(pg_error(
        SQLSTATE_UNDEFINED_FUNCTION,
        format!("function {display} does not exist"),
      ));
    }
    // Ownership is verified for every target before any catalog row is
    // deleted, so a multi-target `DROP FUNCTION` fails atomically on the first
    // unauthorized signature.
    for sig_text in &sig_li {
      let owner = engine
        .tier2
        .routine_owner_of(auth.org_id, auth.db_id, sig_text);
      require_routine_owner(engine, auth, sig_text, owner, budget).await?;
    }
    // A C function has no per-object owner column, so its schema owner is the
    // durable privilege boundary. Checking it here keeps the whole statement
    // atomic: no parsed target is deleted before every target is authorized.
    if let Some((schema_id, _)) = c_func {
      require_schema_owner(engine, auth, schema_id, budget).await?;
    }
    // Delete persisted rows first, then evict in-memory entries.
    for sig_text in &sig_li {
      if let Some((schema_id, object_id)) =
        engine
          .tier2
          .routine_meta_of(auth.org_id, auth.db_id, sig_text)
      {
        catalog_store::delete_routine_row(
          &engine.catalog.kv,
          auth.org_id,
          auth.db_id,
          schema_id,
          object_id,
          budget,
        )
        .await
        .map_err(store_diag)?;
      }
      drop_acl(engine, auth.org_id, auth.db_id, sig_text, budget).await?;
    }
    if let Some((schema_id, object_id)) = c_func {
      catalog_store::delete_c_func_row(
        &engine.catalog.kv,
        auth.org_id,
        auth.db_id,
        schema_id,
        object_id,
        budget,
      )
      .await
      .map_err(store_diag)?;
    }
    if !sig_li.is_empty() {
      let _ = engine.tier2.drop_function_sig_li(
        auth.org_id,
        auth.db_id,
        schema.as_deref(),
        name,
        arg_sig.as_deref(),
      );
    }
    for sig_text in sig_li {
      let _ = engine
        .tier2
        .take_routine_meta(auth.org_id, auth.db_id, &sig_text);
    }
    if let Some(prev_meta) = c_func {
      let scope = engine.plugin_scope(auth.org_id, auth.db_id);
      let prev_loaded = engine
        .plugin
        .host
        .c_func_record_of(auth.org_id, auth.db_id, name);
      let func = prev_loaded.as_ref().and_then(|record| {
        engine
          .plugin
          .reg
          .borrow()
          .resolve_func_typed_in(scope, name, &record.arg_ty_li)
          .cloned()
      });
      if let Some(state_rc) = plugin_txn {
        let mut state = state_rc.borrow_mut();
        state.push(DbUndoOp::CFuncMeta {
          scope,
          name: name.to_ascii_lowercase(),
          prev: Some(prev_meta),
          next: None,
        });
        state.push(DbUndoOp::CFuncLoaded {
          scope,
          name: name.to_ascii_lowercase(),
          prev: prev_loaded.clone(),
        });
        if let Some(func) = func.as_ref() {
          state.push(DbUndoOp::Registry(PluginUndoOp::RestoreFunc(func.clone())));
        }
      }
      // The registry must stop resolving the dropped overload immediately;
      // the transaction delta above restores it if the statement rolls back.
      if let Some(func) = func {
        engine
          .plugin
          .reg
          .borrow_mut()
          .apply_undo_li_in(scope, vec![PluginUndoOp::RemoveFunc(func)]);
      }
      engine.plugin.host.remove_c_func(scope, name);
      let _ = engine
        .plugin
        .host
        .take_c_func_meta(auth.org_id, auth.db_id, name);
      if plugin_txn.is_none() {
        let mut reg = engine.plugin.reg.borrow_mut();
        engine.plugin.host.unload_scope_if_idle(scope, &mut reg);
      }
    }
  }
  Ok(())
}

pub(super) async fn exec_create_function<B: KvStore + Clone + 'static>(
  ctx: &DdlCtx<'_, '_, B>,
  def: &FunctionDef,
  plugin_txn: Option<&Rc<RefCell<PluginTxnState>>>,
) -> PgResult<Option<String>> {
  let DdlCtx {
    engine,
    auth,
    sql,
    search_li,
    budget,
    ..
  } = *ctx;
  // An empty default marks an unqualified target; resolve it below.
  let Some(mut routine) = sql_routine_from_source_in(sql, "") else {
    return exec_create_c_function(ctx, def, plugin_txn).await;
  };
  if routine.schema.is_empty() {
    routine.schema = default_routine_schema(engine, auth, search_li)?.to_ascii_lowercase();
  }
  let replace = has_kw_prefix(sql, &["CREATE", "OR", "REPLACE"]);
  let src = routine.src.clone();
  let sig = routine.sig_key();
  let sig_text = sig.sig_text();
  let local_exists = engine
    .tier2
    .routine_sig_exists(auth.org_id, auth.db_id, &sig);
  let routine_schema_id = schema_id_for_name(engine, auth, &routine.schema)?;
  require_schema_create(engine, auth, routine_schema_id, &routine.schema, budget).await?;
  let live_row = if local_exists {
    None
  } else {
    catalog_store::live_routine_info(
      &engine.catalog.kv,
      auth.org_id,
      auth.db_id,
      routine_schema_id,
      &sig_text,
      budget,
    )
    .await
    .map_err(store_diag)?
  };
  let live_object_id = live_row.map(|(object_id, _)| object_id);
  // A routine persisted by another node keeps its recorded creator so that
  // replacing a definer routine never silently transfers its ownership.
  let existing_owner = if local_exists {
    engine
      .tier2
      .routine_owner_of(auth.org_id, auth.db_id, &sig_text)
  } else {
    live_row.and_then(|(_, owner)| owner)
  };
  if !replace && (local_exists || live_object_id.is_some()) {
    return Err(pg_error(
      "42723",
      format!("function \"{}\" already exists", routine.name),
    ));
  }
  if replace && (local_exists || live_object_id.is_some()) {
    require_routine_replace_owner(engine, auth, &sig_text, existing_owner, budget).await?;
  }
  if let Some(object_id) = live_object_id {
    engine.tier2.record_routine_meta(
      auth.org_id,
      auth.db_id,
      &sig_text,
      routine_schema_id,
      object_id,
    );
  }
  // `OR REPLACE` keeps the recorded creator; a fresh routine belongs to the
  // caller. Persist first, then apply to the in-memory registry.
  let owner_role_id = existing_owner.unwrap_or(auth.role_id);
  persist_routine_obj(engine, auth, &sig_text, &src, owner_role_id, budget).await?;
  engine
    .tier2
    .register_sql_function_sig(auth.org_id, auth.db_id, routine, true)
    .map_err(|err| pg_error("42723", err))?;
  Ok(Some(String::from("CREATE FUNCTION")))
}

/// Reverts a statement-scoped plugin log, including its `SYS_META_EXT` rows.
#[cfg(feature = "pg_abi")]
pub(super) async fn rollback_statement_plugin_txn<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  state_rc: &Rc<RefCell<PluginTxnState>>,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let (scope, undo_li) = {
    let mut state = state_rc.borrow_mut();
    (state.scope(), state.take_all())
  };
  revert_plugin_undo(engine, scope, undo_li, budget).await
}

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
    .schema_by_id(auth.org_id, auth.db_id, schema_id)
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
  let existing_meta = engine
    .plugin
    .host
    .c_func_meta_of(auth.org_id, auth.db_id, &sql_name);
  let local_exists = existing_meta.is_some();
  let live_object_id = if local_exists {
    None
  } else {
    catalog_store::live_c_func_id(
      &engine.catalog.kv,
      auth.org_id,
      auth.db_id,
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
  let prev_c_func = engine
    .plugin
    .host
    .c_func_record_of(auth.org_id, auth.db_id, &persisted.name);
  let scope = engine.plugin_scope(auth.org_id, auth.db_id);
  let prev_func = prev_c_func.as_ref().and_then(|record| {
    engine
      .plugin
      .reg
      .borrow()
      .resolve_func_typed_in(scope, &record.name, &record.arg_ty_li)
      .cloned()
  });
  // Resolve the locator before loading so an existing live row is reused.
  let object_id = match live_object_id.or_else(|| existing_meta.map(|(_, oid)| oid)) {
    Some(oid) => oid,
    None => u64::from(
      engine
        .alloc_oid(auth.org_id, auth.db_id, budget)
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
      org_id: auth.org_id,
      db_id: auth.db_id,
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
      None => engine
        .plugin
        .reg
        .borrow()
        .resolve_func_typed_in(scope, &persisted.name, &persisted.arg_ty_li)
        .cloned()
        .map(|func| vec![PluginUndoOp::RemoveFunc(func)])
        .unwrap_or_default(),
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
        if let Some(func) = engine
          .plugin
          .reg
          .borrow()
          .resolve_func_typed_in(scope, &persisted.name, &persisted.arg_ty_li)
          .cloned()
        {
          state.push(DbUndoOp::Registry(PluginUndoOp::RemoveFunc(func)));
        }
      }
    }
  }
  Ok(Some(String::from("CREATE FUNCTION")))
}
