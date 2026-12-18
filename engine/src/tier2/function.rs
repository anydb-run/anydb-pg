//! PL/pgSQL and SQL routine registry.

use anydb_kv::KvClient;
use anydb_pg_plpgsql::Volatility;

use super::*;

impl<B: KvClient> Tier2State<B> {
  /// Signature keys registered for one `(org, database)` and routine name.
  pub(crate) fn func_sig_candidate_li(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    name: &str,
  ) -> Vec<FuncSigKey> {
    self.func_map.borrow().candidate_li(org_id, db_id, name)
  }

  /// Compiles and registers one `CREATE FUNCTION` / `CREATE PROCEDURE`.
  ///
  /// `replace` mirrors `CREATE OR REPLACE`: an existing routine is overwritten
  /// instead of rejected.
  ///
  /// # Errors
  ///
  /// Returns the parse, compile or duplicate-name failure.
  pub fn register_function(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    src: &str,
    replace: bool,
  ) -> Result<String, String> {
    self
      .register_function_inner(org_id, db_id, src, "public", replace)
      .map(|(name, _)| name)
  }

  pub(crate) fn register_function_sig_in(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    src: &str,
    default_schema: &str,
    replace: bool,
  ) -> Result<String, String> {
    self
      .register_function_inner(org_id, db_id, src, default_schema, replace)
      .map(|(_, sig_text)| sig_text)
  }

  fn register_function_inner(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    src: &str,
    default_schema: &str,
    replace: bool,
  ) -> Result<(String, String), String> {
    let compiled = anydb_pg_plpgsql::compile_create(src).map_err(|err| err.to_string())?;
    let sig = pl_sig_key_in(&compiled, default_schema);
    let sig_text = sig.sig_text();
    let name = sig.name.clone();
    let mut catalog = self.func_map.borrow_mut();
    if !replace && catalog.contains_key(&(org_id, db_id, sig.clone())) {
      return Err(format!("function \"{sig_text}\" already exists"));
    }
    catalog.put(
      org_id,
      db_id,
      sig,
      RoutineKind::Pl(compiled),
      src.to_owned(),
    );
    Ok((name, sig_text))
  }

  /// Registers one `LANGUAGE sql` routine.
  ///
  /// # Errors
  ///
  /// Returns the duplicate-signature failure when `replace` is false.
  pub fn register_sql_function(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    routine: SqlRoutine,
    replace: bool,
  ) -> Result<String, String> {
    self
      .register_sql_function_inner(org_id, db_id, routine, replace)
      .map(|(name, _)| name)
  }

  /// Registers one `LANGUAGE sql` routine and returns its canonical `sig_text`.
  pub(crate) fn register_sql_function_sig(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    routine: SqlRoutine,
    replace: bool,
  ) -> Result<String, String> {
    self
      .register_sql_function_inner(org_id, db_id, routine, replace)
      .map(|(_, sig_text)| sig_text)
  }

  fn register_sql_function_inner(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    routine: SqlRoutine,
    replace: bool,
  ) -> Result<(String, String), String> {
    let sig = routine.sig_key();
    let sig_text = sig.sig_text();
    let mut catalog = self.func_map.borrow_mut();
    if !replace && catalog.contains_key(&(org_id, db_id, sig.clone())) {
      return Err(format!(
        "function \"{}\" already exists with same argument types",
        routine.name
      ));
    }
    let name = routine.name.clone();
    let src = routine.src.clone();
    catalog.put(org_id, db_id, sig, RoutineKind::Sql(routine), src);
    Ok((name, sig_text))
  }

  /// Returns a registered `LANGUAGE sql` routine matching `name` (preferring `public`).
  pub fn sql_function(&self, org_id: OrgId, db_id: DatabaseId, name: &str) -> Option<SqlRoutine> {
    let lower = name.to_ascii_lowercase();
    let catalog = self.func_map.borrow();
    let mut fallback: Option<SqlRoutine> = None;
    for sig in catalog.candidate_li(org_id, db_id, &lower) {
      let Some(routine) = catalog
        .entry(org_id, db_id, &sig)
        .and_then(RoutineEntry::sql)
      else {
        continue;
      };
      if routine.schema == "public" {
        return Some(routine.clone());
      }
      if fallback.is_none() {
        fallback = Some(routine.clone());
      }
    }
    fallback
  }

  /// Whether a `LANGUAGE sql` routine with `name` is registered in one database.
  pub fn has_sql_function(&self, org_id: OrgId, db_id: DatabaseId, name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    let catalog = self.func_map.borrow();
    catalog
      .candidate_li(org_id, db_id, &lower)
      .iter()
      .any(|sig| {
        catalog
          .entry(org_id, db_id, sig)
          .is_some_and(|entry| entry.sql().is_some())
      })
  }

  /// Every `LANGUAGE sql` routine registered in one database.
  pub fn sql_function_li(&self, org_id: OrgId, db_id: DatabaseId) -> Vec<SqlRoutine> {
    let catalog = self.func_map.borrow();
    catalog
      .sig_li(org_id, db_id)
      .iter()
      .filter_map(|sig| {
        catalog
          .entry(org_id, db_id, sig)
          .and_then(RoutineEntry::sql)
      })
      .cloned()
      .collect()
  }

  /// Every PL/pgSQL routine registered in one database.
  pub fn pl_function_li(&self, org_id: OrgId, db_id: DatabaseId) -> Vec<CompiledFunction> {
    let catalog = self.func_map.borrow();
    catalog
      .sig_li(org_id, db_id)
      .iter()
      .filter_map(|sig| catalog.entry(org_id, db_id, sig).and_then(RoutineEntry::pl))
      .cloned()
      .collect()
  }

  /// Every PL/pgSQL routine registered in one database alongside its signature key.
  pub(crate) fn pl_function_entry_li(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
  ) -> Vec<(FuncSigKey, CompiledFunction)> {
    let catalog = self.func_map.borrow();
    catalog
      .sig_li(org_id, db_id)
      .iter()
      .filter_map(|sig| {
        catalog
          .entry(org_id, db_id, sig)
          .and_then(RoutineEntry::pl)
          .map(|func| (sig.clone(), func.clone()))
      })
      .collect()
  }

  /// Every PL/pgSQL routine signature and source text registered in one database.
  pub fn pl_function_src_li(&self, org_id: OrgId, db_id: DatabaseId) -> Vec<(String, String)> {
    let catalog = self.func_map.borrow();
    catalog
      .sig_li(org_id, db_id)
      .iter()
      .filter_map(|key| {
        let entry = catalog.entry(org_id, db_id, key)?;
        entry.pl()?;
        Some((key.sig_text(), entry.src.clone()))
      })
      .collect()
  }

  /// Removes matching routines and returns their canonical `sig_text` values.
  pub fn drop_function_sig(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    schema: Option<&str>,
    name: &str,
    arg_ty_li: Option<&[SigArgTy]>,
  ) -> Result<bool, String> {
    Ok(
      !self
        .drop_function_sig_li(org_id, db_id, schema, name, arg_ty_li)?
        .is_empty(),
    )
  }

  /// Lists every `sig_text` matching optional `schema`, `name`, and `arg_ty_li`
  /// without mutating the registry.
  pub(crate) fn matching_function_sig_li(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    schema: Option<&str>,
    name: &str,
    arg_ty_li: Option<&[SigArgTy]>,
  ) -> Result<Vec<String>, String> {
    let lower_name = name.to_ascii_lowercase();
    let lower_schema = schema.map(str::to_ascii_lowercase);
    let in_scope = |key: &FuncSigKey| {
      key.name == lower_name
        && lower_schema.as_deref().is_none_or(|s| key.schema == s)
        && arg_ty_li.is_none_or(|arg_li| sig_args_match(&key.arg_ty_li, arg_li))
    };
    let catalog = self.func_map.borrow();
    let mut out_li: Vec<String> = Vec::new();
    for key in catalog.candidate_li(org_id, db_id, &lower_name) {
      if !in_scope(&key) || catalog.entry(org_id, db_id, &key).is_none() {
        continue;
      }
      out_li.push(key.sig_text());
    }
    if arg_ty_li.is_none() && out_li.len() > 1 {
      return Err(format!("function name \"{name}\" is not unique"));
    }
    Ok(out_li)
  }

  /// Removes routines matching optional `schema`, `name`, and `arg_ty_li`,
  /// returning every removed `sig_text`.
  pub(crate) fn drop_function_sig_li(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    schema: Option<&str>,
    name: &str,
    arg_ty_li: Option<&[SigArgTy]>,
  ) -> Result<Vec<String>, String> {
    let lower_name = name.to_ascii_lowercase();
    let lower_schema = schema.map(str::to_ascii_lowercase);
    let in_scope = |key: &FuncSigKey| {
      key.name == lower_name
        && lower_schema.as_deref().is_none_or(|s| key.schema == s)
        && arg_ty_li.is_none_or(|arg_li| sig_args_match(&key.arg_ty_li, arg_li))
    };
    let mut catalog = self.func_map.borrow_mut();
    let mut match_li: Vec<(FuncSigKey, String)> = Vec::new();
    for key in catalog.candidate_li(org_id, db_id, &lower_name) {
      if !in_scope(&key) || catalog.entry(org_id, db_id, &key).is_none() {
        continue;
      }
      let sig_text = key.sig_text();
      match_li.push((key, sig_text));
    }
    let total = match_li.len();
    if total == 0 {
      return Ok(Vec::new());
    }
    if arg_ty_li.is_none() && total > 1 {
      return Err(format!("function name \"{name}\" is not unique"));
    }
    let mut removed = Vec::with_capacity(total);
    for (key, sig_text) in match_li {
      catalog.remove(org_id, db_id, &key);
      removed.push(sig_text);
    }
    Ok(removed)
  }

  /// Records `(schema_id, object_id)` of one persisted routine signature.
  pub(crate) fn record_routine_meta(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    sig_text: &str,
    schema_id: SchemaId,
    object_id: u64,
  ) {
    self
      .func_map
      .borrow_mut()
      .record_meta(org_id, db_id, sig_text, schema_id, object_id);
  }

  /// Returns `(schema_id, object_id)` of one persisted routine signature.
  pub(crate) fn routine_meta_of(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    sig_text: &str,
  ) -> Option<(SchemaId, u64)> {
    self.func_map.borrow().meta_of(org_id, db_id, sig_text)
  }

  /// Removes and returns `(schema_id, object_id)` of one routine signature.
  pub(crate) fn take_routine_meta(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    sig_text: &str,
  ) -> Option<(SchemaId, u64)> {
    self
      .func_map
      .borrow_mut()
      .take_meta(org_id, db_id, sig_text)
  }

  /// Lists `(sig_text, schema_id, object_id)` of every routine in one schema
  /// without mutating the registry.
  pub(crate) fn routine_meta_li_for_schema(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    schema_id: SchemaId,
  ) -> Vec<(String, SchemaId, u64)> {
    self
      .func_map
      .borrow()
      .meta_li_for_schema(org_id, db_id, schema_id)
  }

  /// Removes all routine entries belonging to `schema_id` after `DROP SCHEMA`.
  pub(crate) fn drop_schema_routine_li(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    schema_id: SchemaId,
  ) {
    self
      .func_map
      .borrow_mut()
      .evict_schema(org_id, db_id, schema_id);
  }

  /// Records creator `owner_role_id` of one persisted routine signature.
  pub(crate) fn record_routine_owner(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    sig_text: &str,
    owner_role_id: RoleId,
  ) {
    self
      .func_map
      .borrow_mut()
      .record_owner(org_id, db_id, sig_text, owner_role_id);
  }

  /// Returns the registered source text of one routine signature.
  pub(crate) fn routine_src_of(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    sig_text: &str,
  ) -> Option<String> {
    self.func_map.borrow().src_of(org_id, db_id, sig_text)
  }

  /// Returns creator `owner_role_id` of one persisted routine signature.
  pub(crate) fn routine_owner_of(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    sig_text: &str,
  ) -> Option<RoleId> {
    self.func_map.borrow().owner_of(org_id, db_id, sig_text)
  }

  /// Removes one registered routine by name.
  pub fn drop_function(&self, org_id: OrgId, db_id: DatabaseId, name: &str) -> bool {
    self
      .drop_function_sig(org_id, db_id, None, name, None)
      .unwrap_or(false)
  }

  /// Whether any PL/pgSQL routine matches optional `schema.name` along `search_path`.
  pub(crate) fn has_function_in(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    name: &str,
    search_path: &[String],
  ) -> bool {
    let lower = name.to_ascii_lowercase();
    let (qual, routine) = match lower.rsplit_once('.') {
      Some((s, r)) => (Some(s), r),
      None => (None, lower.as_str()),
    };
    let catalog = self.func_map.borrow();
    let matches =
      |key: &FuncSigKey, entry: &RoutineEntry| entry.pl().is_some() && key.name == routine;
    if let Some(schema) = qual {
      return catalog.sig_li(org_id, db_id).iter().any(|key| {
        key.schema == schema
          && catalog
            .entry(org_id, db_id, key)
            .is_some_and(|entry| matches(key, entry))
      });
    }
    if !search_path.is_empty() {
      for schema in search_path {
        let s = schema.to_ascii_lowercase();
        if catalog.sig_li(org_id, db_id).iter().any(|key| {
          key.schema == s
            && catalog
              .entry(org_id, db_id, key)
              .is_some_and(|entry| matches(key, entry))
        }) {
          return true;
        }
      }
      return false;
    }
    catalog.sig_li(org_id, db_id).iter().any(|key| {
      catalog
        .entry(org_id, db_id, key)
        .is_some_and(|entry| matches(key, entry))
    })
  }

  /// Resolves the best-matching PL/pgSQL overload for `name`, `search_path`, and `arg_li`.
  pub(crate) fn resolve_pl_call(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    name: &str,
    search_path: &[String],
    arg_li: &[OwnedDatum],
  ) -> Option<(FuncSigKey, CompiledFunction)> {
    let lower = name.to_ascii_lowercase();
    let (qual, routine) = match lower.rsplit_once('.') {
      Some((s, r)) => (Some(s), r),
      None => (None, lower.as_str()),
    };
    let catalog = self.func_map.borrow();
    let sig_li = catalog.sig_li(org_id, db_id);
    let collect = |schema: &str| -> Option<(FuncSigKey, CompiledFunction)> {
      let cand_li: Vec<(&FuncSigKey, &CompiledFunction)> = sig_li
        .iter()
        .filter(|key| key.schema == schema && key.name == routine)
        .filter_map(|key| {
          catalog
            .entry(org_id, db_id, key)
            .and_then(RoutineEntry::pl)
            .map(|func| (key, func))
        })
        .collect();
      pick_best_pl_overload(&cand_li, arg_li)
    };
    if let Some(schema) = qual {
      return collect(schema);
    }
    let path_li: Vec<String> = if search_path.is_empty() {
      vec![String::from("public")]
    } else {
      search_path.iter().map(|s| s.to_ascii_lowercase()).collect()
    };
    for schema in &path_li {
      if let Some(best) = collect(schema) {
        return Some(best);
      }
    }
    if search_path.is_empty() {
      let cand_li: Vec<(&FuncSigKey, &CompiledFunction)> = sig_li
        .iter()
        .filter(|key| key.name == routine)
        .filter_map(|key| {
          catalog
            .entry(org_id, db_id, key)
            .and_then(RoutineEntry::pl)
            .map(|func| (key, func))
        })
        .collect();
      return pick_best_pl_overload(&cand_li, arg_li);
    }
    None
  }

  /// Resolves the best-matching scalar `LANGUAGE sql` overload for `name`, `search_path`, and args.
  pub(crate) fn resolve_sql_call(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    name: &str,
    search_path: &[String],
    arg_li: &[OwnedDatum],
  ) -> Option<SqlRoutine> {
    let arity = arg_li.len();
    let arg_li = Some(arg_li);
    let lower = name.to_ascii_lowercase();
    let (qual, routine) = match lower.rsplit_once('.') {
      Some((s, r)) => (Some(s), r),
      None => (None, lower.as_str()),
    };
    let catalog = self.func_map.borrow();
    let sig_li = catalog.sig_li(org_id, db_id);
    let collect = |schema: &str| -> Option<SqlRoutine> {
      let cand_li: Vec<&SqlRoutine> = sig_li
        .iter()
        .filter(|key| key.schema == schema && key.name == routine)
        .filter_map(|key| {
          catalog
            .entry(org_id, db_id, key)
            .and_then(RoutineEntry::sql)
        })
        .collect();
      pick_best_sql_overload(&cand_li, arity, arg_li).cloned()
    };
    if let Some(schema) = qual {
      return collect(schema);
    }
    let path_li: Vec<String> = if search_path.is_empty() {
      vec![String::from("public")]
    } else {
      search_path.iter().map(|s| s.to_ascii_lowercase()).collect()
    };
    for schema in &path_li {
      if let Some(best) = collect(schema) {
        return Some(best);
      }
    }
    None
  }

  /// Compiles one PL/pgSQL routine and returns its canonical signature, defaulting
  /// unqualified routine names to `default_schema`.
  pub(crate) fn function_sig_key_in(
    &self,
    src: &str,
    default_schema: &str,
  ) -> Result<(String, FuncSigKey), String> {
    let compiled = anydb_pg_plpgsql::compile_create(src).map_err(|err| err.to_string())?;
    let sig = pl_sig_key_in(&compiled, default_schema);
    Ok((sig.sig_text(), sig))
  }

  /// Whether any SQL or PL/pgSQL routine already uses `sig` in one database.
  pub(crate) fn routine_sig_exists(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    sig: &FuncSigKey,
  ) -> bool {
    self
      .func_map
      .borrow()
      .contains_key(&(org_id, db_id, sig.clone()))
  }

  /// Registers one stored routine, defaulting an unqualified name to
  /// `default_schema`, returning its canonical `sig_text`.
  pub(crate) fn register_source_sig_in(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    src: &str,
    default_schema: &str,
    replace: bool,
  ) -> Result<String, String> {
    if let Some(routine) = sql_routine_from_source_in(src, default_schema) {
      return self.register_sql_function_sig(org_id, db_id, routine, replace);
    }
    self.register_function_sig_in(org_id, db_id, src, default_schema, replace)
  }

  /// Invokes an already-resolved compiled PL/pgSQL routine using an explicit live host.
  pub(crate) async fn invoke_compiled_with_host(
    &self,
    func: &CompiledFunction,
    arg_li: &[OwnedDatum],
    host: &mut EmbedRoutineHost<B>,
    cfg: CallCfg,
  ) -> Result<CallResult, Tier2Error> {
    let trampoline = host.trampoline.clone();
    let mut host_owned = host.clone();
    let func_owned = func.clone();
    let arg_owned = arg_li.to_vec();
    trampoline
      .run_boxed(Box::pin(async move {
        invoke_async(&func_owned, &mut host_owned, &arg_owned, cfg).await
      }))
      .await
      .map_err(Tier2Error::from_pl)
  }

  /// Compiles and runs one `DO` block with a session SQL host, returning its notices.
  pub(crate) async fn run_do_with_host(
    &self,
    src: &str,
    host: &mut EmbedRoutineHost<B>,
    cfg: CallCfg,
  ) -> Result<NoticeList, Tier2Error> {
    let func = compile_do_block(src).map_err(|err| Tier2Error::message(err.to_string()))?;
    let trampoline = host.trampoline.clone();
    let mut host_owned = host.clone();
    trampoline
      .run_boxed(Box::pin(async move {
        invoke_async(&func, &mut host_owned, &[], cfg).await
      }))
      .await
      .map_err(Tier2Error::from_pl)?;
    Ok(take(&mut *host.notice_li.borrow_mut()))
  }

  /// Whether any registered SQL or PL/pgSQL routine referenced by `expr_lower`
  /// is declared `VOLATILE`.
  pub(crate) fn has_volatile_routine_in(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    ident_matches: impl Fn(&str) -> bool,
  ) -> bool {
    let catalog = self.func_map.borrow();
    catalog.sig_li(org_id, db_id).iter().any(|key| {
      catalog.entry(org_id, db_id, key).is_some_and(|entry| {
        ident_matches(&key.name)
          && match &entry.kind {
            RoutineKind::Sql(routine) => routine.volatile == 'v',
            RoutineKind::Pl(func) => func.volatility == Volatility::Volatile,
          }
      })
    })
  }
}
