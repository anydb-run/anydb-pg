//! Bound plan cache and plan lookup over the shared `anydb_plan` cache.

use anydb_base::{DatabaseId, Oid, SchemaId, TableId};
use anydb_exec::dialect_policy;
use anydb_expr::ExprNode;
use anydb_pg_binder::Binder;
use anydb_plan::{
  PlanNode,
  opt::OptimizerPipeline,
  plan_cache::{NormalizedSql, PlanKey, PlanScope, PlanScopeRef, normalize_sql_key},
};
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::CapMask;
use anydb_spi_type::EngineId;
use anydb_sql_dialect::{MariaDbSqlMode, PgDialect, SQL_MODE_VAR};

use super::{prelude::*, tier2::Tier2ExecReq, *};
use crate::engine::{OrgId, RoleId};

/// Epoch component for exact/prepared keys in this core-local cache.
///
/// Database-wide epochs no longer discard the cache; precise table versions
/// carried by each plan drive invalidation instead.
const PLAN_KEY_EPOCH: u64 = 0;

/// Epoch component for auto-parameterized literal keys (`normalize_sql_key`),
/// separating them from explicit `$1` prepared entries without string prefixing.
const AUTO_PARAM_KEY_EPOCH: u64 = 1;

/// One bound plan plus the literal parameters extracted for execution.
type PlannedEntry = (Rc<CachedPlanEntry>, Option<Vec<OwnedDatum>>);

impl<B: KvStore + Clone + 'static> EmbedSqlSession<B> {
  #[inline]
  pub(super) fn effective_time_zone_str(&self) -> &str {
    self
      .guc
      .map
      .get("timezone")
      .map_or(TIME_ZONE, String::as_str)
  }

  pub(super) fn effective_time_zone(&self) -> String {
    self.effective_time_zone_str().to_owned()
  }

  /// Search path component of the plan key.
  ///
  /// A session without temporary tables drops the empty implicit
  /// `pg_temp_<pid>` prefix so sessions share plans; a session that owns
  /// temporary relations keeps its private schema in the key.
  fn plan_search_path(&self) -> &str {
    let path = self
      .guc
      .map
      .get("search_path")
      .map_or("\"$user\", public", String::as_str);
    if self.plan.has_temp_table {
      return path;
    }
    if let Some(rest) = path.strip_prefix("pg_temp_")
      && let Some(pos) = rest.find(',')
    {
      let suffix = &rest[pos + 1..];
      return suffix.trim_start();
    }
    path
  }

  /// Session facts that make a cached plan invalid when they change, borrowed
  /// from session state so a lookup never allocates.
  fn plan_scope_ref_with_epoch(&self, epoch: u64) -> PlanScopeRef<'_> {
    let search_path = self.plan_search_path();
    let time_zone = self
      .guc
      .map
      .get("timezone")
      .map_or(TIME_ZONE, String::as_str);
    let mode_bits = self
      .guc
      .map
      .get(SQL_MODE_VAR)
      .map_or(0, |text| u64::from(MariaDbSqlMode::parse(text).0.bits()));
    PlanScopeRef {
      engine: EngineId::PG,
      epoch,
      org_id: OrgId::new(self.identity.auth.tenant_id.get()),
      db_id: DatabaseId::new(self.identity.auth.db_id.get()),
      role_id: RoleId::new(self.identity.auth.principal_id.get()),
      bypass_rls: self.identity.bypass_rls,
      mode_bits,
      schema_path: search_path,
      time_zone,
    }
  }

  fn plan_scope_owned_with_epoch(&self, epoch: u64) -> PlanScope {
    let scope = self.plan_scope_ref_with_epoch(epoch);
    PlanScope::new(
      scope.engine,
      scope.epoch,
      scope.org_id,
      scope.db_id,
      scope.role_id,
      scope.bypass_rls,
    )
    .with_mode_bits(scope.mode_bits)
    .with_path(scope.schema_path)
    .with_time_zone(scope.time_zone)
  }

  fn plan_key_with_epoch(
    &self,
    sql: &str,
    param_type_li: &[SqlType],
    table_ver_li: &[(TableId, u64)],
    epoch: u64,
  ) -> PlanKey {
    PlanKey::new(
      self.plan_scope_owned_with_epoch(epoch),
      param_type_li.to_vec(),
      sql,
    )
    .with_table_ver_li(table_ver_li.iter().copied())
  }

  /// Whether `entry`'s scoped generations and pinned table versions are fresh.
  fn entry_is_fresh(&self, entry: &CachedPlanEntry) -> bool {
    let org_id = OrgId::new(self.identity.auth.tenant_id.get());
    let db_id = DatabaseId::new(self.identity.auth.db_id.get());
    if entry.cache_gen != self.engine.plan_cache_gen()
      || entry.org_plan_gen != self.engine.org_plan_gen(org_id)
      || entry.db_plan_gen != self.engine.db_plan_gen(org_id, db_id)
    {
      return false;
    }
    if entry.table_ver_li.is_empty() {
      return true;
    }
    let dir = self.engine.catalog.dir.borrow();
    entry.table_ver_li.iter().all(|(table_id, version)| {
      dir
        .table_by_id(org_id, db_id, *table_id)
        .is_some_and(|table| table.meta.table_version == *version)
    })
  }

  /// Captures one shared plan entry alongside the session facts it depends on.
  pub(super) fn make_cached_plan(&self, entry: Rc<CachedPlanEntry>) -> CachedPlan {
    CachedPlan {
      entry,
      cache_gen: self.engine.plan_cache_gen(),
      role_id: RoleId::new(self.identity.auth.principal_id.get()),
      bypass_rls: self.identity.bypass_rls,
      search_path: self.plan_search_path().to_owned(),
      time_zone: self.effective_time_zone_str().to_owned(),
    }
  }

  /// Returns `prepared`'s cached plan when session facts and table versions match.
  pub(super) fn cached_plan_entry(&self, prepared: &Prepared) -> Option<Rc<CachedPlanEntry>> {
    if !self.txn.index_overlay.borrow().is_empty() {
      return None;
    }
    let cached = prepared.cached_plan.as_ref()?;
    if cached.cache_gen != self.engine.plan_cache_gen()
      || cached.role_id != RoleId::new(self.identity.auth.principal_id.get())
      || cached.bypass_rls != self.identity.bypass_rls
      || cached.search_path != self.plan_search_path()
      || cached.time_zone != self.effective_time_zone_str()
    {
      return None;
    }
    self
      .entry_is_fresh(&cached.entry)
      .then(|| Rc::clone(&cached.entry))
  }

  /// Zero-allocation probe of the core-shared cache.
  ///
  /// A hit whose scoped generation or table versions no longer match the
  /// resident directory is reported as a miss.
  pub(super) fn lookup_plan_cache(
    &self,
    normalized_sql: &str,
    param_type_li: &[SqlType],
  ) -> Option<Rc<CachedPlanEntry>> {
    self.lookup_plan_cache_with_epoch(normalized_sql, param_type_li, PLAN_KEY_EPOCH)
  }

  fn lookup_plan_cache_with_epoch(
    &self,
    normalized_sql: &str,
    param_type_li: &[SqlType],
    epoch: u64,
  ) -> Option<Rc<CachedPlanEntry>> {
    if !self.txn.index_overlay.borrow().is_empty() {
      return None;
    }
    let scope = self.plan_scope_ref_with_epoch(epoch);
    let key = scope.key_ref(param_type_li, normalized_sql, &[]);
    let entry = {
      let mut cache = self.engine.plan_cache().borrow_mut();
      cache.get_ref(key)
    }?;
    self.entry_is_fresh(&entry).then_some(entry)
  }

  pub(super) fn build_cached_entry(
    &self,
    sql: &str,
    plan: Rc<PlanIr>,
    can_fast_exec: bool,
    catalog: &EmbedCatalog,
  ) -> Rc<CachedPlanEntry> {
    let point_fast = PointSelectFastPlan::build(&plan, catalog, &self.engine);
    let point_update =
      PointUpdateFastPlan::build(&plan, catalog, &self.engine, &self.identity.auth);
    let name_li = plan.name_li();
    let col_name_li: Vec<String> = plan
      .output_li()
      .iter()
      .map(|out| {
        name_li
          .get(out.name_id as usize)
          .map_or_else(String::new, |col_name| col_name.as_str().to_owned())
      })
      .collect();
    let col_ty_li: Vec<SqlType> = plan.output_li().iter().map(|out| out.sql_type).collect();
    let col_tymod_li: Vec<i32> = plan.output_li().iter().map(|out| out.type_mod).collect();
    let inferred_param_li: Vec<u32> = plan
      .param_li()
      .iter()
      .map(|info| {
        if info.sql_type == SqlType::Unknown {
          OidMap::oid(SqlType::Text).0
        } else {
          OidMap::oid(info.sql_type).0
        }
      })
      .collect();
    let mut table_ver_li: Vec<(TableId, u64)> = plan
      .source_li()
      .iter()
      .filter(|source| catalog.table_by_id(source.table_id).is_some())
      .map(|source| (source.table_id, source.schema_sig))
      .collect();
    table_ver_li.sort_unstable_by_key(|(table_id, _)| table_id.get());
    table_ver_li.dedup_by_key(|(table_id, _)| table_id.get());
    let table_locks = if can_fast_exec {
      self.build_cached_table_lock_meta(sql)
    } else {
      lock_table::CachedTableLockMeta::default()
    };
    let org_id = OrgId::new(self.identity.auth.tenant_id.get());
    let db_id = DatabaseId::new(self.identity.auth.db_id.get());
    Rc::new(CachedPlanEntry {
      trimmed_sql: Rc::from(sql),
      plan,
      point_fast,
      point_update,
      col_name_li: Rc::new(col_name_li),
      col_ty_li: Rc::new(col_ty_li),
      col_tymod_li: Rc::new(col_tymod_li),
      inferred_param_li: Rc::new(inferred_param_li),
      table_ver_li,
      cache_gen: self.engine.plan_cache_gen(),
      org_plan_gen: self.engine.org_plan_gen(org_id),
      db_plan_gen: self.engine.db_plan_gen(org_id, db_id),
      table_locks,
      can_fast_exec,
    })
  }

  /// Binds one statement text into a fresh cache entry without storing it.
  fn bind_plan(
    &self,
    catalog: &EmbedCatalog,
    bind_text: &str,
    original_sql: &str,
  ) -> PgResult<Rc<CachedPlanEntry>> {
    let (ctx, role) = self.binder_inputs();
    let raw_plan = bind_sql(catalog, ctx, role, bind_text).map_err(plan_diag)?;
    Ok(self.finish_bind_plan(catalog, original_sql, raw_plan))
  }

  /// Binds one SQL `PREPARE` statement with its declared parameter types.
  fn bind_plan_prepared(
    &self,
    catalog: &EmbedCatalog,
    bind_text: &str,
    original_sql: &str,
    param_type_li: &[SqlType],
    declared_cnt: Option<usize>,
  ) -> PgResult<Rc<CachedPlanEntry>> {
    let (ctx, role) = self.binder_inputs();
    let raw_plan =
      Binder::bind_sql_prepared(catalog, ctx, role, bind_text, param_type_li, declared_cnt)
        .map_err(plan_diag)?;
    Ok(self.finish_bind_plan(catalog, original_sql, raw_plan))
  }

  /// Builds the binder context and role snapshot of this session.
  fn binder_inputs(&self) -> (BindContext<PgDialect>, RoleContext) {
    let search_li = util::effective_search_path(Some(&self.guc.map));
    let path_ref_li: Vec<&str> = search_li.iter().map(String::as_str).collect();
    let tz = self.effective_time_zone_str();
    let ctx = BindContext::new(
      OrgId::new(self.identity.auth.tenant_id.get()),
      DatabaseId::new(self.identity.auth.db_id.get()),
      self.identity.auth.db_name.as_ref(),
      self.identity.auth.principal_name.as_ref(),
    )
    .with_search_path(&path_ref_li)
    .with_time_zone(tz);
    let role = RoleContext {
      role_id: RoleId::new(self.identity.auth.principal_id.get()),
      is_superuser: self.identity.auth.is_superuser,
      bypass_rls: self.identity.bypass_rls,
      cap_mask: if self.identity.auth.is_superuser {
        CapMask::ALL
      } else {
        CapMask::from_raw(0)
      },
    };
    (ctx, role)
  }

  /// Optimizes and caches one freshly bound plan through the unified logical
  /// pipeline.
  fn finish_bind_plan(
    &self,
    catalog: &EmbedCatalog,
    original_sql: &str,
    mut raw_plan: PlanIr,
  ) -> Rc<CachedPlanEntry> {
    let _ = OptimizerPipeline::optimize_logical(&mut raw_plan, dialect_policy::<PgDialect>());
    let plan = Rc::new(raw_plan);
    let repl_candidate =
      plan.stmt_kind() == StmtKind::Select && super::repl_pub::is_repl_pub_candidate(original_sql);
    let can_fast_exec =
      is_query_or_dml_plan(&plan) && !is_single_row_routine_call_plan(&plan) && !repl_candidate;
    self.build_cached_entry(original_sql, plan, can_fast_exec, catalog)
  }

  fn cache_insert_with_epoch(
    &self,
    key_sql: &str,
    param_type_li: &[SqlType],
    entry: &Rc<CachedPlanEntry>,
    epoch: u64,
  ) {
    if !self.txn.index_overlay.borrow().is_empty() {
      return;
    }
    let key = self.plan_key_with_epoch(key_sql, param_type_li, &entry.table_ver_li, epoch);
    self
      .engine
      .plan_cache()
      .borrow_mut()
      .insert(key, Rc::clone(entry));
  }

  fn cache_insert(&self, key_sql: &str, param_type_li: &[SqlType], entry: &Rc<CachedPlanEntry>) {
    self.cache_insert_with_epoch(key_sql, param_type_li, entry, PLAN_KEY_EPOCH);
  }

  /// Binds a statement whose key carries explicit parameter types.
  pub(super) fn bind_cached_typed(
    &mut self,
    catalog: &EmbedCatalog,
    sql: &str,
    param_type_li: &[SqlType],
  ) -> PgResult<Rc<CachedPlanEntry>> {
    if let Some(hit) = self.lookup_plan_cache(sql, param_type_li) {
      return Ok(hit);
    }
    let entry = self.bind_plan(catalog, sql, sql)?;
    self.cache_insert(sql, param_type_li, &entry);
    Ok(entry)
  }

  /// Binds one SQL `PREPARE` statement, reusing the shared plan cache.
  pub(super) fn bind_cached_prepared(
    &mut self,
    catalog: &EmbedCatalog,
    sql: &str,
    param_type_li: &[SqlType],
    declared_cnt: Option<usize>,
  ) -> PgResult<Rc<CachedPlanEntry>> {
    if let Some(hit) = self.lookup_plan_cache(sql, param_type_li) {
      let types_match = declared_cnt.is_none()
        || (hit.plan.param_li().len() == param_type_li.len()
          && hit
            .plan
            .param_li()
            .iter()
            .zip(param_type_li)
            .all(|(info, ty)| *ty == SqlType::Unknown || info.sql_type == *ty));
      if types_match {
        return Ok(hit);
      }
    }
    let entry = self.bind_plan_prepared(catalog, sql, sql, param_type_li, declared_cnt)?;
    self.cache_insert(sql, param_type_li, &entry);
    Ok(entry)
  }

  /// Binds a statement for execution, auto-parameterizing literal-only SQL
  /// when the bound plan can run entirely from the extracted literal values.
  ///
  /// Returns the cached entry and the extracted literal parameters when the
  /// statement was parameterized; callers then execute the plan with those
  /// values in placeholder order.
  pub(super) fn bind_planned(
    &mut self,
    catalog: &EmbedCatalog,
    sql: &str,
    param_li: &[OwnedDatum],
  ) -> PgResult<PlannedEntry> {
    if param_li.is_empty() {
      let mut checked_raw = false;
      if !is_explain_sql(sql) {
        let key_normalized = normalize_sql_key(sql);
        if key_normalized.text != sql {
          if let Some(hit) = self.lookup_plan_cache_with_epoch(
            &key_normalized.text,
            &key_normalized.param_type_li,
            AUTO_PARAM_KEY_EPOCH,
          ) && let Some(literal_li) = literal_param_li(&key_normalized, &hit.plan)
          {
            return Ok((hit, Some(literal_li)));
          }
          checked_raw = true;
          if let Some(hit) = self.lookup_plan_cache(sql, &[]) {
            return Ok((hit, None));
          }
          if let Ok(entry) = self.bind_plan(catalog, &key_normalized.text, sql)
            && entry.plan.stmt_kind() != StmtKind::Explain
            && let Some(literal_li) = literal_param_li(&key_normalized, &entry.plan)
          {
            self.cache_insert_with_epoch(
              &key_normalized.text,
              &key_normalized.param_type_li,
              &entry,
              AUTO_PARAM_KEY_EPOCH,
            );
            return Ok((entry, Some(literal_li)));
          }
        }
      }
      if !checked_raw && let Some(hit) = self.lookup_plan_cache(sql, &[]) {
        return Ok((hit, None));
      }
      let entry = self.bind_plan(catalog, sql, sql)?;
      self.cache_insert(sql, &[], &entry);
      return Ok((entry, None));
    }
    let param_type_li = param_datum_type_li(param_li);
    if let Some(hit) = self.lookup_plan_cache(sql, &param_type_li) {
      return Ok((hit, None));
    }
    let entry = self.bind_plan(catalog, sql, sql)?;
    self.cache_insert(sql, &param_type_li, &entry);
    Ok((entry, None))
  }

  pub(super) async fn exec_planned(&mut self, req: DispatchReq<'_>) -> PgResult<()> {
    let DispatchReq {
      sql,
      budget,
      abort,
      max_row,
      param_li,
      result_fmt_li,
    } = req;
    let mut param_li = param_li;
    let mut literal_li_bound = false;
    let mut catalog = pinned(|| self.catalog_snapshot(budget)).await?;
    let entry = match self.bind_planned(&catalog, sql, &param_li) {
      Ok((entry, literal_li)) => {
        if let Some(literal_li) = literal_li {
          param_li = literal_li;
          literal_li_bound = true;
        }
        entry
      }
      Err(diag) if self.stale_bind_retry(&diag) => {
        let undefined_function = diag.sqlstate == SQLSTATE_UNDEFINED_FUNCTION;
        catalog = pinned(|| self.refresh_stale_catalog(budget)).await?;
        if undefined_function
          && is_tier2_candidate(sql)
          && pinned(|| {
            self.exec_tier2(Tier2ExecReq {
              text: sql,
              budget,
              abort,
              param_li: &param_li,
              result_fmt_li,
            })
          })
          .await?
        {
          return Ok(());
        }
        let (entry, literal_li) = self.bind_planned(&catalog, sql, &param_li)?;
        if let Some(literal_li) = literal_li {
          param_li = literal_li;
          literal_li_bound = true;
        }
        entry
      }
      Err(diag) => return Err(diag),
    };
    // Only an autocommit statement replays after a stale schema fence; an
    // explicit transaction must surface its own `40001`.
    let retry_param_li =
      (self.txn.state == TransactionStatus::Idle && !param_li.is_empty()).then(|| param_li.clone());
    let outcome = self
      .run_plan(PlanRunReq {
        sql,
        plan: Rc::clone(&entry.plan),
        point_fast: entry.point_fast.clone(),
        point_update: entry.point_update.clone(),
        col_name_li: Some(Rc::clone(&entry.col_name_li)),
        col_ty_li: Some(Rc::clone(&entry.col_ty_li)),
        col_tymod_li: Some(Rc::clone(&entry.col_tymod_li)),
        budget,
        abort,
        max_row,
        param_li,
        result_fmt_li,
        catalog: Rc::clone(&catalog),
      })
      .await;
    if outcome.is_err() && self.take_stale_schema_retry() {
      let catalog = pinned(|| self.refresh_stale_catalog(budget)).await?;
      let retry_input = if literal_li_bound {
        &[][..]
      } else {
        retry_param_li.as_deref().unwrap_or(&[])
      };
      let (entry, literal_li) = self.bind_planned(&catalog, sql, retry_input)?;
      let retry_param_li = literal_li.or(retry_param_li).unwrap_or_default();
      self.reset_output();
      return self
        .run_plan(PlanRunReq {
          sql,
          plan: Rc::clone(&entry.plan),
          point_fast: entry.point_fast.clone(),
          point_update: entry.point_update.clone(),
          col_name_li: Some(Rc::clone(&entry.col_name_li)),
          col_ty_li: Some(Rc::clone(&entry.col_ty_li)),
          col_tymod_li: Some(Rc::clone(&entry.col_tymod_li)),
          budget,
          abort,
          max_row,
          param_li: retry_param_li,
          result_fmt_li,
          catalog,
        })
        .await;
    }
    outcome
  }
}

/// Maps client-declared parameter OIDs into the plan cache's type list.
pub(super) fn param_type_li_from_oid_li(param_oid_li: &[u32]) -> Vec<SqlType> {
  param_oid_li
    .iter()
    .map(|oid| OidMap::from_oid(Oid::new(*oid)).unwrap_or(SqlType::Unknown))
    .collect()
}

/// Whether `plan` is a single-row `SELECT fn(...)` routine projection whose
/// execution may be intercepted on the Tier-2 path.
fn is_single_row_routine_call_plan(plan: &PlanIr) -> bool {
  if plan.stmt_kind() != StmtKind::Select
    || !plan.source_li().is_empty()
    || plan.output_li().len() != 1
  {
    return false;
  }
  let Some(PlanNode::Project { input, item_li }) = plan.node_li.get(plan.root.index()) else {
    return false;
  };
  if !matches!(plan.node_li.get(input.index()), Some(PlanNode::SingleRow)) || item_li.len() != 1 {
    return false;
  }
  let Some(item) = plan.project_item_li.get(item_li.start as usize) else {
    return false;
  };
  matches!(
    plan.expr_node_li.get(item.expr.index()),
    Some(ExprNode::FuncCall { .. } | ExprNode::SqlUdf(_))
  )
}

/// Whether `sql` starts with the `EXPLAIN` keyword so literal statistics remain intact.
fn is_explain_sql(sql: &str) -> bool {
  let trimmed = sql.trim_start();
  let word = trimmed
    .split(|ch: char| ch.is_whitespace() || ch == '(')
    .next()
    .unwrap_or("");
  word.eq_ignore_ascii_case("EXPLAIN")
}

/// Real parameter types of already decoded bind parameters.
fn param_datum_type_li(param_li: &[OwnedDatum]) -> Vec<SqlType> {
  param_li
    .iter()
    .map(|value| value.sql_type().unwrap_or(SqlType::Unknown))
    .collect()
}

/// Decodes the extracted literal values of a normalized statement against the
/// plan's inferred parameter types.
///
/// Returns `None` when the plan cannot be executed from the literal values
/// alone, so the caller binds the original statement text instead.
fn literal_param_li(normalized: &NormalizedSql, plan: &PlanIr) -> Option<Vec<OwnedDatum>> {
  if normalized.param_text_li.len() != plan.param_li().len() {
    return None;
  }
  if plan
    .output_li()
    .iter()
    .any(|output| output.sql_type == SqlType::Unknown)
  {
    return None;
  }
  let mut out = Vec::with_capacity(normalized.param_text_li.len());
  for (index, raw) in normalized.param_text_li.iter().enumerate() {
    let ty = plan.param_li().get(index)?.sql_type;
    if !matches!(
      ty,
      SqlType::Bool
        | SqlType::Int1
        | SqlType::Uint1
        | SqlType::Int2
        | SqlType::Uint2
        | SqlType::Int4
        | SqlType::Uint4
        | SqlType::Int8
        | SqlType::Uint8
        | SqlType::Float4
        | SqlType::Float8
        | SqlType::Numeric
        | SqlType::Text
        | SqlType::Oid
        | SqlType::Date
        | SqlType::Timestamp
        | SqlType::TimestampTz
        | SqlType::Time
        | SqlType::TimeTz
        | SqlType::Uuid
    ) {
      return None;
    }
    let literal_ty = normalized
      .param_type_li
      .get(index)
      .copied()
      .unwrap_or(SqlType::Unknown);
    if matches!(literal_ty, SqlType::Int8 | SqlType::Float8)
      && matches!(
        ty,
        SqlType::Numeric
          | SqlType::Text
          | SqlType::Varchar
          | SqlType::Bpchar
          | SqlType::Char
          | SqlType::Name
          | SqlType::Json
          | SqlType::Jsonb
          | SqlType::Xml
      )
    {
      // A numeric literal bound to a parameter whose inferred type is
      // `numeric` (for example inside `1 + 2` or a numeric column) changes
      // downstream overload and arithmetic typing, so bind the original SQL.
      return None;
    }
    let mut buf = DecodeBuf::new();
    let datum = buf.decode_text(ty, raw.as_bytes()).ok()?;
    out.push(OwnedDatum::from(datum));
  }
  Some(out)
}

/// Whether the live table layout adds, drops, renames or moves a table.
///
/// A pure in-place descriptor version bump can prune just the affected plans;
/// any layout change can change name resolution, so every plan must be dropped.
pub(super) fn table_layout_changed<'a, 'b, A, B>(prev: A, next: B) -> bool
where
  A: IntoIterator<Item = (TableId, SchemaId, &'a str)>,
  B: IntoIterator<Item = (TableId, SchemaId, &'b str)>,
{
  let prev_iter = prev.into_iter();
  let (lower, _) = prev_iter.size_hint();
  let mut prev_map = HashMap::with_capacity(lower);
  for (table_id, schema_id, name) in prev_iter {
    prev_map.insert(table_id, (schema_id, name));
  }
  let mut next_cnt = 0_usize;
  for (table_id, schema_id, name) in next {
    next_cnt = next_cnt.saturating_add(1);
    let Some(&(prev_schema_id, prev_name)) = prev_map.get(&table_id) else {
      return true;
    };
    if prev_schema_id != schema_id || prev_name != name {
      return true;
    }
  }
  next_cnt != prev_map.len()
}
