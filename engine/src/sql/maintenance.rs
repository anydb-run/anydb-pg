//! `ANALYZE` target parsing and catalog resolution.

use anydb_base::DatabaseId;
use anydb_pg_parser::{AstArena, Node, NodeList, Stmt, parse};
use anydb_spi_kv::KvStore;

use super::*;
use crate::{
  engine::{OrgId, RoleId},
  sql::{ddl::context::resolve_object_schema, util::effective_search_path},
};

impl<B: KvStore + Clone + 'static> EmbedSqlSession<B> {
  /// Collects statistics for `ANALYZE` / `ANALYSE`.
  ///
  /// Statistics are maintenance data, so they commit through an auxiliary
  /// transaction even when the statement runs inside an explicit transaction.
  pub(super) async fn exec_analyze(
    &mut self,
    text: &str,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<()> {
    if abort.is_aborted() {
      return Err(pg_error(SQLSTATE_QUERY_CANCELED, "canceling statement"));
    }
    let parsed = parse(text).map_err(|err| pg_error(SQLSTATE_SYNTAX_ERROR, err.to_string()))?;
    let Some(&stmt_id) = parsed.stmt_li.first() else {
      self.output.out_tag = String::from("ANALYZE");
      return Ok(());
    };
    let Stmt::Analyze(analyze) = parsed.stmt(stmt_id) else {
      return Err(pg_error(
        SQLSTATE_SYNTAX_ERROR,
        "syntax error in ANALYZE statement",
      ));
    };
    let spec_li = analyze_spec_li(&parsed.arena, analyze.table_li);
    let target_li = self.analyze_target_li(&spec_li)?;
    if !target_li.is_empty() {
      self.run_analyze_targets(&target_li, budget, abort).await?;
    }
    self.output.out_tag = String::from("ANALYZE");
    Ok(())
  }

  /// Runs statistics collection for resolved targets in one auxiliary transaction.
  pub(super) async fn run_analyze_targets(
    &self,
    target_li: &[AnalyzeTarget],
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<()> {
    let txn_rc = Rc::new(Mutex::new(
      self
        .engine
        .begin_aux_txn(budget)
        .await
        .map_err(store_diag)?,
    ));
    let pending =
      match execute_analyze(&self.engine, Rc::clone(&txn_rc), target_li, budget, abort).await {
        Ok(pending) => pending,
        Err(err) => {
          let mut txn = txn_rc.lock().await;
          let _ = txn.rollback().await;
          return Err(err);
        }
      };
    {
      let mut txn = txn_rc.lock().await;
      txn.commit().await.map_err(store_diag)?;
    }
    for (org_id, db_id, delta) in pending.take() {
      self.engine.runtime.meta_usage.record(org_id, db_id, delta);
    }
    Ok(())
  }

  /// Resolves parsed `ANALYZE` targets against the session catalog.
  pub(super) fn analyze_target_li(&self, spec_li: &[AnalyzeSpec]) -> PgResult<Vec<AnalyzeTarget>> {
    if spec_li.is_empty() {
      let dir = self.engine.catalog.dir.borrow();
      let mut out = Vec::new();
      for (_, embed) in dir.table_li(
        OrgId::new(self.identity.auth.tenant_id.get()),
        DatabaseId::new(self.identity.auth.db_id.get()),
      ) {
        if self.identity.auth.is_superuser
          || embed.meta.owner == RoleId::new(self.identity.auth.principal_id.get())
        {
          out.push(analyze_target(embed.meta.clone(), &[])?);
        }
      }
      return Ok(out);
    }
    let search_li = effective_search_path(Some(&self.guc.map));
    let mut out = Vec::with_capacity(spec_li.len());
    for spec in spec_li {
      let meta = self.resolve_target_relation(spec, &search_li)?;
      out.push(analyze_target(meta, &spec.col_li)?);
    }
    Ok(out)
  }

  /// Validates relation targets for a maintenance command without analyzing them.
  pub(super) fn validate_target_li(&self, spec_li: &[AnalyzeSpec]) -> PgResult<()> {
    let search_li = effective_search_path(Some(&self.guc.map));
    for spec in spec_li {
      let _ = self.resolve_target_relation(spec, &search_li)?;
    }
    Ok(())
  }

  /// Resolves one target and enforces ownership.
  fn resolve_target_relation(
    &self,
    spec: &AnalyzeSpec,
    search_li: &[String],
  ) -> PgResult<TableMeta> {
    let Some(meta) =
      resolve_relation_meta(&self.engine, &self.identity.auth, &spec.part_li, search_li)
    else {
      return Err(pg_error(
        SQLSTATE_UNDEFINED_TABLE,
        format!("relation \"{}\" does not exist", spec.part_li.join(".")),
      ));
    };
    if !self.identity.auth.is_superuser
      && meta.owner != RoleId::new(self.identity.auth.principal_id.get())
    {
      return Err(pg_error(
        SQLSTATE_INSUFFICIENT_PRIVILEGE,
        format!("must be owner of table {}", meta.name.as_str()),
      ));
    }
    Ok(meta)
  }
}

/// One parsed relation target.
pub(super) struct AnalyzeSpec {
  /// Identifier parts of the relation, outermost schema first.
  part_li: Vec<String>,
  /// Explicit column names; empty analyzes every column.
  col_li: Vec<String>,
}

/// Extracts [`AnalyzeSpec`] entries from a parsed relation target list.
pub(super) fn analyze_spec_li(arena: &AstArena<'_>, table_li: NodeList) -> Vec<AnalyzeSpec> {
  let mut out = Vec::new();
  for &id in arena.list_slice(table_li) {
    match arena.node(id) {
      Node::RelationTarget {
        part_li, col_li, ..
      } => out.push(AnalyzeSpec {
        part_li: node_ident_li(arena, *part_li),
        col_li: node_ident_li(arena, *col_li),
      }),
      Node::Name { part_li, .. } => out.push(AnalyzeSpec {
        part_li: node_ident_li(arena, *part_li),
        col_li: Vec::new(),
      }),
      _ => {}
    }
  }
  out
}

/// Collects identifier strings from an AST identifier list.
fn node_ident_li(arena: &AstArena<'_>, list: NodeList) -> Vec<String> {
  arena
    .list_slice(list)
    .iter()
    .filter_map(|&id| match arena.node(id) {
      Node::Ident(ident) => Some(ident.as_str().to_owned()),
      _ => None,
    })
    .collect()
}

/// Resolves one relation path through `search_path` against the catalog.
pub(super) fn resolve_relation_meta<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  part_li: &[String],
  search_li: &[String],
) -> Option<TableMeta> {
  let (schema_id, name) =
    resolve_object_schema(engine, auth, part_li, search_li, |schema_id, name| {
      engine
        .catalog
        .dir
        .borrow()
        .table_in(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          schema_id,
          name,
        )
        .is_some()
    })?;
  engine
    .catalog
    .dir
    .borrow()
    .table_in(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      schema_id,
      &name,
    )
    .map(|embed| embed.meta.clone())
}

/// Resolves one relation and its column names into an analyze target.
pub(super) fn analyze_target(meta: TableMeta, col_name_li: &[String]) -> PgResult<AnalyzeTarget> {
  let column_id_li = if col_name_li.is_empty() {
    meta
      .column_li
      .iter()
      .filter(|col| !col.dropped)
      .map(|col| col.col_id)
      .collect()
  } else {
    let mut out = Vec::with_capacity(col_name_li.len());
    for name in col_name_li {
      let Some(col) = meta
        .column_li
        .iter()
        .find(|col| !col.dropped && col.name.as_str().eq_ignore_ascii_case(name))
      else {
        return Err(pg_error(
          SQLSTATE_UNDEFINED_COLUMN,
          format!(
            "column \"{name}\" of relation \"{}\" does not exist",
            meta.name.as_str()
          ),
        ));
      };
      out.push(col.col_id);
    }
    out
  };
  Ok(AnalyzeTarget { meta, column_id_li })
}
