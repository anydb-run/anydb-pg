//! `ANALYZE` target parsing and catalog resolution.

use anydb_kv::KvClient;
use anydb_pg_parser::{AstArena, Node, NodeList, Stmt, parse};

use super::*;

impl<B: KvClient> EmbedSqlSession<B> {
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
    if target_li.is_empty() {
      self.output.out_tag = String::from("ANALYZE");
      return Ok(());
    }
    let txn_rc = Rc::new(Mutex::new(
      self
        .engine
        .begin_aux_txn(budget)
        .await
        .map_err(store_diag)?,
    ));
    let outcome =
      execute_analyze(&self.engine, Rc::clone(&txn_rc), &target_li, budget, abort).await;
    match outcome {
      Ok(()) => {
        let mut txn = txn_rc.lock().await;
        txn.commit().await.map_err(store_diag)?;
        self.output.out_tag = String::from("ANALYZE");
        Ok(())
      }
      Err(err) => {
        let mut txn = txn_rc.lock().await;
        let _ = txn.rollback().await;
        Err(err)
      }
    }
  }

  /// Resolves parsed `ANALYZE` targets against the session catalog.
  pub(super) fn analyze_target_li(&self, spec_li: &[AnalyzeSpec]) -> PgResult<Vec<AnalyzeTarget>> {
    let dir = self.engine.catalog.dir.borrow();
    if spec_li.is_empty() {
      let mut out = Vec::new();
      for (_, embed) in dir.table_li(self.identity.auth.org_id, self.identity.auth.db_id) {
        if self.identity.auth.is_superuser || embed.meta.owner == self.identity.auth.role_id {
          out.push(analyze_target(embed.meta.clone(), &[])?);
        }
      }
      return Ok(out);
    }
    let mut out = Vec::with_capacity(spec_li.len());
    for spec in spec_li {
      let Some(embed) = analyze_relation(
        &dir,
        self.identity.auth.org_id,
        self.identity.auth.db_id,
        &spec.part_li,
      ) else {
        return Err(pg_error(
          SQLSTATE_UNDEFINED_TABLE,
          format!("relation \"{}\" does not exist", spec.part_li.join(".")),
        ));
      };
      if !self.identity.auth.is_superuser && embed.meta.owner != self.identity.auth.role_id {
        return Err(pg_error(
          SQLSTATE_INSUFFICIENT_PRIVILEGE,
          format!("must be owner of table {}", embed.meta.name.as_str()),
        ));
      }
      out.push(analyze_target(embed.meta.clone(), &spec.col_li)?);
    }
    Ok(out)
  }
}

/// One parsed `ANALYZE` relation target.
pub(super) struct AnalyzeSpec {
  /// Identifier parts of the relation, outermost schema first.
  part_li: Vec<String>,
  /// Explicit column names; empty analyzes every column.
  col_li: Vec<String>,
}

/// Extracts [`AnalyzeSpec`] entries from a parsed relation target list.
fn analyze_spec_li(arena: &AstArena<'_>, table_li: NodeList) -> Vec<AnalyzeSpec> {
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

/// Resolves one parsed relation path against the catalog directory.
pub(super) fn analyze_relation<'a>(
  dir: &'a OrgCatalog,
  org_id: OrgId,
  db_id: DatabaseId,
  part_li: &[String],
) -> Option<&'a EmbedTable> {
  let name = part_li.last()?;
  if part_li.len() < 2 {
    return dir.table(org_id, db_id, name);
  }
  let schema_name = part_li.get(part_li.len() - 2)?;
  let schema = dir.schema(org_id, db_id, schema_name)?;
  dir.table_in(org_id, db_id, schema.schema_id, name)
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
