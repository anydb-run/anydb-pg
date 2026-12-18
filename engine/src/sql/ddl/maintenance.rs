//! Heap-maintenance and catalog-utility statements the planner does not model.
//!
//! TiKV MVCC garbage collection and secondary-index maintenance run online, so
//! `VACUUM`, `REINDEX` and `CLUSTER` have no local heap to rewrite. These
//! commands still parse and validate their targets against the live catalog,
//! and `VACUUM ANALYZE` collects statistics through the regular analyze path.

use anydb_kv::KvClient;
use anydb_pg_err::SQLSTATE_UNDEFINED_DATABASE;
use anydb_pg_parser::{ReindexKind, VacuumStmt};
use hio_sync::AbortToken;

use super::{context::resolve_object_schema, prelude::*};
use crate::{
  engine::OrgCatalog,
  sql::{
    EmbedSqlSession,
    exec_bridge::{AnalyzeTarget, execute_analyze},
    maintenance::{analyze_relation, analyze_target},
  },
};

impl<B: KvClient> EmbedSqlSession<B> {
  /// Accepts maintenance and catalog-utility statements the planner does not
  /// model.
  ///
  /// TiKV MVCC garbage collection and secondary-index maintenance run online,
  /// so there is no heap to rewrite and no index to rebuild. Each command
  /// still parses and validates its target against the live catalog before it
  /// is acknowledged, instead of returning a tag blindly.
  pub(crate) async fn exec_maintenance(
    &mut self,
    text: &str,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<Option<&'static str>> {
    let Ok(parsed) = parse(text) else {
      return Ok(None);
    };
    let Some(&stmt_id) = parsed.stmt_li.first() else {
      return Ok(None);
    };
    match parsed.stmt(stmt_id) {
      Stmt::Vacuum(_) => {
        self.exec_vacuum(text, budget, abort).await?;
        Ok(Some("VACUUM"))
      }
      Stmt::Reindex(_) => {
        self.check_reindex(text)?;
        Ok(Some("REINDEX"))
      }
      Stmt::Cluster(_) => {
        self.check_cluster(text)?;
        Ok(Some("CLUSTER"))
      }
      Stmt::Comment(_) => {
        self.check_comment(text)?;
        Ok(Some("COMMENT"))
      }
      _ => Ok(None),
    }
  }

  /// Validates `VACUUM` targets and collects statistics for `VACUUM ANALYZE`.
  async fn exec_vacuum(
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
      return Ok(());
    };
    let Stmt::Vacuum(vacuum) = parsed.stmt(stmt_id) else {
      return Ok(());
    };
    let analyze = has_analyze_option(&parsed.arena, vacuum.option_li);
    let target_li = self.vacuum_target_li(&parsed.arena, vacuum, analyze)?;
    if !analyze || target_li.is_empty() {
      return Ok(());
    }
    // Statistics are maintenance data, so they commit through an auxiliary
    // transaction even inside an explicit transaction.
    let txn_rc = Rc::new(Mutex::new(
      self
        .engine
        .begin_aux_txn(budget)
        .await
        .map_err(store_diag)?,
    ));
    match execute_analyze(&self.engine, Rc::clone(&txn_rc), &target_li, budget, abort).await {
      Ok(()) => {
        let mut txn = txn_rc.lock().await;
        txn.commit().await.map_err(store_diag)?;
        Ok(())
      }
      Err(err) => {
        let mut txn = txn_rc.lock().await;
        let _ = txn.rollback().await;
        Err(err)
      }
    }
  }

  /// Resolves the relations named by one `VACUUM`.
  fn vacuum_target_li(
    &self,
    arena: &AstArena<'_>,
    vacuum: &VacuumStmt,
    analyze: bool,
  ) -> PgResult<Vec<AnalyzeTarget>> {
    let dir = self.engine.catalog.dir.borrow();
    let node_li = arena.list_slice(vacuum.table_li);
    if node_li.is_empty() {
      if !analyze {
        return Ok(Vec::new());
      }
      let mut out = Vec::new();
      for (_, embed) in dir.table_li(self.identity.auth.org_id, self.identity.auth.db_id) {
        if self.identity.auth.is_superuser || embed.meta.owner == self.identity.auth.role_id {
          out.push(analyze_target(embed.meta.clone(), &[])?);
        }
      }
      return Ok(out);
    }
    let mut out = Vec::with_capacity(node_li.len());
    for &id in node_li {
      let (part_li, col_li) = match arena.node(id) {
        Node::RelationTarget {
          part_li, col_li, ..
        } => (
          ident_name_li(arena, *part_li),
          ident_name_li(arena, *col_li),
        ),
        _ => (name_part_li(arena, id), Vec::new()),
      };
      let Some(embed) = analyze_relation(
        &dir,
        self.identity.auth.org_id,
        self.identity.auth.db_id,
        &part_li,
      ) else {
        return Err(pg_error(
          SQLSTATE_UNDEFINED_TABLE,
          format!("relation \"{}\" does not exist", part_li.join(".")),
        ));
      };
      if !self.identity.auth.is_superuser && embed.meta.owner != self.identity.auth.role_id {
        return Err(pg_error(
          SQLSTATE_INSUFFICIENT_PRIVILEGE,
          format!("must be owner of table {}", embed.meta.name.as_str()),
        ));
      }
      if analyze {
        out.push(analyze_target(embed.meta.clone(), &col_li)?);
      }
    }
    Ok(out)
  }

  /// Validates one `REINDEX` target.
  fn check_reindex(&self, text: &str) -> PgResult<()> {
    let parsed = parse(text).map_err(|err| pg_error(SQLSTATE_SYNTAX_ERROR, err.to_string()))?;
    let Some(&stmt_id) = parsed.stmt_li.first() else {
      return Ok(());
    };
    let Stmt::Reindex(reindex) = parsed.stmt(stmt_id) else {
      return Err(pg_error(SQLSTATE_SYNTAX_ERROR, "REINDEX requires a target"));
    };
    let part_li = ident_name_li(&parsed.arena, reindex.target);
    match reindex.kind {
      ReindexKind::Database => self.check_database_target(&part_li)?,
      ReindexKind::Schema => self.check_schema_target(&part_li, "REINDEX")?,
      ReindexKind::Table => self.check_table_target(&part_li, "REINDEX")?,
      ReindexKind::Index => self.check_index_target(&part_li)?,
      ReindexKind::System => {}
    }
    Ok(())
  }

  /// Validates one `CLUSTER` target, if any.
  fn check_cluster(&self, text: &str) -> PgResult<()> {
    let parsed = parse(text).map_err(|err| pg_error(SQLSTATE_SYNTAX_ERROR, err.to_string()))?;
    let Some(&stmt_id) = parsed.stmt_li.first() else {
      return Ok(());
    };
    let Stmt::Cluster(cluster) = parsed.stmt(stmt_id) else {
      return Ok(());
    };
    let part_li = ident_name_li(&parsed.arena, cluster.table);
    if part_li.is_empty() {
      return Ok(());
    }
    let dir = self.engine.catalog.dir.borrow();
    let Some(embed) = analyze_relation(
      &dir,
      self.identity.auth.org_id,
      self.identity.auth.db_id,
      &part_li,
    ) else {
      return Err(pg_error(
        SQLSTATE_UNDEFINED_TABLE,
        format!("relation \"{}\" does not exist", part_li.join(".")),
      ));
    };
    self.require_owner(&embed.meta)?;
    if let Some(index_list) = cluster.index {
      let index_part_li = ident_name_li(&parsed.arena, index_list);
      let index_name = index_part_li.last().map(String::as_str).unwrap_or_default();
      if index_name.is_empty() {
        return Err(pg_error(
          SQLSTATE_SYNTAX_ERROR,
          "CLUSTER index name is empty",
        ));
      }
      let in_meta = embed
        .meta
        .index_li
        .iter()
        .any(|index| index.name.as_str().eq_ignore_ascii_case(index_name));
      if !in_meta {
        return Err(pg_error(
          SQLSTATE_UNDEFINED_OBJECT,
          format!("index \"{index_name}\" does not exist"),
        ));
      }
    }
    Ok(())
  }

  /// Validates one `COMMENT ON` target.
  fn check_comment(&self, text: &str) -> PgResult<()> {
    let parsed = parse(text).map_err(|err| pg_error(SQLSTATE_SYNTAX_ERROR, err.to_string()))?;
    let Some(&stmt_id) = parsed.stmt_li.first() else {
      return Ok(());
    };
    let Stmt::Comment(comment) = parsed.stmt(stmt_id) else {
      return Ok(());
    };
    let arena = &parsed.arena;
    let mut kind = ident_name_li(arena, comment.kind)
      .into_iter()
      .next()
      .map(|word| word.to_ascii_lowercase())
      .unwrap_or_default();
    let object_part_full_li = ident_name_li(arena, comment.object);
    // A `materialized view` target carries the redundant leading `view` word;
    // reborrowing the tail keeps the name order intact without an O(n) shift.
    let object_part_li = if kind == "materialized"
      && object_part_full_li
        .first()
        .is_some_and(|part| part.eq_ignore_ascii_case("view"))
    {
      kind = String::from("materialized view");
      &object_part_full_li[1..]
    } else {
      &object_part_full_li[..]
    };
    if object_part_li.is_empty() {
      return Err(pg_error(SQLSTATE_SYNTAX_ERROR, "COMMENT target is empty"));
    }
    let search_li = effective_search_path(Some(&self.guc.map));
    let dir = self.engine.catalog.dir.borrow();
    match kind.as_str() {
      "table" | "foreign table" => {
        if analyze_relation(
          &dir,
          self.identity.auth.org_id,
          self.identity.auth.db_id,
          object_part_li,
        )
        .is_none()
        {
          return Err(pg_error(
            SQLSTATE_UNDEFINED_TABLE,
            format!("relation \"{}\" does not exist", object_part_li.join(".")),
          ));
        }
      }
      "view" | "materialized view" => {
        if !view_exists(
          &self.engine,
          &self.identity.auth,
          object_part_li,
          &search_li,
        ) {
          return Err(pg_error(
            SQLSTATE_UNDEFINED_TABLE,
            format!("relation \"{}\" does not exist", object_part_li.join(".")),
          ));
        }
      }
      "index" => {
        let index_name = object_part_li
          .last()
          .map(String::as_str)
          .unwrap_or_default();
        if self.find_index_owner_table(&dir, object_part_li).is_none() {
          return Err(pg_error(
            SQLSTATE_UNDEFINED_OBJECT,
            format!("index \"{index_name}\" does not exist"),
          ));
        }
      }
      "schema" => {
        let schema = object_part_li
          .last()
          .map(String::as_str)
          .unwrap_or_default();
        if dir
          .schema(self.identity.auth.org_id, self.identity.auth.db_id, schema)
          .is_none()
        {
          return Err(pg_error(
            "3F000",
            format!("schema \"{schema}\" does not exist"),
          ));
        }
      }
      "database" => {
        let name = object_part_li
          .last()
          .map(String::as_str)
          .unwrap_or_default();
        if !dir
          .database_name(self.identity.auth.org_id, self.identity.auth.db_id)
          .is_some_and(|db_name| db_name.eq_ignore_ascii_case(name))
        {
          return Err(pg_error(
            SQLSTATE_UNDEFINED_DATABASE,
            format!("database \"{name}\" does not exist"),
          ));
        }
      }
      "column" => {
        let Some((column, table_part_li)) = object_part_li.split_last() else {
          return Err(pg_error(
            SQLSTATE_SYNTAX_ERROR,
            "COMMENT column target is empty",
          ));
        };
        let Some(embed) = analyze_relation(
          &dir,
          self.identity.auth.org_id,
          self.identity.auth.db_id,
          table_part_li,
        ) else {
          return Err(pg_error(
            SQLSTATE_UNDEFINED_TABLE,
            format!("relation \"{}\" does not exist", table_part_li.join(".")),
          ));
        };
        if !embed
          .meta
          .column_li
          .iter()
          .any(|col| !col.dropped && col.name.as_str().eq_ignore_ascii_case(column))
        {
          return Err(pg_error(
            SQLSTATE_UNDEFINED_COLUMN,
            format!("column \"{column}\" does not exist"),
          ));
        }
      }
      _ => {}
    }
    Ok(())
  }

  /// Validates a `REINDEX DATABASE` target.
  fn check_database_target(&self, part_li: &[String]) -> PgResult<()> {
    let Some(name) = part_li.last() else {
      return Ok(());
    };
    let dir = self.engine.catalog.dir.borrow();
    if !dir
      .database_name(self.identity.auth.org_id, self.identity.auth.db_id)
      .is_some_and(|db_name| db_name.eq_ignore_ascii_case(name))
    {
      return Err(pg_error(
        SQLSTATE_UNDEFINED_DATABASE,
        format!("database \"{name}\" does not exist"),
      ));
    }
    Ok(())
  }

  /// Validates a `REINDEX SCHEMA` target.
  fn check_schema_target(&self, part_li: &[String], command: &str) -> PgResult<()> {
    let Some(schema) = part_li.last() else {
      return Err(pg_error(
        SQLSTATE_SYNTAX_ERROR,
        format!("{command} schema name is empty"),
      ));
    };
    let dir = self.engine.catalog.dir.borrow();
    if dir
      .schema(self.identity.auth.org_id, self.identity.auth.db_id, schema)
      .is_none()
    {
      return Err(pg_error(
        "3F000",
        format!("schema \"{schema}\" does not exist"),
      ));
    }
    Ok(())
  }

  /// Validates a `REINDEX TABLE` target.
  fn check_table_target(&self, part_li: &[String], command: &str) -> PgResult<()> {
    if part_li.is_empty() {
      return Err(pg_error(
        SQLSTATE_SYNTAX_ERROR,
        format!("{command} table name is empty"),
      ));
    }
    let dir = self.engine.catalog.dir.borrow();
    let Some(embed) = analyze_relation(
      &dir,
      self.identity.auth.org_id,
      self.identity.auth.db_id,
      part_li,
    ) else {
      return Err(pg_error(
        SQLSTATE_UNDEFINED_TABLE,
        format!("relation \"{}\" does not exist", part_li.join(".")),
      ));
    };
    self.require_owner(&embed.meta)
  }

  /// Validates a `REINDEX INDEX` target.
  fn check_index_target(&self, part_li: &[String]) -> PgResult<()> {
    let Some(index_name) = part_li.last() else {
      return Err(pg_error(
        SQLSTATE_SYNTAX_ERROR,
        "REINDEX index name is empty",
      ));
    };
    let dir = self.engine.catalog.dir.borrow();
    let Some(owner_meta) = self.find_index_owner_table(&dir, part_li) else {
      return Err(pg_error(
        SQLSTATE_UNDEFINED_OBJECT,
        format!("index \"{index_name}\" does not exist"),
      ));
    };
    self.require_owner(&owner_meta)
  }

  /// Enforces superuser or table-owner privilege on a maintenance target.
  fn require_owner(&self, meta: &TableMeta) -> PgResult<()> {
    if !self.identity.auth.is_superuser && meta.owner != self.identity.auth.role_id {
      return Err(pg_error(
        SQLSTATE_INSUFFICIENT_PRIVILEGE,
        format!("must be owner of table {}", meta.name.as_str()),
      ));
    }
    Ok(())
  }

  /// Finds the owning table metadata for an index path in the table descriptor.
  fn find_index_owner_table(&self, dir: &OrgCatalog, part_li: &[String]) -> Option<TableMeta> {
    let index_name = part_li.last().map(String::as_str)?;
    if index_name.is_empty() {
      return None;
    }
    let schema_filter = if part_li.len() >= 2 {
      let schema_name = part_li.get(part_li.len() - 2)?;
      Some(
        dir
          .schema(
            self.identity.auth.org_id,
            self.identity.auth.db_id,
            schema_name,
          )?
          .schema_id,
      )
    } else {
      None
    };
    dir
      .table_li(self.identity.auth.org_id, self.identity.auth.db_id)
      .find(|(_, embed)| {
        schema_filter.is_none_or(|sid| embed.meta.schema_id == sid)
          && embed
            .meta
            .index_li
            .iter()
            .any(|index| index.name.as_str().eq_ignore_ascii_case(index_name))
      })
      .map(|(_, embed)| embed.meta.clone())
  }
}

/// Splits one parsed name node into its identifier parts.
fn name_part_li(arena: &AstArena<'_>, id: NodeId) -> Vec<String> {
  match arena.node(id) {
    Node::Ident(ident) => vec![ident.name.as_str().to_owned()],
    Node::Name { part_li, .. } | Node::RelationTarget { part_li, .. } => {
      ident_name_li(arena, *part_li)
    }
    _ => Vec::new(),
  }
}

/// Collects the identifiers of one flat node list.
fn ident_name_li(arena: &AstArena<'_>, node_li: NodeList) -> Vec<String> {
  arena
    .list_slice(node_li)
    .iter()
    .filter_map(|&id| match arena.node(id) {
      Node::Ident(ident) => Some(ident.name.as_str().to_owned()),
      _ => None,
    })
    .collect()
}

/// Whether a `VACUUM` option list requests statistics collection.
fn has_analyze_option(arena: &AstArena<'_>, option_li: NodeList) -> bool {
  arena.list_slice(option_li).iter().any(|&id| {
    matches!(arena.node(id), Node::Option(opt)
      if opt.name.as_str().eq_ignore_ascii_case("analyze")
        || opt.name.as_str().eq_ignore_ascii_case("analyse"))
  })
}

/// Whether one relation path names a registered view.
fn view_exists<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  part_li: &[String],
  search_li: &[String],
) -> bool {
  resolve_object_schema(engine, auth, part_li, search_li, |schema_id, name| {
    engine
      .catalog
      .dir
      .borrow()
      .view_in(auth.org_id, auth.db_id, schema_id, name)
      .is_some()
  })
  .is_some()
}
