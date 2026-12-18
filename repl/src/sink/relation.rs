//! Relation descriptor cache and metadata event handling.
//!
//! A physical table template resolves to one [`CachedRelation`] per scope. The
//! cache keeps the projected column order, the replica-identity key indexes and
//! the extension-array flags so a row never rescans the catalog.

use std::rc::Rc;

use anydb_base::{ColId, SqlType};
use anydb_catalog::{ColumnMeta, GeneratedKind, TableMeta};
use anydb_pg_err::OidMap;

use crate::{
  backend::{MetaEvent, in_scope},
  pgoutput,
  sink::{CACHE_LIMIT, NO_SCOPE, PgReplSink, ReplBackend, Result},
};

/// One cached relation descriptor with its schema and projections.
#[derive(Debug)]
pub(super) struct CachedRelation {
  pub(super) meta: TableMeta,
  pub(super) schema: String,
  pub(super) projection_li: Vec<ColId>,
  pub(super) key_index_li: Vec<usize>,
  pub(super) ext_array_li: Vec<bool>,
  pub(super) enc_type_li: Vec<SqlType>,
}

impl<B: ReplBackend + 'static> PgReplSink<B> {
  /// Applies one metadata change.
  pub async fn apply_meta(&mut self, commit_ts: u64, meta: &MetaEvent) -> Result<()> {
    match meta {
      MetaEvent::Relation {
        phys_table_id,
        scope_id,
        ..
      } => {
        let key = (*phys_table_id, scope_id.unwrap_or(NO_SCOPE));
        self.relation_map.remove(&key);
        self.relation_sent.remove(&key);
      }
      MetaEvent::Truncate {
        phys_table_id,
        old_scope_id,
        new_scope_id,
        cascade,
        restart_identity,
        ..
      } => {
        let target_scope = new_scope_id.or(*old_scope_id);
        let Some(relation) = self.relation(*phys_table_id, target_scope).await? else {
          return Ok(());
        };
        if !in_scope(&relation.meta, self.cfg.org_id, self.cfg.db_id)
          || !self.is_published(relation.meta.pg_oid)
        {
          return Ok(());
        }
        self.ensure_begin(commit_ts)?;
        if let Some(scope_id) = old_scope_id {
          self.retire_scope(*phys_table_id, *scope_id, commit_ts);
          let key = (*phys_table_id, *scope_id);
          self.relation_map.remove(&key);
          self.relation_sent.remove(&key);
        }
        let scope = target_scope.unwrap_or(NO_SCOPE);
        self.ensure_relation(commit_ts, *phys_table_id, scope, &relation)?;
        self.queue_msg(
          commit_ts,
          pgoutput::truncate(&[relation.meta.pg_oid], *cascade, *restart_identity),
        )?;
      }
    }
    Ok(())
  }

  /// Resolves a row key to its scope and descriptor, distinguishing Mode A and
  /// Mode B through the catalog rather than the first handle byte alone.
  pub(super) async fn resolve_event(
    &mut self,
    phys_table_id: i64,
    scope_candidate: Option<u64>,
  ) -> Result<Option<(u64, Rc<CachedRelation>)>> {
    if let Some(shared) = self.mode_map.get(&phys_table_id).copied() {
      if shared {
        let Some(scope) = scope_candidate else {
          return Ok(None);
        };
        let Some(relation) = self.relation(phys_table_id, Some(scope)).await? else {
          return Ok(None);
        };
        return Ok(Some((scope, relation)));
      }
      let Some(relation) = self.relation(phys_table_id, None).await? else {
        return Ok(None);
      };
      return Ok(Some((NO_SCOPE, relation)));
    }
    if let Some(scope) = scope_candidate
      && let Some(relation) = self.relation(phys_table_id, Some(scope)).await?
    {
      return Ok(Some((scope, relation)));
    }
    if let Some(relation) = self.relation(phys_table_id, None).await? {
      return Ok(Some((NO_SCOPE, relation)));
    }
    Ok(None)
  }

  /// Loads a relation descriptor, caching it per `(table, scope)`.
  async fn relation(
    &mut self,
    phys_table_id: i64,
    scope_id: Option<u64>,
  ) -> Result<Option<Rc<CachedRelation>>> {
    let key = (phys_table_id, scope_id.unwrap_or(NO_SCOPE));
    if let Some(relation) = self.relation_map.get(&key) {
      return Ok(Some(Rc::clone(relation)));
    }
    let Some(meta) = self.backend.table(phys_table_id, scope_id).await? else {
      return Ok(None);
    };
    let schema_id = meta.schema_id.get();
    let schema = match self.schema_map.get(&schema_id) {
      Some(schema) => schema.clone(),
      None => {
        let schema = self.backend.schema_name(schema_id).await?;
        if self.schema_map.len() >= CACHE_LIMIT {
          self.schema_map.clear();
        }
        self.schema_map.insert(schema_id, schema.clone());
        schema
      }
    };
    let projected: Vec<&ColumnMeta> = meta
      .column_li
      .iter()
      .filter(|column| !column.dropped && column.attgenerated == GeneratedKind::None)
      .collect();
    let projection_li: Vec<ColId> = projected.iter().map(|column| column.col_id).collect();
    let ext_array_li: Vec<bool> = projected
      .iter()
      .map(|column| column.elem_type.is_some_and(OidMap::is_extension))
      .collect();
    let enc_type_li: Vec<SqlType> = projected
      .iter()
      .map(|column| pgoutput::column_enc_type(column.pg_type, column.elem_type))
      .collect();
    let key_li = pgoutput::key_col_li(&meta);
    let key_index_li = projection_li
      .iter()
      .enumerate()
      .filter(|(_, column)| key_li.contains(column))
      .map(|(index, _)| index)
      .collect();
    let relation = Rc::new(CachedRelation {
      meta,
      schema,
      projection_li,
      key_index_li,
      ext_array_li,
      enc_type_li,
    });
    if self.relation_map.len() >= CACHE_LIMIT {
      self.relation_map.clear();
    }
    self.relation_map.insert(key, Rc::clone(&relation));
    let shared = scope_id.is_some();
    if self.mode_map.len() >= CACHE_LIMIT {
      self.mode_map.clear();
    }
    self.mode_map.insert(phys_table_id, shared);
    Ok(Some(relation))
  }

  /// Emits `Type` announcements and the `Relation` message once per session.
  pub(super) fn ensure_relation(
    &mut self,
    commit_ts: u64,
    phys_table_id: i64,
    scope: u64,
    relation: &CachedRelation,
  ) -> Result<()> {
    let key = (phys_table_id, scope);
    if self.relation_sent.contains(&key) {
      return Ok(());
    }
    if self.relation_sent.len() >= CACHE_LIMIT {
      self.relation_sent.clear();
    }
    self.relation_sent.insert(key);
    let announce_li = self.type_cache.announce_table(&relation.meta);
    for message in announce_li {
      self.queue_msg(commit_ts, message)?;
    }
    let message = pgoutput::relation(&relation.meta, &relation.schema);
    self.queue_msg(commit_ts, message)
  }

  /// Whether `pg_oid` belongs to the publication set.
  pub(super) fn is_published(&self, pg_oid: u32) -> bool {
    self
      .publication_oid_li
      .as_ref()
      .is_none_or(|oid_li| oid_li.contains(&pg_oid))
  }

  /// Records a retired Mode A scope.
  fn retire_scope(&mut self, phys_table_id: i64, scope_id: u64, truncate_ts: u64) {
    if self.retired_map.len() >= CACHE_LIMIT {
      self.retired_map.clear();
    }
    self
      .retired_map
      .insert((phys_table_id, scope_id), truncate_ts);
  }

  /// Whether an event targets a scope already retired by truncate.
  pub(super) fn is_retired(&self, phys_table_id: i64, scope_id: u64, commit_ts: u64) -> bool {
    self
      .retired_map
      .get(&(phys_table_id, scope_id))
      .is_some_and(|truncate_ts| commit_ts >= *truncate_ts)
  }
}
