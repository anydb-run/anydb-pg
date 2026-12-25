//! Relation descriptor cache and metadata event handling.
//!
//! A physical table template resolves to one [`CachedRelation`]. The cache
//! keeps the projected column order, the replica-identity key indexes and
//! the extension-array flags so a row never rescans the catalog.

use std::{mem::size_of, rc::Rc};

use anydb_base::{ColId, OidMap, SqlType};
use anydb_catalog::{ColumnMeta, GeneratedKind, TableMeta};
use ihash::{HashSet, HashSetExt};

use crate::{
  backend::{MetaEvent, in_scope},
  pgoutput,
  sink::{Error, PgReplSink, ReplBackend, Result},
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
      MetaEvent::Relation { phys_table_id, .. } => {
        self.relation_map.remove(phys_table_id);
        self.relation_sent.remove(phys_table_id);
      }
      MetaEvent::Truncate {
        phys_table_id,
        cascade,
        restart_identity,
        ..
      } => {
        let Some(relation) = self.relation(*phys_table_id).await? else {
          return Ok(());
        };
        if !in_scope(&relation.meta, self.cfg.org_id, self.cfg.db_id)
          || !self.is_published(relation.meta.pg_oid)
        {
          return Ok(());
        }
        self.ensure_begin(commit_ts)?;
        self.relation_map.remove(phys_table_id);
        self.relation_sent.remove(phys_table_id);
        self.ensure_relation(commit_ts, *phys_table_id, &relation)?;
        self.queue_msg(
          commit_ts,
          pgoutput::truncate(&[relation.meta.pg_oid], *cascade, *restart_identity),
        )?;
      }
    }
    Ok(())
  }

  /// Resolves a row key to its descriptor.
  pub(super) async fn resolve_event(
    &mut self,
    phys_table_id: i64,
  ) -> Result<Option<Rc<CachedRelation>>> {
    self.relation(phys_table_id).await
  }

  /// Loads a relation descriptor, caching it per physical table.
  async fn relation(&mut self, phys_table_id: i64) -> Result<Option<Rc<CachedRelation>>> {
    if let Some(relation) = self.relation_map.get(&phys_table_id) {
      return Ok(Some(Rc::clone(relation)));
    }
    let Some(meta) = self.backend.table(phys_table_id).await? else {
      return Ok(None);
    };
    let schema_id = meta.schema_id.get();
    let schema = match self.schema_map.get(&schema_id).cloned() {
      Some(schema) => schema,
      None => {
        let schema = self.backend.schema_name(schema_id).await?;
        let weight = size_of::<u64>()
          .saturating_add(size_of::<String>())
          .saturating_add(schema.capacity());
        if weight <= self.schema_map.max_weight() {
          let _ = self
            .schema_map
            .insert_on_evict(schema_id, schema.clone(), weight, |_, _, _| {});
        } else {
          self.schema_map.remove(&schema_id);
        }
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
    let mut key_set = HashSet::with_capacity(key_li.len());
    key_set.extend(key_li);
    let key_index_li = projection_li
      .iter()
      .enumerate()
      .filter(|(_, column)| key_set.contains(*column))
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
    let weight = cached_relation_weight(&relation);
    if weight <= self.relation_map.max_weight() {
      let _ = self.relation_map.insert_on_evict(
        phys_table_id,
        Rc::clone(&relation),
        weight,
        |_, _, _| {},
      );
    } else {
      self.relation_map.remove(&phys_table_id);
    }
    Ok(Some(relation))
  }

  /// Emits `Type` announcements and the `Relation` message once per session.
  pub(super) fn ensure_relation(
    &mut self,
    commit_ts: u64,
    phys_table_id: i64,
    relation: &CachedRelation,
  ) -> Result<()> {
    if self.relation_sent.get(&phys_table_id).is_some() {
      return Ok(());
    }
    // Encode the `Relation` frame before announcing extension types so an
    // immediate `BufferOverflow` never consumes one-shot `Type` markers.
    let rel_body = self.encode_msg_body(
      commit_ts,
      pgoutput::relation(&relation.meta, &relation.schema),
    )?;
    if self.pending_byte_cnt.saturating_add(rel_body.len()) > self.cfg.max_buffer_len {
      self.recycle(rel_body);
      return Err(Error::BufferOverflow(self.cfg.max_buffer_len));
    }
    let announce_li = self.type_cache.announce_table(&relation.meta);
    let mut body_li = Vec::with_capacity(announce_li.len().saturating_add(1));
    for message in announce_li {
      match self.encode_msg_body(commit_ts, message) {
        Ok(body) => body_li.push(body),
        Err(err) => {
          self.recycle(rel_body);
          for body in body_li {
            self.recycle(body);
          }
          return Err(err);
        }
      }
    }
    body_li.push(rel_body);
    self.push_body_atomic(body_li)?;
    let weight = size_of::<i64>();
    if weight <= self.relation_sent.max_weight() {
      let _ = self
        .relation_sent
        .insert_on_evict(phys_table_id, (), weight, |_, _, _| {});
    } else {
      self.relation_sent.remove(&phys_table_id);
    }
    Ok(())
  }

  /// Whether `pg_oid` belongs to the publication set.
  #[inline]
  pub(super) fn is_published(&self, pg_oid: u32) -> bool {
    self
      .publication_filter
      .as_ref()
      .is_none_or(|set| set.contains(&pg_oid))
  }
}

/// Estimates resident memory weight of a cached relation descriptor.
fn cached_relation_weight(relation: &CachedRelation) -> usize {
  let col_bytes: usize = relation
    .meta
    .column_li
    .iter()
    .map(|col| size_of::<ColumnMeta>().saturating_add(col.name.len()))
    .sum();
  size_of::<i64>()
    .saturating_add(size_of::<Rc<CachedRelation>>())
    .saturating_add(size_of::<CachedRelation>())
    .saturating_add(relation.meta.name.len())
    .saturating_add(relation.schema.capacity())
    .saturating_add(col_bytes)
    .saturating_add(
      relation
        .projection_li
        .capacity()
        .saturating_mul(size_of::<ColId>()),
    )
    .saturating_add(
      relation
        .key_index_li
        .capacity()
        .saturating_mul(size_of::<usize>()),
    )
    .saturating_add(
      relation
        .ext_array_li
        .capacity()
        .saturating_mul(size_of::<bool>()),
    )
    .saturating_add(
      relation
        .enc_type_li
        .capacity()
        .saturating_mul(size_of::<SqlType>()),
    )
}
