//! Relation descriptor cache and metadata event handling.
//!
//! A physical table template resolves to one [`CachedRelation`]. The cache
//! keeps the projected column order, the replica-identity key indexes and
//! the extension-array flags so a row never rescans the catalog.

use std::{mem::size_of, rc::Rc};

use anydb_base::{ColId, OidMap, SqlType};
use anydb_catalog::{ColumnMeta, GeneratedKind, TableMeta};
use ihash::{HashSet, HashSetExt, hash64};
use vacuum_filter::Vf16;

use crate::{
  backend::{MetaEvent, in_scope},
  pgoutput,
  sink::{PgReplSink, ReplBackend, Result},
};

/// Vacuum-filter backed publication OID set with exact fallback verification.
pub(super) struct PublishedOidFilter {
  filter: Vf16,
  exact: HashSet<u32>,
}

impl PublishedOidFilter {
  /// Builds an `O(1)` SIMD pre-filter over `oid_li`.
  pub(super) fn new(oid_li: &[u32]) -> Self {
    let mut exact = HashSet::with_capacity(oid_li.len());
    for &oid in oid_li {
      exact.insert(oid);
    }
    let mut cap = exact.len().max(16);
    loop {
      let mut filter = Vf16::with_capacity(cap);
      let mut ok = true;
      for &oid in &exact {
        if filter.insert_hash(hash64(&oid.to_le_bytes())).is_err() {
          ok = false;
          break;
        }
      }
      if ok {
        return Self { filter, exact };
      }
      cap = cap.saturating_mul(2).max(32);
    }
  }

  /// Whether `pg_oid` belongs to the published OID set.
  #[inline]
  pub(super) fn contains(&self, pg_oid: u32) -> bool {
    self.filter.contains_hash(hash64(&pg_oid.to_le_bytes())) && self.exact.contains(&pg_oid)
  }
}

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
        if let Some(cache) = self.relation_map.as_mut() {
          cache.remove(phys_table_id);
        }
        if let Some(cache) = self.relation_sent.as_mut() {
          cache.remove(phys_table_id);
        }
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
        if let Some(cache) = self.relation_map.as_mut() {
          cache.remove(phys_table_id);
        }
        if let Some(cache) = self.relation_sent.as_mut() {
          cache.remove(phys_table_id);
        }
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
    if let Some(relation) = self
      .relation_map
      .as_mut()
      .and_then(|cache| cache.get(&phys_table_id))
    {
      return Ok(Some(Rc::clone(relation)));
    }
    let Some(meta) = self.backend.table(phys_table_id).await? else {
      return Ok(None);
    };
    let schema_id = meta.schema_id.get();
    let schema = match self
      .schema_map
      .as_mut()
      .and_then(|cache| cache.get(&schema_id).cloned())
    {
      Some(schema) => schema,
      None => {
        let schema = self.backend.schema_name(schema_id).await?;
        if let Some(cache) = self.schema_map.as_mut() {
          let weight = size_of::<u64>()
            .saturating_add(size_of::<String>())
            .saturating_add(schema.capacity());
          if weight <= cache.max_weight() {
            let _ = cache.insert_on_evict(schema_id, schema.clone(), weight, |_, _, _| {});
          } else {
            cache.remove(&schema_id);
          }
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
    if let Some(cache) = self.relation_map.as_mut() {
      let weight = cached_relation_weight(&relation);
      if weight <= cache.max_weight() {
        let _ = cache.insert_on_evict(phys_table_id, Rc::clone(&relation), weight, |_, _, _| {});
      } else {
        cache.remove(&phys_table_id);
      }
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
    if let Some(cache) = self.relation_sent.as_mut() {
      if cache.get(&phys_table_id).is_some() {
        return Ok(());
      }
      let weight = size_of::<i64>();
      if weight <= cache.max_weight() {
        let _ = cache.insert_on_evict(phys_table_id, (), weight, |_, _, _| {});
      } else {
        cache.remove(&phys_table_id);
      }
    }
    let announce_li = self.type_cache.announce_table(&relation.meta);
    for message in announce_li {
      self.queue_msg(commit_ts, message)?;
    }
    let message = pgoutput::relation(&relation.meta, &relation.schema);
    self.queue_msg(commit_ts, message)
  }

  /// Whether `pg_oid` belongs to the publication set.
  #[inline]
  pub(super) fn is_published(&self, pg_oid: u32) -> bool {
    self
      .publication_filter
      .as_ref()
      .is_none_or(|filter| filter.contains(pg_oid))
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
