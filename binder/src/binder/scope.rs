//! Query scopes and column resolution.

use core::cell::OnceCell;

use anydb_pg_parser::{AstArena, Node, NodeList};
use anydb_plan::{Error, Result, catalog::CatalogView, ir::PlanId};
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt};

use super::{Binder, BoundColumn, OutCol, ResolvedColumn, Scope};

/// Minimum column count before a scope builds a hash index on first lookup.
const INDEX_COL_THRESHOLD: usize = 16;
/// Minimum relation count before a scope builds a relation hash index.
const INDEX_REL_THRESHOLD: usize = 4;

/// Scalar match state while probing columns in one scope.
#[derive(Debug, Clone, Copy)]
enum ColHit {
  None,
  One(usize),
  Ambiguous,
}

impl ColHit {
  #[inline]
  fn record(&mut self, index: usize) {
    *self = match *self {
      Self::None => Self::One(index),
      Self::One(_) | Self::Ambiguous => Self::Ambiguous,
    };
  }

  #[inline]
  fn merge(&mut self, other: Self) {
    *self = match (*self, other) {
      (hit, Self::None) => hit,
      (Self::None, other) => other,
      _ => Self::Ambiguous,
    };
  }
}

/// Relation indices matching one qualifier string inside a scope.
#[derive(Debug)]
enum RelMatch {
  One(usize),
  Many(Vec<usize>),
}

impl RelMatch {
  fn push(&mut self, rel_idx: usize) {
    match self {
      Self::One(first) if *first == rel_idx => {}
      Self::One(first) => {
        *self = Self::Many(vec![*first, rel_idx]);
      }
      Self::Many(list) => {
        if !list.contains(&rel_idx) {
          list.push(rel_idx);
        }
      }
    }
  }
}

/// Lazy hash index for qualified column lookup inside wide or multi-join scopes.
#[derive(Debug)]
struct QualifiedIndex {
  rel_by_name: Option<HashMap<LocalHipStr<'static>, RelMatch>>,
  rel_cols: Vec<Option<HashMap<LocalHipStr<'static>, ColHit>>>,
}

impl QualifiedIndex {
  fn build(scope: &Scope) -> Self {
    let rel_by_name = if scope.relation_li.len() >= INDEX_REL_THRESHOLD {
      let mut map: HashMap<LocalHipStr<'static>, RelMatch> =
        HashMap::with_capacity(scope.relation_li.len());
      for (rel_idx, relation) in scope.relation_li.iter().enumerate() {
        insert_rel_name(&mut map, relation.alias.as_str(), rel_idx);
        if let Some(table_name) = relation.table_name.as_deref()
          && table_name != relation.alias
        {
          insert_rel_name(&mut map, table_name, rel_idx);
        }
      }
      Some(map)
    } else {
      None
    };

    let mut rel_cols = Vec::with_capacity(scope.relation_li.len());
    for relation in &scope.relation_li {
      if (relation.col_len as usize) < INDEX_COL_THRESHOLD {
        rel_cols.push(None);
        continue;
      }
      let start = relation.col_start as usize;
      let end = start.saturating_add(relation.col_len as usize);
      let slice = scope.col_li.get(start..end).unwrap_or(&[]);
      let mut map: HashMap<LocalHipStr<'static>, ColHit> = HashMap::with_capacity(slice.len());
      for (offset, col) in slice.iter().enumerate() {
        map
          .entry(col.name.clone())
          .and_modify(|hit| hit.record(start + offset))
          .or_insert(ColHit::One(start + offset));
      }
      rel_cols.push(Some(map));
    }
    Self {
      rel_by_name,
      rel_cols,
    }
  }
}

fn insert_rel_name(map: &mut HashMap<LocalHipStr<'static>, RelMatch>, name: &str, rel_idx: usize) {
  if let Some(entry) = map.get_mut(name) {
    entry.push(rel_idx);
  } else {
    map.insert(LocalHipStr::from(name), RelMatch::One(rel_idx));
  }
}

/// Lazy per-scope lookup maps built only above the wide/multi-join threshold.
#[derive(Debug, Default)]
pub(super) struct ScopeIndex {
  unqualified: OnceCell<HashMap<LocalHipStr<'static>, ColHit>>,
  qualified: OnceCell<QualifiedIndex>,
}

impl ScopeIndex {
  fn build_unqualified(scope: &Scope) -> HashMap<LocalHipStr<'static>, ColHit> {
    let mut map: HashMap<LocalHipStr<'static>, ColHit> = HashMap::with_capacity(scope.col_li.len());
    for (index, col) in scope.col_li.iter().enumerate() {
      if col.hidden {
        continue;
      }
      map
        .entry(col.name.clone())
        .and_modify(|hit| hit.record(index))
        .or_insert(ColHit::One(index));
    }
    map
  }
}

impl Scope {
  fn resolve_unqualified(&self, col_name: &str) -> ColHit {
    if self.col_li.len() < INDEX_COL_THRESHOLD {
      let mut hit = ColHit::None;
      for (index, col) in self.col_li.iter().enumerate() {
        if !col.hidden && col.name.as_str() == col_name {
          hit.record(index);
          if matches!(hit, ColHit::Ambiguous) {
            break;
          }
        }
      }
      return hit;
    }
    let idx = self.index.get_or_init(ScopeIndex::default);
    let map = idx
      .unqualified
      .get_or_init(|| ScopeIndex::build_unqualified(self));
    map.get(col_name).copied().unwrap_or(ColHit::None)
  }

  fn resolve_qualified(&self, qualifier: &str, col_name: &str) -> (bool, ColHit) {
    if self.col_li.len() < INDEX_COL_THRESHOLD && self.relation_li.len() < INDEX_REL_THRESHOLD {
      let mut qualifier_seen = false;
      let mut hit = ColHit::None;
      for relation in &self.relation_li {
        if relation.alias != qualifier && relation.table_name.as_deref() != Some(qualifier) {
          continue;
        }
        qualifier_seen = true;
        let start = relation.col_start as usize;
        let end = start.saturating_add(relation.col_len as usize);
        for (offset, col) in self
          .col_li
          .get(start..end)
          .unwrap_or(&[])
          .iter()
          .enumerate()
        {
          if col.name.as_str() == col_name {
            hit.record(start + offset);
            if matches!(hit, ColHit::Ambiguous) {
              return (true, hit);
            }
          }
        }
      }
      return (qualifier_seen, hit);
    }

    let idx = self.index.get_or_init(ScopeIndex::default);
    let qualified = idx.qualified.get_or_init(|| QualifiedIndex::build(self));
    let mut hit = ColHit::None;
    if let Some(rel_by_name) = &qualified.rel_by_name {
      let Some(matched) = rel_by_name.get(qualifier) else {
        return (false, ColHit::None);
      };
      match matched {
        RelMatch::One(rel_idx) => {
          hit.merge(self.probe_relation(qualified, *rel_idx, col_name));
        }
        RelMatch::Many(rel_idx_li) => {
          for &rel_idx in rel_idx_li {
            hit.merge(self.probe_relation(qualified, rel_idx, col_name));
            if matches!(hit, ColHit::Ambiguous) {
              return (true, hit);
            }
          }
        }
      }
      return (true, hit);
    }

    let mut qualifier_seen = false;
    for (rel_idx, relation) in self.relation_li.iter().enumerate() {
      if relation.alias != qualifier && relation.table_name.as_deref() != Some(qualifier) {
        continue;
      }
      qualifier_seen = true;
      hit.merge(self.probe_relation(qualified, rel_idx, col_name));
      if matches!(hit, ColHit::Ambiguous) {
        return (true, hit);
      }
    }
    (qualifier_seen, hit)
  }

  fn probe_relation(&self, qualified: &QualifiedIndex, rel_idx: usize, col_name: &str) -> ColHit {
    if let Some(Some(col_map)) = qualified.rel_cols.get(rel_idx) {
      return col_map.get(col_name).copied().unwrap_or(ColHit::None);
    }
    let Some(relation) = self.relation_li.get(rel_idx) else {
      return ColHit::None;
    };
    let start = relation.col_start as usize;
    let end = start.saturating_add(relation.col_len as usize);
    let mut hit = ColHit::None;
    for (offset, col) in self
      .col_li
      .get(start..end)
      .unwrap_or(&[])
      .iter()
      .enumerate()
    {
      if col.name.as_str() == col_name {
        hit.record(start + offset);
        if matches!(hit, ColHit::Ambiguous) {
          break;
        }
      }
    }
    hit
  }
}

/// Extracts `(col_name, optional_qualifier)` from a qualified identifier list without allocating.
fn split_column_field<'p>(
  arena: &'p AstArena<'_>,
  field_li: NodeList,
) -> Option<(&'p str, Option<&'p str>)> {
  let mut prev: Option<&'p str> = None;
  let mut last: Option<&'p str> = None;
  for &id in arena.list_slice(field_li) {
    if let Node::Ident(ident) = arena.node(id) {
      let text = ident.as_str();
      if text.is_empty() {
        return None;
      }
      prev = last;
      last = Some(text);
    }
  }
  last.map(|col_name| (col_name, prev))
}

impl<C: CatalogView> Binder<'_, C> {
  pub(super) fn lookup_cte(&mut self, name: &str) -> Option<(PlanId, Vec<OutCol>)> {
    for level in self.cte_level_li.iter_mut().rev() {
      if let Some(cte) = level.iter_mut().rev().find(|cte| cte.name == name) {
        cte.ref_cnt = cte.ref_cnt.saturating_add(1);
        return Some((cte.plan, cte.col_li.clone()));
      }
    }
    None
  }

  // --- scopes -------------------------------------------------------------

  pub(super) fn push_scope(&mut self, scope: Scope) {
    self.scope_li.push(scope);
  }

  pub(super) fn pop_scope(&mut self) -> Result<Scope> {
    self
      .scope_li
      .pop()
      .ok_or(Error::Internal("scope stack underflow"))
  }

  pub(super) fn current_scope(&self) -> Option<&Scope> {
    self.scope_li.last()
  }

  /// Resolves a column reference through the current scope and its parents.
  pub(crate) fn resolve_column(
    &self,
    arena: &AstArena<'_>,
    field_li: NodeList,
  ) -> Result<ResolvedColumn> {
    let Some((col_name, qualifier)) = split_column_field(arena, field_li) else {
      return Err(Error::UndefinedColumn {
        name: String::from("?").into(),
      });
    };
    let mut qualifier_seen = false;
    for scope in self.scope_li.iter().rev() {
      let hit = if let Some(qualifier) = qualifier {
        let (seen, hit) = scope.resolve_qualified(qualifier, col_name);
        qualifier_seen |= seen;
        hit
      } else {
        scope.resolve_unqualified(col_name)
      };
      match hit {
        ColHit::None => continue,
        ColHit::One(index) => {
          let col = scope
            .col_li
            .get(index)
            .ok_or(Error::Internal("column hit vanished"))?;
          // Scopes of one query share a level; every enclosing query adds one.
          let depth = self.query_level.saturating_sub(scope.query_level);
          return Ok(ResolvedColumn {
            name: col.name.clone(),
            sql_type: col.sql_type,
            typmod: col.typmod,
            elem_type: col.elem_type,
            enum_type_oid: col.enum_type_oid,
            nullable: col.nullable,
            slot: col.slot,
            depth: u16::try_from(depth).map_err(|_| Error::Internal("scope depth exceeds u16"))?,
            system: col.system,
            record_key: col.record_key,
          });
        }
        ColHit::Ambiguous => {
          return Err(Error::AmbiguousColumn {
            name: String::from(col_name).into(),
          });
        }
      }
    }
    if let Some(qualifier) = qualifier
      && !qualifier_seen
    {
      return Err(Error::MissingFromEntry {
        table: String::from(qualifier).into(),
      });
    }
    Err(Error::UndefinedColumn {
      name: String::from(col_name).into(),
    })
  }

  /// Borrows the column bound to `slot` from the innermost scope defining it.
  ///
  /// The scope stack is searched from the top because an inner query shadows
  /// an outer column with the same slot. Callers that need only the name pay
  /// one allocation at the error site instead of one lookup per call.
  pub(super) fn col_by_slot(&self, slot: u32) -> Option<&BoundColumn> {
    find_col_by_slot(&self.scope_li, slot)
  }

  pub(super) fn column_name(&self, slot: u32) -> String {
    self.col_by_slot(slot).map_or_else(
      || String::from("column"),
      |col| String::from(col.name.as_str()),
    )
  }

  /// Expands `*` or `alias.*` against the current scope.
  pub(crate) fn expand_star(&self, qualifier: Option<&str>) -> Result<Vec<BoundColumn>> {
    let Some(scope) = self.current_scope() else {
      return Err(Error::Unsupported("star expansion without a FROM clause"));
    };
    let mut out = Vec::new();
    if let Some(qualifier) = qualifier {
      let mut found = None;
      for relation in &scope.relation_li {
        if relation.alias == qualifier || relation.table_name.as_deref() == Some(qualifier) {
          if found.is_some() {
            return Err(Error::AmbiguousColumn {
              name: String::from(qualifier).into(),
            });
          }
          found = Some(relation);
        }
      }
      let relation = found.ok_or_else(|| Error::UndefinedTable {
        name: String::from(qualifier).into(),
      })?;
      let start = relation.col_start as usize;
      let end = start.saturating_add(relation.col_len as usize);
      for col in scope.col_li.get(start..end).unwrap_or(&[]) {
        if !col.system {
          out.push(col.clone());
        }
      }
    } else {
      for col in &scope.col_li {
        if !col.hidden && !col.system {
          out.push(col.clone());
        }
      }
    }
    Ok(out)
  }
}

/// Flat slot lookup across a scope stack.
pub fn find_col_by_slot(scope_li: &[Scope], slot: u32) -> Option<&BoundColumn> {
  scope_li.iter().rev().find_map(|scope| {
    scope
      .col_li
      .get(slot as usize)
      .filter(|col| col.slot == slot)
      .or_else(|| scope.col_li.iter().find(|col| col.slot == slot))
  })
}
