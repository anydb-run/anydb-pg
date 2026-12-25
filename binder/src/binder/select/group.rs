//! `GROUP BY`, `ROLLUP`, `CUBE` and `GROUPING SETS` binding.

use core::cell::OnceCell;

use anydb_expr::ExprId;
use anydb_pg_parser::{AstArena, Expr, ExprAstId, GroupingSet, Node, NodeId, NodeList};
use anydb_plan::{Error, Result, catalog::CatalogView};
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use super::{Binder, GroupOut, MAX_GROUPING_SETS, name_text, ordinal_of};

const INDEX_TARGET_THRESHOLD: usize = 16;

#[derive(Clone, Copy)]
enum NameHit {
  None,
  One(usize),
  Ambiguous,
}

impl NameHit {
  #[inline]
  fn record(&mut self, index: usize) {
    *self = match *self {
      Self::None => Self::One(index),
      Self::One(_) | Self::Ambiguous => Self::Ambiguous,
    };
  }
}

struct TargetNameIndex<'a> {
  target_name_li: &'a [String],
  map: OnceCell<HashMap<&'a str, NameHit>>,
}

impl<'a> TargetNameIndex<'a> {
  fn new(target_name_li: &'a [String]) -> Self {
    Self {
      target_name_li,
      map: OnceCell::new(),
    }
  }

  fn len(&self) -> usize {
    self.target_name_li.len()
  }

  fn lookup(&self, name: &str) -> NameHit {
    if self.target_name_li.len() < INDEX_TARGET_THRESHOLD {
      let mut hit = NameHit::None;
      for (index, item) in self.target_name_li.iter().enumerate() {
        if item == name {
          hit.record(index);
          if matches!(hit, NameHit::Ambiguous) {
            break;
          }
        }
      }
      return hit;
    }
    let map = self.map.get_or_init(|| {
      let mut built: HashMap<&'a str, NameHit> = HashMap::with_capacity(self.target_name_li.len());
      for (index, item) in self.target_name_li.iter().enumerate() {
        built
          .entry(item.as_str())
          .and_modify(|hit| hit.record(index))
          .or_insert(NameHit::One(index));
      }
      built
    });
    map.get(name).copied().unwrap_or(NameHit::None)
  }
}

impl<C: CatalogView> Binder<'_, C> {
  /// Binds `GROUP BY [DISTINCT] ...`, including `ROLLUP`, `CUBE` and
  /// `GROUPING SETS`.
  ///
  /// Each top-level element contributes a list of alternative grouping sets;
  /// the alternatives of every element are cross-producted, matching
  /// PostgreSQL. `grouping_set_li` stores positions in `expr_li`, and is empty
  /// when a single implicit set groups by every expression.
  pub(super) fn bind_group_li(
    &mut self,
    arena: &AstArena<'_>,
    group_li: NodeList,
    distinct: bool,
    target_expr_li: &[ExprId],
    target_name_li: &[String],
  ) -> Result<GroupOut> {
    let target_names = TargetNameIndex::new(target_name_li);
    let mut part_li: Vec<Vec<Vec<ExprId>>> = Vec::new();
    for &node_id in arena.list_slice(group_li) {
      match arena.node(node_id) {
        Node::Grouping(GroupingSet::Expr { expr, .. }) => {
          let expr = self.bind_group_ref(arena, *expr, target_expr_li, &target_names)?;
          part_li.push(vec![vec![expr]]);
        }
        Node::Expr(_) => {
          let expr =
            self.bind_group_ref(arena, ExprAstId(node_id.0), target_expr_li, &target_names)?;
          part_li.push(vec![vec![expr]]);
        }
        Node::Grouping(_) => {
          part_li.push(self.bind_set_item(arena, node_id, target_expr_li, &target_names)?);
        }
        _ => {}
      }
    }
    let mut set_li = vec![Vec::<ExprId>::new()];
    for part in part_li {
      let capacity = set_li.len().saturating_mul(part.len());
      if capacity > MAX_GROUPING_SETS {
        return Err(Error::Unsupported(
          "GROUPING SETS expanded beyond the maximum of 4096 sets",
        ));
      }
      let mut next = Vec::with_capacity(capacity);
      for base in &set_li {
        for alt in &part {
          let mut set = base.clone();
          if base.len().saturating_add(alt.len()) < INDEX_TARGET_THRESHOLD {
            for expr in alt {
              if !set.contains(expr) {
                set.push(*expr);
              }
            }
          } else {
            let mut set_seen: HashSet<ExprId> = set.iter().copied().collect();
            for &expr in alt {
              if set_seen.insert(expr) {
                set.push(expr);
              }
            }
          }
          next.push(set);
        }
      }
      set_li = next;
    }
    let mut expr_li = Vec::new();
    let mut expr_index: HashMap<ExprId, u32> = HashMap::new();
    for set in &set_li {
      for &expr in set {
        if !expr_index.contains_key(&expr) {
          let index = u32::try_from(expr_li.len()).unwrap_or(u32::MAX);
          expr_li.push(expr);
          expr_index.insert(expr, index);
        }
      }
    }
    let mut col_li = Vec::new();
    let mut col_seen = HashSet::new();
    for &expr in &expr_li {
      if let Some(slot) = self.bare_slot(expr)
        && col_seen.insert(slot)
      {
        col_li.push(slot);
      }
    }
    // Keep every empty set: `GROUPING SETS ((), ())` produces two rows, while
    // the single-set fast path below still collapses one `()` to the implicit
    // grouping set.
    let mut grouping_set_li = Vec::with_capacity(set_li.len());
    let mut seen = HashSet::new();
    for set in &set_li {
      let mut position_li = Vec::with_capacity(set.len());
      for expr in set {
        if let Some(&index) = expr_index.get(expr) {
          position_li.push(index);
        }
      }
      // `((a, b), (b, a))` is one grouping set, so compare sorted positions.
      position_li.sort_unstable();
      position_li.dedup();
      if distinct && !seen.insert(position_li.clone()) {
        continue;
      }
      grouping_set_li.push(position_li);
    }
    if grouping_set_li.len() == 1 && grouping_set_li[0].len() == expr_li.len() {
      grouping_set_li.clear();
    }
    Ok((expr_li, col_li, grouping_set_li))
  }

  /// Binds one grouping expression, resolving ordinals and output aliases.
  fn bind_group_ref(
    &mut self,
    arena: &AstArena<'_>,
    expr: ExprAstId,
    target_expr_li: &[ExprId],
    target_names: &TargetNameIndex<'_>,
  ) -> Result<ExprId> {
    if let Some(index) = self.group_target_index(arena, expr, target_names)? {
      return target_expr_li
        .get(index)
        .copied()
        .ok_or(Error::Internal("group target vanished"));
    }
    self.bind_expr(arena, expr)
  }

  /// Binds one `ROLLUP`/`CUBE`/`GROUPING SETS` element into alternatives.
  fn bind_set_item(
    &mut self,
    arena: &AstArena<'_>,
    node_id: NodeId,
    target_expr_li: &[ExprId],
    target_names: &TargetNameIndex<'_>,
  ) -> Result<Vec<Vec<ExprId>>> {
    match arena.node(node_id) {
      Node::Grouping(GroupingSet::Expr { expr, .. }) => Ok(vec![vec![self.bind_group_ref(
        arena,
        *expr,
        target_expr_li,
        target_names,
      )?]]),
      Node::Grouping(GroupingSet::Empty(_)) => Ok(vec![Vec::new()]),
      Node::Grouping(GroupingSet::SetList { item_li, .. }) => {
        // A `GROUPING SETS` node lists alternatives; a parenthesised
        // `(a, b)` child is one composite set instead.
        let mut out = Vec::with_capacity(arena.list_slice(*item_li).len());
        for &item_id in arena.list_slice(*item_li) {
          out.push(self.bind_set_alternative(arena, item_id, target_expr_li, target_names)?);
        }
        Ok(out)
      }
      Node::Grouping(GroupingSet::Rollup { item_li, .. }) => {
        let expr_li = self.bind_set_expr_li(arena, *item_li, target_expr_li, target_names)?;
        let mut out = Vec::with_capacity(expr_li.len() + 1);
        for len in (0..=expr_li.len()).rev() {
          out.push(expr_li[..len].to_vec());
        }
        Ok(out)
      }
      Node::Grouping(GroupingSet::Cube { item_li, .. }) => {
        let expr_li = self.bind_set_expr_li(arena, *item_li, target_expr_li, target_names)?;
        let mask_cnt = 1usize.checked_shl(u32::try_from(expr_li.len()).unwrap_or(u32::MAX));
        let Some(mask_cnt) = mask_cnt else {
          return Err(Error::Unsupported("CUBE with more than 63 elements"));
        };
        if mask_cnt > MAX_GROUPING_SETS {
          return Err(Error::Unsupported(
            "CUBE expanded beyond the maximum of 4096 grouping sets",
          ));
        }
        let mut out = Vec::with_capacity(mask_cnt);
        for mask in (0..mask_cnt).rev() {
          let mut set = Vec::new();
          for (index, expr) in expr_li.iter().enumerate() {
            if mask & (1 << index) != 0 {
              set.push(*expr);
            }
          }
          out.push(set);
        }
        Ok(out)
      }
      Node::Expr(_) => {
        let expr =
          self.bind_group_ref(arena, ExprAstId(node_id.0), target_expr_li, target_names)?;
        Ok(vec![vec![expr]])
      }
      _ => Ok(vec![Vec::new()]),
    }
  }

  /// Binds one alternative of `GROUPING SETS`, where parentheses group
  /// columns into a single set.
  fn bind_set_alternative(
    &mut self,
    arena: &AstArena<'_>,
    node_id: NodeId,
    target_expr_li: &[ExprId],
    target_names: &TargetNameIndex<'_>,
  ) -> Result<Vec<ExprId>> {
    match arena.node(node_id) {
      Node::Grouping(GroupingSet::Expr { expr, .. }) => Ok(vec![self.bind_group_ref(
        arena,
        *expr,
        target_expr_li,
        target_names,
      )?]),
      Node::Grouping(GroupingSet::Empty(_)) => Ok(Vec::new()),
      Node::Grouping(GroupingSet::SetList { item_li, .. }) => {
        let mut out = Vec::new();
        for &item_id in arena.list_slice(*item_li) {
          out.extend(self.bind_set_alternative(arena, item_id, target_expr_li, target_names)?);
        }
        Ok(out)
      }
      Node::Expr(_) => Ok(vec![self.bind_group_ref(
        arena,
        ExprAstId(node_id.0),
        target_expr_li,
        target_names,
      )?]),
      Node::Grouping(GroupingSet::Rollup { .. } | GroupingSet::Cube { .. }) => Err(
        Error::Unsupported("nested ROLLUP/CUBE inside GROUPING SETS"),
      ),
      _ => Ok(Vec::new()),
    }
  }

  /// Binds the plain expressions of one `ROLLUP` or `CUBE` list.
  fn bind_set_expr_li(
    &mut self,
    arena: &AstArena<'_>,
    item_li: NodeList,
    target_expr_li: &[ExprId],
    target_names: &TargetNameIndex<'_>,
  ) -> Result<Vec<ExprId>> {
    let mut out = Vec::new();
    for &item_id in arena.list_slice(item_li) {
      match arena.node(item_id) {
        Node::Grouping(GroupingSet::Expr { expr, .. }) => {
          out.push(self.bind_group_ref(arena, *expr, target_expr_li, target_names)?);
        }
        Node::Expr(_) => out.push(self.bind_group_ref(
          arena,
          ExprAstId(item_id.0),
          target_expr_li,
          target_names,
        )?),
        Node::Grouping(GroupingSet::Empty(_)) => {}
        _ => return Err(Error::Unsupported("nested grouping item")),
      }
    }
    Ok(out)
  }

  fn group_target_index(
    &mut self,
    arena: &AstArena<'_>,
    expr: ExprAstId,
    target_names: &TargetNameIndex<'_>,
  ) -> Result<Option<usize>> {
    if let Some(ordinal) = ordinal_of(arena, expr) {
      let index = ordinal
        .checked_sub(1)
        .ok_or(Error::InvalidOrdinal(ordinal as i64))?;
      if index >= target_names.len() {
        return Err(Error::InvalidOrdinal(ordinal as i64));
      }
      return Ok(Some(index));
    }
    if let Expr::ColumnRef { field_li, .. } = arena.expr(expr) {
      let name_li = name_text(arena, *field_li);
      if name_li.len() == 1
        && let Some(name) = name_li.first()
      {
        return match target_names.lookup(name) {
          NameHit::None => Ok(None),
          NameHit::One(index) => Ok(Some(index)),
          NameHit::Ambiguous => Err(Error::AmbiguousColumn {
            name: String::from(*name).into(),
          }),
        };
      }
    }
    Ok(None)
  }
}
