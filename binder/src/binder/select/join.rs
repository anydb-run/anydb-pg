//! Join binding and `USING` column merging.

use core::mem;

use anydb_base::SqlType;
use anydb_expr::{BinaryOp, CastContext, ExprId, ExprNode};
use anydb_pg_parser::{AstArena, Join, Node, NodeList};
use anydb_plan::{
  Error, Result,
  catalog::CatalogView,
  common_type,
  ir::{ExprTy, JoinNode, PlanNode, ProjectItem},
};
use anydb_sql_ir::JoinKind;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use super::{
  Binder, BoundColumn, FromOut, OnPred, Scope,
  from::{LateralScope, from_is_lateral},
};

/// Minimum side width before join name matching builds a hash index.
const JOIN_INDEX_THRESHOLD: usize = 16;

/// Paired column indices in `left.col_li` and `right.col_li` for one `USING`/`NATURAL` key.
#[derive(Clone, Copy)]
pub(super) struct UsingPair {
  left_index: usize,
  right_index: usize,
}

fn build_col_index<'a>(col_li: &'a [BoundColumn]) -> HashMap<&'a str, usize> {
  let mut map: HashMap<&'a str, usize> = HashMap::with_capacity(col_li.len());
  for (index, col) in col_li.iter().enumerate() {
    if !col.hidden && !col.system {
      map.entry(col.name.as_str()).or_insert(index);
    }
  }
  map
}

fn find_col_linear(col_li: &[BoundColumn], name: &str) -> Option<usize> {
  col_li
    .iter()
    .position(|col| !col.hidden && !col.system && col.name.as_str() == name)
}

fn resolve_using_pairs(
  arena: &AstArena<'_>,
  left: &FromOut,
  right: &FromOut,
  using_li: NodeList,
  natural: bool,
) -> Result<Vec<UsingPair>> {
  let using_nodes = arena.list_slice(using_li);
  if using_nodes.is_empty() && !natural {
    return Ok(Vec::new());
  }

  let use_right_hash =
    left.col_li.len() >= JOIN_INDEX_THRESHOLD || right.col_li.len() >= JOIN_INDEX_THRESHOLD;
  let right_map = use_right_hash.then(|| build_col_index(&right.col_li));
  let left_map = (!using_nodes.is_empty()
    && (left.col_li.len() >= JOIN_INDEX_THRESHOLD || using_nodes.len() >= 4))
    .then(|| build_col_index(&left.col_li));

  let mut pair_li = Vec::with_capacity(using_nodes.len());
  let mut seen_hash =
    (use_right_hash || using_nodes.len() >= JOIN_INDEX_THRESHOLD).then(HashSet::new);
  let mut seen_small: Vec<&str> = Vec::new();

  for &node_id in using_nodes {
    let Node::Ident(ident) = arena.node(node_id) else {
      continue;
    };
    let name = ident.as_str();
    let already_seen = match seen_hash.as_mut() {
      Some(set) => !set.insert(name),
      None => {
        if seen_small.contains(&name) {
          true
        } else {
          seen_small.push(name);
          false
        }
      }
    };
    if already_seen {
      return Err(Error::UndefinedColumn {
        name: String::from(name).into(),
      });
    }
    let left_index = match left_map.as_ref() {
      Some(map) => map.get(name).copied(),
      None => find_col_linear(&left.col_li, name),
    }
    .ok_or_else(|| Error::UndefinedColumn {
      name: String::from(name).into(),
    })?;
    let right_index = match right_map.as_ref() {
      Some(map) => map.get(name).copied(),
      None => find_col_linear(&right.col_li, name),
    }
    .ok_or_else(|| Error::UndefinedColumn {
      name: String::from(name).into(),
    })?;
    pair_li.push(UsingPair {
      left_index,
      right_index,
    });
  }

  if natural {
    for (left_index, col) in left.col_li.iter().enumerate() {
      if col.hidden || col.system {
        continue;
      }
      let name = col.name.as_str();
      let right_index = match right_map.as_ref() {
        Some(map) => map.get(name).copied(),
        None => find_col_linear(&right.col_li, name),
      };
      let Some(right_index) = right_index else {
        continue;
      };
      let fresh = match seen_hash.as_mut() {
        Some(set) => set.insert(name),
        None => {
          if seen_small.contains(&name) {
            false
          } else {
            seen_small.push(name);
            true
          }
        }
      };
      if fresh {
        pair_li.push(UsingPair {
          left_index,
          right_index,
        });
      }
    }
  }
  Ok(pair_li)
}

impl<C: CatalogView> Binder<'_, C> {
  pub(super) fn bind_join(
    &mut self,
    arena: &AstArena<'_>,
    join: &Join,
    lateral: Option<&LateralScope<'_>>,
  ) -> Result<FromOut> {
    let left_ctx = if from_is_lateral(arena, join.left) {
      lateral
    } else {
      None
    };
    let left = self.bind_from_node(arena, join.left, left_ctx)?;
    let left_len = u32::try_from(left.col_li.len()).unwrap_or(u32::MAX);
    // Only the branches that can read the left side get its scope; the level
    // is chosen per branch by `bind_from_item`.
    let right_is_lateral = from_is_lateral(arena, join.right);
    let child;
    let right_ctx = if right_is_lateral {
      child = LateralScope {
        col_li: &left.col_li,
        relation_li: &left.relation_li,
        parent: lateral,
      };
      Some(&child)
    } else {
      None
    };
    let right = self.bind_from_node(arena, join.right, right_ctx)?;
    let pair_li = resolve_using_pairs(arena, &left, &right, join.using_li, join.natural)?;
    let using_pred = self.using_pred(&left, &right, &pair_li)?;
    let on_pred = match (using_pred, join.on) {
      (Some(pred), _) => Some(OnPred::Bound(pred)),
      (None, Some(expr)) => Some(OnPred::Ast(expr)),
      (None, None) => None,
    };
    let right_lateral = right.lateral;
    let right_outer = right.uses_outer;
    let mut out = self.join_from(arena, left, right, join.kind, on_pred)?;
    out.lateral = right_is_lateral || right_lateral;
    out.uses_outer |= right_outer;
    if !pair_li.is_empty() {
      self.merge_using(&pair_li, join.kind, left_len, &mut out)?;
    }
    Ok(out)
  }

  pub(super) fn using_pred(
    &mut self,
    left: &FromOut,
    right: &FromOut,
    pair_li: &[UsingPair],
  ) -> Result<Option<ExprId>> {
    let left_len = u32::try_from(left.col_li.len()).unwrap_or(u32::MAX);
    let mut pred = None;
    for pair in pair_li {
      let left_col = left
        .col_li
        .get(pair.left_index)
        .ok_or(Error::Internal("left USING column index out of bounds"))?;
      let right_col = right
        .col_li
        .get(pair.right_index)
        .ok_or(Error::Internal("right USING column index out of bounds"))?;
      let left_expr = self.make_expr(
        ExprNode::Column(left_col.slot),
        ExprTy {
          sql_type: left_col.sql_type,
          nullable: left_col.nullable,
        },
      )?;
      let right_expr = self.make_expr(
        ExprNode::Column(right_col.slot.saturating_add(left_len)),
        ExprTy {
          sql_type: right_col.sql_type,
          nullable: right_col.nullable,
        },
      )?;
      let (left_expr, right_expr, _) =
        self.unify_pair(left_expr, right_expr, CastContext::Implicit, None)?;
      let eq = self.make_expr(
        ExprNode::Binary {
          op: BinaryOp::Eq,
          left: left_expr,
          right: right_expr,
        },
        ExprTy {
          sql_type: SqlType::Bool,
          nullable: true,
        },
      )?;
      pred = Some(match pred {
        Some(prev) => self.make_expr(
          ExprNode::And(prev, eq),
          ExprTy {
            sql_type: SqlType::Bool,
            nullable: true,
          },
        )?,
        None => eq,
      });
    }
    Ok(pred)
  }

  pub(super) fn join_from(
    &mut self,
    arena: &AstArena<'_>,
    left: FromOut,
    right: FromOut,
    kind: JoinKind,
    on: Option<OnPred>,
  ) -> Result<FromOut> {
    let left_len = u32::try_from(left.col_li.len()).unwrap_or(u32::MAX);
    let mut col_li = left.col_li;
    let mut relation_li = left.relation_li;
    let mut right_col_li = right.col_li;
    let mut right_relation_li = right.relation_li;
    let left_nullable = matches!(kind, JoinKind::Right | JoinKind::Full);
    let right_nullable = matches!(kind, JoinKind::Left | JoinKind::Full);
    if left_nullable {
      for col in &mut col_li {
        col.nullable = true;
      }
    }
    for col in &mut right_col_li {
      col.slot = col.slot.saturating_add(left_len);
      if right_nullable {
        col.nullable = true;
      }
    }
    for relation in &mut right_relation_li {
      relation.col_start = relation.col_start.saturating_add(left_len);
    }
    col_li.extend(right_col_li);
    relation_li.extend(right_relation_li);
    let mut out = FromOut {
      plan: left.plan,
      col_li,
      relation_li,
      lateral: left.lateral || right.lateral,
      uses_outer: left.uses_outer || right.uses_outer,
    };
    let on_expr = match on {
      Some(OnPred::Bound(pred)) => Some(pred),
      Some(OnPred::Ast(expr)) => {
        let col_li = mem::take(&mut out.col_li);
        let relation_li = mem::take(&mut out.relation_li);
        self.push_scope(Scope::new(col_li, relation_li, self.query_level));
        let bound_res = self
          .bind_expr(arena, expr)
          .and_then(|bound| self.coerce_bool(bound));
        let scope = self.pop_scope()?;
        out.col_li = scope.col_li;
        out.relation_li = scope.relation_li;
        Some(bound_res?)
      }
      None => None,
    };
    out.plan = self.make_node(PlanNode::Join(JoinNode {
      kind,
      left: left.plan,
      right: right.plan,
      on: on_expr,
    }))?;
    Ok(out)
  }

  /// Preserves composite metadata across `USING` when both sides share an identical layout.
  fn merged_record_key(
    &self,
    left_col: &BoundColumn,
    right_col: &BoundColumn,
    sql_type: SqlType,
  ) -> u32 {
    if left_col.sql_type != sql_type
      || right_col.sql_type != sql_type
      || left_col.record_key == 0
      || right_col.record_key == 0
    {
      return 0;
    }
    if left_col.record_key == right_col.record_key {
      return left_col.record_key;
    }
    let Some(left_fields) = self.record_field_li(left_col.record_key) else {
      return 0;
    };
    let Some(right_fields) = self.record_field_li(right_col.record_key) else {
      return 0;
    };
    if left_fields.len() == right_fields.len()
      && left_fields
        .iter()
        .zip(right_fields)
        .all(|(l, r)| l.name == r.name && l.sql_type == r.sql_type)
    {
      left_col.record_key
    } else {
      0
    }
  }

  /// Projects a `USING` join so the merged keys lead the output row.
  pub(super) fn merge_using(
    &mut self,
    pair_li: &[UsingPair],
    kind: JoinKind,
    left_len: u32,
    out: &mut FromOut,
  ) -> Result<()> {
    let orig_col_li = mem::take(&mut out.col_li);
    let mut orig_relation_li = mem::take(&mut out.relation_li);
    let left_len = left_len as usize;
    let mut hidden = vec![false; orig_col_li.len()];
    let mut merged_li = Vec::with_capacity(pair_li.len());
    for pair in pair_li {
      let left_index = pair.left_index;
      let right_index = left_len.saturating_add(pair.right_index);
      let left_col = orig_col_li
        .get(left_index)
        .ok_or(Error::Internal("left USING column index out of bounds"))?;
      let right_col = orig_col_li
        .get(right_index)
        .ok_or(Error::Internal("right USING column index out of bounds"))?;
      hidden[left_index] = true;
      hidden[right_index] = true;
      let sql_type = common_type(left_col.sql_type, right_col.sql_type)?;
      merged_li.push((left_index, right_index, sql_type));
    }
    let merged_n = merged_li.len();
    let mut new_col_li = Vec::with_capacity(merged_n + orig_col_li.len());
    let mut item_li = Vec::with_capacity(merged_n + orig_col_li.len());
    for (left_index, right_index, sql_type) in merged_li {
      let left_col = &orig_col_li[left_index];
      let right_col = &orig_col_li[right_index];
      let slot = u32::try_from(new_col_li.len()).unwrap_or(u32::MAX);
      let expr = match kind {
        JoinKind::Full => self.make_coalesce(left_col, right_col, sql_type)?,
        JoinKind::Right => {
          let expr = self.make_expr(
            ExprNode::Column(right_col.slot),
            ExprTy {
              sql_type: right_col.sql_type,
              nullable: right_col.nullable,
            },
          )?;
          self.cast_expr(expr, sql_type, CastContext::Implicit)?
        }
        _ => {
          let expr = self.make_expr(
            ExprNode::Column(left_col.slot),
            ExprTy {
              sql_type: left_col.sql_type,
              nullable: left_col.nullable,
            },
          )?;
          self.cast_expr(expr, sql_type, CastContext::Implicit)?
        }
      };
      let name = left_col.name.clone();
      item_li.push(ProjectItem {
        expr,
        name_id: self.make_name(name.as_str())?,
      });
      new_col_li.push(BoundColumn {
        name,
        sql_type,
        typmod: -1,
        elem_type: left_col.elem_type,
        enum_type_oid: left_col.enum_type_oid,
        nullable: left_col.nullable || right_col.nullable,
        slot,
        hidden: false,
        system: false,
        record_key: self.merged_record_key(left_col, right_col, sql_type),
      });
    }
    for (index, mut col) in orig_col_li.into_iter().enumerate() {
      let slot = u32::try_from(new_col_li.len()).unwrap_or(u32::MAX);
      let expr = self.make_expr(
        ExprNode::Column(col.slot),
        ExprTy {
          sql_type: col.sql_type,
          nullable: col.nullable,
        },
      )?;
      item_li.push(ProjectItem {
        expr,
        name_id: self.make_name(col.name.as_str())?,
      });
      col.slot = slot;
      col.hidden = hidden[index] || col.hidden;
      new_col_li.push(col);
    }
    let start = self.plan.mark_project_item();
    for item in item_li {
      self.plan.push_project_item(item)?;
    }
    let item_range = self.plan.project_range_tail(start)?;
    let plan = self.make_node(PlanNode::Project {
      input: out.plan,
      item_li: item_range,
    })?;
    let offset = u32::try_from(merged_n).unwrap_or(u32::MAX);
    for relation in &mut orig_relation_li {
      relation.col_start = relation.col_start.saturating_add(offset);
    }
    out.plan = plan;
    out.col_li = new_col_li;
    out.relation_li = orig_relation_li;
    Ok(())
  }

  pub(super) fn make_coalesce(
    &mut self,
    left_col: &BoundColumn,
    right_col: &BoundColumn,
    sql_type: SqlType,
  ) -> Result<ExprId> {
    let left = self.make_expr(
      ExprNode::Column(left_col.slot),
      ExprTy {
        sql_type: left_col.sql_type,
        nullable: left_col.nullable,
      },
    )?;
    let left = self.cast_expr(left, sql_type, CastContext::Implicit)?;
    let right = self.make_expr(
      ExprNode::Column(right_col.slot),
      ExprTy {
        sql_type: right_col.sql_type,
        nullable: right_col.nullable,
      },
    )?;
    let right = self.cast_expr(right, sql_type, CastContext::Implicit)?;
    let start = self.plan.expr_arg_li.len();
    self.plan.expr_arg_li.push(left);
    self.plan.expr_arg_li.push(right);
    let range = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
    self.make_expr(
      ExprNode::Coalesce(range),
      ExprTy {
        sql_type,
        nullable: left_col.nullable && right_col.nullable,
      },
    )
  }
}
