//! `ORDER BY`, `DISTINCT ON` and `LIMIT`/`OFFSET` binding.

use anydb_base::SqlType;
use anydb_expr::{CastContext, ExprId, ExprNode};
use anydb_pg_parser::{AstArena, Expr, ExprAstId, FetchClause, Limit, Node, NodeList, OrderByItem};
use anydb_plan::{
  Error, Result,
  catalog::CatalogView,
  ir::{ExprTy, Name, PlanNode, ProjectItem, SortKey},
};

use super::{Binder, BodyOut, OutCol, TargetCtx, name_text, ordinal_of};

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

fn find_target_name_hit(target_name_li: &[String], name: &str) -> NameHit {
  let mut hit = NameHit::None;
  for (index, item) in target_name_li.iter().enumerate() {
    if item == name {
      hit.record(index);
      if matches!(hit, NameHit::Ambiguous) {
        break;
      }
    }
  }
  hit
}

impl<C: CatalogView> Binder<'_, C> {
  pub(super) fn bind_order_li(
    &mut self,
    arena: &AstArena<'_>,
    order_li: NodeList,
    mut body: BodyOut,
  ) -> Result<BodyOut> {
    let mut key_li = Vec::new();
    for &node_id in arena.list_slice(order_li) {
      let Node::OrderBy(item) = arena.node(node_id) else {
        continue;
      };
      let expr = self.bind_set_order_expr(arena, item, &body)?;
      key_li.push(SortKey {
        expr,
        dir: item.dir,
        null_order: item.null_order,
      });
    }
    if !key_li.is_empty() {
      let start = self.plan.mark_sort_key();
      for key in key_li {
        self.plan.push_sort_key(key)?;
      }
      let key_li = self.plan.sort_range_tail(start)?;
      body.plan = self.make_node(PlanNode::Sort {
        input: body.plan,
        key_li,
      })?;
    }
    Ok(body)
  }

  pub(super) fn bind_set_order_expr(
    &mut self,
    arena: &AstArena<'_>,
    item: &OrderByItem<'_>,
    body: &BodyOut,
  ) -> Result<ExprId> {
    let index = if let Some(ordinal) = ordinal_of(arena, item.expr) {
      let index = ordinal
        .checked_sub(1)
        .ok_or(Error::InvalidSortOrdinal(ordinal as i64))?;
      if index >= body.col_li.len() {
        return Err(Error::InvalidSortOrdinal(ordinal as i64));
      }
      index
    } else if let Expr::ColumnRef { field_li, .. } = arena.expr(item.expr) {
      let name_li = name_text(arena, *field_li);
      let name = name_li
        .first()
        .filter(|_| name_li.len() == 1)
        .ok_or(Error::Unsupported(
          "ORDER BY expression over a set operation",
        ))?;
      body
        .col_li
        .iter()
        .position(|col| self.name_of(col.name_id) == *name)
        .ok_or_else(|| Error::UndefinedColumn {
          name: String::from(*name).into(),
        })?
    } else {
      return Err(Error::Unsupported(
        "ORDER BY expression over a set operation",
      ));
    };
    let col = body
      .col_li
      .get(index)
      .copied()
      .ok_or(Error::Internal("output column vanished"))?;
    self.output_expr_at(index, col)
  }

  pub(super) fn bind_order_expr(
    &mut self,
    arena: &AstArena<'_>,
    item: &OrderByItem<'_>,
    ctx: &mut TargetCtx<'_>,
  ) -> Result<(ExprId, ExprId)> {
    if let Some(ordinal) = ordinal_of(arena, item.expr) {
      let index = ordinal
        .checked_sub(1)
        .ok_or(Error::InvalidSortOrdinal(ordinal as i64))?;
      let col = ctx
        .col_li
        .get(index)
        .copied()
        .ok_or(Error::InvalidSortOrdinal(ordinal as i64))?;
      let bound = ctx
        .target_expr_li
        .get(index)
        .copied()
        .ok_or(Error::Internal("output expression vanished"))?;
      return Ok((self.output_expr_at(index, col)?, bound));
    }
    if let Expr::ColumnRef { field_li, .. } = arena.expr(item.expr) {
      let name_li = name_text(arena, *field_li);
      if name_li.len() == 1
        && let Some(name) = name_li.first()
      {
        let mut hit = find_target_name_hit(ctx.target_name_li, name);
        if matches!(hit, NameHit::None) {
          for (index, col) in ctx.col_li.iter().enumerate() {
            if self.name_of(col.name_id) == *name {
              hit.record(index);
              if matches!(hit, NameHit::Ambiguous) {
                break;
              }
            }
          }
        }
        let matched = match hit {
          NameHit::None => None,
          NameHit::One(index) => Some(index),
          NameHit::Ambiguous => {
            return Err(Error::AmbiguousColumn {
              name: String::from(*name).into(),
            });
          }
        };
        if let Some(index) = matched {
          let col = ctx
            .col_li
            .get(index)
            .copied()
            .ok_or(Error::Internal("output column vanished"))?;
          let bound = ctx
            .target_expr_li
            .get(index)
            .copied()
            .ok_or(Error::Internal("output expression vanished"))?;
          return Ok((self.output_expr_at(index, col)?, bound));
        }
      }
    }
    let bound = self.bind_expr(arena, item.expr)?;
    let output = if let Some(index) = self.output_index_by_expr(bound, ctx.target_expr_li) {
      let col = ctx
        .col_li
        .get(index)
        .copied()
        .ok_or(Error::Internal("output column vanished"))?;
      self.output_expr_at(index, col)?
    } else {
      if ctx.distinct {
        return Err(Error::DistinctOrder);
      }
      self.hidden_output_expr(bound, ctx.visible_count, ctx.hidden_item_li)?
    };
    Ok((output, bound))
  }

  pub(super) fn bind_distinct_expr(
    &mut self,
    arena: &AstArena<'_>,
    expr: ExprAstId,
    ctx: &mut TargetCtx<'_>,
  ) -> Result<(ExprId, ExprId)> {
    // PostgreSQL resolves a bare `DISTINCT ON (name)` through the output
    // aliases first, exactly like `ORDER BY name`.
    if let Expr::ColumnRef { field_li, .. } = arena.expr(expr) {
      let name_li = name_text(arena, *field_li);
      if name_li.len() == 1
        && let Some(name) = name_li.first()
      {
        let matched = match find_target_name_hit(ctx.target_name_li, name) {
          NameHit::None => None,
          NameHit::One(index) => Some(index),
          NameHit::Ambiguous => {
            return Err(Error::AmbiguousColumn {
              name: String::from(*name).into(),
            });
          }
        };
        if let Some(index) = matched {
          let col = ctx
            .col_li
            .get(index)
            .copied()
            .ok_or(Error::Internal("output column vanished"))?;
          let bound = ctx
            .target_expr_li
            .get(index)
            .copied()
            .ok_or(Error::Internal("output expression vanished"))?;
          return Ok((self.output_expr_at(index, col)?, bound));
        }
      }
    }
    let bound = self.bind_expr(arena, expr)?;
    let output = if let Some(index) = self.output_index_by_expr(bound, ctx.target_expr_li) {
      let col = ctx
        .col_li
        .get(index)
        .copied()
        .ok_or(Error::Internal("output column vanished"))?;
      self.output_expr_at(index, col)?
    } else {
      self.hidden_output_expr(bound, ctx.visible_count, ctx.hidden_item_li)?
    };
    Ok((output, bound))
  }

  pub(super) fn output_index_by_expr(
    &self,
    bound: ExprId,
    target_expr_li: &[ExprId],
  ) -> Option<usize> {
    target_expr_li
      .iter()
      .position(|target| self.expr_eq(*target, bound))
  }

  pub(super) fn hidden_output_expr(
    &mut self,
    bound: ExprId,
    visible_count: usize,
    hidden_item_li: &mut Vec<ProjectItem>,
  ) -> Result<ExprId> {
    let index = visible_count.saturating_add(hidden_item_li.len());
    let name_id = self.make_name("?column?")?;
    hidden_item_li.push(ProjectItem {
      expr: bound,
      name_id,
    });
    let ty = self.ty_of(bound);
    let slot = u32::try_from(index).map_err(|_| Error::Internal("output slot exceeds u32"))?;
    self.make_expr(ExprNode::Column(slot), ty)
  }

  pub(super) fn output_expr_at(&mut self, index: usize, col: OutCol) -> Result<ExprId> {
    let slot = u32::try_from(index).map_err(|_| Error::Internal("output slot exceeds u32"))?;
    self.make_expr(
      ExprNode::Column(slot),
      ExprTy {
        sql_type: col.sql_type,
        nullable: col.nullable,
      },
    )
  }

  pub(super) fn name_of(&self, name_id: u32) -> &str {
    self
      .plan
      .name_li
      .get(name_id as usize)
      .map(Name::as_str)
      .unwrap_or("")
  }

  pub(super) fn bind_limit(
    &mut self,
    arena: &AstArena<'_>,
    limit: Option<Limit>,
    offset: Option<ExprAstId>,
    fetch: Option<FetchClause>,
    mut body: BodyOut,
  ) -> Result<BodyOut> {
    let mut limit_expr = match limit {
      Some(Limit::Expr(expr)) => Some(self.bind_count(arena, expr)?),
      _ => None,
    };
    let with_ties = fetch.is_some_and(|clause| clause.with_ties);
    if let Some(fetch) = fetch {
      let expr = match fetch.count {
        Some(expr) => {
          let bound = self.bind_count(arena, expr)?;
          if fetch.with_ties && self.is_null_const(bound) {
            return Err(Error::WithTiesNullCount);
          }
          bound
        }
        None => self.make_expr(
          ExprNode::Int8(1),
          ExprTy {
            sql_type: SqlType::Int8,
            nullable: false,
          },
        )?,
      };
      if limit_expr.is_none() {
        limit_expr = Some(expr);
      }
    }
    let offset_expr = match offset {
      Some(expr) => Some(self.bind_count(arena, expr)?),
      None => None,
    };
    let ties = if with_ties {
      let key_range = match self.plan.node(body.plan) {
        Some(PlanNode::Sort { key_li, .. }) => Some(key_li.clone()),
        _ => None,
      }
      .ok_or(Error::WithTiesWithoutOrder)?;
      let key_li = self
        .plan
        .sort_key_li
        .get(key_range.start as usize..key_range.end as usize)
        .ok_or(Error::Internal("sort key range is out of range"))?
        .to_vec();
      let start = self.plan.mark_sort_key();
      for key in key_li {
        self.plan.push_sort_key(key)?;
      }
      Some(self.plan.sort_range_tail(start)?)
    } else {
      None
    };
    if limit_expr.is_some() || offset_expr.is_some() || ties.is_some() {
      body.plan = self.make_node(PlanNode::Limit {
        input: body.plan,
        limit: limit_expr,
        offset: offset_expr,
        ties,
      })?;
    }
    Ok(body)
  }

  pub(super) fn bind_count(&mut self, arena: &AstArena<'_>, expr: ExprAstId) -> Result<ExprId> {
    let value = self.bind_expr(arena, expr)?;
    self.cast_expr(value, SqlType::Int8, CastContext::Assignment)
  }

  /// Whether a bound expression is a literal or cast `NULL`.
  fn is_null_const(&self, mut expr: ExprId) -> bool {
    loop {
      match self.plan.expr_node_li.get(expr.index()) {
        Some(ExprNode::Null) => return true,
        Some(ExprNode::Cast { arg, .. }) => expr = *arg,
        _ => return false,
      }
    }
  }
}
