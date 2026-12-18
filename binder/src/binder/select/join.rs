//! Join binding and `USING` column merging.

use anydb_base::SqlType;
use anydb_expr::{BinaryOp, CastContext, ExprId, ExprNode};
use anydb_pg_parser::{AstArena, Join};
use anydb_plan::{
  Error, Result,
  catalog::CatalogView,
  common_type,
  ir::{ExprTy, JoinNode, PlanNode, ProjectItem},
};
use anydb_sql_ir::JoinKind;

use super::{
  Binder, BoundColumn, FromOut, OnPred, Scope,
  from::{LateralScope, from_is_lateral},
  name_text,
};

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
    let mut using_name_li: Vec<String> = name_text(arena, join.using_li)
      .into_iter()
      .map(String::from)
      .collect();
    if join.natural {
      for col in &left.col_li {
        if col.hidden || col.system {
          continue;
        }
        let name = col.name.as_str();
        if right
          .col_li
          .iter()
          .any(|other| !other.hidden && !other.system && other.name.as_str() == name)
          && !using_name_li.iter().any(|item| item == name)
        {
          using_name_li.push(String::from(name));
        }
      }
    }
    let using_pred = self.using_pred(&left, &right, &using_name_li)?;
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
    if !using_name_li.is_empty() {
      self.merge_using(&using_name_li, join.kind, left_len, &mut out)?;
    }
    Ok(out)
  }

  pub(super) fn using_pred(
    &mut self,
    left: &FromOut,
    right: &FromOut,
    name_li: &[String],
  ) -> Result<Option<ExprId>> {
    let left_len = u32::try_from(left.col_li.len()).unwrap_or(u32::MAX);
    let mut pred = None;
    for name in name_li {
      let left_col = left
        .col_li
        .iter()
        .find(|col| !col.hidden && !col.system && col.name.as_str() == name)
        .ok_or_else(|| Error::UndefinedColumn {
          name: name.clone().into(),
        })?;
      let right_col = right
        .col_li
        .iter()
        .find(|col| !col.hidden && !col.system && col.name.as_str() == name)
        .ok_or_else(|| Error::UndefinedColumn {
          name: name.clone().into(),
        })?;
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
        self.push_scope(Scope {
          col_li: out.col_li.clone(),
          relation_li: out.relation_li.clone(),
          query_level: self.query_level,
        });
        let bound = self.bind_expr(arena, expr)?;
        let bound = self.coerce_bool(bound)?;
        self.pop_scope()?;
        Some(bound)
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

  /// Projects a `USING` join so the merged keys lead the output row.
  pub(super) fn merge_using(
    &mut self,
    name_li: &[String],
    kind: JoinKind,
    left_len: u32,
    out: &mut FromOut,
  ) -> Result<()> {
    let orig_col_li = out.col_li.clone();
    let orig_relation_li = out.relation_li.clone();
    let left_len = left_len as usize;
    let mut hidden = vec![false; orig_col_li.len()];
    let mut merged_li = Vec::with_capacity(name_li.len());
    for name in name_li {
      let left_index = orig_col_li
        .iter()
        .enumerate()
        .find_map(|(index, col)| {
          (index < left_len && !col.hidden && !hidden[index] && col.name.as_str() == name)
            .then_some(index)
        })
        .ok_or_else(|| Error::UndefinedColumn {
          name: name.clone().into(),
        })?;
      let right_index = orig_col_li
        .iter()
        .enumerate()
        .rev()
        .find_map(|(index, col)| {
          (index >= left_len && !col.hidden && !hidden[index] && col.name.as_str() == name)
            .then_some(index)
        })
        .ok_or_else(|| Error::UndefinedColumn {
          name: name.clone().into(),
        })?;
      hidden[left_index] = true;
      hidden[right_index] = true;
      let left_col = orig_col_li[left_index].clone();
      let right_col = orig_col_li[right_index].clone();
      let sql_type = common_type(left_col.sql_type, right_col.sql_type)?;
      merged_li.push((name.clone(), left_col, right_col, sql_type));
    }
    let merged_n = merged_li.len();
    let mut new_col_li = Vec::with_capacity(merged_n + orig_col_li.len());
    let mut item_li = Vec::with_capacity(merged_n + orig_col_li.len());
    for (name, left_col, right_col, sql_type) in &merged_li {
      let slot = u32::try_from(new_col_li.len()).unwrap_or(u32::MAX);
      let expr = match kind {
        JoinKind::Full => self.make_coalesce(left_col, right_col, *sql_type)?,
        JoinKind::Right => {
          let expr = self.make_expr(
            ExprNode::Column(right_col.slot),
            ExprTy {
              sql_type: right_col.sql_type,
              nullable: right_col.nullable,
            },
          )?;
          self.cast_expr(expr, *sql_type, CastContext::Implicit)?
        }
        _ => {
          let expr = self.make_expr(
            ExprNode::Column(left_col.slot),
            ExprTy {
              sql_type: left_col.sql_type,
              nullable: left_col.nullable,
            },
          )?;
          self.cast_expr(expr, *sql_type, CastContext::Implicit)?
        }
      };
      item_li.push(ProjectItem {
        expr,
        name_id: self.make_name(name)?,
      });
      new_col_li.push(BoundColumn {
        name: left_col.name.clone(),
        sql_type: *sql_type,
        typmod: -1,
        elem_type: left_col.elem_type,
        enum_type_oid: left_col.enum_type_oid,
        nullable: left_col.nullable || right_col.nullable,
        slot,
        hidden: false,
        system: false,
        record_key: 0,
      });
    }
    for (index, col) in orig_col_li.iter().enumerate() {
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
      new_col_li.push(BoundColumn {
        name: col.name.clone(),
        sql_type: col.sql_type,
        typmod: col.typmod,
        elem_type: col.elem_type,
        enum_type_oid: col.enum_type_oid,
        nullable: col.nullable,
        slot,
        hidden: hidden[index] || col.hidden,
        system: col.system,
        record_key: 0,
      });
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
    let mut relation_li = orig_relation_li;
    for relation in &mut relation_li {
      relation.col_start = relation.col_start.saturating_add(offset);
    }
    out.plan = plan;
    out.col_li = new_col_li;
    out.relation_li = relation_li;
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
