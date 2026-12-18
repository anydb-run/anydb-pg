//! Post-aggregate expression rewriting.

use anydb_base::SqlType;
use anydb_expr::{BinaryOp, ExprId, ExprNode, FuncId, UnaryOp};
use anydb_plan::{
  Error, Result,
  catalog::CatalogView,
  ir::{ExprTy, Slot},
};

use super::Binder;

enum RewriteKind {
  Unary(UnaryOp),
  Not,
  Cast { to: SqlType, type_mod: i32 },
  Binary(BinaryOp),
  And,
  Or,
  IsDistinct(bool),
  NullIf,
  Case { has_default: bool },
  Coalesce,
  FuncCall { id: FuncId },
}

enum RewriteFrame {
  Single {
    orig_id: ExprId,
    orig_arg: ExprId,
    ty: ExprTy,
    kind: RewriteKind,
  },
  PairRight {
    orig_id: ExprId,
    orig_left: ExprId,
    orig_right: ExprId,
    right_ast: ExprId,
    ty: ExprTy,
    kind: RewriteKind,
  },
  PairFinish {
    orig_id: ExprId,
    orig_left: ExprId,
    orig_right: ExprId,
    new_left: ExprId,
    ty: ExprTy,
    kind: RewriteKind,
  },
  List {
    orig_id: ExprId,
    orig_li: Vec<ExprId>,
    next_idx: usize,
    new_li: Vec<ExprId>,
    changed: bool,
    ty: ExprTy,
    kind: RewriteKind,
  },
}

impl<C: CatalogView> Binder<'_, C> {
  /// Rewrites a post-`Aggregate` expression so grouping keys read from the
  /// `[group_0, ..., group_{g-1}]` columns emitted by `AggregateExec` and every
  /// aggregate result reads from the `[agg_0, ...]` columns that follow them.
  pub(crate) fn rewrite_post_agg_expr(
    &mut self,
    id: ExprId,
    group_expr_li: &[ExprId],
    agg_index_li: &[u32],
  ) -> Result<ExprId> {
    let mut stack: Vec<RewriteFrame> = Vec::new();
    let mut cur = id;

    'outer: loop {
      let mut val = if let Some(pos) = group_expr_li
        .iter()
        .position(|group| self.expr_eq(*group, cur))
      {
        let slot = u32::try_from(pos).map_err(|_| Error::Internal("group slot exceeds u32"))?;
        self.make_expr(ExprNode::Column(slot), self.ty_of(cur))?
      } else {
        let Some(node) = self.plan.expr_node_li.get(cur.index()).cloned() else {
          return Ok(cur);
        };
        let ty = self.ty_of(cur);
        match node {
          // An aggregate result is a plain column of the `Aggregate` output. A
          // `Window` above it keeps that input region, so the same rewrite is valid
          // for projections, window arguments and window keys.
          ExprNode::Param(slot_idx) => {
            if let Some(Slot::Aggregate(index)) = self.plan.slot_li.get(slot_idx as usize).cloned()
              && let Some(pos) = agg_index_li.iter().position(|item| *item == index)
            {
              let group_len = u32::try_from(group_expr_li.len())
                .map_err(|_| Error::Internal("group slot exceeds u32"))?;
              let col = u32::try_from(pos)
                .ok()
                .and_then(|pos| group_len.checked_add(pos))
                .ok_or_else(|| Error::Internal("aggregate slot exceeds u32"))?;
              self.make_expr(ExprNode::Column(col), ty)?
            } else {
              cur
            }
          }
          ExprNode::Unary { op, arg } => {
            stack.push(RewriteFrame::Single {
              orig_id: cur,
              orig_arg: arg,
              ty,
              kind: RewriteKind::Unary(op),
            });
            cur = arg;
            continue 'outer;
          }
          ExprNode::Not(arg) => {
            stack.push(RewriteFrame::Single {
              orig_id: cur,
              orig_arg: arg,
              ty,
              kind: RewriteKind::Not,
            });
            cur = arg;
            continue 'outer;
          }
          ExprNode::Cast { arg, to, type_mod } => {
            stack.push(RewriteFrame::Single {
              orig_id: cur,
              orig_arg: arg,
              ty,
              kind: RewriteKind::Cast { to, type_mod },
            });
            cur = arg;
            continue 'outer;
          }
          ExprNode::Binary { op, left, right } => {
            stack.push(RewriteFrame::PairRight {
              orig_id: cur,
              orig_left: left,
              orig_right: right,
              right_ast: right,
              ty,
              kind: RewriteKind::Binary(op),
            });
            cur = left;
            continue 'outer;
          }
          ExprNode::And(left, right) => {
            stack.push(RewriteFrame::PairRight {
              orig_id: cur,
              orig_left: left,
              orig_right: right,
              right_ast: right,
              ty,
              kind: RewriteKind::And,
            });
            cur = left;
            continue 'outer;
          }
          ExprNode::Or(left, right) => {
            stack.push(RewriteFrame::PairRight {
              orig_id: cur,
              orig_left: left,
              orig_right: right,
              right_ast: right,
              ty,
              kind: RewriteKind::Or,
            });
            cur = left;
            continue 'outer;
          }
          ExprNode::IsDistinct {
            left,
            right,
            negated,
          } => {
            stack.push(RewriteFrame::PairRight {
              orig_id: cur,
              orig_left: left,
              orig_right: right,
              right_ast: right,
              ty,
              kind: RewriteKind::IsDistinct(negated),
            });
            cur = left;
            continue 'outer;
          }
          ExprNode::NullIf(left, right) => {
            stack.push(RewriteFrame::PairRight {
              orig_id: cur,
              orig_left: left,
              orig_right: right,
              right_ast: right,
              ty,
              kind: RewriteKind::NullIf,
            });
            cur = left;
            continue 'outer;
          }
          ExprNode::Case { when_li, default } => {
            let mut orig_li = self
              .plan
              .expr_arg_li
              .get(when_li.start as usize..when_li.end as usize)
              .unwrap_or(&[])
              .to_vec();
            orig_li.push(default);
            let first = orig_li[0];
            stack.push(RewriteFrame::List {
              orig_id: cur,
              new_li: Vec::with_capacity(orig_li.len()),
              orig_li,
              next_idx: 1,
              changed: false,
              ty,
              kind: RewriteKind::Case { has_default: true },
            });
            cur = first;
            continue 'outer;
          }
          ExprNode::Coalesce(range) => {
            let orig_li = self
              .plan
              .expr_arg_li
              .get(range.start as usize..range.end as usize)
              .unwrap_or(&[])
              .to_vec();
            if orig_li.is_empty() {
              cur
            } else {
              let first = orig_li[0];
              stack.push(RewriteFrame::List {
                orig_id: cur,
                new_li: Vec::with_capacity(orig_li.len()),
                orig_li,
                next_idx: 1,
                changed: false,
                ty,
                kind: RewriteKind::Coalesce,
              });
              cur = first;
              continue 'outer;
            }
          }
          ExprNode::FuncCall {
            id: func_id,
            arg_li,
          } => {
            let orig_li = self
              .plan
              .expr_arg_li
              .get(arg_li.start as usize..arg_li.end as usize)
              .unwrap_or(&[])
              .to_vec();
            if orig_li.is_empty() {
              cur
            } else {
              let first = orig_li[0];
              stack.push(RewriteFrame::List {
                orig_id: cur,
                new_li: Vec::with_capacity(orig_li.len()),
                orig_li,
                next_idx: 1,
                changed: false,
                ty,
                kind: RewriteKind::FuncCall { id: func_id },
              });
              cur = first;
              continue 'outer;
            }
          }
          _ => cur,
        }
      };

      loop {
        match stack.pop() {
          None => return Ok(val),
          Some(frame) => match frame {
            RewriteFrame::Single {
              orig_id,
              orig_arg,
              ty,
              kind,
            } => {
              if val == orig_arg {
                val = orig_id;
              } else {
                val = match kind {
                  RewriteKind::Unary(op) => self.make_expr(ExprNode::Unary { op, arg: val }, ty)?,
                  RewriteKind::Not => self.make_expr(ExprNode::Not(val), ty)?,
                  RewriteKind::Cast { to, type_mod } => self.make_expr(
                    ExprNode::Cast {
                      arg: val,
                      to,
                      type_mod,
                    },
                    ty,
                  )?,
                  _ => orig_id,
                };
              }
            }
            RewriteFrame::PairRight {
              orig_id,
              orig_left,
              orig_right,
              right_ast,
              ty,
              kind,
            } => {
              stack.push(RewriteFrame::PairFinish {
                orig_id,
                orig_left,
                orig_right,
                new_left: val,
                ty,
                kind,
              });
              cur = right_ast;
              continue 'outer;
            }
            RewriteFrame::PairFinish {
              orig_id,
              orig_left,
              orig_right,
              new_left,
              ty,
              kind,
            } => {
              if new_left == orig_left && val == orig_right {
                val = orig_id;
              } else {
                val = match kind {
                  RewriteKind::Binary(op) => self.make_expr(
                    ExprNode::Binary {
                      op,
                      left: new_left,
                      right: val,
                    },
                    ty,
                  )?,
                  RewriteKind::And => self.make_expr(ExprNode::And(new_left, val), ty)?,
                  RewriteKind::Or => self.make_expr(ExprNode::Or(new_left, val), ty)?,
                  RewriteKind::IsDistinct(negated) => self.make_expr(
                    ExprNode::IsDistinct {
                      left: new_left,
                      right: val,
                      negated,
                    },
                    ty,
                  )?,
                  RewriteKind::NullIf => self.make_expr(ExprNode::NullIf(new_left, val), ty)?,
                  _ => orig_id,
                };
              }
            }
            RewriteFrame::List {
              orig_id,
              orig_li,
              next_idx,
              mut new_li,
              mut changed,
              ty,
              kind,
            } => {
              changed |= val != orig_li[next_idx - 1];
              new_li.push(val);
              if let Some(&next_arg) = orig_li.get(next_idx) {
                stack.push(RewriteFrame::List {
                  orig_id,
                  orig_li,
                  next_idx: next_idx + 1,
                  new_li,
                  changed,
                  ty,
                  kind,
                });
                cur = next_arg;
                continue 'outer;
              }
              if !changed {
                val = orig_id;
              } else {
                match kind {
                  RewriteKind::Case { has_default } => {
                    let default = if has_default {
                      new_li.pop().unwrap_or(orig_id)
                    } else {
                      orig_id
                    };
                    let start = self.plan.expr_arg_li.len();
                    self.plan.expr_arg_li.extend(new_li);
                    let new_when_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
                    val = self.make_expr(
                      ExprNode::Case {
                        when_li: new_when_li,
                        default,
                      },
                      ty,
                    )?;
                  }
                  RewriteKind::Coalesce => {
                    let start = self.plan.expr_arg_li.len();
                    self.plan.expr_arg_li.extend(new_li);
                    let new_range = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
                    val = self.make_expr(ExprNode::Coalesce(new_range), ty)?;
                  }
                  RewriteKind::FuncCall { id: func_id } => {
                    let start = self.plan.expr_arg_li.len();
                    self.plan.expr_arg_li.extend(new_li);
                    let new_range = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
                    let new_id = self.make_expr(
                      ExprNode::FuncCall {
                        id: func_id,
                        arg_li: new_range,
                      },
                      ty,
                    )?;
                    if let Some(name) = self.plan.func_name(orig_id).map(str::to_owned) {
                      self.plan.set_func_name(new_id, &name)?;
                    }
                    val = new_id;
                  }
                  _ => val = orig_id,
                }
              }
            }
          },
        }
      }
    }
  }
}
