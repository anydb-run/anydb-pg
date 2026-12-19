//! Predicate, row-comparison and `IN` binding.

use anydb_base::SqlType;
use anydb_expr::{BinaryOp, CastContext, ExprId, ExprNode, FuncId, UnaryOp, can_cast};
use anydb_pg_parser::{AstArena, Expr, ExprAstId, Node, NodeList};
use anydb_plan::{
  Error, Result,
  catalog::CatalogView,
  ir::ExprTy,
  shared::{
    BetweenExpr, emit_between, emit_bpchar_text, emit_in_subquery, emit_not, fold_bool_slice,
  },
};

use super::{BetweenFlag, Binder, BoundRowLhs};

impl<C: CatalogView> Binder<'_, C> {
  pub(super) fn finish_is_bool(
    &mut self,
    arg: ExprId,
    value: Option<bool>,
    negated: bool,
  ) -> Result<ExprId> {
    let arg = self.coerce_bool(arg)?;
    let op = match value {
      Some(true) => UnaryOp::IsTrue,
      Some(false) => UnaryOp::IsFalse,
      None => UnaryOp::IsUnknown,
    };
    let node = self.make_expr(
      ExprNode::Unary { op, arg },
      ExprTy {
        sql_type: SqlType::Bool,
        nullable: false,
      },
    )?;
    if negated {
      self.make_expr(
        ExprNode::Not(node),
        ExprTy {
          sql_type: SqlType::Bool,
          nullable: false,
        },
      )
    } else {
      Ok(node)
    }
  }

  pub(super) fn finish_between(
    &mut self,
    value: ExprId,
    low: ExprId,
    high: ExprId,
    flag: BetweenFlag,
  ) -> Result<ExprId> {
    let BetweenFlag { negated, symmetric } = flag;
    let (value_low, low, _) = self.unify_pair(value, low, CastContext::Implicit, None)?;
    let (value_high, high, _) = self.unify_pair(value, high, CastContext::Implicit, None)?;
    emit_between(
      self,
      BetweenExpr {
        low_subject: value_low,
        high_subject: value_high,
        low,
        high,
        negated,
        symmetric,
      },
    )
  }

  pub(super) fn in_list_items(arena: &AstArena<'_>, value_li: NodeList) -> Vec<ExprAstId> {
    arena
      .list_slice(value_li)
      .iter()
      .filter(|&&item_id| matches!(arena.node(item_id), Node::Expr(_)))
      .map(|&item_id| ExprAstId(item_id.0))
      .collect()
  }

  pub(super) fn bind_row_in_list(
    &mut self,
    arena: &AstArena<'_>,
    expr: ExprAstId,
    value_li: NodeList,
    negated: bool,
  ) -> Result<ExprId> {
    let item_ast_li = Self::in_list_items(arena, value_li);
    let lhs = self.bind_row_lhs(arena, expr)?;
    let mut eq_li = Vec::with_capacity(item_ast_li.len());
    for item_id in item_ast_li {
      eq_li.push(self.bind_row_item(arena, &lhs, item_id, false)?);
    }
    let node = self.fold_bool_slice(&eq_li, true, false)?;
    self.finish_negated_bool(node, negated)
  }

  pub(super) fn finish_scalar_in_list(
    &mut self,
    value: ExprId,
    item_id_li: Vec<ExprId>,
    negated: bool,
  ) -> Result<ExprId> {
    let mut eq_li = Vec::with_capacity(item_id_li.len());
    for item in item_id_li {
      eq_li.push(self.bind_eq_pair(value, item, BinaryOp::Eq)?);
    }
    let node = self.fold_bool_slice(&eq_li, true, false)?;
    self.finish_negated_bool(node, negated)
  }

  fn finish_negated_bool(&mut self, node: ExprId, negated: bool) -> Result<ExprId> {
    if negated {
      let nullable = self.ty_of(node).nullable;
      emit_not(self, node, nullable)
    } else {
      Ok(node)
    }
  }

  pub(super) fn row_elem_li(arena: &AstArena<'_>, expr: ExprAstId) -> Option<Vec<ExprAstId>> {
    let Expr::Row { element_li, .. } = arena.expr(expr) else {
      return None;
    };
    Some(
      arena
        .list_slice(*element_li)
        .iter()
        .filter(|&&id| matches!(arena.node(id), Node::Expr(_)))
        .map(|&id| ExprAstId(id.0))
        .collect(),
    )
  }

  pub(super) fn bind_row_lhs(
    &mut self,
    arena: &AstArena<'_>,
    expr: ExprAstId,
  ) -> Result<Vec<BoundRowLhs>> {
    struct RowLhsFrame {
      elem_li: Vec<ExprAstId>,
      idx: usize,
      out: Vec<BoundRowLhs>,
    }

    let first_li = Self::row_elem_li(arena, expr).ok_or(Error::Unsupported("row constructor"))?;
    if first_li.is_empty() {
      return Err(Error::Unsupported("empty row constructor"));
    }
    let mut stack = vec![RowLhsFrame {
      out: Vec::with_capacity(first_li.len()),
      elem_li: first_li,
      idx: 0,
    }];
    while let Some(top) = stack.last_mut() {
      if let Some(&elem) = top.elem_li.get(top.idx) {
        top.idx += 1;
        if matches!(arena.expr(elem), Expr::Row { .. }) {
          if stack.len() >= usize::from(super::super::MAX_EXPR_DEPTH) {
            return Err(Error::StackDepthExceeded);
          }
          let sub_li =
            Self::row_elem_li(arena, elem).ok_or(Error::Unsupported("row constructor"))?;
          if sub_li.is_empty() {
            return Err(Error::Unsupported("empty row constructor"));
          }
          stack.push(RowLhsFrame {
            out: Vec::with_capacity(sub_li.len()),
            elem_li: sub_li,
            idx: 0,
          });
        } else {
          top
            .out
            .push(BoundRowLhs::Scalar(self.bind_expr(arena, elem)?));
        }
      } else {
        let done = stack.pop().ok_or(Error::Internal("row lhs stack empty"))?;
        if let Some(parent) = stack.last_mut() {
          parent.out.push(BoundRowLhs::Nested(done.out));
        } else {
          return Ok(done.out);
        }
      }
    }
    Err(Error::Internal("row lhs stack finished without root"))
  }

  pub(super) fn bind_row_cmp(
    &mut self,
    arena: &AstArena<'_>,
    left: ExprAstId,
    right: ExprAstId,
    negated: bool,
  ) -> Result<ExprId> {
    let lhs = self.bind_row_lhs(arena, left)?;
    self.bind_row_item(arena, &lhs, right, negated)
  }

  /// Binds lexicographic ordered row comparison (`<`, `<=`, `>`, `>=`).
  ///
  /// The shared kernel evaluates the `(left, right)` operand pairs lazily in
  /// tuple order and stops at the first difference, so volatile operands are
  /// legal, run at most once and never twice, unlike the former `OR`/`AND`
  /// expansion.
  pub(super) fn bind_row_ord_cmp(
    &mut self,
    arena: &AstArena<'_>,
    left: ExprAstId,
    right: ExprAstId,
    op: BinaryOp,
  ) -> Result<ExprId> {
    let lhs = self.bind_row_lhs(arena, left)?;
    let mut pair_li = Vec::with_capacity(lhs.len());
    self.collect_row_pair_li(arena, &lhs, right, &mut pair_li)?;
    let id = match op {
      BinaryOp::Lt => FuncId::RowLt,
      BinaryOp::Le => FuncId::RowLe,
      BinaryOp::Gt => FuncId::RowGt,
      _ => FuncId::RowGe,
    };
    // Coercion may append helper arguments (for example `__bit_to_int8`) to
    // `expr_arg_li`, so collect the final pairs first and extend the shared
    // argument slice once, keeping the row-comparison range contiguous.
    let mut arg_id_li = Vec::with_capacity(pair_li.len() * 2);
    let mut nullable = false;
    for (l_expr, r_expr) in pair_li {
      let (l_expr, r_expr, _) = self.unify_pair(l_expr, r_expr, CastContext::Implicit, None)?;
      nullable |= self.ty_of(l_expr).nullable || self.ty_of(r_expr).nullable;
      arg_id_li.push(l_expr);
      arg_id_li.push(r_expr);
    }
    let start = self.plan.expr_arg_li.len();
    self.plan.expr_arg_li.extend(arg_id_li);
    let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
    self.make_expr(
      ExprNode::FuncCall { id, arg_li },
      ExprTy {
        sql_type: SqlType::Bool,
        nullable,
      },
    )
  }

  fn collect_row_pair_li(
    &mut self,
    arena: &AstArena<'_>,
    lhs_li: &[BoundRowLhs],
    rhs: ExprAstId,
    out_li: &mut Vec<(ExprId, ExprId)>,
  ) -> Result<()> {
    enum PairWork<'a> {
      Row(&'a [BoundRowLhs], ExprAstId),
      Scalar(ExprId, ExprAstId),
    }

    let mut work = vec![PairWork::Row(lhs_li, rhs)];
    while let Some(item) = work.pop() {
      match item {
        PairWork::Row(cur_lhs, cur_rhs) => {
          let rhs_li =
            Self::row_elem_li(arena, cur_rhs).ok_or(Error::Unsupported("row constructor"))?;
          if cur_lhs.len() != rhs_li.len() {
            return Err(Error::ColumnCount {
              expected: cur_lhs.len(),
              found: rhs_li.len(),
            });
          }
          if cur_lhs.is_empty() {
            return Err(Error::Unsupported("empty row constructor"));
          }
          for (l_item, r_id) in cur_lhs.iter().zip(rhs_li).rev() {
            match l_item {
              BoundRowLhs::Nested(sub_lhs) => work.push(PairWork::Row(sub_lhs, r_id)),
              BoundRowLhs::Scalar(l_expr) => work.push(PairWork::Scalar(*l_expr, r_id)),
            }
          }
        }
        PairWork::Scalar(l_expr, r_id) => {
          if matches!(arena.expr(r_id), Expr::Row { .. }) {
            return Err(Error::Unsupported("row constructor"));
          }
          let r_expr = self.bind_expr(arena, r_id)?;
          out_li.push((l_expr, r_expr));
        }
      }
    }
    Ok(())
  }

  pub(super) fn bind_row_item(
    &mut self,
    arena: &AstArena<'_>,
    lhs_li: &[BoundRowLhs],
    rhs: ExprAstId,
    negated: bool,
  ) -> Result<ExprId> {
    struct RowItemFrame<'a> {
      lhs_li: &'a [BoundRowLhs],
      rhs_li: Vec<ExprAstId>,
      idx: usize,
      pair_li: Vec<ExprId>,
    }

    let first_rhs_li =
      Self::row_elem_li(arena, rhs).ok_or(Error::Unsupported("row constructor"))?;
    if lhs_li.len() != first_rhs_li.len() {
      return Err(Error::ColumnCount {
        expected: lhs_li.len(),
        found: first_rhs_li.len(),
      });
    }
    if lhs_li.is_empty() {
      return Err(Error::Unsupported("empty row constructor"));
    }
    let op = if negated { BinaryOp::Ne } else { BinaryOp::Eq };
    let mut stack = vec![RowItemFrame {
      lhs_li,
      pair_li: Vec::with_capacity(lhs_li.len()),
      rhs_li: first_rhs_li,
      idx: 0,
    }];
    while let Some(top) = stack.last_mut() {
      if top.idx < top.lhs_li.len() {
        let idx = top.idx;
        top.idx += 1;
        let r_id = top.rhs_li[idx];
        match &top.lhs_li[idx] {
          BoundRowLhs::Nested(sub_lhs) => {
            let sub_rhs_li =
              Self::row_elem_li(arena, r_id).ok_or(Error::Unsupported("row constructor"))?;
            if sub_lhs.len() != sub_rhs_li.len() {
              return Err(Error::ColumnCount {
                expected: sub_lhs.len(),
                found: sub_rhs_li.len(),
              });
            }
            if sub_lhs.is_empty() {
              return Err(Error::Unsupported("empty row constructor"));
            }
            stack.push(RowItemFrame {
              lhs_li: sub_lhs,
              pair_li: Vec::with_capacity(sub_lhs.len()),
              rhs_li: sub_rhs_li,
              idx: 0,
            });
          }
          BoundRowLhs::Scalar(l_expr) => {
            if matches!(arena.expr(r_id), Expr::Row { .. }) {
              return Err(Error::Unsupported("row constructor"));
            }
            let l_expr = *l_expr;
            let r_expr = self.bind_expr(arena, r_id)?;
            let eq_expr = self.bind_eq_pair(l_expr, r_expr, op)?;
            if let Some(frame) = stack.last_mut() {
              frame.pair_li.push(eq_expr);
            }
          }
        }
      } else {
        let done = stack.pop().ok_or(Error::Internal("row item stack empty"))?;
        let folded = self.fold_bool_slice(&done.pair_li, negated, !negated)?;
        if let Some(parent) = stack.last_mut() {
          parent.pair_li.push(folded);
        } else {
          return Ok(folded);
        }
      }
    }
    Err(Error::Internal("row item stack finished without root"))
  }

  pub(super) fn bind_eq_pair(
    &mut self,
    left: ExprId,
    right: ExprId,
    op: BinaryOp,
  ) -> Result<ExprId> {
    let (left, right, _) = self.unify_pair(left, right, CastContext::Implicit, None)?;
    let left = emit_bpchar_text(self, left)?;
    let right = emit_bpchar_text(self, right)?;
    let left_ty = self.ty_of(left);
    let right_ty = self.ty_of(right);
    self.make_expr(
      ExprNode::Binary { op, left, right },
      ExprTy {
        sql_type: SqlType::Bool,
        nullable: left_ty.nullable || right_ty.nullable,
      },
    )
  }

  pub(super) fn fold_bool_slice(
    &mut self,
    expr_li: &[ExprId],
    is_or: bool,
    empty_value: bool,
  ) -> Result<ExprId> {
    fold_bool_slice(self, expr_li, is_or, empty_value)
  }

  pub(super) fn prepare_in_subquery(
    &mut self,
    arena: &AstArena<'_>,
    query: anydb_pg_parser::StmtId,
  ) -> Result<super::super::QueryOut> {
    let out = self.bind_query_stmt(arena, query)?;
    if out.col_li.len() != 1 {
      return Err(Error::ColumnCount {
        expected: 1,
        found: out.col_li.len(),
      });
    }
    Ok(out)
  }

  #[inline(never)]
  pub(super) fn finish_in_subquery(
    &mut self,
    out: super::super::QueryOut,
    left: ExprId,
    negated: bool,
  ) -> Result<ExprId> {
    let target = out
      .col_li
      .first()
      .ok_or(Error::Internal("subquery output vanished"))?;
    let left_ty = self.ty_of(left).sql_type;
    // PostgreSQL resolves `left IN (subquery)` to a common comparison type
    // instead of forcing the left operand down to the subquery output type.
    // Keep the left width when the subquery type widens into it; the runtime
    // comparison handles the remaining numeric width pairs.
    let left =
      if left_ty == SqlType::Unknown || can_cast(left_ty, target.sql_type, CastContext::Implicit) {
        self.cast_expr(left, target.sql_type, CastContext::Implicit)?
      } else if can_cast(target.sql_type, left_ty, CastContext::Implicit) {
        left
      } else {
        return Err(Error::TypeMismatch(Box::new(
          anydb_plan::TypeMismatchError {
            from: left_ty.name(),
            to: target.sql_type.name(),
          },
        )));
      };
    emit_in_subquery(self, left, out.plan, SqlType::Unknown, negated)
  }
}
