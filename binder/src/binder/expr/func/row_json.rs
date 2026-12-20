//! `row_to_json((SELECT r FROM (SELECT ...) r))` flattening.

use super::*;

impl<C: CatalogView> Binder<'_, C> {
  /// Flattens `row_to_json((SELECT r FROM (SELECT cols) r))` into a JSON
  /// object over the derived select list.
  ///
  /// The derived select has no `FROM`, so its expressions bind in the current
  /// scope. This is the shape Listmonk uses to emit one subscriber list row.
  #[inline(never)]
  pub(super) fn bind_row_to_json_subquery(
    &mut self,
    arena: &AstArena<'_>,
    expr: ExprAstId,
  ) -> Result<ExprId> {
    let Expr::Subquery { query, .. } = arena.expr(expr) else {
      return Err(Error::UndefinedFunction(Box::new(
        anydb_plan::UndefinedFunctionError {
          name: String::from("row_to_json").into(),
          arg_li: String::new().into(),
        },
      )));
    };
    let not_row = || {
      Error::UndefinedFunction(Box::new(anydb_plan::UndefinedFunctionError {
        name: String::from("row_to_json").into(),
        arg_li: String::new().into(),
      }))
    };
    let Stmt::Select(outer) = arena.stmt(*query) else {
      return Err(not_row());
    };
    // Flattening drops every clause except the select list, so refuse any
    // query whose semantics depend on filtering, grouping or limiting.
    if outer.with.is_some() || outer.limit.is_some() || outer.offset.is_some() {
      return Err(not_row());
    }
    let Node::SetExpr(SetExpr::Select(core)) = arena.node(outer.body) else {
      return Err(not_row());
    };
    if !select_core_is_plain(arena, core) {
      return Err(not_row());
    }
    let target_li = arena.list_slice(core.target_li);
    let [target_id] = target_li else {
      return Err(not_row());
    };
    let Node::Target(target) = arena.node(*target_id) else {
      return Err(not_row());
    };
    let Expr::ColumnRef { field_li, .. } = arena.expr(target.expr) else {
      return Err(not_row());
    };
    let part_li = name_text(arena, *field_li);
    let [row_name] = part_li.as_slice() else {
      return Err(not_row());
    };
    let from_li = arena.list_slice(core.from_li);
    let [from_id] = from_li else {
      return Err(not_row());
    };
    let Node::From(item) = arena.node(*from_id) else {
      return Err(not_row());
    };
    let Some(alias) = item.alias.as_ref() else {
      return Err(not_row());
    };
    if alias.name.as_str() != *row_name {
      return Err(not_row());
    }
    let FromKind::Subquery(inner_query) = &item.kind else {
      return Err(not_row());
    };
    let Stmt::Select(inner_stmt) = arena.stmt(*inner_query) else {
      return Err(not_row());
    };
    if inner_stmt.with.is_some() || inner_stmt.limit.is_some() || inner_stmt.offset.is_some() {
      return Err(not_row());
    }
    let Node::SetExpr(SetExpr::Select(inner)) = arena.node(inner_stmt.body) else {
      return Err(not_row());
    };
    if !arena.list_slice(inner.from_li).is_empty() || !select_core_is_plain(arena, inner) {
      return Err(not_row());
    }
    let mut pair_li = Vec::new();
    for &tid in arena.list_slice(inner.target_li) {
      let Node::Target(target) = arena.node(tid) else {
        continue;
      };
      if star_qualifier(arena, target.expr).is_some() {
        let Some(col_li) = self.whole_row_ref(arena, target.expr) else {
          return Err(not_row());
        };
        for col in col_li {
          let key = self.json_key(col.name.as_str())?;
          let value = self.make_expr(
            ExprNode::Column(col.slot),
            ExprTy {
              sql_type: col.sql_type,
              nullable: col.nullable,
            },
          )?;
          pair_li.push(key);
          pair_li.push(value);
        }
        continue;
      }
      let key = self.json_key(&target_name(arena, target))?;
      let value = self.bind_expr(arena, target.expr)?;
      pair_li.push(key);
      pair_li.push(value);
    }
    let start = self.plan.expr_arg_li.len();
    self.plan.expr_arg_li.extend(pair_li);
    let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
    self.make_expr(
      ExprNode::FuncCall {
        id: FuncId::JsonBuildObject,
        arg_li,
      },
      ExprTy {
        sql_type: SqlType::Json,
        nullable: false,
      },
    )
  }

  /// Builds one JSON object key literal.
  fn json_key(&mut self, key: &str) -> Result<ExprId> {
    let slot = self.make_slot(Slot::Literal(BoundValue::Text(String::from(key))))?;
    self.make_expr(
      ExprNode::Param(slot),
      ExprTy {
        sql_type: SqlType::Text,
        nullable: false,
      },
    )
  }
}

/// Whether a select core carries no clause that flattening would drop.
fn select_core_is_plain(arena: &AstArena<'_>, core: &SelectCore) -> bool {
  matches!(core.distinct, Distinct::All)
    && core.where_clause.is_none()
    && arena.list_slice(core.group_li).is_empty()
    && !core.group_distinct
    && core.having.is_none()
}
