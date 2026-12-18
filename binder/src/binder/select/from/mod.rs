//! `FROM` items, lateral scopes and value sources.
//!
//! Relation scans and `TABLESAMPLE` lowering live in child modules.

use anydb_base::SqlType;
use anydb_expr::{CastContext, ExprId};
use anydb_pg_parser::{
  AstArena, Expr, ExprAstId, FromItem, FromKind, Node, NodeId, NodeList, SetExpr,
};
use anydb_plan::{
  Error, Result,
  catalog::CatalogView,
  common_type,
  ir::{PlanNode, ValuesNode},
};
use anydb_sql_ir::JoinKind;
use hipstr::LocalHipStr;

use super::{Binder, BodyOut, BoundColumn, FromOut, OutCol, RelationBinding, Scope};

mod sample;
mod scan;

use self::sample::sample_scope_error;
impl<C: CatalogView> Binder<'_, C> {
  // --- FROM ---------------------------------------------------------------

  pub(crate) fn bind_from_li(
    &mut self,
    arena: &AstArena<'_>,
    from_li: NodeList,
  ) -> Result<FromOut> {
    let slice = arena.list_slice(from_li);
    let Some(&first) = slice.first() else {
      let plan = self.make_node(PlanNode::SingleRow)?;
      return Ok(FromOut {
        plan,
        col_li: Vec::new(),
        relation_li: Vec::new(),
        lateral: false,
        uses_outer: false,
      });
    };
    let mut out = self.bind_from_node(arena, first, None)?;
    for &node_id in &slice[1..] {
      let lateral = from_is_lateral(arena, node_id);
      let scope;
      let lateral_ctx = if lateral {
        scope = LateralScope {
          col_li: &out.col_li,
          relation_li: &out.relation_li,
          parent: None,
        };
        Some(&scope)
      } else {
        None
      };
      let right = self.bind_from_node(arena, node_id, lateral_ctx)?;
      out = self.join_from(arena, out, right, JoinKind::Cross, None)?;
    }
    Ok(out)
  }

  /// Pushes every lateral scope of `lateral` at `level`, returning how many
  /// scopes were pushed so the caller can pop exactly those.
  pub(super) fn push_lateral_scope_li(
    &mut self,
    lateral: Option<&LateralScope<'_>>,
    level: u32,
  ) -> usize {
    let Some(scope) = lateral else {
      return 0;
    };
    let mut chain_li: Vec<&LateralScope<'_>> = Vec::new();
    let mut cursor = Some(scope);
    while let Some(item) = cursor {
      chain_li.push(item);
      cursor = item.parent;
    }
    for item in chain_li.iter().rev() {
      self.push_scope(Scope {
        col_li: item.col_li.to_vec(),
        relation_li: item.relation_li.to_vec(),
        query_level: level,
      });
    }
    chain_li.len()
  }

  /// Pops `cnt` lateral scopes pushed by [`Self::push_lateral_scope_li`].
  pub(super) fn pop_lateral_scope_li(&mut self, cnt: usize) -> Result<()> {
    for _ in 0..cnt {
      self.pop_scope()?;
    }
    Ok(())
  }

  pub(crate) fn bind_from_node(
    &mut self,
    arena: &AstArena<'_>,
    node_id: NodeId,
    lateral: Option<&LateralScope<'_>>,
  ) -> Result<FromOut> {
    self.check_stack()?;
    match arena.node(node_id) {
      Node::From(item) => self.bind_from_item(arena, item, lateral),
      Node::Join(join) => self.bind_join(arena, join, lateral),
      _ => Err(Error::Internal("FROM item node expected")),
    }
  }

  pub(super) fn bind_from_item(
    &mut self,
    arena: &AstArena<'_>,
    item: &FromItem<'_>,
    lateral: Option<&LateralScope<'_>>,
  ) -> Result<FromOut> {
    // A subquery nests one query level, while a table function, `VALUES` or
    // relation stays in the current one. Each branch therefore pushes its own
    // scope level instead of sharing one level across a composite join.
    let scope_level = match &item.kind {
      FromKind::Join(_) | FromKind::Paren(_) => None,
      FromKind::Subquery(_) => Some(self.query_level),
      _ => Some(self.query_level.saturating_sub(1)),
    };
    let pushed = scope_level.map_or(0, |level| self.push_lateral_scope_li(lateral, level));
    let bound = self.bind_from_kind(arena, item, lateral);
    self.pop_lateral_scope_li(pushed)?;
    let mut out = bound?;
    // A single-column table function aliased without a column list names its
    // output column after the table alias, matching PostgreSQL.
    let single_col_tf =
      matches!(item.kind, FromKind::Function(_)) && !item.with_ordinality && out.col_li.len() == 1;
    if matches!(item.kind, FromKind::Function(_))
      && let Some(PlanNode::TableFunc(tf)) = self.plan.node(out.plan)
      && super::super::agg_scope::is_to_record(tf.func)
      && item
        .alias
        .as_ref()
        .is_none_or(|alias| alias.col_type_li.is_empty())
    {
      return Err(Error::InvalidParameter(
        "a column definition list is required for functions returning record",
      ));
    }
    self.apply_alias_with(&mut out, item.alias.as_ref(), arena)?;
    if single_col_tf
      && let Some(alias) = item.alias.as_ref()
      && alias.column_li.is_empty()
      && let Some(col) = out.col_li.first_mut()
    {
      col.name = LocalHipStr::from(alias.name.as_str());
    }
    let is_lateral = item.lateral || out.uses_outer;
    if is_lateral {
      let depth = 1;
      out.plan = self.make_node(PlanNode::Lateral {
        input: out.plan,
        depth,
      })?;
      out.lateral = true;
    }
    Ok(out)
  }

  /// Binds the concrete `FROM` item kind under the scopes pushed for it.
  fn bind_from_kind(
    &mut self,
    arena: &AstArena<'_>,
    item: &FromItem<'_>,
    lateral: Option<&LateralScope<'_>>,
  ) -> Result<FromOut> {
    if let Some(sample) = item.sample.as_ref() {
      let FromKind::Relation(name_li) = &item.kind else {
        return Err(sample_scope_error());
      };
      return self.bind_sampled_relation(
        arena,
        *name_li,
        &sample.method,
        sample.arg_li,
        sample.repeatable,
      );
    }
    Ok(match &item.kind {
      FromKind::Relation(name_li) => self.bind_relation(arena, *name_li)?,
      FromKind::Subquery(stmt_id) => {
        let out = self.bind_query_stmt(arena, *stmt_id)?;
        let col_li = self.out_to_bound(&out.col_li);
        let col_len = u32::try_from(col_li.len()).unwrap_or(u32::MAX);
        FromOut {
          plan: out.plan,
          col_li,
          relation_li: vec![RelationBinding {
            alias: String::from("subquery"),
            table_name: None,
            col_start: 0,
            col_len,
            table_id: None,
          }],
          lateral: false,
          uses_outer: out.uses_outer,
        }
      }
      FromKind::Join(join_id) => {
        let Node::Join(join) = arena.node(*join_id) else {
          return Err(Error::Internal("join node expected"));
        };
        self.bind_join(arena, join, lateral)?
      }
      FromKind::Values(node_id) => self.bind_value_row_from(arena, *node_id)?,
      FromKind::Paren(inner) => self.bind_from_node(arena, *inner, lateral)?,
      FromKind::Function(expr) if item.with_ordinality => {
        self.bind_table_func_from(arena, *expr, true)?
      }
      FromKind::Function(expr) => self.bind_table_func_from(arena, *expr, false)?,
      FromKind::RowsFrom(list) => self.bind_rows_from(arena, *list, item.with_ordinality)?,
    })
  }

  /// Binds a `TABLESAMPLE`-decorated relation and attaches the sampling plan
  /// to its base-table scan node.
  pub(super) fn bind_value_row_from(
    &mut self,
    arena: &AstArena<'_>,
    node_id: NodeId,
  ) -> Result<FromOut> {
    let Node::SetExpr(SetExpr::Values { row_li, .. }) = arena.node(node_id) else {
      return Err(Error::Unsupported("VALUES row source"));
    };
    let body = self.bind_value_row(arena, *row_li)?;
    let col_li = self.out_to_bound(&body.col_li);
    let col_len = u32::try_from(col_li.len()).unwrap_or(u32::MAX);
    Ok(FromOut {
      plan: body.plan,
      col_li,
      relation_li: vec![RelationBinding {
        alias: String::from("value_source"),
        table_name: None,
        col_start: 0,
        col_len,
        table_id: None,
      }],
      lateral: false,
      uses_outer: body.uses_outer,
    })
  }

  pub(super) fn bind_value_row(
    &mut self,
    arena: &AstArena<'_>,
    row_li: NodeList,
  ) -> Result<BodyOut> {
    let mut row_expr_li: Vec<Vec<ExprId>> = Vec::new();
    for &row_id in arena.list_slice(row_li) {
      let mut value_li = Vec::new();
      match arena.node(row_id) {
        Node::Expr(Expr::Row { element_li, .. }) => {
          for &element in arena.list_slice(*element_li) {
            if matches!(arena.node(element), Node::Expr(_)) {
              value_li.push(self.bind_expr(arena, ExprAstId(element.0))?);
            }
          }
        }
        Node::Expr(_) => value_li.push(self.bind_expr(arena, ExprAstId(row_id.0))?),
        _ => {}
      }
      row_expr_li.push(value_li);
    }
    let col_len = row_expr_li.first().map_or(0, Vec::len);
    for row in &row_expr_li {
      if row.len() != col_len {
        return Err(Error::ColumnCount {
          expected: col_len,
          found: row.len(),
        });
      }
    }
    let mut common_li = Vec::with_capacity(col_len);
    for index in 0..col_len {
      let mut sql_type = SqlType::Unknown;
      for row in &row_expr_li {
        if let Some(&expr) = row.get(index) {
          sql_type = common_type(sql_type, self.ty_of(expr).sql_type)?;
        }
      }
      common_li.push(sql_type);
    }
    for row in &mut row_expr_li {
      for (index, expr) in row.iter_mut().enumerate() {
        if let Some(&sql_type) = common_li.get(index) {
          *expr = self.cast_expr(*expr, sql_type, CastContext::Implicit)?;
        }
      }
    }
    let start = self.plan.mark_expr_ref();
    for row in &row_expr_li {
      for expr in row {
        self.plan.push_expr_ref(*expr)?;
      }
    }
    let item_li = self.plan.range_tail(start)?;
    let plan = self.make_node(PlanNode::Values(ValuesNode {
      item_li,
      col_len: u32::try_from(col_len).unwrap_or(u32::MAX),
    }))?;
    let mut col_li = Vec::with_capacity(col_len);
    for index in 0..col_len {
      let name_id = self.make_name(&format!("column{}", index + 1))?;
      col_li.push(OutCol {
        name_id,
        sql_type: common_li.get(index).copied().unwrap_or(SqlType::Text),
        typmod: -1,
        nullable: true,
        elem_type: None,
        enum_type_oid: None,
        record_key: 0,
      });
    }
    Ok(BodyOut {
      plan,
      col_li,
      uses_outer: false,
    })
  }

  pub(crate) fn out_to_bound(&self, col_li: &[OutCol]) -> Vec<BoundColumn> {
    col_li
      .iter()
      .enumerate()
      .map(|(index, col)| BoundColumn {
        name: LocalHipStr::from(String::from(self.name_of(col.name_id))),
        sql_type: col.sql_type,
        typmod: col.typmod,
        elem_type: col.elem_type,
        enum_type_oid: col.enum_type_oid,
        nullable: col.nullable,
        slot: u32::try_from(index).unwrap_or(u32::MAX),
        hidden: false,
        system: false,
        record_key: col.record_key,
      })
      .collect()
  }
}

/// Left-hand columns visible to a lateral `FROM` subtree.
///
/// The chain links every enclosing lateral source, so the branch that actually
/// reads them can push each scope at its own query level. One shared level
/// would be wrong as soon as a composite join mixes a subquery branch with a
/// table-function branch.
pub(crate) struct LateralScope<'a> {
  pub(super) col_li: &'a [BoundColumn],
  pub(super) relation_li: &'a [RelationBinding],
  pub(super) parent: Option<&'a Self>,
}

pub(super) fn from_is_lateral(arena: &AstArena<'_>, node_id: NodeId) -> bool {
  let mut pending_li = vec![node_id];
  while let Some(id) = pending_li.pop() {
    match arena.node(id) {
      Node::From(item) => {
        // A table function in `FROM` is implicitly `LATERAL`: it may reference
        // columns of preceding items without the keyword.
        if item.lateral || matches!(item.kind, FromKind::Function(_) | FromKind::RowsFrom(_)) {
          return true;
        }
        match &item.kind {
          FromKind::Paren(inner) => pending_li.push(*inner),
          FromKind::Join(join_id) => pending_li.push(*join_id),
          _ => {}
        }
      }
      Node::Join(join) => {
        pending_li.push(join.left);
        pending_li.push(join.right);
      }
      _ => {}
    }
  }
  false
}
