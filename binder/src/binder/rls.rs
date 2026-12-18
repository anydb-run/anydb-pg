//! Non-bypassable row-security predicate binding.
//!
//! Policies are combined the way PostgreSQL does it: every `PERMISSIVE`
//! predicate is ORed together and every `RESTRICTIVE` predicate is ANDed
//! together, then both groups are ANDed. A command with no permissive policy
//! falls back to default-deny.

use core::mem;

use anydb_base::SqlType;
use anydb_expr::{ExprId, ExprNode};
use anydb_pg_parser::parse_expression;
use anydb_plan::{
  Result,
  catalog::{CatalogView, PolicyMeta, TableSnapshot},
};
use anydb_sql_ir::PolicyCommand;
use hipstr::LocalHipStr;

use super::{Binder, BoundColumn, ExprTy, RelationBinding, Scope};

impl<C: CatalogView> Binder<'_, C> {
  /// Returns whether RLS policies apply to the bound table and session role.
  #[inline]
  pub(crate) fn role_subject_to_rls(&self, table: &TableSnapshot) -> bool {
    table.meta.rls
      && self.role.enforces_rls()
      && (table.meta.force_rls || self.role.role_id != table.meta.owner)
  }

  /// Binds the `USING` predicates of every enabled policy that applies to
  /// `command` and the current role.
  ///
  /// Returns `None` when row security does not apply. When it applies, only
  /// policies that actually define `USING` contribute; with no permissive
  /// policy the result is the default-deny constant `false`.
  #[inline(never)]
  pub(crate) fn rls_using_pred(
    &mut self,
    table: &TableSnapshot,
    col_li: &[BoundColumn],
    command: PolicyCommand,
  ) -> Result<Option<ExprId>> {
    if !self.role_subject_to_rls(table) {
      return Ok(None);
    }
    let expr_li: Vec<(String, bool)> = self
      .policy_li(table, command)
      .filter_map(|policy| {
        policy
          .using_expr
          .as_ref()
          .map(|expr| (String::from(expr.as_str()), policy.permissive))
      })
      .collect();
    Ok(Some(self.combine_policy_expr(table, col_li, &expr_li)?))
  }

  /// Binds the `WITH CHECK` predicates, falling back to `USING`.
  #[inline(never)]
  pub(crate) fn rls_check_pred(
    &mut self,
    table: &TableSnapshot,
    col_li: &[BoundColumn],
    command: PolicyCommand,
  ) -> Result<Option<ExprId>> {
    if !self.role_subject_to_rls(table) {
      return Ok(None);
    }
    let expr_li: Vec<(String, bool)> = self
      .policy_li(table, command)
      .filter_map(|policy| {
        policy
          .check_expr
          .as_ref()
          .or(policy.using_expr.as_ref())
          .map(|expr| (String::from(expr.as_str()), policy.permissive))
      })
      .collect();
    Ok(Some(self.combine_policy_expr(table, col_li, &expr_li)?))
  }

  /// Enabled policies that apply to `command` and this session role (including inherited roles).
  fn policy_li<'t>(
    &self,
    table: &'t TableSnapshot,
    command: PolicyCommand,
  ) -> impl Iterator<Item = &'t PolicyMeta> + use<'_, 't, C> {
    let user = self.ctx.user_name.as_str();
    let catalog = self.catalog;
    table.enabled_policy_li().filter(move |policy| {
      (policy.command == PolicyCommand::All || policy.command == command)
        && (policy.role_li.is_empty()
          || policy.role_li.iter().any(|role| {
            role.as_str().eq_ignore_ascii_case("public")
              || role.as_str() == user
              || catalog.is_role_member(user, role.as_str())
          }))
    })
  }

  /// ORs the permissive predicates and ANDs the restrictive ones.
  fn combine_policy_expr(
    &mut self,
    table: &TableSnapshot,
    col_li: &[BoundColumn],
    expr_li: &[(String, bool)],
  ) -> Result<ExprId> {
    if expr_li.is_empty() {
      return self.bool_const(false);
    }
    // Policy expressions see only the protected table, never an enclosing
    // query or UPDATE FROM / DELETE USING relation with the same name.
    let saved_scope = mem::take(&mut self.scope_li);
    let saved_agg = mem::take(&mut self.agg_scope_li);
    let saved_window = mem::take(&mut self.window_scope_li);
    let saved_uses_outer = self.uses_outer;
    self.uses_outer = false;
    let outcome = self.bind_policy_scope(table, col_li, expr_li);
    self.scope_li = saved_scope;
    self.agg_scope_li = saved_agg;
    self.window_scope_li = saved_window;
    self.uses_outer = saved_uses_outer;
    outcome
  }

  fn bind_policy_scope(
    &mut self,
    table: &TableSnapshot,
    col_li: &[BoundColumn],
    expr_li: &[(String, bool)],
  ) -> Result<ExprId> {
    let col_len = u32::try_from(col_li.len()).unwrap_or(u32::MAX);
    self.push_scope(Scope {
      col_li: col_li.to_vec(),
      relation_li: vec![RelationBinding {
        alias: String::from(table.meta.name.as_str()),
        table_name: Some(String::from(table.meta.name.as_str())),
        col_start: 0,
        col_len,
        table_id: Some(table.meta.table_id),
      }],
      query_level: self.query_level,
    });
    let mut permissive = None;
    let mut restrictive = None;
    for (text, is_permissive) in expr_li {
      let (arena, expr_id) = parse_expression(text).map_err(super::parse_error)?;
      let bound = self.bind_expr(&arena, expr_id)?;
      let bound = self.coerce_bool(bound)?;
      if *is_permissive {
        permissive = Some(match permissive {
          Some(prev) => self.make_bool_expr(ExprNode::Or(prev, bound))?,
          None => bound,
        });
      } else {
        restrictive = Some(match restrictive {
          Some(prev) => self.make_bool_expr(ExprNode::And(prev, bound))?,
          None => bound,
        });
      }
    }
    self.pop_scope()?;
    let Some(mut pred) = permissive else {
      // Only restrictive policies: PostgreSQL still denies by default.
      return self.bool_const(false);
    };
    if let Some(restrictive) = restrictive {
      pred = self.make_bool_expr(ExprNode::And(pred, restrictive))?;
    }
    Ok(pred)
  }

  fn make_bool_expr(&mut self, node: ExprNode) -> Result<ExprId> {
    self.make_expr(
      node,
      ExprTy {
        sql_type: SqlType::Bool,
        nullable: true,
      },
    )
  }

  fn bool_const(&mut self, value: bool) -> Result<ExprId> {
    self.make_expr(
      ExprNode::Bool(value),
      ExprTy {
        sql_type: SqlType::Bool,
        nullable: false,
      },
    )
  }

  /// Builds a bound column list for a table with slots starting at zero.
  pub(crate) fn table_col_li(table: &TableSnapshot) -> Vec<BoundColumn> {
    table
      .active_col_li()
      .enumerate()
      .map(|(index, col)| BoundColumn {
        name: LocalHipStr::from(String::from(col.name.as_str())),
        sql_type: col.pg_type,
        typmod: col.typmod,
        elem_type: col.elem_type,
        enum_type_oid: col.enum_type_oid,
        nullable: !col.not_null,
        slot: u32::try_from(index).unwrap_or(u32::MAX),
        hidden: false,
        system: false,
        record_key: 0,
      })
      .collect()
  }
}
