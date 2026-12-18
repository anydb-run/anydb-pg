//! `RETURNING` scopes and expression ranges.

use anydb_pg_parser::{AstArena, NodeList, Returning};
use anydb_plan::{Error, Result, catalog::CatalogView, ir::ReturningOldNew};
use hipstr::LocalHipStr;

use super::{Binder, RelationBinding, ReturningOut, ReturningScope, Scope};

impl<'c, C: CatalogView> Binder<'c, C> {
  pub(super) fn bind_returning(
    &mut self,
    arena: &AstArena<'_>,
    returning_li: NodeList,
    mut scope_in: ReturningScope<'_>,
    returning: Option<&Returning<'_>>,
    allow_old_new: bool,
  ) -> Result<ReturningOut> {
    let empty = returning_li.is_empty();
    let old_ident = returning.and_then(|item| item.old_alias.as_ref());
    let new_ident = returning.and_then(|item| item.new_alias.as_ref());
    let old_alias = old_ident.map_or("old", |ident| ident.as_str());
    let new_alias = new_ident.map_or("new", |ident| ident.as_str());
    if !empty {
      for (alias, explicit) in [
        (old_alias, old_ident.is_some()),
        (new_alias, new_ident.is_some()),
      ] {
        if explicit
          && scope_in.relation_li.iter().any(|relation| {
            relation.alias == alias || relation.table_name.as_deref() == Some(alias)
          })
        {
          return Err(Error::DuplicateAlias {
            name: String::from(alias).into(),
          });
        }
      }
    }
    // `RETURNING WITH (OLD AS ..., NEW AS ...)` keeps the pre-statement row in
    // the first slot block and the post-statement row in the second.
    // PostgreSQL 18 also exposes the implicit `old` and `new` aliases on every
    // DML `RETURNING`, which River uses to detect unique conflicts.
    let with_old_new = !empty && (returning.is_some() || allow_old_new);
    if with_old_new && scope_in.col_li.len() != scope_in.target_len {
      return Err(Error::Unsupported(
        "RETURNING WITH (OLD, NEW) together with FROM or USING columns",
      ));
    }
    // Slots mirror the executor's evaluation row: target user columns, then
    // target system columns, then the `FROM`/`USING` columns.
    let target_len = scope_in.target_len.min(scope_in.col_li.len());
    let sys_len = scope_in.sys_col_li.len();
    let mut scope_col_li = Vec::with_capacity(scope_in.col_li.len().saturating_add(sys_len));
    scope_col_li.extend_from_slice(&scope_in.col_li[..target_len]);
    let sys_base = u32::try_from(target_len).unwrap_or(u32::MAX);
    for (index, sys) in scope_in.sys_col_li.iter().enumerate() {
      scope_col_li.push(super::BoundColumn {
        name: LocalHipStr::from(String::from(sys.name())),
        sql_type: sys.sql_type(),
        typmod: -1,
        nullable: false,
        slot: sys_base.saturating_add(u32::try_from(index).unwrap_or(u32::MAX)),
        hidden: false,
        system: true,
        elem_type: None,
        enum_type_oid: None,
        record_key: 0,
      });
    }
    let sys_shift = u32::try_from(sys_len).unwrap_or(u32::MAX);
    for col in &scope_in.col_li[target_len..] {
      let mut col = col.clone();
      col.slot = col.slot.saturating_add(sys_shift);
      scope_col_li.push(col);
    }
    // The target relation spans its user and system columns; every `FROM` or
    // `USING` relation moves past that system-block.
    for (index, relation) in scope_in.relation_li.iter_mut().enumerate() {
      if index == 0 {
        relation.col_len = u32::try_from(target_len.saturating_add(sys_len)).unwrap_or(u32::MAX);
      } else {
        relation.col_start = relation.col_start.saturating_add(sys_shift);
      }
    }
    // The alias block spans every user and system column of one row side.
    let alias_len = u32::try_from(scope_col_li.len()).unwrap_or(u32::MAX);
    let new_start = if with_old_new {
      // Unqualified names and `*` follow PostgreSQL's NEW side; the OLD block
      // stays reachable only through its alias.
      for col in &mut scope_col_li {
        col.hidden = true;
      }
      let mut new_col_li = scope_col_li.clone();
      for col in &mut new_col_li {
        col.slot = col.slot.saturating_add(alias_len);
        col.hidden = false;
      }
      scope_col_li.extend(new_col_li);
      // The table's own alias addresses the post-statement row; `old` is only
      // reachable through the pseudo-relation below.
      for relation in &mut scope_in.relation_li {
        relation.col_start = relation.col_start.saturating_add(alias_len);
      }
      alias_len
    } else {
      0
    };
    self.push_scope(Scope {
      col_li: scope_col_li,
      relation_li: scope_in.relation_li,
      query_level: self.query_level,
    });
    if !empty && let Some(scope) = self.scope_li.last_mut() {
      // The pseudo-relations only exist when `RETURNING WITH (...)` was
      // present; an implicit `old`/`new` would expose the sole row block under
      // the wrong side of the statement. A side without an `AS` keeps its
      // default name once the clause itself is present.
      for (alias, start) in [(old_alias, 0), (new_alias, new_start)] {
        if !with_old_new {
          continue;
        }
        // PostgreSQL keeps a real relation visible and skips the default
        // pseudo-alias when its name is already taken.
        if scope
          .relation_li
          .iter()
          .any(|relation| relation.alias == alias || relation.table_name.as_deref() == Some(alias))
        {
          continue;
        }
        scope.relation_li.push(RelationBinding {
          alias: String::from(alias),
          table_name: Some(String::from(alias)),
          col_start: start,
          col_len: alias_len,
          table_id: None,
        });
      }
    }
    let saved = self.deny_excluded;
    self.deny_excluded = scope_in.deny_excluded;
    let bound = self.bind_target_li(arena, returning_li);
    self.deny_excluded = saved;
    let (item_li, out_col_li, ..) = bound?;
    // `RETURNING` items are evaluated by the DML executor from
    // [`PlanRef::expr_ref_li`], so the node stores an expression range rather
    // than the projection range used by a `SELECT` target list.
    let start = self.plan.mark_expr_ref();
    for item in item_li {
      self.plan.push_expr_ref(item.expr)?;
    }
    let range = self.plan.range_tail(start)?;
    self.pop_scope()?;
    let old_new = (!empty).then(|| ReturningOldNew {
      old_alias: old_alias.into(),
      new_alias: new_alias.into(),
      explicit: with_old_new,
    });
    Ok(ReturningOut {
      range,
      col_li: out_col_li,
      old_new,
    })
  }
}
