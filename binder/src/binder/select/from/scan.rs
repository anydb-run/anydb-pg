//! Base relation, system view and view scan binding.

use anydb_base::RoleScope;
use anydb_pg_parser::{AstArena, FromKind, Node, NodeId, NodeList, SetExpr, Stmt};
use anydb_pg_sysview::is_org_scope_view;
use anydb_plan::{
  Error, Result,
  catalog::{CatalogView, TableSnapshot, ViewMeta},
  ir::{PlanNode, ScanNode, SourceRef, SysViewScanNode, ViewScanNode},
  opt::order::table_order_li,
  shared::{dialect_system_column_li, primary_key_slot},
};
use anydb_sql_ir::PolicyCommand;
use hipstr::LocalHipStr;

use super::{
  super::{ResolvedRelation, name_text},
  Binder, BoundColumn, FromOut, RelationBinding,
};

impl<C: CatalogView> Binder<'_, C> {
  pub(crate) fn bind_relation(
    &mut self,
    arena: &AstArena<'_>,
    name_li: NodeList,
  ) -> Result<FromOut> {
    let part_li = name_text(arena, name_li);
    if part_li.is_empty() {
      return Err(Error::UndefinedTable {
        name: String::new().into(),
      });
    }
    if part_li.len() == 1 {
      let name = part_li.first().copied().unwrap_or_default();
      if let Some((plan, col_li)) = self.lookup_cte(name) {
        let col_li = self.out_to_bound(&col_li);
        let col_len = u32::try_from(col_li.len()).unwrap_or(u32::MAX);
        return Ok(FromOut {
          plan,
          col_li,
          relation_li: vec![RelationBinding {
            alias: String::from(name),
            table_name: None,
            col_start: 0,
            col_len,
            table_id: None,
          }],
          lateral: false,
          uses_outer: false,
        });
      }
    }
    let relation = self.resolve_relation(&part_li)?;
    match self.relation_of(&relation)? {
      ResolvedRelation::Table(table) => self.scan_table(table),
      ResolvedRelation::Virtual(table) => self.scan_sys_view(&table),
      ResolvedRelation::View(view) => self.scan_view(view),
    }
  }

  /// Name of a system or billing view a row-locking clause would lock.
  pub(crate) fn virtual_lock_target(
    &self,
    arena: &AstArena<'_>,
    body: NodeId,
  ) -> Result<Option<LocalHipStr<'static>>> {
    match arena.node(body) {
      Node::SetExpr(SetExpr::Select(core)) => {
        for &item_id in arena.list_slice(core.from_li) {
          if let Some(name) = self.virtual_lock_from(arena, item_id)? {
            return Ok(Some(name));
          }
        }
        Ok(None)
      }
      Node::SetExpr(SetExpr::SetOp { left, right, .. }) => {
        if let Some(name) = self.virtual_lock_target(arena, *left)? {
          return Ok(Some(name));
        }
        self.virtual_lock_target(arena, *right)
      }
      Node::SetExpr(SetExpr::Paren { query, .. }) => match arena.stmt(*query) {
        Stmt::Select(select) => self.virtual_lock_target(arena, select.body),
        _ => Ok(None),
      },
      _ => Ok(None),
    }
  }

  /// Recurses into one `FROM` item looking for a virtual relation.
  pub(super) fn virtual_lock_from(
    &self,
    arena: &AstArena<'_>,
    node_id: NodeId,
  ) -> Result<Option<LocalHipStr<'static>>> {
    match arena.node(node_id) {
      Node::From(item) => match &item.kind {
        FromKind::Relation(name_li) => {
          let part_li = name_text(arena, *name_li);
          if part_li.is_empty() {
            return Ok(None);
          }
          // A CTE or another non-catalog source is not a virtual relation. The
          // locking check must not fail it before the main binder resolves it.
          let Ok(relation) = self.resolve_relation(&part_li) else {
            return Ok(None);
          };
          let Ok(resolved) = self.relation_of(&relation) else {
            return Ok(None);
          };
          match resolved {
            ResolvedRelation::Virtual(table) => Ok(Some(table.meta.name.clone())),
            ResolvedRelation::Table(_) | ResolvedRelation::View(_) => Ok(None),
          }
        }
        FromKind::Join(join_id) => {
          let Node::Join(join) = arena.node(*join_id) else {
            return Ok(None);
          };
          if let Some(name) = self.virtual_lock_from(arena, join.left)? {
            return Ok(Some(name));
          }
          self.virtual_lock_from(arena, join.right)
        }
        FromKind::Paren(inner) => self.virtual_lock_from(arena, *inner),
        FromKind::Subquery(stmt_id) => match arena.stmt(*stmt_id) {
          Stmt::Select(select) => self.virtual_lock_target(arena, select.body),
          _ => Ok(None),
        },
        FromKind::Function(_) | FromKind::Values(_) | FromKind::RowsFrom(_) => Ok(None),
      },
      Node::Join(join) => {
        if let Some(name) = self.virtual_lock_from(arena, join.left)? {
          return Ok(Some(name));
        }
        self.virtual_lock_from(arena, join.right)
      }
      _ => Ok(None),
    }
  }

  /// Rejects an org-wide metering view for a database-scoped role.
  pub(super) fn check_view_scope(&self, table: &TableSnapshot) -> Result<()> {
    if is_org_scope_view(table.meta.pg_oid) && matches!(self.role.scope, RoleScope::DatabaseScoped)
    {
      return Err(Error::InsufficientPrivilege(Box::new(
        anydb_plan::InsufficientPrivilegeError {
          relation: table.meta.name.clone(),
          reason: "org-wide metering requires org administrator scope",
        },
      )));
    }
    Ok(())
  }

  pub(super) fn scan_table(&mut self, table: &TableSnapshot) -> Result<FromOut> {
    self.scan_relation(table, None)
  }

  pub(crate) fn scan_sys_view(&mut self, table: &TableSnapshot) -> Result<FromOut> {
    self.check_view_scope(table)?;
    self.scan_relation(table, Some(table.meta.pg_oid))
  }

  pub(super) fn scan_relation(
    &mut self,
    table: &TableSnapshot,
    view_id: Option<u32>,
  ) -> Result<FromOut> {
    let mut col_li = Vec::with_capacity(table.meta.column_li.len() + 6);
    let mut slot = 0u32;
    for col in table.active_col_li() {
      col_li.push(BoundColumn {
        name: LocalHipStr::from(String::from(col.name.as_str())),
        sql_type: col.pg_type,
        typmod: col.typmod,
        elem_type: col.elem_type,
        enum_type_oid: col.enum_type_oid,
        nullable: !col.not_null,
        slot,
        hidden: false,
        system: false,
        record_key: 0,
      });
      slot = slot.saturating_add(1);
    }
    let sys_col_li = if view_id.is_none() {
      dialect_system_column_li::<anydb_sql_dialect::PgDialect>()
    } else {
      Vec::new()
    };
    for sys in &sys_col_li {
      col_li.push(BoundColumn {
        name: LocalHipStr::from(String::from(sys.name())),
        sql_type: sys.sql_type(),
        typmod: -1,
        nullable: false,
        slot,
        hidden: false,
        system: true,
        elem_type: None,
        enum_type_oid: None,
        record_key: 0,
      });
      slot = slot.saturating_add(1);
    }
    let col_start = self.plan.mark_col_ref();
    for col in table.active_col_li() {
      self.plan.push_col_ref(col.col_id)?;
    }
    let col_range = self.plan.col_range_tail(col_start)?;
    let key_slot = primary_key_slot(table);
    let filter = self.rls_using_pred(table, &col_li, PolicyCommand::Select)?;
    let has_rls = filter.is_some();
    self.plan.push_source(SourceRef {
      table_id: table.meta.table_id,
      schema_sig: table.meta.table_version,
      scope_id: table.meta.scope_id,
    });
    let col_len = u32::try_from(col_li.len()).unwrap_or(u32::MAX);
    let plan = match view_id {
      Some(view_id) => self.make_node(PlanNode::SysViewScan(Box::new(SysViewScanNode {
        view_id,
        col_len,
        scope: self.role.scope,
        db_filter: matches!(self.role.scope, RoleScope::DatabaseScoped).then_some(self.ctx.db_id),
        bucket_time_range: None,
        filter,
      })))?,
      None => self.make_node(PlanNode::Scan(Box::new(ScanNode {
        table_id: table.meta.table_id,
        schema_sig: table.meta.table_version,
        scope_id: table.meta.scope_id,
        col_li: col_range,
        key_slot,
        sys_col_li,
        filter,
        tier_policy: table.meta.tier_policy,
        order_li: table_order_li(&table.meta),
      })))?,
    };
    if has_rls {
      self.plan.mark_rls_scan(plan);
    }
    Ok(FromOut {
      plan,
      col_li,
      relation_li: vec![RelationBinding {
        alias: String::from(table.meta.name.as_str()),
        table_name: Some(String::from(table.meta.name.as_str())),
        col_start: 0,
        col_len,
        table_id: Some(table.meta.table_id),
      }],
      lateral: false,
      uses_outer: false,
    })
  }

  pub(crate) fn scan_view(&mut self, view: &ViewMeta) -> Result<FromOut> {
    let mut col_li = Vec::with_capacity(view.col_li.len());
    let mut slot = 0u32;
    for col in &view.col_li {
      col_li.push(BoundColumn {
        name: LocalHipStr::from(String::from(col.name.as_str())),
        sql_type: col.sql_type,
        typmod: -1,
        nullable: col.nullable,
        slot,
        hidden: false,
        system: false,
        elem_type: None,
        enum_type_oid: None,
        record_key: 0,
      });
      slot = slot.saturating_add(1);
    }
    let col_len = u32::try_from(col_li.len()).unwrap_or(u32::MAX);
    let plan = self.make_node(PlanNode::ViewScan(ViewScanNode {
      view_id: view.view_id,
      col_len,
      filter: None,
    }))?;
    Ok(FromOut {
      plan,
      col_li,
      relation_li: vec![RelationBinding {
        alias: String::from(view.name.as_str()),
        table_name: Some(String::from(view.name.as_str())),
        col_start: 0,
        col_len,
        table_id: None,
      }],
      lateral: false,
      uses_outer: false,
    })
  }
}
