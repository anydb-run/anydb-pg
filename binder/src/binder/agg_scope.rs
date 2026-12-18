//! Aggregate/window scope stacks and `FROM` aliases.

use anydb_base::SqlType;
use anydb_pg_parser::{Alias, AstArena, Node, NodeId, TypeName};
use anydb_plan::{
  Error, Result,
  catalog::CatalogView,
  ir::{PlanNode, TableFunc},
};
use hipstr::LocalHipStr;

use super::{Binder, BoundColumn, FromOut, RelationBinding, name_text};
use crate::resolve_type_text;

impl<C: CatalogView> Binder<'_, C> {
  // --- aggregate and window scopes ---------------------------------------

  pub(crate) fn push_agg_scope(&mut self) {
    self.agg_scope_li.push(Vec::new());
  }

  pub(crate) fn pop_agg_scope(&mut self) -> Vec<u32> {
    self.agg_scope_li.pop().unwrap_or_default()
  }

  pub(crate) fn record_agg(&mut self, index: u32) -> Result<()> {
    let level = self.agg_scope_li.last_mut().ok_or(Error::Grouping {
      name: "aggregate".into(),
    })?;
    level.push(index);
    Ok(())
  }

  pub(crate) fn push_window_scope(&mut self) {
    self.window_scope_li.push(Vec::new());
  }

  pub(crate) fn pop_window_scope(&mut self) -> Vec<u32> {
    self.window_scope_li.pop().unwrap_or_default()
  }

  pub(crate) fn record_window(&mut self, index: u32) -> Result<()> {
    let level = self.window_scope_li.last_mut().ok_or(Error::Grouping {
      name: "window".into(),
    })?;
    level.push(index);
    Ok(())
  }

  // --- aliases ------------------------------------------------------------

  pub(crate) fn apply_alias_with(
    &mut self,
    out: &mut FromOut,
    alias: Option<&Alias<'_>>,
    arena: &AstArena<'_>,
  ) -> Result<()> {
    let Some(alias) = alias else {
      return Ok(());
    };
    let alias_name = String::from(alias.name.as_str());
    let name_li = name_text(arena, alias.column_li);
    let to_record = match self.plan.node(out.plan) {
      Some(PlanNode::TableFunc(tf)) if is_to_record(tf.func) => Some(tf.ordinality),
      _ => None,
    };
    if let Some(ordinality) = to_record {
      let type_slice = arena.list_slice(alias.col_type_li);
      if type_slice.is_empty() {
        return Err(Error::InvalidParameter(
          "a column definition list is required for functions returning record",
        ));
      }
      let mut resolved = Vec::with_capacity(type_slice.len());
      for (index, type_id) in type_slice.iter().enumerate() {
        let Some((sql_type, typmod)) = self.alias_column_type(arena, *type_id)? else {
          return Err(Error::InvalidParameter(
            "unresolved column definition type for functions returning record",
          ));
        };
        let name = name_li.get(index).copied().unwrap_or_default();
        resolved.push((LocalHipStr::from(String::from(name)), sql_type, typmod));
      }
      let mut col_li: Vec<BoundColumn> = resolved
        .iter()
        .enumerate()
        .map(|(index, (name, sql_type, typmod))| BoundColumn {
          name: name.clone(),
          sql_type: *sql_type,
          typmod: *typmod,
          nullable: true,
          slot: u32::try_from(index).unwrap_or(u32::MAX),
          hidden: false,
          system: false,
          elem_type: None,
          enum_type_oid: None,
          record_key: 0,
        })
        .collect();
      if ordinality {
        col_li.push(BoundColumn {
          name: LocalHipStr::from(String::from("ordinality")),
          sql_type: SqlType::Int8,
          typmod: -1,
          nullable: false,
          slot: u32::try_from(col_li.len()).unwrap_or(u32::MAX),
          hidden: false,
          system: false,
          elem_type: None,
          enum_type_oid: None,
          record_key: 0,
        });
      }
      let def_li: Vec<(LocalHipStr<'static>, SqlType)> = resolved
        .iter()
        .map(|(name, sql_type, _)| (name.clone(), *sql_type))
        .collect();
      if let Some(PlanNode::TableFunc(tf)) = self.plan.node_mut(out.plan) {
        tf.col_def_li = def_li;
        tf.col_len = u32::try_from(col_li.len()).unwrap_or(u32::MAX);
      }
      out.col_li = col_li;
      let col_len = u32::try_from(out.col_li.len()).unwrap_or(u32::MAX);
      out.relation_li.clear();
      out.relation_li.push(RelationBinding {
        alias: alias_name.clone(),
        table_name: Some(alias_name),
        col_start: 0,
        col_len,
        table_id: None,
      });
      return Ok(());
    }
    let visible_cnt = out
      .col_li
      .iter()
      .filter(|col| !col.hidden && !col.system)
      .count();
    if !name_li.is_empty() && name_li.len() != visible_cnt {
      return Err(Error::InvalidParameter(
        "alias column list does not match the number of relation columns",
      ));
    }
    let type_slice = arena.list_slice(alias.col_type_li);
    if !type_slice.is_empty() && type_slice.len() != visible_cnt {
      return Err(Error::InvalidParameter(
        "alias column definition list does not match the number of relation columns",
      ));
    }
    let mut name_iter = name_li.iter();
    if !type_slice.is_empty() {
      let mut type_iter = type_slice.iter();
      for col in out
        .col_li
        .iter_mut()
        .filter(|col| !col.hidden && !col.system)
      {
        let Some(type_id) = type_iter.next() else {
          break;
        };
        if let Some((sql_type, typmod)) = self.alias_column_type(arena, *type_id)? {
          col.sql_type = sql_type;
          col.typmod = typmod;
        }
      }
    }
    for col in out
      .col_li
      .iter_mut()
      .filter(|col| !col.hidden && !col.system)
    {
      if let Some(name) = name_iter.next() {
        col.name = LocalHipStr::from(String::from(*name));
      }
    }
    // Aliasing a single base table keeps its identity so qualified system
    // columns such as `t.xmin` still resolve through the relation binding.
    let table_id = match out.relation_li.as_slice() {
      [relation] => relation.table_id,
      _ => None,
    };
    out.relation_li.clear();
    out.relation_li.push(RelationBinding {
      alias: alias_name.clone(),
      table_name: Some(alias_name),
      col_start: 0,
      col_len: u32::try_from(out.col_li.len()).unwrap_or(u32::MAX),
      table_id,
    });
    Ok(())
  }

  /// Resolves one column-definition type and its modifier from an alias list.
  fn alias_column_type(&self, arena: &AstArena<'_>, id: NodeId) -> Result<Option<(SqlType, i32)>> {
    let Node::Type(TypeName {
      builtin,
      name,
      typmod_li,
      array_dim,
      ..
    }) = arena.node(id)
    else {
      return Ok(None);
    };
    let name_li = name_text(arena, *name);
    let Some(base) = builtin
      .as_ref()
      .copied()
      .or_else(|| resolve_type_text(&name_li.join(".")))
      .or_else(|| self.enum_type_sql(&name_li))
    else {
      return Ok(None);
    };
    let sql_type = if *array_dim > 0 {
      base.array_of()
    } else {
      base
    };
    let typmod = self.type_mod_of(arena, *typmod_li, base)?;
    Ok(Some((sql_type, typmod)))
  }

  /// Resolves a user-defined enum type name to its text wire type.
  fn enum_type_sql(&self, name_li: &[&str]) -> Option<SqlType> {
    let resolved = match name_li {
      [type_name] => self.ctx.search_path.iter().find_map(|schema_name| {
        let schema = self
          .catalog
          .schema_by_name(self.ctx.db_id, schema_name.as_str())?;
        self
          .catalog
          .enum_by_name(schema.schema_id, type_name)
          .map(|_| ())
      }),
      [schema_name, type_name] => self
        .catalog
        .schema_by_name(self.ctx.db_id, schema_name)
        .and_then(|schema| self.catalog.enum_by_name(schema.schema_id, type_name))
        .map(|_| ()),
      _ => None,
    };
    resolved.map(|()| SqlType::Text)
  }
}

/// Whether `func` returns a record defined by an `AS (...)` column list.
pub(crate) fn is_to_record(func: TableFunc) -> bool {
  matches!(
    func,
    TableFunc::JsonToRecord
      | TableFunc::JsonToRecordset
      | TableFunc::JsonbToRecord
      | TableFunc::JsonbToRecordset
  )
}
