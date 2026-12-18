//! `CREATE INDEX` materialization.

use anydb_base::IndexId;
use anydb_catalog::{
  Error as AnyDbCatalogError, FIRST_USER_OID, IndexKeyAttr, IndexKind, IndexMeta, IndexState,
};
use anydb_pg_parser::{IndexDef, Node, Parsed};
use anydb_plan::{Error, Result};

use super::{Builder, expr_span, hip, index_element_name, name_text};
use crate::{
  binder::{canonical_index_elem, index_elem_attr},
  encode_index_expr_raw,
};

impl Builder {
  pub(super) fn create_index(
    &mut self,
    parsed: &Parsed<'_>,
    def: &IndexDef,
    sql: &str,
  ) -> Result<()> {
    let part_li = name_text(parsed, def.table);
    let (schema_id, table_name) = self.resolve_schema(&part_li)?;
    let index_name = def
      .name
      .map(|list| name_text(parsed, list).join("."))
      .unwrap_or_else(|| format!("{table_name}_idx"));
    let index_id = IndexId::new(u64::from(self.next_index));
    let pg_oid = FIRST_USER_OID + self.next_index;
    self.next_index = self.next_index.saturating_add(1);
    let table = self
      .table_mut(schema_id, &table_name)
      .ok_or_else(|| Error::UndefinedTable {
        name: table_name.clone().into(),
      })?;
    if table
      .meta
      .index_li
      .iter()
      .any(|index| index.name.as_str() == index_name.as_str())
    {
      if def.if_not_exists {
        return Ok(());
      }
      return Err(Error::Catalog(Box::new(AnyDbCatalogError::InvalidTable {
        reason: "index already exists",
      })));
    }
    let mut key_col_li = Vec::new();
    let mut key_attr_li = Vec::new();
    let mut expr_li = Vec::new();
    for &element_id in parsed.arena.list_slice(def.element_li) {
      let Node::IndexElem(element) = parsed.arena.node(element_id) else {
        continue;
      };
      if let Some(name) = index_element_name(parsed, element.expr) {
        let col = table
          .col_by_name(name)
          .ok_or_else(|| Error::UndefinedColumn {
            name: String::from(name).into(),
          })?;
        let (coll, opclass) = index_elem_attr(&parsed.arena, element);
        key_col_li.push(col.col_id);
        key_attr_li.push(IndexKeyAttr::new(&coll, &opclass));
      } else {
        expr_li.push(canonical_index_elem(&parsed.arena, element));
      }
    }
    if key_attr_li.iter().all(IndexKeyAttr::is_default) {
      key_attr_li.clear();
    }
    let mut include_col_li = Vec::new();
    for name in name_text(parsed, def.include_li) {
      let col = table
        .col_by_name(name)
        .ok_or_else(|| Error::UndefinedColumn {
          name: String::from(name).into(),
        })?;
      include_col_li.push(col.col_id);
    }
    let pred_raw = def
      .where_clause
      .map(|expr| Vec::from(expr_span(parsed, expr).slice(sql).as_bytes()));
    let expr_raw = (!expr_li.is_empty()).then(|| encode_index_expr_raw(&expr_li));
    table.meta.index_li.push(IndexMeta {
      index_id,
      name: hip(&index_name),
      pg_oid,
      key_col_li,
      key_attr_li,
      include_col_li,
      unique: def.unique,
      nulls_not_distinct: def.nulls_not_distinct,
      expr_raw,
      pred_raw,
      state: IndexState::Public,
      kind: IndexKind::BTree,
    });
    Ok(())
  }
}
