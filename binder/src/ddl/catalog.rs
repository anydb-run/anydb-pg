//! Builder-side schema and table lookups.

use anydb_base::{SchemaId, SqlType};
use anydb_pg_parser::{Expr, Literal, Node, NodeId, Parsed, UnaryOp};
use anydb_plan::{Error, Result, TableSnapshot, catalog::PUBLIC_SCHEMA};

use super::{Builder, ColumnType, name_text, type_text};
use crate::resolve_type_and_elem;

impl Builder {
  pub(super) fn schema_by_name(&self, name: &str) -> Option<SchemaId> {
    self
      .schema_li
      .iter()
      .find(|schema| schema.name.as_str() == name)
      .map(|schema| schema.schema_id)
  }

  pub(super) fn resolve_schema(&self, part_li: &[&str]) -> Result<(SchemaId, String)> {
    match part_li {
      [name] => Ok((
        self
          .schema_by_name(PUBLIC_SCHEMA)
          .ok_or_else(|| Error::UndefinedSchema {
            schema: String::from(PUBLIC_SCHEMA).into(),
          })?,
        String::from(*name),
      )),
      [schema, name] => Ok((
        self
          .schema_by_name(schema)
          .ok_or_else(|| Error::UndefinedSchema {
            schema: String::from(*schema).into(),
          })?,
        String::from(*name),
      )),
      _ => Err(Error::InvalidParameter("qualified name has too many parts")),
    }
  }

  pub(super) fn table_mut(
    &mut self,
    schema_id: SchemaId,
    name: &str,
  ) -> Option<&mut TableSnapshot> {
    self
      .table_li
      .iter_mut()
      .find(|table| table.meta.schema_id == schema_id && table.meta.name.as_str() == name)
  }

  pub(super) fn table_index(&self, schema_id: SchemaId, name: &str) -> Option<usize> {
    self
      .table_li
      .iter()
      .position(|table| table.meta.schema_id == schema_id && table.meta.name.as_str() == name)
  }

  pub(super) fn type_and_elem_of(
    &self,
    parsed: &Parsed<'_>,
    node_id: anydb_pg_parser::NodeId,
  ) -> Result<ColumnType> {
    let Node::Type(ty) = parsed.arena.node(node_id) else {
      return Err(Error::Internal("type name node expected"));
    };
    if let Some(builtin) = ty.builtin {
      if ty.array_dim > 0 {
        return Ok((SqlType::AnyArray, Some(builtin), None));
      }
      return Ok((builtin, None, None));
    }
    let part_li = name_text(parsed, ty.name);
    if let Some(oid) = self.enum_oid_at(&part_li) {
      return if ty.array_dim > 0 {
        Ok((SqlType::AnyArray, Some(SqlType::Text), Some(oid)))
      } else {
        Ok((SqlType::Text, None, Some(oid)))
      };
    }
    let text = type_text(parsed, ty);
    let (base, elem) = resolve_type_and_elem(&text).ok_or_else(|| Error::UndefinedObject {
      name: format!("type {text}").into(),
    })?;
    Ok((base, elem, None))
  }

  /// Type modifier stored in the catalog for a declared column type.
  ///
  /// Only the bit-string family carries a meaningful modifier today: `bit`
  /// defaults to one bit and `bit varying` without a length stays unbounded.
  pub(super) fn type_mod_of(
    &self,
    parsed: &Parsed<'_>,
    node_id: anydb_pg_parser::NodeId,
  ) -> Result<i32> {
    let Node::Type(ty) = parsed.arena.node(node_id) else {
      return Err(Error::Internal("type name node expected"));
    };
    if ty.array_dim > 0 {
      return Ok(-1);
    }
    if !matches!(ty.builtin, Some(SqlType::Bit | SqlType::VarBit)) {
      return Ok(-1);
    }
    // A negative literal arrives as unary minus and an oversized one fails
    // `i32` parsing; both must be rejected instead of silently dropping the
    // modifier and falling back to the type's default width.
    fn width_of(parsed: &Parsed<'_>, id: NodeId) -> Result<i32> {
      match parsed.arena.node(id) {
        Node::Expr(Expr::Literal {
          lit: Literal::Number { text, .. },
          ..
        }) => text
          .replace('_', "")
          .parse::<i32>()
          .map_err(|_| Error::InvalidParameter("invalid bit length")),
        Node::Expr(Expr::Unary {
          op: UnaryOp::Plus,
          expr,
          ..
        }) => width_of(parsed, expr.node()),
        Node::Expr(Expr::Unary {
          op: UnaryOp::Minus,
          expr,
          ..
        }) => width_of(parsed, expr.node())?
          .checked_neg()
          .ok_or_else(|| Error::InvalidParameter("bit length must be at least 1")),
        _ => Err(Error::InvalidParameter("bit length must be an integer")),
      }
    }
    let explicit = parsed
      .arena
      .list_slice(ty.typmod_li)
      .first()
      .map(|&id| width_of(parsed, id))
      .transpose()?;
    match ty.builtin {
      Some(SqlType::Bit) => {
        let width = explicit.unwrap_or(1);
        if width < 1 {
          return Err(Error::InvalidParameter("bit length must be at least 1"));
        }
        Ok(width)
      }
      Some(SqlType::VarBit) => match explicit {
        Some(width) if width < 1 => Err(Error::InvalidParameter(
          "bit varying length must be at least 1",
        )),
        Some(width) => Ok(width),
        None => Ok(-1),
      },
      _ => Ok(-1),
    }
  }

  pub(super) fn enum_oid_at(&self, part_li: &[&str]) -> Option<u32> {
    let (schema_name, type_name) = match part_li {
      [name] => (PUBLIC_SCHEMA, *name),
      [_db, schema, name] => (*schema, *name),
      [schema, name] => (*schema, *name),
      _ => return None,
    };
    let schema_id = self.schema_by_name(schema_name)?;
    self
      .enum_li
      .iter()
      .find(|item| item.schema_id == schema_id && item.name.as_str() == type_name)
      .map(|item| item.pg_oid)
  }
}
