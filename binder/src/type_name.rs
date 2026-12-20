//! Rendered PostgreSQL type-name resolution.

use anydb_base::SqlType;
use anydb_pg_err::OidMap;
use anydb_pg_parser::{Node, parse_type};

/// Resolves a rendered type name to a SQL type.
pub fn resolve_type_text(text: &str) -> Option<SqlType> {
  resolve_type(text)
}

fn resolve_type(text: &str) -> Option<SqlType> {
  resolve_type_and_elem(text).map(|(ty, elem)| elem.map_or(ty, SqlType::array_of))
}

/// Resolves a rendered type name to its scalar type and optional array element.
pub fn resolve_type_and_elem(text: &str) -> Option<(SqlType, Option<SqlType>)> {
  let parsed = parse_type(text).ok()?;
  let ty = parsed.type_name();
  let mut part_li = Vec::new();
  for &id in parsed.arena().list_slice(ty.name) {
    let Node::Ident(ident) = parsed.arena().node(id) else {
      return None;
    };
    part_li.push(ident.as_str());
  }
  if part_li.is_empty() {
    return None;
  }
  let name_li = match part_li.first().copied() {
    Some("public" | "pg_catalog") if part_li.len() >= 2 => &part_li[1..],
    _ => &part_li[..],
  };
  let name = if name_li.first().copied() == Some("interval") {
    String::from("interval")
  } else {
    name_li.join(" ")
  };
  if ty.array_dim > 0 {
    let base_ty = resolve_scalar_type(&name)?;
    return Some(match base_ty {
      SqlType::AclItem => (SqlType::Text, None),
      other => (SqlType::AnyArray, Some(other)),
    });
  }
  if let Some(elem_name) = name.strip_prefix('_')
    && let Some(elem_ty) = resolve_scalar_type(elem_name)
  {
    return Some((SqlType::AnyArray, Some(elem_ty)));
  }
  resolve_scalar_type(&name).map(|ty| (ty, None))
}

fn resolve_scalar_type(text: &str) -> Option<SqlType> {
  OidMap::sql_type_from_name(text)
}
