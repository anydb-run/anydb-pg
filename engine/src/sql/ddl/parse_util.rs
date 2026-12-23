//! AST name, option and column-type parsing helpers.

use super::{context::node_list_part_li, prelude::*};
use crate::static_rel::spi_to_base_sql_type;

/// Resolves one plugin type and enforces its schema qualifier rules.
///
/// Plugin types are registered by bare name. A qualifier is accepted only for
/// `public`, `pg_catalog`, or the schema that installed the owning extension.
pub(super) fn plugin_base_type(reg: &PluginRegistry, part_li: &[&str]) -> Option<SqlType> {
  let name = *part_li.last()?;
  let base_ty = spi_to_base_sql_type(reg.resolve_type(name)?.base_ty);
  if part_li.len() < 2 {
    return Some(base_ty);
  }
  let schema = part_li[part_li.len() - 2];
  if schema.eq_ignore_ascii_case("public") || schema.eq_ignore_ascii_case("pg_catalog") {
    return Some(base_ty);
  }
  reg
    .installed_iter()
    .any(|ext| {
      ext.schema.eq_ignore_ascii_case(schema)
        && ext
          .type_name_li
          .iter()
          .any(|item| item.eq_ignore_ascii_case(name))
    })
    .then_some(base_ty)
}

pub(super) fn node_list_name(arena: &AstArena<'_>, node_li: NodeList) -> PgResult<String> {
  let mut name = None;
  for id in arena.list_slice(node_li) {
    if let Some(part) = node_name(arena, *id) {
      name = Some(part);
    }
  }
  name
    .filter(|n| !n.is_empty())
    .ok_or_else(|| pg_error(SQLSTATE_SYNTAX_ERROR, "missing object name"))
}

pub(super) fn node_name(arena: &AstArena<'_>, id: NodeId) -> Option<String> {
  match arena.node(id) {
    Node::Ident(ident) => Some(ident.name.as_str().to_owned()),
    Node::Name { part_li, .. } | Node::RoutineName { part_li, .. } => {
      let mut name = None;
      for part in arena.list_slice(*part_li) {
        if let Node::Ident(ident) = arena.node(*part) {
          name = Some(ident.name.as_str().to_owned());
        }
      }
      name
    }
    _ => None,
  }
}

pub(super) fn collect_ident_list(arena: &AstArena<'_>, list: NodeList) -> Vec<String> {
  arena
    .list_slice(list)
    .iter()
    .filter_map(|id| node_name(arena, *id))
    .collect()
}

pub(super) fn option_bool(value: Option<&StmtOptionValue<'_>>) -> Option<bool> {
  match value {
    None => Some(true),
    Some(StmtOptionValue::Literal(Literal::Bool(flag))) => Some(*flag),
    Some(StmtOptionValue::Literal(Literal::String { value, .. })) => {
      parse_opt_bool_str(value.as_str())
    }
    Some(StmtOptionValue::Name(ident)) => parse_opt_bool_str(ident.as_str()),
    _ => None,
  }
}

pub(super) fn parse_opt_bool_str(raw: &str) -> Option<bool> {
  if raw.eq_ignore_ascii_case("true")
    || raw.eq_ignore_ascii_case("t")
    || raw.eq_ignore_ascii_case("on")
    || raw == "1"
  {
    Some(true)
  } else if raw.eq_ignore_ascii_case("false")
    || raw.eq_ignore_ascii_case("f")
    || raw.eq_ignore_ascii_case("off")
    || raw == "0"
  {
    Some(false)
  } else {
    None
  }
}

pub(super) fn apply_subscription_opt(
  arena: &AstArena<'_>,
  option_li: NodeList,
  entry: &mut SubscriptionEntry,
) -> PgResult<()> {
  for &id in arena.list_slice(option_li) {
    let Node::Option(opt) = arena.node(id) else {
      continue;
    };
    let val_ref = opt.value.as_ref();
    match opt.name.as_str().to_ascii_lowercase().as_str() {
      "enabled" => {
        if let Some(flag) = option_bool(val_ref) {
          entry.enabled = flag;
        }
      }
      "binary" => {
        if let Some(flag) = option_bool(val_ref) {
          entry.binary = flag;
        }
      }
      "copy_data" => {
        if let Some(flag) = option_bool(val_ref) {
          entry.copy_data = flag;
        }
      }
      "create_slot" => {
        if let Some(flag) = option_bool(val_ref) {
          entry.create_slot = flag;
        }
      }
      "slot_name" => match val_ref {
        Some(StmtOptionValue::Literal(Literal::String { value, .. })) => {
          if !value.as_str().is_empty() {
            entry.slot_name = value.as_str().to_owned();
          }
        }
        Some(StmtOptionValue::Name(ident)) => {
          entry.slot_name = ident.as_str().to_owned();
        }
        _ => {}
      },
      // Accepted by PostgreSQL for subscription creation; this embedded
      // publisher/subscriber pair creates the remote slot itself.
      "connect" => {}
      other => {
        return Err(pg_error(
          SQLSTATE_FEATURE_NOT_SUPPORTED,
          format!("subscription option \"{other}\" is not supported"),
        ));
      }
    }
  }
  Ok(())
}

pub(super) fn collect_pub_table_name_li(
  arena: &AstArena<'_>,
  list: NodeList,
) -> PgResult<Vec<String>> {
  let mut out = Vec::new();
  for &id in arena.list_slice(list) {
    match arena.node(id) {
      Node::PublicationTable(pt) => {
        if !pt.column_li.is_empty() {
          return Err(pg_error(
            SQLSTATE_FEATURE_NOT_SUPPORTED,
            "publication column lists are not supported",
          ));
        }
        if pt.where_clause.is_some() {
          return Err(pg_error(
            SQLSTATE_FEATURE_NOT_SUPPORTED,
            "publication row filters are not supported",
          ));
        }
        // Keep the schema qualifier so the publisher can answer the
        // subscriber's relation list with `nspname.relname`.
        let part_li = node_list_part_li(arena, pt.table);
        if !part_li.is_empty() {
          out.push(part_li.join("."));
        }
      }
      Node::Ident(ident) => out.push(ident.as_str().to_owned()),
      Node::Name { .. } => {
        if let Some(n) = node_name(arena, id) {
          out.push(n);
        }
      }
      _ => {}
    }
  }
  Ok(out)
}

pub(super) fn reject_publication_clause(
  schema_li: NodeList,
  except_li: NodeList,
  option_li: NodeList,
) -> PgResult<()> {
  if !schema_li.is_empty() {
    return Err(pg_error(
      SQLSTATE_FEATURE_NOT_SUPPORTED,
      "publication TABLES IN SCHEMA is not supported",
    ));
  }
  if !except_li.is_empty() {
    return Err(pg_error(
      SQLSTATE_FEATURE_NOT_SUPPORTED,
      "publication EXCEPT clause is not supported",
    ));
  }
  if !option_li.is_empty() {
    return Err(pg_error(
      SQLSTATE_FEATURE_NOT_SUPPORTED,
      "publication options are not supported",
    ));
  }
  Ok(())
}

/// Resolved column type: base type, array element type and serial flag.
pub(super) type ColumnType = (SqlType, Option<SqlType>, bool);

pub(super) fn column_type(
  arena: &AstArena<'_>,
  type_name: &TypeName,
  plugin_reg: Option<&PluginRegistry>,
) -> PgResult<ColumnType> {
  if let Some(ty) = type_name.builtin {
    if type_name.array_dim > 0 {
      return Ok((SqlType::AnyArray, Some(ty), false));
    }
    return Ok((ty, None, false));
  }
  // Keep a schema qualifier in the resolved text so a built-in name under an
  // unknown schema is rejected instead of being silently accepted.
  let part_li = node_list_part_li(arena, type_name.name);
  let raw_name = match part_li.as_slice() {
    [] => String::new(),
    [single] => single.to_ascii_lowercase(),
    _ => part_li.join(".").to_ascii_lowercase(),
  };
  let serial = matches!(
    raw_name.as_str(),
    "serial" | "serial4" | "bigserial" | "serial8" | "smallserial" | "serial2"
  );
  if serial {
    let ty = match raw_name.as_str() {
      "bigserial" | "serial8" => SqlType::Int8,
      "smallserial" | "serial2" => SqlType::Int2,
      _ => SqlType::Int4,
    };
    return Ok((ty, None, true));
  }
  let stripped = raw_name
    .strip_prefix("public.")
    .or_else(|| raw_name.strip_prefix("pg_catalog."))
    .unwrap_or(&raw_name)
    .trim_matches('"');
  if let Some(reg) = plugin_reg {
    let plugin_part_li: Vec<&str> = stripped.split('.').collect();
    if let Some(base_ty) = plugin_base_type(reg, &plugin_part_li) {
      if type_name.array_dim > 0 {
        return Ok((SqlType::AnyArray, Some(base_ty), false));
      }
      return Ok((base_ty, None, false));
    }
  }
  let (ty, elem) = resolve_type_and_elem(stripped)?;
  if type_name.array_dim > 0 && elem.is_none() {
    return Ok((SqlType::AnyArray, Some(ty), false));
  }
  Ok((ty, elem, false))
}
