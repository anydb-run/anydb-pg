//! `CREATE` object, index, constraint and function rendering.

use anydb_pg_parser::{
  Constraint, CreateObject, Expr, ExprAstId, FunctionArg, IndexElem, Literal, Node, NodeList,
  TableConstraint, TriggerTiming,
};
use anydb_sql_ir::{NullOrder, SortDir};

use super::super::{
  check_depth, expr::write_expr_at, stmt::write_stmt_at, view::write_view_def_at,
};
use crate::deparse::{
  Error, Result,
  writer::{
    SqlWriter, write_comma_name_li, write_name_part, write_name_part_li, write_type_node_at,
  },
};

fn write_trigger_event_li(
  arena: &anydb_pg_parser::AstArena,
  list: NodeList,
  update_col_li: NodeList,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  let mut first = true;
  for id in arena.list_slice(list) {
    if !first {
      out.push_str(" OR ");
    }
    first = false;
    let Node::Ident(ident) = arena.node(*id) else {
      continue;
    };
    out.push_str(match ident.as_str() {
      "insert" => "INSERT",
      "update" => "UPDATE",
      "delete" => "DELETE",
      "truncate" => "TRUNCATE",
      other => other,
    });
    if ident.as_str() == "update" && !update_col_li.is_empty() {
      out.push_str(" OF ");
      write_comma_name_li(arena, update_col_li, out, depth.saturating_add(1))?;
    }
  }
  Ok(())
}

pub(crate) fn write_create_at(
  object: &CreateObject,
  arena: &anydb_pg_parser::AstArena,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  match object {
    CreateObject::View(view) => write_view_def_at(view, arena, out, depth.saturating_add(1)),
    CreateObject::Table(table) => {
      out.push_str("CREATE ");
      if table.temporary {
        out.push_str("TEMPORARY ");
      }
      if table.unlogged {
        out.push_str("UNLOGGED ");
      }
      out.push_str("TABLE ");
      if table.if_not_exists {
        out.push_str("IF NOT EXISTS ");
      }
      write_name_part_li(arena, table.name, out, depth.saturating_add(1))?;
      if !table.element_li.is_empty() {
        out.push_str(" (");
        let mut first = true;
        for id in arena.list_slice(table.element_li) {
          if !first {
            out.push_str(", ");
          }
          first = false;
          match arena.node(*id) {
            Node::Column(column) => {
              write_column_def_at(arena, column, out, depth.saturating_add(1))?
            }
            Node::TableConstraint(constraint) => {
              write_table_constraint_at(arena, constraint, out, depth.saturating_add(1))?
            }
            _ => {}
          }
        }
        out.push_char(')');
      }
      if let Some(query) = table.query {
        out.push_str(" AS ");
        return write_stmt_at(arena, query, out, depth.saturating_add(1));
      }
      Ok(())
    }
    CreateObject::Index(index) => write_index_def_at(index, arena, out, depth.saturating_add(1)),
    CreateObject::Trigger(trigger) => {
      out.push_str(if trigger.or_replace {
        "CREATE OR REPLACE "
      } else {
        "CREATE "
      });
      if trigger.is_constraint {
        out.push_str("CONSTRAINT ");
      }
      out.push_str("TRIGGER ");
      write_name_part_li(arena, trigger.name, out, depth.saturating_add(1))?;
      if let Some(timing) = trigger.timing {
        out.push_char(' ');
        out.push_str(match timing {
          TriggerTiming::Before => "BEFORE",
          TriggerTiming::After => "AFTER",
          TriggerTiming::InsteadOf => "INSTEAD OF",
        });
      }
      out.push_char(' ');
      write_trigger_event_li(
        arena,
        trigger.event_li,
        trigger.update_col_li,
        out,
        depth.saturating_add(1),
      )?;
      out.push_str(" ON ");
      write_name_part_li(arena, trigger.table, out, depth.saturating_add(1))?;
      if let Some(from_table) = trigger.from_table {
        out.push_str(" FROM ");
        write_name_part_li(arena, from_table, out, depth.saturating_add(1))?;
      }
      if let Some(deferrable) = trigger.deferrable {
        out.push_str(if deferrable {
          " DEFERRABLE"
        } else {
          " NOT DEFERRABLE"
        });
      }
      if let Some(initially_deferred) = trigger.initially_deferred {
        out.push_str(if initially_deferred {
          " INITIALLY DEFERRED"
        } else {
          " INITIALLY IMMEDIATE"
        });
      }
      if trigger.referencing_old.is_some() || trigger.referencing_new.is_some() {
        out.push_str(" REFERENCING");
        if let Some(old_id) = trigger.referencing_old {
          out.push_str(" OLD TABLE AS ");
          write_name_part(arena, old_id, out, depth.saturating_add(1))?;
        }
        if let Some(new_id) = trigger.referencing_new {
          out.push_str(" NEW TABLE AS ");
          write_name_part(arena, new_id, out, depth.saturating_add(1))?;
        }
      }
      if trigger.for_each_row {
        out.push_str(" FOR EACH ROW");
      }
      if let Some(when) = trigger.when {
        out.push_str(" WHEN (");
        write_expr_at(arena, when, out, depth.saturating_add(1))?;
        out.push_char(')');
      }
      out.push_str(" EXECUTE FUNCTION ");
      write_name_part_li(arena, trigger.function, out, depth.saturating_add(1))?;
      out.push_char('(');
      let mut first = true;
      for arg_id in arena.list_slice(trigger.arg_li) {
        if !first {
          out.push_str(", ");
        }
        first = false;
        write_expr_at(arena, ExprAstId(arg_id.0), out, depth.saturating_add(1))?;
      }
      out.push_char(')');
      Ok(())
    }
    CreateObject::Function(func) => {
      write_function_def_at(func, arena, out, depth.saturating_add(1))
    }
    CreateObject::Sequence(seq) => {
      out.push_str("CREATE SEQUENCE ");
      if seq.if_not_exists {
        out.push_str("IF NOT EXISTS ");
      }
      write_name_part_li(arena, seq.name, out, depth.saturating_add(1))?;
      Ok(())
    }
    CreateObject::Schema(schema) => {
      out.push_str("CREATE SCHEMA ");
      if schema.if_not_exists {
        out.push_str("IF NOT EXISTS ");
      }
      if !schema.authorization.is_empty() {
        out.push_str("AUTHORIZATION ");
        write_name_part_li(arena, schema.authorization, out, depth.saturating_add(1))?;
        return Ok(());
      }
      write_name_part_li(arena, schema.name, out, depth.saturating_add(1))?;
      Ok(())
    }
    CreateObject::Generic(_) | CreateObject::Type(_) | CreateObject::Role(_) => {
      Err(Error::Parse(String::from("unsupported create object")))
    }
    _ => Err(Error::Parse(String::from("unsupported create object"))),
  }
}

fn write_index_def_at(
  index: &anydb_pg_parser::IndexDef,
  arena: &anydb_pg_parser::AstArena,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  out.push_str("CREATE ");
  if index.unique {
    out.push_str("UNIQUE ");
  }
  out.push_str("INDEX ");
  if index.concurrently {
    out.push_str("CONCURRENTLY ");
  }
  if index.if_not_exists {
    out.push_str("IF NOT EXISTS ");
  }
  if let Some(name) = index.name {
    write_name_part_li(arena, name, out, depth.saturating_add(1))?;
    out.push_char(' ');
  }
  out.push_str("ON ");
  if index.only {
    out.push_str("ONLY ");
  }
  write_name_part_li(arena, index.table, out, depth.saturating_add(1))?;
  if !index.method.is_empty() {
    out.push_str(" USING ");
    write_name_part_li(arena, index.method, out, depth.saturating_add(1))?;
    out.push_char(' ');
  }
  out.push_char('(');
  let mut first = true;
  for id in arena.list_slice(index.element_li) {
    let Node::IndexElem(elem) = arena.node(*id) else {
      continue;
    };
    if !first {
      out.push_str(", ");
    }
    first = false;
    write_index_elem_at(arena, elem, out, depth.saturating_add(1))?;
  }
  out.push_char(')');
  if index.nulls_not_distinct {
    out.push_str(" NULLS NOT DISTINCT");
  }
  if !index.include_li.is_empty() {
    out.push_str(" INCLUDE (");
    write_comma_name_li(arena, index.include_li, out, depth.saturating_add(1))?;
    out.push_char(')');
  }
  if let Some(where_clause) = index.where_clause {
    out.push_str(" WHERE ");
    write_expr_at(arena, where_clause, out, depth.saturating_add(1))?;
  }
  Ok(())
}

pub(crate) fn write_index_elem_at(
  arena: &anydb_pg_parser::AstArena,
  elem: &IndexElem,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  write_expr_at(arena, elem.expr, out, depth.saturating_add(1))?;
  // The expression may already embed `COLLATE`; do not emit it twice.
  if !elem.collation.is_empty() && !matches!(arena.expr(elem.expr), Expr::Collate { .. }) {
    out.push_str(" COLLATE ");
    write_name_part_li(arena, elem.collation, out, depth.saturating_add(1))?;
  }
  if !elem.opclass.is_empty() {
    out.push_char(' ');
    write_name_part_li(arena, elem.opclass, out, depth.saturating_add(1))?;
  }
  match elem.dir {
    SortDir::Default => {}
    SortDir::Asc => out.push_str(" ASC"),
    SortDir::Desc => out.push_str(" DESC"),
  }
  match elem.null_order {
    NullOrder::Default => {}
    NullOrder::First => out.push_str(" NULLS FIRST"),
    NullOrder::Last => out.push_str(" NULLS LAST"),
  }
  Ok(())
}

pub(super) fn write_column_def_at(
  arena: &anydb_pg_parser::AstArena,
  column: &anydb_pg_parser::ColumnDef<'_>,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  out.ident(column.name.as_str());
  out.push_char(' ');
  write_type_node_at(arena, column.type_name, out, depth.saturating_add(1))?;
  for con_id in arena.list_slice(column.constraint_li) {
    if let Node::Constraint { node, .. } = arena.node(*con_id) {
      write_constraint_body_at(arena, node, out, depth.saturating_add(1))?;
    }
  }
  Ok(())
}

pub(super) fn write_table_constraint_at(
  arena: &anydb_pg_parser::AstArena,
  constraint: &TableConstraint,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  if let Some(name) = &constraint.name {
    out.push_str("CONSTRAINT ");
    out.ident(name.as_str());
    out.push_char(' ');
  }
  match &constraint.constraint {
    Constraint::References { .. } => {
      out.push_str("FOREIGN KEY (");
      write_comma_name_li(arena, constraint.column_li, out, depth.saturating_add(1))?;
      out.push_str(")");
      write_constraint_body_at(arena, &constraint.constraint, out, depth.saturating_add(1))?;
    }
    Constraint::NotNull => {
      out.push_str("NOT NULL ");
      write_comma_name_li(arena, constraint.column_li, out, depth.saturating_add(1))?;
    }
    _ => {
      write_constraint_body_at(arena, &constraint.constraint, out, depth.saturating_add(1))?;
      if !constraint.column_li.is_empty() {
        out.push_str(" (");
        write_comma_name_li(arena, constraint.column_li, out, depth.saturating_add(1))?;
        out.push_char(')');
      }
    }
  }
  Ok(())
}

fn write_constraint_body_at(
  arena: &anydb_pg_parser::AstArena,
  constraint: &anydb_pg_parser::Constraint,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  match constraint {
    Constraint::NotNull => out.push_str(" NOT NULL"),
    Constraint::Null => out.push_str(" NULL"),
    Constraint::Default(expr) => {
      out.push_str(" DEFAULT ");
      write_expr_at(arena, *expr, out, depth.saturating_add(1))?;
    }
    Constraint::PrimaryKey => out.push_str(" PRIMARY KEY"),
    Constraint::Unique => out.push_str(" UNIQUE"),
    Constraint::Check(expr) => {
      out.push_str(" CHECK (");
      write_expr_at(arena, *expr, out, depth.saturating_add(1))?;
      out.push_char(')');
    }
    // `match_type` and the referential actions stay statement-level parser
    // detail; the catalog renders them from `FkTargetMeta` elsewhere.
    Constraint::References {
      table, column_li, ..
    } => {
      out.push_str(" REFERENCES ");
      write_name_part_li(arena, *table, out, depth.saturating_add(1))?;
      if !column_li.is_empty() {
        out.push_str(" (");
        write_comma_name_li(arena, *column_li, out, depth.saturating_add(1))?;
        out.push_char(')');
      }
    }
    Constraint::Generated { expr, stored } => {
      out.push_str(" GENERATED ALWAYS AS (");
      write_expr_at(arena, *expr, out, depth.saturating_add(1))?;
      out.push_str(") ");
      out.push_str(if stored.unwrap_or(true) {
        "STORED"
      } else {
        "VIRTUAL"
      });
    }
    Constraint::Identity { always } => {
      out.push_str(if *always {
        " GENERATED ALWAYS AS IDENTITY"
      } else {
        " GENERATED BY DEFAULT AS IDENTITY"
      });
    }
    Constraint::Collate(list) => {
      out.push_str(" COLLATE ");
      write_name_part_li(arena, *list, out, depth.saturating_add(1))?;
    }
    Constraint::Generic => {}
  }
  Ok(())
}

fn write_function_def_at(
  func: &anydb_pg_parser::FunctionDef,
  arena: &anydb_pg_parser::AstArena,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  out.push_str(if func.or_replace {
    "CREATE OR REPLACE FUNCTION "
  } else {
    "CREATE FUNCTION "
  });
  write_name_part_li(arena, func.name, out, depth.saturating_add(1))?;
  out.push_char('(');
  let mut first = true;
  for id in arena.list_slice(func.arg_li) {
    let Node::FuncArg(arg) = arena.node(*id) else {
      continue;
    };
    if !first {
      out.push_str(", ");
    }
    first = false;
    write_function_arg_at(arena, arg, out, depth.saturating_add(1))?;
  }
  out.push_char(')');
  if let Some(return_type) = func.return_type {
    out.push_str(" RETURNS ");
    if func.returns_set {
      out.push_str("SETOF ");
    }
    write_type_node_at(arena, return_type, out, depth.saturating_add(1))?;
  }
  if !func.language.is_empty() {
    out.push_str(" LANGUAGE ");
    write_language_at(arena, func.language, out, depth.saturating_add(1))?;
  }
  if let Some(body) = func.body {
    out.push_str(" AS ");
    write_expr_at(arena, body, out, depth.saturating_add(1))?;
  }
  Ok(())
}

fn write_language_at(
  arena: &anydb_pg_parser::AstArena,
  list: NodeList,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  let mut first = true;
  for id in arena.list_slice(list) {
    if !first {
      out.push_str(", ");
    }
    first = false;
    match arena.node(*id) {
      Node::Expr(Expr::Literal {
        lit: Literal::String { value, .. },
        ..
      }) => out.literal(value),
      Node::Expr(_) => write_expr_at(arena, ExprAstId(id.0), out, depth.saturating_add(1))?,
      _ => write_name_part(arena, *id, out, depth.saturating_add(1))?,
    }
  }
  Ok(())
}

fn write_function_arg_at(
  arena: &anydb_pg_parser::AstArena,
  arg: &FunctionArg,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  if let Some(mode) = &arg.mode {
    out.push_str(match mode.as_str() {
      "in" => "IN",
      "out" => "OUT",
      "inout" => "INOUT",
      "variadic" => "VARIADIC",
      other => other,
    });
    out.push_char(' ');
  }
  if let Some(name) = &arg.name {
    out.ident(name.as_str());
    out.push_char(' ');
  }
  write_type_node_at(arena, arg.type_name, out, depth.saturating_add(1))?;
  if let Some(default) = arg.default {
    out.push_str(" DEFAULT ");
    write_expr_at(arena, default, out, depth.saturating_add(1))?;
  }
  Ok(())
}
