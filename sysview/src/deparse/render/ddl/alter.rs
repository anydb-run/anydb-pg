//! `ALTER`, `DROP`, `TRUNCATE` and `COMMENT` rendering.

use anydb_pg_parser::{
  AlterActionDetail, AlterActionKind, AlterObject, AlterStmt, AlterTable, AlterTriggerAction,
  CommentStmt, DropBehavior, DropKind, DropStmt, ExprAstId, Node, OrgAction, TriggerEnable,
  TriggerTarget, TruncateStmt,
};

use super::{
  super::{check_depth, expr::write_expr_at},
  create::{write_column_def_at, write_table_constraint_at},
};
use crate::deparse::{
  Error, Result,
  writer::{
    SqlWriter, write_comma_name_li, write_name_part, write_name_part_li, write_type_node_at,
  },
};

pub(crate) fn write_alter_at(
  arena: &anydb_pg_parser::AstArena,
  alter: &AlterStmt,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  out.push_str("ALTER ");
  match &alter.object {
    AlterObject::Table(table) => write_alter_table_like_at(
      "TABLE",
      alter.if_exists,
      table,
      arena,
      out,
      depth.saturating_add(1),
    ),
    AlterObject::Index(table) => write_alter_table_like_at(
      "INDEX",
      alter.if_exists,
      table,
      arena,
      out,
      depth.saturating_add(1),
    ),
    AlterObject::View(table) => write_alter_table_like_at(
      "VIEW",
      alter.if_exists,
      table,
      arena,
      out,
      depth.saturating_add(1),
    ),
    AlterObject::Sequence(table) => write_alter_table_like_at(
      "SEQUENCE",
      alter.if_exists,
      table,
      arena,
      out,
      depth.saturating_add(1),
    ),
    AlterObject::Type(table) => write_alter_table_like_at(
      "TYPE",
      alter.if_exists,
      table,
      arena,
      out,
      depth.saturating_add(1),
    ),
    AlterObject::Schema(schema) => {
      out.push_str("SCHEMA ");
      write_name_part_li(arena, schema.name, out, depth.saturating_add(1))?;
      Ok(())
    }
    AlterObject::Database(db) => {
      out.push_str("DATABASE ");
      write_name_part_li(arena, db.name, out, depth.saturating_add(1))?;
      Ok(())
    }
    AlterObject::Org(org) => {
      out.push_str("ORG ");
      write_name_part_li(arena, org.name, out, depth.saturating_add(1))?;
      match org.action {
        OrgAction::Rename => {
          out.push_str(" RENAME TO ");
          if let Some(new_name) = org.new_name {
            write_name_part_li(arena, new_name, out, depth.saturating_add(1))?;
          }
          Ok(())
        }
        OrgAction::Set | OrgAction::Generic => {
          Err(Error::Parse(String::from("unsupported alter org action")))
        }
      }
    }
    AlterObject::Trigger(trigger) => {
      out.push_str("TRIGGER ");
      write_name_part_li(arena, trigger.name, out, depth.saturating_add(1))?;
      out.push_str(" ON ");
      write_name_part_li(arena, trigger.table, out, depth.saturating_add(1))?;
      match &trigger.action {
        AlterTriggerAction::Rename(new_name) => {
          out.push_str(" RENAME TO ");
          write_name_part_li(arena, *new_name, out, depth.saturating_add(1))?;
          Ok(())
        }
        AlterTriggerAction::Generic => Err(Error::Parse(String::from(
          "unsupported alter trigger action",
        ))),
      }
    }
    _ => Err(Error::Parse(String::from("unsupported alter object"))),
  }
}

fn write_alter_table_like_at(
  kind: &str,
  if_exists: bool,
  table: &AlterTable,
  arena: &anydb_pg_parser::AstArena,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  out.push_str(kind);
  out.push_char(' ');
  if if_exists {
    out.push_str("IF EXISTS ");
  }
  write_name_part_li(arena, table.name, out, depth.saturating_add(1))?;
  let mut first = true;
  for id in arena.list_slice(table.action_li) {
    let Node::AlterAction(action) = arena.node(*id) else {
      continue;
    };
    out.push_str(if first { " " } else { ", " });
    first = false;
    match action.kind {
      AlterActionKind::AddColumn => {
        let Some(def_id) = action.definition else {
          return Err(Error::Parse(String::from("missing column definition")));
        };
        let Node::Column(column) = arena.node(def_id) else {
          return Err(Error::Parse(String::from("invalid column definition")));
        };
        out.push_str("ADD COLUMN ");
        write_column_def_at(arena, column, out, depth.saturating_add(1))?;
      }
      AlterActionKind::DropColumn => {
        out.push_str("DROP COLUMN ");
        write_name_part_li(arena, action.name, out, depth.saturating_add(1))?;
      }
      AlterActionKind::AlterColumn => {
        out.push_str("ALTER COLUMN ");
        write_name_part_li(arena, action.name, out, depth.saturating_add(1))?;
        // A bare `ALTER COLUMN name` is not valid SQL; render the parsed type
        // or default that follows it.
        if let Some(id) = action.definition {
          match arena.node(id) {
            Node::Type(_) => {
              out.push_str(" TYPE ");
              write_type_node_at(arena, id, out, depth.saturating_add(1))?;
            }
            Node::Expr(_) => {
              out.push_str(" SET DEFAULT ");
              write_expr_at(arena, ExprAstId(id.0), out, depth.saturating_add(1))?;
            }
            _ => {}
          }
          if !action.tail.is_empty() {
            out.push_char(' ');
            out.push_str(&action.tail);
          }
        } else if !action.tail.is_empty() {
          out.push_char(' ');
          out.push_str(&action.tail);
        }
      }
      AlterActionKind::AddConstraint => {
        let Some(def_id) = action.definition else {
          return Err(Error::Parse(String::from("missing constraint definition")));
        };
        let Node::TableConstraint(constraint) = arena.node(def_id) else {
          return Err(Error::Parse(String::from("invalid constraint definition")));
        };
        out.push_str("ADD ");
        write_table_constraint_at(arena, constraint, out, depth.saturating_add(1))?;
      }
      AlterActionKind::DropConstraint => {
        out.push_str("DROP CONSTRAINT ");
        write_name_part_li(arena, action.name, out, depth.saturating_add(1))?;
      }
      AlterActionKind::TriggerState => {
        let AlterActionDetail::TriggerState { enable, target } = &action.detail else {
          return Err(Error::Parse(String::from("unsupported alter table action")));
        };
        out.push_str(match enable {
          TriggerEnable::Origin => "ENABLE TRIGGER ",
          TriggerEnable::Replica => "ENABLE REPLICA TRIGGER ",
          TriggerEnable::Always => "ENABLE ALWAYS TRIGGER ",
          TriggerEnable::Disabled => "DISABLE TRIGGER ",
        });
        match target {
          TriggerTarget::All => out.push_str("ALL"),
          TriggerTarget::User => out.push_str("USER"),
          TriggerTarget::Named => {
            write_name_part_li(arena, action.name, out, depth.saturating_add(1))?;
          }
        }
      }
      _ => return Err(Error::Parse(String::from("unsupported alter table action"))),
    }
  }
  Ok(())
}

pub(crate) fn write_drop(
  arena: &anydb_pg_parser::AstArena,
  drop: &DropStmt,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  let kind = match drop.kind {
    DropKind::Org => "ORG",
    DropKind::Database => "DATABASE",
    DropKind::Schema => "SCHEMA",
    DropKind::Table => "TABLE",
    DropKind::Index => "INDEX",
    DropKind::View => "VIEW",
    DropKind::MaterializedView => "MATERIALIZED VIEW",
    DropKind::Sequence => "SEQUENCE",
    DropKind::Type => "TYPE",
    DropKind::Domain => "DOMAIN",
    DropKind::Role => "ROLE",
    DropKind::Policy => "POLICY",
    DropKind::Trigger => "TRIGGER",
    DropKind::Function => "FUNCTION",
    DropKind::Publication => "PUBLICATION",
    DropKind::Subscription => "SUBSCRIPTION",
    DropKind::Extension => "EXTENSION",
    DropKind::Generic | DropKind::Owned => {
      return Err(Error::Parse(String::from("unsupported drop object")));
    }
  };
  out.push_str("DROP ");
  out.push_str(kind);
  if drop.if_exists {
    out.push_str(" IF EXISTS");
  }
  out.push_char(' ');
  if matches!(drop.kind, DropKind::Trigger | DropKind::Policy) {
    // `DROP TRIGGER trig ON tbl` / `DROP POLICY p ON tbl`.
    let name_li = arena.list_slice(drop.name_li);
    if let [name, table] = name_li {
      write_name_part(arena, *name, out, depth.saturating_add(1))?;
      out.push_str(" ON ");
      write_name_part(arena, *table, out, depth.saturating_add(1))?;
    } else {
      write_comma_name_li(arena, drop.name_li, out, depth.saturating_add(1))?;
    }
  } else {
    write_comma_name_li(arena, drop.name_li, out, depth.saturating_add(1))?;
  }
  match drop.behavior {
    Some(DropBehavior::Cascade) => out.push_str(" CASCADE"),
    Some(DropBehavior::Restrict) => out.push_str(" RESTRICT"),
    None => {}
  }
  Ok(())
}

pub(crate) fn write_truncate(
  arena: &anydb_pg_parser::AstArena,
  truncate: &TruncateStmt,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  out.push_str("TRUNCATE ");
  let only_li = arena.list_slice(truncate.only_li);
  for (idx, id) in arena.list_slice(truncate.table_li).iter().enumerate() {
    if idx > 0 {
      out.push_str(", ");
    }
    if only_li.contains(id) {
      out.push_str("ONLY ");
    }
    write_name_part(arena, *id, out, depth.saturating_add(1))?;
  }
  if truncate.restart_identity {
    out.push_str(" RESTART IDENTITY");
  }
  if truncate.cascade {
    out.push_str(" CASCADE");
  }
  Ok(())
}

pub(crate) fn write_comment_at(
  arena: &anydb_pg_parser::AstArena,
  comment: &CommentStmt,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  if comment.kind.is_empty() || comment.object.is_empty() {
    return Err(Error::Parse(String::from("incomplete comment target")));
  }
  out.push_str("COMMENT ON ");
  for (index, id) in arena.list_slice(comment.kind).iter().enumerate() {
    if index != 0 {
      out.push_char(' ');
    }
    // `TABLE`, `COLUMN`, ... are keywords, not identifiers.
    if let Node::Ident(ident) = arena.node(*id) {
      out.push_str(ident.as_str());
    } else {
      write_name_part(arena, *id, out, depth.saturating_add(1))?;
    }
  }
  out.push_char(' ');
  write_name_part_li(arena, comment.object, out, depth.saturating_add(1))?;
  out.push_str(" IS ");
  match comment.comment {
    Some(expr) => write_expr_at(arena, expr, out, depth.saturating_add(1))?,
    None => out.push_str("NULL"),
  }
  Ok(())
}
