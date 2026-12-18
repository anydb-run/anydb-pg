//! Statement dispatch and data-modification rendering.

use anydb_pg_parser::{
  ConflictAction, ConflictTarget, Expr, ExprAstId, InsertSource, MergeAction, MergeSource,
  MergeStmt, Node, NodeId, NodeList, Stmt, StmtId,
};
use anydb_sql_ir::MergeMatch;

use super::{
  ddl::{
    write_alter_at, write_comment_at, write_create_at, write_drop, write_index_elem_at,
    write_truncate,
  },
  expr::{write_expr_at, write_expr_list_at},
  select::{
    lock_strength_text, write_alias, write_from_item_at, write_from_list_at, write_select_at,
    write_with_at,
  },
};
use crate::deparse::{
  Error, Result,
  render::check_depth,
  writer::{SqlWriter, write_name_part_li},
};

// --- statements ------------------------------------------------------------

/// Appends one statement.
pub fn write_stmt(
  arena: &anydb_pg_parser::AstArena,
  id: StmtId,
  out: &mut SqlWriter,
) -> Result<()> {
  write_stmt_at(arena, id, out, 0)
}

pub(crate) fn write_stmt_at(
  arena: &anydb_pg_parser::AstArena,
  id: StmtId,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  match arena.stmt(id) {
    Stmt::Select(select) => {
      write_select_at(arena, select, out, depth.saturating_add(1))?;
      Ok(())
    }
    Stmt::Insert(insert) => {
      write_with_at(arena, insert.with.as_ref(), out, depth.saturating_add(1))?;
      out.push_str("INSERT INTO ");
      write_name_part_li(arena, insert.relation, out, depth.saturating_add(1))?;
      write_alias(arena, insert.alias.as_ref(), out, depth.saturating_add(1))?;
      if !insert.column_li.is_empty() {
        out.push_char('(');
        write_expr_list_at(arena, insert.column_li, out, depth.saturating_add(1))?;
        out.push_char(')');
      }
      out.push_char(' ');
      match &insert.source {
        InsertSource::Values(row_li) => {
          out.push_str("VALUES ");
          for (index, row_id) in arena.list_slice(*row_li).iter().enumerate() {
            if index != 0 {
              out.push_str(", ");
            }
            write_values_row_at(arena, *row_id, out, depth.saturating_add(1))?;
          }
        }
        InsertSource::Query(query) => write_stmt_at(arena, *query, out, depth.saturating_add(1))?,
        InsertSource::DefaultValues => out.push_str("DEFAULT VALUES"),
      }
      if let Some(on_conflict) = &insert.on_conflict {
        out.push_str(" ON CONFLICT");
        match &on_conflict.target {
          ConflictTarget::None => {}
          ConflictTarget::Column(list) => {
            out.push_str(" (");
            let mut first = true;
            for id in arena.list_slice(*list) {
              if !first {
                out.push_str(", ");
              }
              first = false;
              if let Node::IndexElem(elem) = arena.node(*id) {
                write_index_elem_at(arena, elem, out, depth.saturating_add(1))?;
              }
            }
            out.push_char(')');
          }
          ConflictTarget::Constraint(list) => {
            out.push_str(" ON CONSTRAINT ");
            write_name_part_li(arena, *list, out, depth.saturating_add(1))?;
          }
        }
        if let Some(where_clause) = on_conflict.where_clause {
          out.push_str(" WHERE ");
          write_expr_at(arena, where_clause, out, depth.saturating_add(1))?;
        }
        match &on_conflict.action {
          ConflictAction::Nothing => out.push_str(" DO NOTHING"),
          ConflictAction::Update {
            set_li,
            where_clause,
          } => {
            out.push_str(" DO UPDATE SET ");
            write_assign_list_at(arena, *set_li, out, depth.saturating_add(1))?;
            if let Some(where_clause) = where_clause {
              out.push_str(" WHERE ");
              write_expr_at(arena, *where_clause, out, depth.saturating_add(1))?;
            }
          }
          ConflictAction::Select {
            lock_mode,
            where_clause,
          } => {
            out.push_str(" DO SELECT");
            if let Some(strength) = lock_mode {
              out.push_str(" FOR ");
              out.push_str(lock_strength_text(*strength));
            }
            if let Some(where_clause) = where_clause {
              out.push_str(" WHERE ");
              write_expr_at(arena, *where_clause, out, depth.saturating_add(1))?;
            }
          }
        }
      }
      write_returning_at(
        arena,
        insert.returning_li,
        insert.returning.as_ref(),
        out,
        depth.saturating_add(1),
      )?;
      Ok(())
    }
    Stmt::Update(update) => {
      write_with_at(arena, update.with.as_ref(), out, depth.saturating_add(1))?;
      out.push_str("UPDATE ");
      write_name_part_li(arena, update.relation, out, depth.saturating_add(1))?;
      write_alias(arena, update.alias.as_ref(), out, depth.saturating_add(1))?;
      out.push_str(" SET ");
      write_assign_list_at(arena, update.set_li, out, depth.saturating_add(1))?;
      if !update.from_li.is_empty() {
        out.push_str(" FROM ");
        write_from_list_at(arena, update.from_li, out, depth.saturating_add(1))?;
      }
      if let Some(where_clause) = update.where_clause {
        out.push_str(" WHERE ");
        write_expr_at(arena, where_clause, out, depth.saturating_add(1))?;
      }
      write_returning_at(
        arena,
        update.returning_li,
        update.returning.as_ref(),
        out,
        depth.saturating_add(1),
      )?;
      Ok(())
    }
    Stmt::Delete(delete) => {
      write_with_at(arena, delete.with.as_ref(), out, depth.saturating_add(1))?;
      out.push_str("DELETE FROM ");
      write_name_part_li(arena, delete.relation, out, depth.saturating_add(1))?;
      write_alias(arena, delete.alias.as_ref(), out, depth.saturating_add(1))?;
      if !delete.using_li.is_empty() {
        out.push_str(" USING ");
        write_from_list_at(arena, delete.using_li, out, depth.saturating_add(1))?;
      }
      if let Some(where_clause) = delete.where_clause {
        out.push_str(" WHERE ");
        write_expr_at(arena, where_clause, out, depth.saturating_add(1))?;
      }
      write_returning_at(
        arena,
        delete.returning_li,
        delete.returning.as_ref(),
        out,
        depth.saturating_add(1),
      )?;
      Ok(())
    }
    Stmt::Merge(merge) => write_merge_at(arena, merge, out, depth.saturating_add(1)),
    Stmt::Create(create) => write_create_at(&create.object, arena, out, depth.saturating_add(1)),
    Stmt::Alter(alter) => write_alter_at(arena, alter, out, depth.saturating_add(1)),
    Stmt::Drop(drop) => write_drop(arena, drop, out, depth.saturating_add(1)),
    Stmt::Truncate(truncate) => write_truncate(arena, truncate, out, depth.saturating_add(1)),
    Stmt::Comment(comment) => write_comment_at(arena, comment, out, depth.saturating_add(1)),
    Stmt::Explain(explain) => {
      out.push_str("EXPLAIN ");
      write_stmt_at(arena, explain.query, out, depth.saturating_add(1))
    }
    _ => write_generic_stmt(arena, id, out),
  }
}

fn write_generic_stmt(
  _arena: &anydb_pg_parser::AstArena,
  _id: StmtId,
  _out: &mut SqlWriter,
) -> Result<()> {
  Err(Error::Parse(String::from("unsupported statement family")))
}

fn write_merge_at(
  arena: &anydb_pg_parser::AstArena,
  merge: &MergeStmt<'_>,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  write_with_at(arena, merge.with.as_ref(), out, depth.saturating_add(1))?;
  out.push_str("MERGE INTO ");
  write_name_part_li(arena, merge.target, out, depth.saturating_add(1))?;
  write_alias(
    arena,
    merge.target_alias.as_ref(),
    out,
    depth.saturating_add(1),
  )?;
  out.push_str(" USING ");
  match &merge.source {
    MergeSource::Relation(list) => write_name_part_li(arena, *list, out, depth.saturating_add(1))?,
    MergeSource::Item(id) => {
      if let Node::From(item) = arena.node(*id) {
        write_from_item_at(arena, item, out, depth.saturating_add(1))?;
      }
    }
    MergeSource::Query(query) => {
      out.push_char('(');
      write_stmt_at(arena, *query, out, depth.saturating_add(1))?;
      out.push_char(')');
    }
  }
  write_alias(
    arena,
    merge.source_alias.as_ref(),
    out,
    depth.saturating_add(1),
  )?;
  out.push_str(" ON ");
  write_expr_at(arena, merge.on, out, depth.saturating_add(1))?;
  for id in arena.list_slice(merge.when_li) {
    let Node::MergeWhen(when) = arena.node(*id) else {
      continue;
    };
    out.push_str(match when.matched {
      MergeMatch::Matched => " WHEN MATCHED",
      MergeMatch::NotMatchedByTarget => " WHEN NOT MATCHED",
      MergeMatch::NotMatchedBySource => " WHEN NOT MATCHED BY SOURCE",
    });
    if let Some(condition) = when.condition {
      out.push_str(" AND ");
      write_expr_at(arena, condition, out, depth.saturating_add(1))?;
    }
    out.push_str(" THEN ");
    match &when.action {
      MergeAction::Update(set_li) => {
        out.push_str("UPDATE SET ");
        write_assign_list_at(arena, *set_li, out, depth.saturating_add(1))?;
      }
      MergeAction::Delete => out.push_str("DELETE"),
      MergeAction::Insert {
        column_li,
        value_li,
        default_values,
      } => {
        out.push_str("INSERT");
        if !column_li.is_empty() {
          out.push_str(" (");
          write_expr_list_at(arena, *column_li, out, depth.saturating_add(1))?;
          out.push_char(')');
        }
        if *default_values {
          out.push_str(" DEFAULT VALUES");
        } else {
          out.push_str(" VALUES (");
          write_expr_list_at(arena, *value_li, out, depth.saturating_add(1))?;
          out.push_char(')');
        }
      }
      MergeAction::DoNothing => out.push_str("DO NOTHING"),
    }
  }
  write_returning_at(
    arena,
    merge.returning_li,
    merge.returning.as_ref(),
    out,
    depth.saturating_add(1),
  )?;
  Ok(())
}

pub(crate) fn write_values_row_at(
  arena: &anydb_pg_parser::AstArena,
  id: NodeId,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  match arena.node(id) {
    Node::Expr(Expr::Row { element_li, .. }) => {
      out.push_char('(');
      write_expr_list_at(arena, *element_li, out, depth.saturating_add(1))?;
      out.push_char(')');
    }
    Node::Expr(_) => write_expr_at(arena, ExprAstId(id.0), out, depth.saturating_add(1))?,
    Node::Star(_) => out.push_char('*'),
    _ => {}
  }
  Ok(())
}

fn write_assign_list_at(
  arena: &anydb_pg_parser::AstArena,
  list: NodeList,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  let mut first = true;
  for id in arena.list_slice(list) {
    let Node::Assign(assign) = arena.node(*id) else {
      continue;
    };
    if !first {
      out.push_str(", ");
    }
    first = false;
    write_expr_at(arena, assign.target, out, depth.saturating_add(1))?;
    out.push_str(" = ");
    write_expr_at(arena, assign.value, out, depth.saturating_add(1))?;
  }
  Ok(())
}

fn write_returning_at(
  arena: &anydb_pg_parser::AstArena,
  list: NodeList,
  returning: Option<&anydb_pg_parser::Returning>,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  if list.is_empty() {
    return Ok(());
  }
  out.push_str(" RETURNING");
  if let Some(returning) = returning {
    out.push_str(" WITH (");
    let mut first = true;
    if let Some(alias) = &returning.old_alias {
      out.push_str("OLD AS ");
      out.ident(alias.as_str());
      first = false;
    }
    if let Some(alias) = &returning.new_alias {
      if !first {
        out.push_str(", ");
      }
      out.push_str("NEW AS ");
      out.ident(alias.as_str());
    }
    out.push_char(')');
  }
  out.push_char(' ');
  for (index, id) in arena.list_slice(list).iter().enumerate() {
    if index != 0 {
      out.push_str(", ");
    }
    if let Node::Target(target) = arena.node(*id) {
      write_expr_at(arena, target.expr, out, depth.saturating_add(1))?;
      if let Some(alias) = &target.alias {
        out.push_str(" AS ");
        out.ident(alias.as_str());
      }
    }
  }
  Ok(())
}
