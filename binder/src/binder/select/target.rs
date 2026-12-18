//! Output target lists and their names.

use anydb_expr::{ExprId, ExprNode};
use anydb_pg_parser::{AstArena, Expr, ExprAstId, Node, NodeList};
use anydb_plan::{
  Error, Result,
  catalog::CatalogView,
  ir::{ExprTy, ProjectItem},
};

use super::{Binder, OutCol, TargetOut, name_text};
use crate::binder::ColumnTypeMeta;

impl<C: CatalogView> Binder<'_, C> {
  pub(crate) fn bind_target_li(
    &mut self,
    arena: &AstArena<'_>,
    target_li: NodeList,
  ) -> Result<TargetOut> {
    let mut item_li = Vec::new();
    let mut col_li = Vec::new();
    let mut expr_li = Vec::new();
    let mut name_li = Vec::new();
    for &target_id in arena.list_slice(target_li) {
      let Node::Target(target) = arena.node(target_id) else {
        continue;
      };
      if let Expr::Field {
        expr, star: true, ..
      } = arena.expr(target.expr)
      {
        let record = self.bind_expr(arena, *expr)?;
        for out in self.expand_record_output_li(record)? {
          let name_id = self.make_name(out.name.as_str())?;
          let record_key = self.expr_record_key(out.expr);
          item_li.push(ProjectItem {
            expr: out.expr,
            name_id,
          });
          col_li.push(OutCol {
            name_id,
            sql_type: out.sql_type,
            typmod: -1,
            elem_type: None,
            enum_type_oid: None,
            nullable: out.nullable,
            record_key,
          });
          expr_li.push(out.expr);
          name_li.push(String::from(out.name.as_str()));
        }
        continue;
      }
      if let Some(qualifier) = star_qualifier(arena, target.expr) {
        if self.deny_excluded && qualifier == Some("excluded") {
          return Err(Error::ExcludedInReturning);
        }
        for col in self.expand_star(qualifier)? {
          let name_id = self.make_name(col.name.as_str())?;
          let expr = self.make_expr(
            ExprNode::Column(col.slot),
            ExprTy {
              sql_type: col.sql_type,
              nullable: col.nullable,
            },
          )?;
          self.set_expr_type_meta(
            expr,
            ColumnTypeMeta {
              elem_type: col.elem_type,
              enum_type_oid: col.enum_type_oid,
            },
          );
          item_li.push(ProjectItem { expr, name_id });
          col_li.push(OutCol {
            name_id,
            sql_type: col.sql_type,
            typmod: col.typmod,
            elem_type: col.elem_type,
            enum_type_oid: col.enum_type_oid,
            nullable: col.nullable,
            record_key: col.record_key,
          });
          expr_li.push(expr);
          name_li.push(String::from(col.name.as_str()));
        }
        continue;
      }
      let expr = self.bind_expr(arena, target.expr)?;
      let ty = self.ty_of(expr);
      let meta = self.expr_type_meta(expr);
      let name = target_name(arena, target);
      let name_id = self.make_name(&name)?;
      item_li.push(ProjectItem { expr, name_id });
      col_li.push(OutCol {
        name_id,
        sql_type: ty.sql_type,
        typmod: self.expr_typmod(expr),
        elem_type: meta.elem_type.or_else(|| ty.sql_type.array_element()),
        enum_type_oid: meta.enum_type_oid,
        nullable: ty.nullable,
        record_key: self.expr_record_key(expr),
      });
      expr_li.push(expr);
      name_li.push(name);
    }
    Ok((item_li, col_li, expr_li, name_li))
  }

  /// Type modifier visible on one projected expression.
  pub(super) fn expr_typmod(&self, expr: ExprId) -> i32 {
    match self.plan.expr_node_li.get(expr.index()) {
      Some(ExprNode::Column(slot)) => self
        .scope_li
        .iter()
        .rev()
        .flat_map(|scope| &scope.col_li)
        .find(|col| col.slot == *slot)
        .map_or(-1, |col| col.typmod),
      Some(ExprNode::Cast { type_mod, .. }) => *type_mod,
      _ => -1,
    }
  }
}

pub(crate) fn star_qualifier<'p>(
  arena: &'p AstArena<'_>,
  expr: ExprAstId,
) -> Option<Option<&'p str>> {
  let Expr::ColumnRef { field_li, .. } = arena.expr(expr) else {
    return None;
  };
  let slice = arena.list_slice(*field_li);
  let last = slice.last()?;
  if !matches!(arena.node(*last), Node::Star(_)) {
    return None;
  }
  if slice.len() >= 2 {
    match arena.node(slice[slice.len() - 2]) {
      Node::Ident(ident) => Some(Some(ident.as_str())),
      _ => Some(None),
    }
  } else {
    Some(None)
  }
}

pub(crate) fn target_name(
  arena: &AstArena<'_>,
  target: &anydb_pg_parser::SelectTarget<'_>,
) -> String {
  if let Some(alias) = &target.alias {
    return String::from(alias.as_str());
  }
  match arena.expr(target.expr) {
    Expr::ColumnRef { field_li, .. } => name_text(arena, *field_li)
      .into_iter()
      .last()
      .map(String::from)
      .unwrap_or_else(|| String::from("?column?")),
    Expr::Func { name, .. } => name_text(arena, *name)
      .into_iter()
      .last()
      .map(String::from)
      .unwrap_or_else(|| String::from("?column?")),
    // A field selection is labelled with the field itself, matching
    // PostgreSQL `FigureColnameInternal`; a nested chain uses its last field.
    Expr::Field { field, .. } => String::from(field.as_str()),
    _ => String::from("?column?"),
  }
}
