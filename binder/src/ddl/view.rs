//! `CREATE VIEW` materialization.

use anydb_base::SqlType;
use anydb_pg_parser::{
  Expr, ExprAstId, Literal, Node, NumKind, Parsed, SetExpr, StmtId, TypeName, ViewDef,
};
use anydb_plan::{Result, ViewColumn, ViewMeta, catalog::TableSnapshot};

use super::{Builder, hip, name_text};
use crate::resolve_type_text;

impl Builder {
  pub(super) fn create_view(&mut self, parsed: &Parsed<'_>, def: &ViewDef) -> Result<()> {
    let part_li = name_text(parsed, def.name);
    let (schema_id, view_name) = self.resolve_schema(&part_li)?;
    let col_li = if !def.column_li.is_empty() {
      name_text(parsed, def.column_li)
        .into_iter()
        .map(|name| ViewColumn {
          name: hip(name),
          sql_type: SqlType::Unknown,
          nullable: true,
        })
        .collect()
    } else {
      def
        .query
        .map(|query| view_column_li(parsed, query, &self.table_li))
        .unwrap_or_default()
    };
    let view_id = self.next_view;
    self.next_view = self.next_view.saturating_add(1);
    self.view_li.push(ViewMeta {
      view_id,
      schema_id,
      name: hip(&view_name),
      col_li,
    });
    Ok(())
  }
}

pub(super) fn view_column_li(
  parsed: &Parsed<'_>,
  query: StmtId,
  table_li: &[TableSnapshot],
) -> Vec<ViewColumn> {
  let stmt = parsed.arena.stmt(query);
  let Some(select) = stmt.as_select() else {
    return Vec::new();
  };
  let Node::SetExpr(SetExpr::Select(core)) = parsed.arena.node(select.body) else {
    return Vec::new();
  };
  parsed
    .arena
    .list_slice(core.target_li)
    .iter()
    .filter_map(|&id| {
      let Node::Target(target) = parsed.arena.node(id) else {
        return None;
      };
      let name = if let Some(alias) = &target.alias {
        alias.as_str().to_owned()
      } else {
        match parsed.arena.expr(target.expr) {
          Expr::ColumnRef { field_li, .. } => name_text(parsed, *field_li)
            .into_iter()
            .last()
            .unwrap_or("?column?")
            .to_owned(),
          Expr::Func { name, .. } => name_text(parsed, *name)
            .into_iter()
            .last()
            .unwrap_or("?column?")
            .to_owned(),
          _ => String::from("?column?"),
        }
      };
      let sql_type = infer_view_type(parsed, target.expr, table_li);
      Some(ViewColumn {
        name: hip(&name),
        sql_type,
        nullable: true,
      })
    })
    .collect()
}

/// Infers the type of a simple view target from its source tables.
///
/// Only shapes whose type is statically known without full binding are
/// resolved; anything else stays `unknown`.
fn infer_view_type(parsed: &Parsed<'_>, expr_id: ExprAstId, table_li: &[TableSnapshot]) -> SqlType {
  match parsed.arena.expr(expr_id) {
    Expr::ColumnRef { field_li, .. } => {
      let Some(name) = name_text(parsed, *field_li).into_iter().last() else {
        return SqlType::Unknown;
      };
      let mut found = SqlType::Unknown;
      for table in table_li {
        let Some(col) = table.col_by_name(name) else {
          continue;
        };
        if found != SqlType::Unknown && found != col.pg_type {
          return SqlType::Unknown;
        }
        found = col.pg_type;
      }
      found
    }
    Expr::Cast { type_name: id, .. } => {
      let Node::Type(TypeName {
        builtin,
        name,
        array_dim,
        ..
      }) = parsed.arena.node(*id)
      else {
        return SqlType::Unknown;
      };
      let name_li = name_text(parsed, *name);
      let ty = builtin
        .as_ref()
        .copied()
        .or_else(|| resolve_type_text(&name_li.join(".")))
        .or_else(|| resolve_type_text(&name_li.join(" ")))
        .unwrap_or(SqlType::Unknown);
      if *array_dim > 0 { ty.array_of() } else { ty }
    }
    Expr::Literal { lit, .. } => match lit {
      Literal::Bool(_) => SqlType::Bool,
      Literal::String { .. } => SqlType::Text,
      Literal::Number { kind, .. } => {
        if matches!(kind, NumKind::Float) {
          SqlType::Numeric
        } else {
          SqlType::Int4
        }
      }
      Literal::Null => SqlType::Unknown,
    },
    _ => SqlType::Unknown,
  }
}
