use super::{exec::eval_expr, *};

enum ReturningItem {
  Star,
  Expr(ExprAstId),
}

/// Bound `RETURNING` projection shared by all three view DML events.
pub(super) struct ReturningPlan {
  item_li: Vec<ReturningItem>,
  name_li: Vec<String>,
  ty_li: Vec<SqlType>,
}

/// Names, SQL types and type modifiers of one `RETURNING` projection.
type ReturningLayout = (Vec<String>, Vec<SqlType>, Vec<i32>);

/// Inputs of one `RETURNING` row projection.
pub(super) struct ReturningProjReq<'a, B: KvStore + Clone + 'static> {
  pub(super) parsed: &'a Parsed<'a>,
  pub(super) sql: &'a str,
  pub(super) meta: &'a TableMeta,
  pub(super) host: &'a EmbedRoutineHost<B>,
  pub(super) old: Option<&'a RowImage>,
  pub(super) new: Option<&'a RowImage>,
  pub(super) out_rows: &'a mut Vec<DataRow>,
}

impl ReturningPlan {
  pub(super) fn new(parsed: &Parsed<'_>, meta: &TableMeta, returning_li: NodeList) -> Self {
    let mut item_li = Vec::new();
    let mut name_li = Vec::new();
    let mut ty_li = Vec::new();
    for &id in parsed.arena.list_slice(returning_li) {
      let Node::Target(target) = parsed.arena.node(id) else {
        continue;
      };
      if expr_is_star(parsed, target.expr) {
        item_li.push(ReturningItem::Star);
        for col in &meta.column_li {
          if col.dropped {
            continue;
          }
          name_li.push(col.name.as_str().to_owned());
          ty_li.push(col.pg_type);
        }
        continue;
      }
      let name = target
        .alias
        .as_ref()
        .map(|alias| alias.name.as_str().to_owned())
        .or_else(|| simple_column_name(parsed, target.expr))
        .unwrap_or_else(|| "?column?".to_owned());
      let ty = simple_column_type(parsed, meta, target.expr).unwrap_or(SqlType::Text);
      item_li.push(ReturningItem::Expr(target.expr));
      name_li.push(name);
      ty_li.push(ty);
    }
    Self {
      item_li,
      name_li,
      ty_li,
    }
  }

  pub(super) fn is_empty(&self) -> bool {
    self.item_li.is_empty()
  }

  pub(super) fn layout(&self, rows: &[DataRow]) -> ReturningLayout {
    let mut ty_li = self.ty_li.clone();
    if let Some(row) = rows.first() {
      for (idx, value) in row.iter().enumerate() {
        if let Some(ty) = value.sql_type()
          && let Some(slot) = ty_li.get_mut(idx)
          && *slot == SqlType::Text
        {
          *slot = ty;
        }
      }
    }
    (self.name_li.clone(), ty_li, vec![-1; self.name_li.len()])
  }

  pub(super) fn project<B: KvStore + Clone + 'static>(
    &self,
    req: ReturningProjReq<'_, B>,
  ) -> PgResult<()> {
    let ReturningProjReq {
      parsed,
      sql,
      meta,
      host,
      old,
      new,
      out_rows,
    } = req;
    if self.is_empty() {
      return Ok(());
    }
    let mut values = Vec::with_capacity(self.name_li.len());
    for item in &self.item_li {
      match item {
        ReturningItem::Star => {
          let row = new
            .or(old)
            .ok_or_else(|| internal("RETURNING has no row image"))?;
          for value in &row.val_li {
            values.push(value.clone());
          }
        }
        ReturningItem::Expr(expr_id) => {
          let text = parsed.expr(*expr_id).span().slice(sql);
          let lower = text.to_ascii_lowercase();
          let qualified = lower.contains("old.") || lower.contains("new.");
          let (eval_old, eval_new) = if qualified {
            (old, new)
          } else if new.is_some() {
            (None, new)
          } else {
            (old, None)
          };
          let value = eval_expr(host, meta, text, eval_old, eval_new)?;
          values.push(value);
        }
      }
    }
    out_rows.push(values);
    Ok(())
  }
}

fn expr_is_star(parsed: &Parsed<'_>, id: ExprAstId) -> bool {
  let Expr::ColumnRef { field_li, .. } = parsed.expr(id) else {
    return false;
  };
  parsed
    .arena
    .list_slice(*field_li)
    .iter()
    .any(|&id| matches!(parsed.arena.node(id), Node::Star(_)))
}

fn simple_column_name(parsed: &Parsed<'_>, id: ExprAstId) -> Option<String> {
  let Expr::ColumnRef { field_li, .. } = parsed.expr(id) else {
    return None;
  };
  for &id in parsed.arena.list_slice(*field_li).iter().rev() {
    if let Node::Ident(ident) = parsed.arena.node(id) {
      return Some(ident.as_str().to_owned());
    }
  }
  None
}

fn simple_column_type(parsed: &Parsed<'_>, meta: &TableMeta, id: ExprAstId) -> Option<SqlType> {
  let name = simple_column_name(parsed, id)?;
  column_ordinal(meta, &name)
    .ok()
    .map(|ord| meta.column_li[ord].pg_type)
}
