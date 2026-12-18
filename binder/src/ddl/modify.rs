//! Sequence creation and `ALTER TABLE` row-security toggles.

use anydb_pg_parser::{
  AlterActionDetail, AlterTable, Expr, ExprAstId, Literal, Node, Parsed, RlsToggle, SequenceDef,
  UnaryOp,
};
use anydb_plan::{Result, SequenceMeta};

use super::{Builder, hip, name_text};

impl Builder {
  pub(super) fn create_sequence(&mut self, parsed: &Parsed<'_>, def: &SequenceDef) -> Result<()> {
    let part_li = name_text(parsed, def.name);
    let (schema_id, sequence_name) = self.resolve_schema(&part_li)?;
    let spec = &def.spec;
    let pg_oid = self.alloc_oid()?;
    self.sequence_li.push(SequenceMeta {
      pg_oid,
      schema_id,
      name: hip(&sequence_name),
      start: int_of(parsed, spec.start).unwrap_or(1),
      increment: int_of(parsed, spec.increment).unwrap_or(1),
      min_value: bound_of(parsed, spec.min_value, spec.no_min_value, i64::MIN),
      max_value: bound_of(parsed, spec.max_value, spec.no_max_value, i64::MAX),
      cycle: spec.cycle.unwrap_or(false),
    });
    Ok(())
  }

  pub(super) fn apply_alter_table(
    &mut self,
    parsed: &Parsed<'_>,
    table: &AlterTable,
  ) -> Result<()> {
    let part_li = name_text(parsed, table.name);
    let (schema_id, table_name) = self.resolve_schema(&part_li)?;
    let mut rls = None;
    let mut force_rls = None;
    for &action_id in parsed.arena.list_slice(table.action_li) {
      let Node::AlterAction(action) = parsed.arena.node(action_id) else {
        continue;
      };
      if let AlterActionDetail::RowLevelSecurity(toggle) = action.detail {
        match toggle {
          RlsToggle::Enable => rls = Some(true),
          RlsToggle::Disable => rls = Some(false),
          RlsToggle::Force => force_rls = Some(true),
          RlsToggle::NoForce => force_rls = Some(false),
        }
      }
    }
    if (rls.is_some() || force_rls.is_some())
      && let Some(table) = self.table_mut(schema_id, &table_name)
    {
      if let Some(enabled) = rls {
        table.meta.rls = enabled;
      }
      if let Some(forced) = force_rls {
        table.meta.force_rls = forced;
      }
    }
    Ok(())
  }
}

/// Explicit value of a bounded sequence option.
///
/// `NO MINVALUE`/`NO MAXVALUE` and a missing clause both keep the offline
/// builder default, so a sequence without explicit bounds behaves exactly as
/// before the options became structured.
fn bound_of(parsed: &Parsed<'_>, value: Option<ExprAstId>, negated: bool, default: i64) -> i64 {
  if negated {
    default
  } else {
    int_of(parsed, value).unwrap_or(default)
  }
}

/// Integer value of a numeric literal or a negated numeric literal.
///
/// A magnitude beyond positive `i64::MAX` (such as `-i64::MIN`) yields `None`
/// so the caller falls back to its default instead of wrapping.
fn int_of(parsed: &Parsed<'_>, expr: Option<ExprAstId>) -> Option<i64> {
  let id = expr?;
  let (sign, text) = match parsed.arena.expr(id) {
    Expr::Literal {
      lit: Literal::Number { text, .. },
      ..
    } => (1_i64, *text),
    Expr::Unary {
      op: UnaryOp::Minus,
      expr,
      ..
    } => {
      let Expr::Literal {
        lit: Literal::Number { text, .. },
        ..
      } = parsed.arena.expr(*expr)
      else {
        return None;
      };
      (-1_i64, *text)
    }
    _ => return None,
  };
  sign.checked_mul(text.parse::<i64>().ok()?)
}
