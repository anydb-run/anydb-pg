//! `INSERT`, `UPDATE`, `DELETE`, `MERGE` and `COPY` binding.

use core::ops::Range;

use anydb_base::{ColId, PrivFlag, ScopeId, SqlType, TableId};
use anydb_catalog::ColumnMeta;
use anydb_expr::{CastContext, ExprId, ExprNode};
use anydb_pg_parser::{Assign, AstArena, Expr, ExprAstId, IndexElem, Literal, Node, NodeList};
use anydb_plan::{
  Error, Result,
  catalog::{CatalogView, ForeignKey, TableSnapshot},
  ir::{
    BoundValue, ConflictAction, DeferredAutoIdCol, ExprTy, OnConflictPlan, PlanId, ReturningOldNew,
    Slot, SystemColumn,
  },
  shared::{column_by_name, push_assignment_col, push_fk_scan_li},
};

use super::{
  Binder, BoundColumn, FromOut, OutCol, RelationBinding, ResolvedRelation, Scope, column_name_text,
  name_text,
};

mod conflict;
mod copy;
mod insert;
mod merge;
mod returning;
mod update;

/// Referenced table and scope of one foreign key.
type FkTarget = Option<(TableId, Option<ScopeId>)>;

/// Inputs for validating an `ON CONFLICT` arbiter against a table's unique constraints/indexes.
struct ArbiterSpec<'a> {
  target_col_li: &'a [ColId],
  target_attr_li: &'a [(ColId, String, String)],
  target_expr_li: &'a [String],
  has_expr: bool,
  arbiter_pred_li: &'a [String],
  action: &'static str,
}

/// Bound `RETURNING` clause and its resolved aliases.
struct ReturningOut {
  range: Range<u32>,
  col_li: Vec<OutCol>,
  old_new: Option<ReturningOldNew>,
}
type CombinedScope = (Vec<BoundColumn>, Vec<RelationBinding>, Vec<PlanId>);
/// Bound conflict plan and the generated columns deferred to the executor.
type ConflictOut = (Option<OnConflictPlan>, Vec<DeferredAutoIdCol>);

/// Visible columns and relations of one `RETURNING` clause.
struct ReturningScope<'a> {
  col_li: &'a [BoundColumn],
  relation_li: Vec<RelationBinding>,
  target_len: usize,
  /// Implicit system columns appended after the user columns.
  sys_col_li: &'a [SystemColumn],
  /// Reject the pseudo-relation `excluded`, which `RETURNING` may not read.
  deny_excluded: bool,
}

/// Canonical representation of one index or arbiter expression AST (ignoring collations/whitespace).
pub fn canonical_index_expr(arena: &AstArena<'_>, expr_id: ExprAstId) -> String {
  canonical_expr_node(arena, arena.expr(expr_id))
}

/// Extracts the lower-cased `(collation, opclass)` qualifier pair for an index element.
pub fn index_elem_attr(arena: &AstArena<'_>, elem: &IndexElem) -> (String, String) {
  let coll = if elem.collation.is_empty() {
    expr_collation(arena, elem.expr)
  } else {
    name_text(arena, elem.collation)
      .last()
      .map(|s| s.to_ascii_lowercase())
      .unwrap_or_default()
  };
  let opclass = name_text(arena, elem.opclass)
    .last()
    .map(|s| s.to_ascii_lowercase())
    .unwrap_or_default();
  (coll, opclass)
}

pub(super) fn expr_collation(arena: &AstArena<'_>, mut expr_id: ExprAstId) -> String {
  while let Expr::Collate {
    expr, collation, ..
  } = arena.expr(expr_id)
  {
    if let Some(name) = name_text(arena, *collation).last() {
      return name.to_ascii_lowercase();
    }
    expr_id = *expr;
  }
  String::new()
}

/// Canonical representation of one index or arbiter element including collation and opclass.
pub fn canonical_index_elem(arena: &AstArena<'_>, elem: &IndexElem) -> String {
  let expr_key = canonical_index_expr(arena, elem.expr);
  let (coll, opclass) = index_elem_attr(arena, elem);
  format!("{expr_key}\x1f{coll}\x1f{opclass}")
}

pub(super) fn plain_col_name<'a>(
  arena: &'a AstArena<'a>,
  mut expr_id: ExprAstId,
) -> Option<&'a str> {
  loop {
    match arena.expr(expr_id) {
      Expr::ColumnRef { field_li, .. } => return name_text(arena, *field_li).last().copied(),
      Expr::Collate { expr, .. } => expr_id = *expr,
      _ => return None,
    }
  }
}

pub(super) fn canonical_pred_conjunct_li(arena: &AstArena<'_>, expr_id: ExprAstId) -> Vec<String> {
  let mut out = Vec::new();
  push_pred_conjunct(arena, expr_id, &mut out);
  out
}

pub(super) fn push_pred_conjunct(arena: &AstArena<'_>, expr_id: ExprAstId, out: &mut Vec<String>) {
  if let Expr::Binary {
    op, left, right, ..
  } = arena.expr(expr_id)
    && op.as_str().eq_ignore_ascii_case("and")
  {
    push_pred_conjunct(arena, *left, out);
    push_pred_conjunct(arena, *right, out);
  } else {
    out.push(canonical_index_expr(arena, expr_id));
  }
}

pub(super) fn split_elem(raw: &str) -> (&str, &str, &str) {
  let mut part_li = raw.split('\x1f');
  let expr = part_li.next().unwrap_or("");
  let coll = part_li.next().unwrap_or("");
  let opclass = part_li.next().unwrap_or("");
  (expr, coll, opclass)
}

pub(super) fn elem_matches(idx: (&str, &str, &str), arb: (&str, &str, &str)) -> bool {
  idx.0 == arb.0 && (arb.1.is_empty() || arb.1 == idx.1) && (arb.2.is_empty() || arb.2 == idx.2)
}

pub(super) fn canonical_expr_node(arena: &AstArena<'_>, expr: &Expr<'_>) -> String {
  match expr {
    Expr::ColumnRef { field_li, .. } => name_text(arena, *field_li)
      .last()
      .map_or_else(String::new, |name| {
        format!("col:{}", name.to_ascii_lowercase())
      }),
    Expr::Collate { expr, .. } | Expr::AtTimeZone { expr, .. } | Expr::Cast { expr, .. } => {
      canonical_index_expr(arena, *expr)
    }
    Expr::Func { name, arg_li, .. } => {
      let fname = name_text(arena, *name)
        .last()
        .map_or_else(String::new, |n| n.to_ascii_lowercase());
      let arg_li: Vec<String> = arena
        .list_slice(*arg_li)
        .iter()
        .map(|id| match arena.node(*id) {
          Node::Expr(inner) => canonical_expr_node(arena, inner),
          Node::NamedArg(arg) => canonical_expr_node(arena, arena.expr(arg.value)),
          Node::Star(_) => String::from("*"),
          _ => String::from("_"),
        })
        .collect();
      format!("func:{fname}({})", arg_li.join(","))
    }
    Expr::Unary { op, expr, .. } => {
      format!("unary:{op:?}({})", canonical_index_expr(arena, *expr))
    }
    Expr::Binary {
      op, left, right, ..
    } => format!(
      "bin:{}({},{})",
      op.as_str(),
      canonical_index_expr(arena, *left),
      canonical_index_expr(arena, *right)
    ),
    Expr::Like {
      expr,
      pattern,
      negated,
      case_insensitive,
      escape,
      ..
    } => {
      let esc = escape
        .map(|id| canonical_index_expr(arena, id))
        .unwrap_or_default();
      format!(
        "like:{negated}:{case_insensitive}({},{},{esc})",
        canonical_index_expr(arena, *expr),
        canonical_index_expr(arena, *pattern)
      )
    }
    Expr::IsNull { expr, negated, .. } => {
      format!("isnull:{negated}({})", canonical_index_expr(arena, *expr))
    }
    Expr::IsBool {
      expr,
      value,
      negated,
      ..
    } => format!(
      "isbool:{value:?}:{negated}({})",
      canonical_index_expr(arena, *expr)
    ),
    Expr::IsDistinct {
      expr,
      other,
      negated,
      ..
    } => format!(
      "isdistinct:{negated}({},{})",
      canonical_index_expr(arena, *expr),
      canonical_index_expr(arena, *other)
    ),
    Expr::Between {
      expr,
      low,
      high,
      negated,
      symmetric,
      ..
    } => format!(
      "between:{negated}:{symmetric}({},{},{})",
      canonical_index_expr(arena, *expr),
      canonical_index_expr(arena, *low),
      canonical_index_expr(arena, *high)
    ),
    Expr::InList {
      expr,
      value_li,
      negated,
      ..
    } => {
      let val_li: Vec<String> = arena
        .list_slice(*value_li)
        .iter()
        .map(|id| match arena.node(*id) {
          Node::Expr(inner) => canonical_expr_node(arena, inner),
          _ => String::from("_"),
        })
        .collect();
      format!(
        "in:{negated}({},[{}])",
        canonical_index_expr(arena, *expr),
        val_li.join(",")
      )
    }
    Expr::Literal { lit, .. } => match lit {
      Literal::Number { text, .. } => format!("lit:{text}"),
      Literal::String { value, .. } => format!("str:{}", value.as_str()),
      Literal::Bool(b) => format!("bool:{b}"),
      Literal::Null => String::from("null"),
    },
    Expr::Param { id, .. } => format!("param:{id}"),
    _ => String::from("expr"),
  }
}

/// Encodes deduplicated sorted expression keys for `IndexMeta::expr_raw`.
pub fn encode_index_expr_raw(expr_li: &[String]) -> Vec<u8> {
  let mut sorted = expr_li.to_vec();
  sorted.sort();
  sorted.dedup();
  sorted.join("\0").into_bytes()
}
impl<'c, C: CatalogView> Binder<'c, C> {
  pub(super) fn resolve_dml_table(
    &self,
    arena: &AstArena<'_>,
    name_li: NodeList,
  ) -> Result<&'c TableSnapshot> {
    let part_li = name_text(arena, name_li);
    let relation = self.resolve_relation(&part_li)?;
    match self.relation_of(&relation)? {
      ResolvedRelation::Table(table) => Ok(table),
      ResolvedRelation::Virtual(table) => Err(Error::InsufficientPrivilege(Box::new(
        anydb_plan::InsufficientPrivilegeError {
          relation: table.meta.name.clone(),
          reason: "system catalogs and billing views are read-only",
        },
      ))),
      ResolvedRelation::View(_) => Err(Error::Unsupported("write target is not a base table")),
    }
  }

  pub(super) fn target_relation(table: &TableSnapshot, alias: &str) -> RelationBinding {
    RelationBinding {
      alias: String::from(alias),
      table_name: Some(String::from(table.meta.name.as_str())),
      col_start: 0,
      col_len: u32::try_from(table.active_col_li().count()).unwrap_or(u32::MAX),
      table_id: Some(table.meta.table_id),
    }
  }

  pub(super) fn collect_fk_scan(&mut self, table: &TableSnapshot) -> Result<Range<u32>> {
    let target_li = table
      .fk_li
      .iter()
      .map(|fk| self.resolve_fk_target(fk))
      .collect::<Result<Vec<_>>>()?;
    let mut target_iter = target_li.into_iter();
    push_fk_scan_li(&mut self.plan, table, |_| {
      Ok(target_iter.next().unwrap_or(None))
    })
  }

  /// Resolves one foreign key's referenced relation to its table and scope.
  fn resolve_fk_target(&self, fk: &ForeignKey) -> Result<FkTarget> {
    let ref_name = fk.ref_table.as_str();
    let mut part_li = Vec::new();
    if let Some(schema) = &fk.ref_schema {
      part_li.push(schema.as_str());
    }
    part_li.push(ref_name);
    let relation = self.resolve_relation(&part_li)?;
    let ResolvedRelation::Table(ref_table) = self.relation_of(&relation)? else {
      return Err(Error::Unsupported("foreign key target is not a base table"));
    };
    Ok(Some((ref_table.meta.table_id, ref_table.meta.scope_id)))
  }

  pub(super) fn node_scope(table: &TableSnapshot) -> Option<ScopeId> {
    table.meta.scope_id
  }

  pub(super) fn is_text_literal_or_null(&self, expr: ExprId) -> bool {
    let Some(node) = self.plan.expr_node_li.get(expr.index()) else {
      return false;
    };
    match node {
      ExprNode::Null => true,
      ExprNode::Param(slot) => matches!(
        self.plan.slot_li.get(*slot as usize),
        Some(Slot::Literal(BoundValue::Text(_)))
      ),
      ExprNode::Cast {
        arg,
        to: SqlType::Text,
        ..
      } => self.is_text_literal_or_null(*arg),
      _ => false,
    }
  }

  /// Coerces one value to a target column, preserving its `bit(n)` modifier.
  pub(super) fn cast_dml_col_value(&mut self, value: ExprId, col: &ColumnMeta) -> Result<ExprId> {
    let value = self.cast_dml_value_mod(value, col.pg_type, col.typmod)?;
    self.trim_stored_bpchar(value, col.pg_type)
  }

  fn cast_dml_value_mod(
    &mut self,
    value: ExprId,
    target: SqlType,
    type_mod: i32,
  ) -> Result<ExprId> {
    let from_ty = self.ty_of(value).sql_type;
    if matches!(target, SqlType::Bit | SqlType::VarBit) {
      // PostgreSQL treats integer and text to bit-string coercion as an
      // explicit cast, but an assignment into a bit column may use it.
      return self.cast_expr_mod(value, target, type_mod, CastContext::Explicit);
    }
    if target == SqlType::AnyArray
      && self.param_of(value).is_none()
      && matches!(from_ty, SqlType::Unknown | SqlType::Text)
    {
      // Array text literals are parsed against `col.elem_type` during DML row coercion.
      return self.cast_expr(value, SqlType::Text, CastContext::Assignment);
    }
    if from_ty == SqlType::Text
      && target != SqlType::AnyArray
      && self.is_text_literal_or_null(value)
    {
      return self.cast_expr_mod(value, target, type_mod, CastContext::Explicit);
    }
    self.cast_expr_mod(value, target, type_mod, CastContext::Assignment)
  }

  pub(super) fn bind_assignment(
    &mut self,
    arena: &AstArena<'_>,
    assign: &Assign,
    table: &TableSnapshot,
  ) -> Result<()> {
    let name = assignment_target_name(arena, assign.target)?;
    let col = column_by_name(table, &name, true)?;
    let value = self.bind_expr(arena, assign.value)?;
    let value = self.cast_dml_col_value(value, col)?;
    push_assignment_col(&mut self.plan, col.col_id, value)
  }

  pub(super) fn combine_scope(
    target_col_li: Vec<BoundColumn>,
    target_relation: RelationBinding,
    from: Option<super::FromOut>,
  ) -> CombinedScope {
    let mut col_li = target_col_li;
    let mut relation_li = vec![target_relation];
    let mut plan_li = Vec::new();
    if let Some(from) = from {
      let offset = u32::try_from(col_li.len()).unwrap_or(u32::MAX);
      let mut from_col_li = from.col_li;
      for col in &mut from_col_li {
        col.slot = col.slot.saturating_add(offset);
      }
      for relation in from.relation_li {
        let mut relation = relation;
        relation.col_start = relation.col_start.saturating_add(offset);
        relation_li.push(relation);
      }
      col_li.extend(from_col_li);
      plan_li.push(from.plan);
    }
    (col_li, relation_li, plan_li)
  }

  pub(super) fn combine_and(
    &mut self,
    left: Option<ExprId>,
    right: Option<ExprId>,
  ) -> Result<Option<ExprId>> {
    match (left, right) {
      (Some(left), Some(right)) => Ok(Some(self.make_expr(
        ExprNode::And(left, right),
        ExprTy {
          sql_type: SqlType::Bool,
          nullable: true,
        },
      )?)),
      (left, right) => Ok(left.or(right)),
    }
  }
}

pub(super) fn conflict_priv(action: &ConflictAction) -> PrivFlag {
  match action {
    ConflictAction::Nothing => PrivFlag::INSERT,
    ConflictAction::Update { .. } => PrivFlag::INSERT
      .union(PrivFlag::SELECT)
      .union(PrivFlag::UPDATE),
    ConflictAction::Select { lock_mode, .. } => {
      let base = PrivFlag::INSERT.union(PrivFlag::SELECT);
      if lock_mode.is_some() {
        base.union(PrivFlag::UPDATE)
      } else {
        base
      }
    }
  }
}

/// Whether `left` and the sorted, deduplicated `right` name the same columns.
pub(super) fn same_col_li(left: &[ColId], right: &[ColId]) -> bool {
  let mut left = left.to_vec();
  left.sort_unstable();
  left.dedup();
  left == right
}

pub(super) fn assignment_target_name(arena: &AstArena<'_>, target: ExprAstId) -> Result<String> {
  match arena.expr(target) {
    Expr::ColumnRef { field_li, .. } => name_text(arena, *field_li)
      .last()
      .map(|name| String::from(*name))
      .ok_or_else(|| Error::UndefinedColumn {
        name: String::from("?").into(),
      }),
    Expr::Field { field, .. } => Ok(String::from(field.as_str())),
    _ => Err(Error::Unsupported("assignment target")),
  }
}
