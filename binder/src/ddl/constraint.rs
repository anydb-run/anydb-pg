//! Shared explicit constraint binding for `CREATE TABLE` column and table
//! definitions (no wildcard swallowing of unhandled variants).

use anydb_base::{ColId, TableId};
use anydb_catalog::{ConstraintKind, ConstraintMeta, FkAction, FkMatch, GeneratedKind};
use anydb_pg_parser::{Constraint, Node, NodeList, Parsed, RefMatch};
use anydb_plan::{DefaultValue, Error, ForeignKey, Result};
use hipstr::LocalHipStr;

use super::{
  Builder, hip, name_text,
  table::{FkMetaSpec, fk_action, fk_match, ref_schema_of},
};

/// Result of binding one column's inline constraint list.
pub(super) struct BoundColumnConstraints {
  pub(super) not_null: bool,
  pub(super) attgenerated: GeneratedKind,
  pub(super) identity: bool,
  pub(super) is_primary_key: bool,
  pub(super) constraint_li: Vec<ConstraintMeta>,
  pub(super) fk_li: Vec<ForeignKey>,
  pub(super) fk_spec_li: Vec<FkMetaSpec>,
  pub(super) default_li: Vec<DefaultValue>,
}

/// Validates a `REFERENCES` match clause, rejecting `MATCH PARTIAL`.
pub(super) fn checked_fk_match(kind: Option<RefMatch>) -> Result<FkMatch> {
  let matched = fk_match(kind);
  if matched == FkMatch::Partial {
    return Err(Error::Unsupported("MATCH PARTIAL not yet implemented"));
  }
  Ok(matched)
}

/// Target context for binding one column's inline constraints.
pub(super) struct ColConstraintCtx<'a> {
  pub(super) parsed: &'a Parsed<'a>,
  pub(super) sql: &'a str,
  pub(super) table_id: TableId,
  pub(super) table_name: &'a str,
  pub(super) col_id: ColId,
  pub(super) col_name: &'a str,
  pub(super) constraint_list: NodeList,
}

impl Builder {
  /// Binds every inline constraint attached to one column definition.
  ///
  /// Every [`Constraint`] variant is handled explicitly so an unsupported or
  /// newly added constraint can never be silently dropped.
  pub(super) fn bind_column_constraints(
    &mut self,
    ctx: ColConstraintCtx<'_>,
  ) -> Result<BoundColumnConstraints> {
    let ColConstraintCtx {
      parsed,
      sql,
      table_id,
      table_name,
      col_id,
      col_name,
      constraint_list,
    } = ctx;
    let mut out = BoundColumnConstraints {
      not_null: false,
      attgenerated: GeneratedKind::None,
      identity: false,
      is_primary_key: false,
      constraint_li: Vec::new(),
      fk_li: Vec::new(),
      fk_spec_li: Vec::new(),
      default_li: Vec::new(),
    };
    for &constraint_id in parsed.arena.list_slice(constraint_list) {
      let Node::Constraint { node, .. } = parsed.arena.node(constraint_id) else {
        continue;
      };
      match node {
        Constraint::NotNull => out.not_null = true,
        Constraint::Null => out.not_null = false,
        Constraint::PrimaryKey => {
          out.not_null = true;
          out.is_primary_key = true;
        }
        Constraint::Generated { stored, .. } => {
          out.attgenerated = match stored {
            Some(false) => GeneratedKind::Virtual,
            _ => GeneratedKind::Stored,
          };
        }
        Constraint::Identity { .. } => out.identity = true,
        Constraint::Unique => out.constraint_li.push(ConstraintMeta {
          name: hip(format!("{table_name}_{col_name}_key")),
          pg_oid: self.alloc_oid()?,
          kind: ConstraintKind::Unique,
          conenforced: true,
          conperiod: false,
          convalidated: true,
          col_li: vec![col_id],
          expr_raw: None,
        }),
        Constraint::Check(expr_id) => {
          let expr_sql = parsed.arena.expr(*expr_id).span().slice(sql).trim();
          out.constraint_li.push(ConstraintMeta {
            name: hip(format!("{table_name}_{col_name}_check")),
            pg_oid: self.alloc_oid()?,
            kind: ConstraintKind::Check,
            conenforced: true,
            conperiod: false,
            convalidated: true,
            col_li: vec![col_id],
            expr_raw: Some(Vec::from(expr_sql.as_bytes())),
          });
        }
        Constraint::Default(_) => {
          out.default_li.push(DefaultValue {
            table_id,
            col_id,
            expr: String::from("DEFAULT"),
          });
        }
        Constraint::References {
          table,
          column_li,
          match_type,
          on_update,
          on_delete,
        } => {
          let match_type = checked_fk_match(*match_type)?;
          let on_update: FkAction = fk_action(*on_update);
          let on_delete: FkAction = fk_action(*on_delete);
          let fk_name = format!("{col_name}_fkey");
          let fk_oid = self.alloc_oid()?;
          out.constraint_li.push(ConstraintMeta {
            name: hip(&fk_name),
            pg_oid: fk_oid,
            kind: ConstraintKind::ForeignKey,
            conenforced: true,
            conperiod: false,
            convalidated: true,
            col_li: vec![col_id],
            expr_raw: None,
          });
          let ref_name_li = name_text(parsed, *table);
          let ref_schema: Option<LocalHipStr<'static>> = ref_schema_of(&ref_name_li);
          out.fk_li.push(ForeignKey {
            name: hip(&fk_name),
            col_li: vec![col_id],
            ref_table: hip(ref_name_li.last().copied().unwrap_or_default()),
            ref_schema,
            ref_col_name_li: name_text(parsed, *column_li).into_iter().map(hip).collect(),
            on_update,
            on_delete,
            match_type,
          });
          out.fk_spec_li.push(FkMetaSpec {
            target: *table,
            ref_col_name_li: *column_li,
            name: fk_name,
            pg_oid: fk_oid.get(),
            col_li: vec![col_id],
            on_update,
            on_delete,
            match_type,
          });
        }
        Constraint::Collate(_) => return Err(Error::Unsupported("COLLATE column constraint")),
        Constraint::Generic => return Err(Error::Unsupported("unsupported column constraint")),
      }
    }
    Ok(out)
  }
}
