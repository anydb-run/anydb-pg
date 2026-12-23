//! Composite record field selection and star expansion.

use anydb_base::{SQLSTATE_WRONG_OBJECT_TYPE, SqlDiag, SqlType};
use anydb_spi_plugin::PluginFuncDef;
use anydb_expr::{ExprId, ExprNode, FuncId};
use anydb_plan::{
  Error, Result,
  catalog::CatalogView,
  ir::{ExprTy, RECORD_FIELD_FUNC},
};
use hipstr::LocalHipStr;

use super::Binder;
use crate::binder::{RecordField, to_base_ty};

/// One expanded field of a composite value.
pub(crate) struct RecordOutput {
  /// Field name.
  pub name: LocalHipStr<'static>,
  /// Bound field expression.
  pub expr: ExprId,
  /// Declared field type.
  pub sql_type: SqlType,
  /// Whether the field may be SQL `NULL`.
  pub nullable: bool,
}

impl<C: CatalogView> Binder<'_, C> {
  /// Binds `(record).field` through the declared composite field list.
  pub(super) fn bind_record_field(&mut self, record: ExprId, field: &str) -> Result<ExprId> {
    let (index, sql_type, nullable) = self.record_field_of(record, field)?;
    self.make_record_field(record, index, sql_type, nullable)
  }

  /// Expands every field of `(record).*` in declaration order.
  pub(crate) fn expand_record_output_li(&mut self, record: ExprId) -> Result<Vec<RecordOutput>> {
    let key = self.expr_record_key(record);
    let field_li = self
      .record_field_li(key)
      .ok_or(Error::Unsupported("anonymous record expansion"))?
      .to_vec();
    let mut out = Vec::with_capacity(field_li.len());
    for (index, field) in field_li.into_iter().enumerate() {
      let expr = self.make_record_field(record, index, field.sql_type, field.nullable)?;
      out.push(RecordOutput {
        name: field.name,
        expr,
        sql_type: field.sql_type,
        nullable: field.nullable,
      });
    }
    Ok(out)
  }

  /// Resolves one field name to its zero-based index, type and nullability.
  fn record_field_of(&self, record: ExprId, field: &str) -> Result<(usize, SqlType, bool)> {
    let key = self.expr_record_key(record);
    let Some(field_li) = self.record_field_li(key) else {
      let sql_type = self.ty_of(record).sql_type;
      if sql_type == SqlType::Record {
        return Err(Error::Unsupported("anonymous record field"));
      }
      return Err(Error::Parse(Box::new(SqlDiag::new(
        SQLSTATE_WRONG_OBJECT_TYPE,
        format!(
          "column notation .{field} applied to type {}, which is not a composite type",
          sql_type.name()
        ),
      ))));
    };
    let index = field_li
      .iter()
      .position(|item| item.name.as_str() == field)
      .ok_or_else(|| Error::UndefinedColumn {
        name: String::from(field).into(),
      })?;
    let item = field_li
      .get(index)
      .ok_or(Error::Internal("record field vanished"))?;
    Ok((index, item.sql_type, item.nullable))
  }

  /// Builds one `RECORD_FIELD_FUNC` call over a declared field index.
  pub(crate) fn make_record_field(
    &mut self,
    record: ExprId,
    index: usize,
    sql_type: SqlType,
    nullable: bool,
  ) -> Result<ExprId> {
    let index_expr = self.make_expr(
      ExprNode::Int4(i32::try_from(index).map_err(|_| Error::Internal("record field overflow"))?),
      ExprTy {
        sql_type: SqlType::Int4,
        nullable: false,
      },
    )?;
    let start = self.plan.expr_arg_li.len();
    self.plan.expr_arg_li.push(record);
    self.plan.expr_arg_li.push(index_expr);
    let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
    let expr = self.make_expr(
      ExprNode::FuncCall {
        id: FuncId::ExtFunc,
        arg_li,
      },
      ExprTy { sql_type, nullable },
    )?;
    self.canonicalize(expr, RECORD_FIELD_FUNC)?;
    Ok(expr)
  }

  /// Registers the `f1..fn` field list of one `ROW(...)` constructor.
  pub(super) fn register_row_field(
    &mut self,
    expr: ExprId,
    field_li: Vec<RecordField>,
  ) -> Result<()> {
    let key = self.register_record_field_li(field_li)?;
    self.set_expr_record(expr, key);
    Ok(())
  }

  /// Marks one resolved call as set-returning and records its output fields.
  pub(crate) fn attach_set_returning(&mut self, expr: ExprId, def: &PluginFuncDef) -> Result<()> {
    if !def.returns_set {
      return Ok(());
    }
    self.plan.mark_set_returning(expr)?;
    if def.out_col_li.is_empty() {
      return Ok(());
    }
    let field_li = def
      .out_col_li
      .iter()
      .map(|col| RecordField {
        name: LocalHipStr::from(String::from(col.name.as_ref())),
        sql_type: to_base_ty(col.ty),
        nullable: true,
      })
      .collect();
    self.register_row_field(expr, field_li)
  }

  /// Marks `aclexplode(...)` as set-returning and registers its four PG19 output fields.
  pub(super) fn attach_aclexplode_record(&mut self, expr: ExprId) -> Result<()> {
    self.plan.mark_set_returning(expr)?;
    let field_li = vec![
      RecordField {
        name: LocalHipStr::from("grantor"),
        sql_type: SqlType::Oid,
        nullable: false,
      },
      RecordField {
        name: LocalHipStr::from("grantee"),
        sql_type: SqlType::Oid,
        nullable: false,
      },
      RecordField {
        name: LocalHipStr::from("privilege_type"),
        sql_type: SqlType::Text,
        nullable: false,
      },
      RecordField {
        name: LocalHipStr::from("is_grantable"),
        sql_type: SqlType::Bool,
        nullable: false,
      },
    ];
    self.register_row_field(expr, field_li)
  }
}
