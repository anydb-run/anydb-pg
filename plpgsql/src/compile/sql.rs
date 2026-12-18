//! Embedded SQL rendering and variable substitution.

use anydb_sql_vm::{DeclareStmt, RoutineExpr, RoutineStmt};
use hipstr::LocalHipStr;

use super::{Compiler, append_sql, scope::Ty};
use crate::{
  ast::{SqlAst, SqlPiece},
  error::{Error, Result},
};

impl Compiler {
  /// Renders one embedded SQL fragment with `$n` placeholders.
  pub(super) fn sql_spec(
    &mut self,
    sql: &SqlAst,
    body: &mut Vec<RoutineStmt>,
    temp_li: &mut Vec<DeclareStmt>,
  ) -> Result<(LocalHipStr<'static>, Vec<RoutineExpr>)> {
    let mut text = String::new();
    let mut param_li = Vec::new();
    for piece in &sql.piece_li {
      match piece {
        SqlPiece::Raw(raw) => append_sql(&mut text, raw),
        SqlPiece::Var {
          text: raw,
          name,
          field,
        } => {
          let expr = self.sql_param(name, field.as_deref(), body, temp_li)?;
          let Some(expr) = expr else {
            append_sql(&mut text, raw);
            continue;
          };
          let number = param_li.len() + 1;
          if !text.is_empty() {
            text.push(' ');
          }
          let mut placeholder = format!("${number}");
          let cast = trigger_sql_cast(name);
          if !cast.is_empty() {
            placeholder.push_str(cast);
            if cast.ends_with("[]") {
              placeholder = format!("({placeholder})");
            }
          }
          text.push_str(&placeholder);
          param_li.push(expr);
        }
      }
    }
    Ok((LocalHipStr::from(text), param_li))
  }

  fn sql_param(
    &mut self,
    name: &str,
    field: Option<&str>,
    body: &mut Vec<RoutineStmt>,
    temp_li: &mut Vec<DeclareStmt>,
  ) -> Result<Option<RoutineExpr>> {
    if let Some(index) = name.strip_prefix('$') {
      let Ok(index) = index.parse::<u32>() else {
        return Ok(None);
      };
      if field.is_some() {
        return Err(Error::Unsupported("field access on a positional parameter"));
      }
      let var = self.param_var(u16::try_from(index).unwrap_or(u16::MAX));
      return Ok(Some(RoutineExpr::Variable(var)));
    }
    let Some(bind) = self.lookup(name) else {
      return Ok(None);
    };
    let vm_name = bind.vm_name.clone();
    let ty = bind.ty;
    match (ty, field) {
      (Ty::Record, Some(field)) => Ok(Some(self.record_field_expr(vm_name, field, body, temp_li)?)),
      (Ty::Record, None) => Err(Error::Unsupported(
        "a whole record cannot be passed as an SQL parameter",
      )),
      (Ty::Array, Some(_)) => Err(Error::TypeMismatch(format!(
        "\"{name}\" is not a record variable"
      ))),
      (Ty::Array, None) => Ok(Some(RoutineExpr::Variable(vm_name))),
      (_, Some(_)) => Err(Error::TypeMismatch(format!(
        "\"{name}\" is not a record variable"
      ))),
      (_, None) => Ok(Some(RoutineExpr::Variable(vm_name))),
    }
  }
}

/// SQL type suffix keeping `TG_*` placeholders typed for the binder.
fn trigger_sql_cast(name: &str) -> &'static str {
  let lower = name.to_ascii_lowercase();
  match lower.as_str() {
    "tg_nargs" => "::int4",
    "tg_relid" => "::oid",
    "tg_argv" => "::text[]",
    "tg_name" | "tg_when" | "tg_level" | "tg_op" | "tg_table_name" | "tg_table_schema" => "::text",
    _ => "",
  }
}
