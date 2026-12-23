//! Literal, system-constant and number binding.

use anydb_base::{SqlDecimal, SqlType};
use anydb_expr::{CastContext, ExprId, ExprNode, FuncId};
use anydb_pg_parser::{AstArena, ExprAstId, Literal, Node, NodeList, NumKind, StrKind};
use anydb_pg_sysview::{ANYDB_SCHEMA, CRON_SCHEMA, is_system_schema};
use anydb_plan::{
  Error, Result,
  catalog::CatalogView,
  ir::{BoundValue, ExprTy, Slot},
};

use super::{Binder, agg::is_any, order_named_arg};
use crate::binder::sys_func::PgSysFunc;

impl<C: CatalogView> Binder<'_, C> {
  pub(super) fn bind_literal(&mut self, lit: &Literal<'_>) -> Result<ExprId> {
    match lit {
      Literal::Bool(value) => self.make_expr(
        ExprNode::Bool(*value),
        ExprTy {
          sql_type: SqlType::Bool,
          nullable: false,
        },
      ),
      Literal::Null => self.make_expr(
        ExprNode::Null,
        ExprTy {
          sql_type: SqlType::Unknown,
          nullable: true,
        },
      ),
      Literal::String { value, kind } => {
        // `B'...'` and `X'...'` literals are bit strings of an exact width, so
        // they keep their `'0'`/`'1'` text form under the `bit` type instead of
        // collapsing into an integer that loses the width.
        if matches!(kind, StrKind::Bit | StrKind::Hex)
          && let Some(bits) = bit_literal_text(value.as_str(), *kind)
        {
          let slot = self.make_slot(Slot::Literal(BoundValue::Text(bits)))?;
          return self.make_expr(
            ExprNode::Param(slot),
            ExprTy {
              sql_type: SqlType::Bit,
              nullable: false,
            },
          );
        }
        let slot = self.make_slot(Slot::Literal(BoundValue::Text(value.as_str().to_owned())))?;
        // An unquoted string literal carries no type of its own; PostgreSQL
        // keeps it `unknown` so the surrounding expression chooses the target
        // type (`COALESCE(jsonb_agg(...), '[]')`, `'...' AT TIME ZONE ...`).
        self.make_expr(
          ExprNode::Param(slot),
          ExprTy {
            sql_type: SqlType::Unknown,
            nullable: false,
          },
        )
      }
      Literal::Number { text, kind } => self.bind_number(text, *kind),
    }
  }

  /// Folds a session-constant niladic function into a plan literal.
  ///
  /// Aggregate and window arguments are evaluated without a system-view host,
  /// so functions such as `pg_backend_pid()` must not survive binding inside
  /// those expressions.
  pub(super) fn bind_sys_niladic_const(&mut self, func: PgSysFunc) -> Result<Option<ExprId>> {
    let text_value = |binder: &mut Self, text: String, ty: SqlType| -> Result<ExprId> {
      let slot = binder.make_slot(Slot::Literal(BoundValue::Text(text)))?;
      binder.make_expr(
        ExprNode::Param(slot),
        ExprTy {
          sql_type: ty,
          nullable: false,
        },
      )
    };
    let expr = match func {
      // `pg_backend_pid()` must resolve the live session PID at runtime, so it
      // deliberately falls through to the system-function call path.
      PgSysFunc::Version => self.make_expr(
        ExprNode::Text("PostgreSQL 19.0 on anydb 0.1"),
        ExprTy {
          sql_type: SqlType::Text,
          nullable: false,
        },
      )?,
      PgSysFunc::CurrentDatabase | PgSysFunc::CurrentCatalog => {
        let text = self.ctx.current_db_name.to_string();
        text_value(self, text, SqlType::Name)?
      }
      PgSysFunc::CurrentUser | PgSysFunc::CurrentRole => {
        let text = self.ctx.user_name.to_string();
        text_value(self, text, SqlType::Name)?
      }
      PgSysFunc::CurrentSchema => {
        let schema = self.ctx.search_path.iter().find_map(|entry| {
          let name = if entry == "$user" || entry == "\"$user\"" {
            let user = self.ctx.user_name.as_str();
            if is_system_schema(user)
              || user.eq_ignore_ascii_case(ANYDB_SCHEMA)
              || user.eq_ignore_ascii_case(CRON_SCHEMA)
            {
              return None;
            }
            user
          } else {
            entry.as_str()
          };
          self
            .catalog
            .schema_by_name(self.ctx.db_id, name)
            .map(|_| name.to_owned())
        });
        let Some(schema) = schema else {
          return Ok(None);
        };
        text_value(self, schema, SqlType::Name)?
      }
      PgSysFunc::PgIsInRecovery
      | PgSysFunc::PgIsWalReplayPaused
      | PgSysFunc::PgIsOtherTempSchema => self.make_expr(
        ExprNode::Bool(false),
        ExprTy {
          sql_type: SqlType::Bool,
          nullable: false,
        },
      )?,
      _ => return Ok(None),
    };
    Ok(Some(expr))
  }

  /// Builds one dialect system-function call as an extension node.
  pub(super) fn make_pg_sys_call(
    &mut self,
    func: PgSysFunc,
    arg_id_li: Vec<ExprId>,
  ) -> Result<ExprId> {
    let signature = func.signature();
    let ret = if func == PgSysFunc::CurrentSchemas {
      // PostgreSQL returns `name[]`; the runtime packs the visible schemas into
      // a real array so subscripts behave like any other array.
      SqlType::AnyArray
    } else if is_any(signature.ret) {
      arg_id_li
        .first()
        .map(|expr| self.ty_of(*expr).sql_type)
        .unwrap_or(SqlType::Text)
    } else {
      signature.ret
    };
    let nullable = arg_id_li.iter().any(|expr| self.ty_of(*expr).nullable);
    let start = self.plan.expr_arg_li.len();
    self.plan.expr_arg_li.extend(arg_id_li);
    let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
    let node = self.make_expr(
      ExprNode::FuncCall {
        id: FuncId::ExtFunc,
        arg_li,
      },
      ExprTy {
        sql_type: ret,
        nullable,
      },
    )?;
    self.plan.set_func_name(node, func.sql_name())?;
    if func == PgSysFunc::AclExplode {
      self.attach_aclexplode_record(node)?;
    }
    Ok(node)
  }

  /// Binds one dialect system function with PostgreSQL coercion rules.
  pub(super) fn bind_pg_sys_func(
    &mut self,
    arena: &AstArena<'_>,
    func: PgSysFunc,
    arg_li: NodeList,
  ) -> Result<ExprId> {
    let signature = func.signature();
    // Resolve `name => value` against the declared parameter names of this
    // overload before binding, so lexical order never decides the slot.
    let name_li = func.arg_name_li(arena.list_slice(arg_li).len());
    let order_li = order_named_arg(arena, arg_li, name_li, func.sql_name())?;
    let mut arg_id_li = Vec::with_capacity(order_li.len());
    let last_supplied = order_li.iter().rposition(Option::is_some);
    for (index, slot) in order_li.into_iter().enumerate() {
      let Some(node_id) = slot else {
        // A trailing parameter the caller omits keeps its overload default; the
        // arity check below still rejects an omission the signature requires.
        if last_supplied.is_none_or(|last| index > last) {
          continue;
        }
        return Err(Error::UndefinedFunction(Box::new(
          anydb_plan::UndefinedFunctionError {
            name: String::from(func.sql_name()).into(),
            arg_li: self.arg_name_li(arena, arg_li).into(),
          },
        )));
      };
      match arena.node(node_id) {
        Node::Expr(_) => arg_id_li.push(self.bind_expr(arena, ExprAstId(node_id.0))?),
        Node::Star(_) => return Err(Error::Unsupported("star as function argument")),
        _ => {}
      }
    }
    let arg_cnt = arg_id_li.len();
    if arg_cnt == 0
      && let Some(expr) = self.bind_sys_niladic_const(func)?
    {
      return Ok(expr);
    }
    let fixed = signature.arg_li.len();
    if (arg_cnt < fixed && !signature.variadic)
      || (arg_cnt > fixed && !signature.variadic)
      || !func.variadic_arg_count_valid(arg_cnt)
    {
      return Err(Error::UndefinedFunction(Box::new(
        anydb_plan::UndefinedFunctionError {
          name: String::from(func.sql_name()).into(),
          arg_li: self.arg_name_li(arena, arg_li).into(),
        },
      )));
    }
    for (index, expr) in arg_id_li.iter_mut().enumerate() {
      if let Some(target) = func.arg_target(index, arg_cnt)
        && !is_any(target)
      {
        *expr = self.cast_expr(*expr, target, CastContext::Implicit)?;
      }
    }
    // `format` renders every argument through its output text form, so a
    // `reg*` value must be resolved to its catalog name before the call.
    if func == PgSysFunc::Format {
      for expr in &mut arg_id_li {
        if matches!(
          self.ty_of(*expr).sql_type,
          SqlType::Regclass
            | SqlType::Regtype
            | SqlType::Regproc
            | SqlType::Regnamespace
            | SqlType::Regrole
            | SqlType::RegclassArray
            | SqlType::RegtypeArray
            | SqlType::RegprocArray
            | SqlType::RegnamespaceArray
            | SqlType::RegroleArray
        ) {
          *expr = self.cast_expr(*expr, SqlType::Text, CastContext::Explicit)?;
        }
      }
    }
    if func == PgSysFunc::AclExplode
      && let Some(arg) = arg_id_li.first_mut()
    {
      let arg_ty = self.ty_of(*arg).sql_type;
      match arg_ty {
        SqlType::AclItemArray | SqlType::Text | SqlType::TextArray | SqlType::AnyArray => {}
        SqlType::Unknown => {
          *arg = self.cast_expr(*arg, SqlType::Text, CastContext::Implicit)?;
        }
        _ => {
          return Err(Error::UndefinedFunction(Box::new(
            anydb_plan::UndefinedFunctionError {
              name: String::from(func.sql_name()).into(),
              arg_li: self.arg_name_li(arena, arg_li).into(),
            },
          )));
        }
      }
    }
    self.make_pg_sys_call(func, arg_id_li)
  }

  pub(super) fn bind_number(&mut self, text: &str, kind: NumKind) -> Result<ExprId> {
    if kind == NumKind::Float {
      let cleaned = text.replace('_', "");
      cleaned
        .parse::<SqlDecimal>()
        .map_err(|_| Error::InvalidParameter("invalid numeric literal"))?;
      let slot = self.make_slot(Slot::Literal(BoundValue::Numeric(cleaned)))?;
      return self.make_expr(
        ExprNode::Param(slot),
        ExprTy {
          sql_type: SqlType::Numeric,
          nullable: false,
        },
      );
    }
    let cleaned = text.replace('_', "");
    let (radix, digits) = match cleaned.get(..2) {
      Some("0x") | Some("0X") => (16, &cleaned[2..]),
      Some("0o") | Some("0O") => (8, &cleaned[2..]),
      Some("0b") | Some("0B") => (2, &cleaned[2..]),
      _ => (10, cleaned.as_str()),
    };
    if let Ok(value) = i128::from_str_radix(digits, radix) {
      if value >= i32::MIN as i128 && value <= i32::MAX as i128 {
        return self.make_expr(
          ExprNode::Int4(value as i32),
          ExprTy {
            sql_type: SqlType::Int4,
            nullable: false,
          },
        );
      }
      if value >= i64::MIN as i128 && value <= i64::MAX as i128 {
        return self.make_expr(
          ExprNode::Int8(value as i64),
          ExprTy {
            sql_type: SqlType::Int8,
            nullable: false,
          },
        );
      }
      return self.make_expr(
        ExprNode::Int128(value.into()),
        ExprTy {
          sql_type: SqlType::Int128,
          nullable: false,
        },
      );
    }
    if let Ok(value) = u128::from_str_radix(digits, radix) {
      return self.make_expr(
        ExprNode::Uint128(value.into()),
        ExprTy {
          sql_type: SqlType::Uint128,
          nullable: false,
        },
      );
    }
    let slot = self.make_slot(Slot::Literal(BoundValue::Numeric(cleaned)))?;
    self.make_expr(
      ExprNode::Param(slot),
      ExprTy {
        sql_type: SqlType::Numeric,
        nullable: false,
      },
    )
  }

  pub(super) fn try_bind_negated_large_int(&mut self, text: &str) -> Result<Option<ExprId>> {
    let cleaned = text.replace('_', "");
    let (radix, digits) = match cleaned.get(..2) {
      Some("0x") | Some("0X") => (16, &cleaned[2..]),
      Some("0o") | Some("0O") => (8, &cleaned[2..]),
      Some("0b") | Some("0B") => (2, &cleaned[2..]),
      _ => (10, cleaned.as_str()),
    };
    if i128::from_str_radix(digits, radix).is_ok() {
      return Ok(None);
    }
    if u128::from_str_radix(digits, radix) == Ok(i128::MIN.unsigned_abs()) {
      return Ok(Some(self.make_expr(
        ExprNode::Int128(i128::MIN.into()),
        ExprTy {
          sql_type: SqlType::Int128,
          nullable: false,
        },
      )?));
    }
    if radix == 10 {
      let neg_text = format!("-{cleaned}");
      let slot = self.make_slot(Slot::Literal(BoundValue::Numeric(neg_text)))?;
      return Ok(Some(self.make_expr(
        ExprNode::Param(slot),
        ExprTy {
          sql_type: SqlType::Numeric,
          nullable: false,
        },
      )?));
    }
    Ok(None)
  }
}

/// Strips the `pg_catalog.` schema qualifier, ignoring its case.
pub(super) fn strip_pg_catalog(name: &str) -> Option<&str> {
  let name = name.trim();
  let prefix = name.as_bytes().get(..11)?;
  prefix
    .eq_ignore_ascii_case(b"pg_catalog.")
    .then(|| &name[11..])
}

/// Parses one bit-string literal into its exact `'0'`/`'1'` text form.
pub(super) fn bit_literal_text(value: &str, kind: StrKind) -> Option<String> {
  match kind {
    StrKind::Bit => {
      if !value.bytes().all(|byte| matches!(byte, b'0' | b'1')) {
        return None;
      }
      Some(String::from(value))
    }
    StrKind::Hex => {
      let mut out = String::with_capacity(value.len().saturating_mul(4));
      for ch in value.chars() {
        let digit = ch.to_digit(16)?;
        for shift in (0..4).rev() {
          out.push(if (digit >> shift) & 1 == 1 { '1' } else { '0' });
        }
      }
      Some(out)
    }
    _ => None,
  }
}

pub(super) fn niladic_sys_func(name: &str) -> Option<FuncId> {
  match name.to_ascii_lowercase().as_str() {
    "current_date" => Some(FuncId::CurrentDate),
    "current_time" => Some(FuncId::CurrentTime),
    "current_timestamp" => Some(FuncId::CurrentTimestamp),
    "localtime" => Some(FuncId::LocalTime),
    "localtimestamp" => Some(FuncId::LocalTimestamp),
    _ => None,
  }
}
