//! Lowering of the `information_schema` helper functions into plain IR.
//!
//! PostgreSQL defines `_pg_truetypid`, `_pg_truetypmod` and
//! `_pg_char_max_length` as SQL-callable helpers over composite catalog rows.
//! The binder lowers them to the equivalent `CASE` expressions over the named
//! columns, so the generic executor needs no composite-row arithmetic.

use anydb_base::SqlType;
use anydb_expr::{BinaryOp, CastContext, ExprId, ExprNode};
use anydb_pg_parser::{AstArena, Expr, ExprAstId, Node, NodeId, NodeList};
use anydb_plan::{Error, Result, catalog::CatalogView, ir::ExprTy};

use super::super::Binder;

impl<C: CatalogView> Binder<'_, C> {
  /// Lowers one `information_schema` helper, or reports that this name is not
  /// one of the helpers handled here.
  pub(super) fn bind_information_schema_func(
    &mut self,
    arena: &AstArena<'_>,
    name: &str,
    arg_li: NodeList,
  ) -> Option<Result<ExprId>> {
    match name {
      "_pg_char_max_length" => Some(self.bind_char_max_length(arena, arg_li)),
      "_pg_truetypid" => Some(self.bind_truetype(arena, arg_li, true)),
      "_pg_truetypmod" => Some(self.bind_truetype(arena, arg_li, false)),
      _ => None,
    }
  }

  /// `_pg_truetypid(a, t)` and `_pg_truetypmod(a, t)` over whole-row values.
  fn bind_truetype(
    &mut self,
    arena: &AstArena<'_>,
    arg_li: NodeList,
    type_id: bool,
  ) -> Result<ExprId> {
    let node_li = arena.list_slice(arg_li);
    let [att_id, typ_id] = node_li else {
      return Err(Error::UndefinedFunction(Box::new(
        anydb_plan::UndefinedFunctionError {
          name: if type_id {
            "information_schema._pg_truetypid"
          } else {
            "information_schema._pg_truetypmod"
          }
          .into(),
          arg_li: self.arg_name_li(arena, arg_li).into(),
        },
      )));
    };
    let att = self.node_expr(arena, *att_id)?;
    let typ = self.node_expr(arena, *typ_id)?;
    let atttypid = self.whole_row_field(arena, att, "atttypid")?;
    let atttypmod = self.whole_row_field(arena, att, "atttypmod")?;
    let typtype = self.whole_row_field(arena, typ, "typtype")?;
    let typtype = self.cast_expr(typtype, SqlType::Text, CastContext::Implicit)?;
    let typtype = self.text_const_cmp(typtype, "d")?;
    if type_id {
      let typbasetype = self.whole_row_field(arena, typ, "typbasetype")?;
      self.make_case(typtype, typbasetype, atttypid, SqlType::Oid)
    } else {
      let typtypmod = self.whole_row_field(arena, typ, "typtypmod")?;
      self.make_case(typtype, typtypmod, atttypmod, SqlType::Int4)
    }
  }

  /// `_pg_char_max_length(typid, typmod)` for `bpchar` and `varchar`.
  fn bind_char_max_length(&mut self, arena: &AstArena<'_>, arg_li: NodeList) -> Result<ExprId> {
    let node_li = arena.list_slice(arg_li);
    let [typid_id, typmod_id] = node_li else {
      return Err(Error::UndefinedFunction(Box::new(
        anydb_plan::UndefinedFunctionError {
          name: String::from("information_schema._pg_char_max_length").into(),
          arg_li: self.arg_name_li(arena, arg_li).into(),
        },
      )));
    };
    let typid = self.bind_arg_expr(arena, *typid_id)?;
    let typid = self.cast_expr(typid, SqlType::Oid, CastContext::Implicit)?;
    let typmod = self.bind_arg_expr(arena, *typmod_id)?;
    let typmod = self.cast_expr(typmod, SqlType::Int4, CastContext::Implicit)?;
    let bpchar = self.oid_cmp(typid, 1042)?;
    let varchar = self.oid_cmp(typid, 1043)?;
    let is_char = self.make_logic(ExprNode::Or(bpchar, varchar))?;
    let min_mod = self.make_expr(
      ExprNode::Int4(4),
      ExprTy {
        sql_type: SqlType::Int4,
        nullable: false,
      },
    )?;
    let has_mod = self.make_binary(BinaryOp::Ge, typmod, min_mod, SqlType::Bool)?;
    let cond = self.make_logic(ExprNode::And(is_char, has_mod))?;
    let offset = self.make_expr(
      ExprNode::Int4(4),
      ExprTy {
        sql_type: SqlType::Int4,
        nullable: false,
      },
    )?;
    let length = self.make_binary(BinaryOp::Sub, typmod, offset, SqlType::Int4)?;
    let missing = self.null_expr(SqlType::Int4)?;
    self.make_case(cond, length, missing, SqlType::Int4)
  }

  /// Binds one argument node that must be an expression.
  fn bind_arg_expr(&mut self, arena: &AstArena<'_>, id: NodeId) -> Result<ExprId> {
    match arena.node(id) {
      Node::Expr(_) => self.bind_expr(arena, ExprAstId(id.0)),
      _ => Err(Error::Unsupported("catalog helper argument")),
    }
  }

  /// Reads one argument node as an expression tree without binding it.
  fn node_expr(&self, arena: &AstArena<'_>, id: NodeId) -> Result<ExprAstId> {
    match arena.node(id) {
      Node::Expr(_) => Ok(ExprAstId(id.0)),
      _ => Err(Error::Unsupported("catalog helper argument")),
    }
  }

  /// Builds one `AND` or `OR` node with a boolean result.
  fn make_logic(&mut self, node: ExprNode) -> Result<ExprId> {
    self.make_expr(
      node,
      ExprTy {
        sql_type: SqlType::Bool,
        nullable: false,
      },
    )
  }

  /// Alias of an `alias.*` whole-row reference, if the node is one.
  fn star_alias<'a>(&self, arena: &'a AstArena<'_>, expr: ExprAstId) -> Option<&'a str> {
    let Expr::ColumnRef { field_li, .. } = arena.expr(expr) else {
      return None;
    };
    let node_li = arena.list_slice(*field_li);
    let [ident, star] = node_li else {
      return None;
    };
    if !matches!(arena.node(*star), Node::Star(_)) {
      return None;
    }
    match arena.node(*ident) {
      Node::Ident(name) => Some(name.as_str()),
      _ => None,
    }
  }

  /// Binds one named column of an `alias.*` whole-row reference.
  fn whole_row_field(
    &mut self,
    arena: &AstArena<'_>,
    expr: ExprAstId,
    field: &str,
  ) -> Result<ExprId> {
    let alias = self
      .star_alias(arena, expr)
      .ok_or(Error::Unsupported("catalog helper whole-row argument"))?;
    let col_li = self.expand_star(Some(alias))?;
    let col = col_li
      .into_iter()
      .find(|col| col.name.as_str() == field)
      .ok_or(Error::Unsupported("catalog helper column"))?;
    self.make_expr(
      ExprNode::Column(col.slot),
      ExprTy {
        sql_type: col.sql_type,
        nullable: col.nullable,
      },
    )
  }

  /// Builds `left = 'text'`.
  fn text_const_cmp(&mut self, left: ExprId, text: &'static str) -> Result<ExprId> {
    let right = self.make_expr(
      ExprNode::Text(text),
      ExprTy {
        sql_type: SqlType::Text,
        nullable: false,
      },
    )?;
    self.make_binary(BinaryOp::Eq, left, right, SqlType::Bool)
  }

  /// Builds `left = oid`.
  fn oid_cmp(&mut self, left: ExprId, oid: i32) -> Result<ExprId> {
    let raw = self.make_expr(
      ExprNode::Int4(oid),
      ExprTy {
        sql_type: SqlType::Int4,
        nullable: false,
      },
    )?;
    let right = self.make_expr(
      ExprNode::Cast {
        arg: raw,
        to: SqlType::Oid,
        type_mod: -1,
      },
      ExprTy {
        sql_type: SqlType::Oid,
        nullable: false,
      },
    )?;
    self.make_binary(BinaryOp::Eq, left, right, SqlType::Bool)
  }

  /// Builds one binary node with a non-null result type.
  fn make_binary(
    &mut self,
    op: BinaryOp,
    left: ExprId,
    right: ExprId,
    sql_type: SqlType,
  ) -> Result<ExprId> {
    self.make_expr(
      ExprNode::Binary { op, left, right },
      ExprTy {
        sql_type,
        nullable: false,
      },
    )
  }

  /// Builds `CASE WHEN cond THEN then_expr ELSE else_expr END`.
  fn make_case(
    &mut self,
    cond: ExprId,
    then_expr: ExprId,
    else_expr: ExprId,
    sql_type: SqlType,
  ) -> Result<ExprId> {
    let start = self.plan.expr_arg_li.len();
    self.plan.expr_arg_li.push(cond);
    self.plan.expr_arg_li.push(then_expr);
    let when_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
    self.make_expr(
      ExprNode::Case {
        when_li,
        default: else_expr,
      },
      ExprTy {
        sql_type,
        nullable: true,
      },
    )
  }

  /// Builds one typed `NULL` literal.
  fn null_expr(&mut self, sql_type: SqlType) -> Result<ExprId> {
    self.make_expr(
      ExprNode::Null,
      ExprTy {
        sql_type,
        nullable: true,
      },
    )
  }
}
