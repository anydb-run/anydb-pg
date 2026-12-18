//! Declaration lowering with staged initializers.
//!
//! PostgreSQL runs every `DECLARE` initializer before it starts the block's
//! exception subtransaction, so an initializer error must bypass the block's
//! own handlers. Host-evaluated initializers need statements, which live in a
//! block body, so they are emitted in an outer handler-free block. Each staged
//! declaration opens a nested layer, which keeps the declaration order and the
//! visibility of earlier variables intact.

use anydb_base::OwnedDatum;
use anydb_sql_vm::{DeclareStmt, RoutineExpr, RoutineStmt, VarKind};
use hipstr::LocalHipStr;

use super::{
  Compiler, assign,
  scope::{Ty, vm_name},
};
use crate::{
  ast::{AliasAst, DeclAst},
  error::{Error, Result},
};

/// One handler-free nesting level used while a block declares variables.
#[derive(Default)]
pub(super) struct BlockLayer {
  /// Declarations executed before this layer's body.
  pub(super) decl_li: Vec<DeclareStmt>,
  /// Staged initializer statements followed by the next nested layer.
  pub(super) body_li: Vec<RoutineStmt>,
}

impl Compiler {
  /// Lowers one declaration, staging its initializer when it needs statements.
  pub(super) fn lower_decl(
    &mut self,
    decl: &DeclAst,
    layer_li: &mut Vec<BlockLayer>,
  ) -> Result<()> {
    if let Some(alias) = &decl.alias {
      let (var, ty) = match alias {
        AliasAst::Param(index) => {
          let index = u16::try_from(*index).unwrap_or(u16::MAX);
          (self.param_var(index), self.param_ty(index))
        }
        AliasAst::Var(name) => match self.lookup(name) {
          Some(bind) => (bind.vm_name.clone(), bind.ty),
          None => return Err(Error::UndefinedVar(name.clone())),
        },
      };
      let constant = match alias {
        AliasAst::Param(_) => false,
        AliasAst::Var(name) => self.lookup(name).is_some_and(|bind| bind.constant),
      };
      return self.bind(&decl.name, var, ty, constant);
    }
    if decl.constant && decl.default.is_none() {
      return Err(Error::raise(
        "42601",
        format!("variable \"{}\" must have an initial value", decl.name),
      ));
    }
    let var = vm_name(&decl.name);
    let ty = Ty::from_type_name(&decl.type_name);
    if ty == Ty::Record {
      self.lower_record_decl(decl, var, layer_li)
    } else {
      self.lower_scalar_decl(decl, var, ty, layer_li)
    }
  }

  /// Lowers a record declaration; the VM cannot seed a record through `DeclareStmt`.
  fn lower_record_decl(
    &mut self,
    decl: &DeclAst,
    var: LocalHipStr<'static>,
    layer_li: &mut Vec<BlockLayer>,
  ) -> Result<()> {
    let field_li = self.record_decl_field_li(&decl.name);
    let flag = {
      let layer = layer_li
        .last_mut()
        .ok_or(Error::Internal("missing block layer"))?;
      layer.decl_li.push(DeclareStmt {
        name: var.clone(),
        kind: VarKind::Record { field_li },
        value: None,
        // A constant record is initialized by the assignment below, which the
        // VM only allows for a mutable declaration. The compiler still records
        // the constant binding and rejects later user assignments.
        constant: false,
        not_null: decl.not_null,
      });
      self.fresh_flag(&mut layer.decl_li, false)
    };
    self.set_record_flag(var.as_str().to_owned(), flag)?;
    self.bind(&decl.name, var.clone(), Ty::Record, decl.constant)?;
    let Some(default) = &decl.default else {
      return Ok(());
    };
    let mut init_body = Vec::new();
    let mut init_temp_li = Vec::new();
    let value = self.lower_expr(default, &mut init_body, &mut init_temp_li)?;
    {
      let layer = layer_li
        .last_mut()
        .ok_or(Error::Internal("missing block layer"))?;
      layer.decl_li.extend(init_temp_li);
      layer.body_li.extend(init_body);
      // An explicit `NULL` leaves the record in its all-null declared shape.
      if !matches!(value, RoutineExpr::Constant(OwnedDatum::Null)) {
        assign(&mut layer.body_li, &var, value);
      }
    }
    // Later declarations must run after this record's default.
    layer_li.push(BlockLayer::default());
    Ok(())
  }

  /// Lowers a scalar or array declaration.
  fn lower_scalar_decl(
    &mut self,
    decl: &DeclAst,
    var: LocalHipStr<'static>,
    ty: Ty,
    layer_li: &mut Vec<BlockLayer>,
  ) -> Result<()> {
    let mut init_body = Vec::new();
    let mut init_temp_li = Vec::new();
    let mut value = None;
    if let Some(default) = &decl.default {
      value = Some(self.lower_expr(default, &mut init_body, &mut init_temp_li)?);
    }
    self.bind(&decl.name, var.clone(), ty, decl.constant)?;
    let declare = DeclareStmt {
      name: var,
      kind: VarKind::Scalar,
      value,
      constant: decl.constant,
      not_null: decl.not_null,
    };
    if init_body.is_empty() {
      let layer = layer_li
        .last_mut()
        .ok_or(Error::Internal("missing block layer"))?;
      layer.decl_li.extend(init_temp_li);
      layer.decl_li.push(declare);
      return Ok(());
    }
    {
      let layer = layer_li
        .last_mut()
        .ok_or(Error::Internal("missing block layer"))?;
      layer.decl_li.extend(init_temp_li);
      layer.body_li.extend(init_body);
    }
    // The staged value is read when the next layer is entered, so the
    // declaration keeps its constant and `NOT NULL` checks.
    layer_li.push(BlockLayer::default());
    let layer = layer_li
      .last_mut()
      .ok_or(Error::Internal("missing block layer"))?;
    layer.decl_li.push(declare);
    Ok(())
  }
}
