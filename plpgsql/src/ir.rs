//! Compiled metadata handed to the shared procedural VM.
//!
//! The executable body itself is a [`RoutineBlock`] produced by the lowering
//! compiler. This module only carries the declared interface, result shape and
//! trigger plumbing that the caller needs before and after a VM run.

use anydb_sql_vm::RoutineBlock;
use hipstr::LocalHipStr;

use crate::ast::{FunctionKind, ParamMode, Volatility};

/// Hard cap on compiler recursion; matches the parser and the shared VM.
pub const MAX_RECURSION_DEPTH: u16 = 256;

/// One compiled parameter.
#[derive(Debug, Clone)]
pub struct ParamDef {
  /// Declared name, or `None` for an unnamed positional parameter.
  pub name: Option<String>,
  /// Name of the variable the lowering compiler binds in the VM root scope.
  pub var: LocalHipStr<'static>,
  /// Passing mode.
  pub mode: ParamMode,
  /// Declared type text.
  pub type_name: String,
  /// Whether a caller may omit the argument because a default exists.
  pub has_default: bool,
}

/// Declared result shape.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetKind {
  /// No value.
  Void,
  /// One scalar.
  Scalar,
  /// `SETOF scalar`.
  SetOfScalar,
  /// One record built from `OUT` parameters.
  Record,
  /// `RETURNS TABLE`.
  Table,
  /// `RETURNS trigger` row or statement trigger.
  Trigger,
}

/// One `OUT` / `INOUT` / `RETURNS TABLE` result column.
#[derive(Debug, Clone)]
pub struct OutCol {
  /// Column name.
  pub name: String,
  /// Root-scope variable holding the value.
  pub var: LocalHipStr<'static>,
}

/// One compiled routine lowered to the shared procedural VM.
#[derive(Debug, Clone)]
pub struct CompiledFunction {
  /// Schema-qualified name.
  pub name: String,
  /// Declaration kind.
  pub kind: FunctionKind,
  /// Volatility.
  pub volatility: Volatility,
  /// `STRICT`.
  pub strict: bool,
  /// `SECURITY DEFINER`.
  pub security_definer: bool,
  /// Function-level `SET`.
  pub set_guc: bool,
  /// Parameters in declaration order.
  pub param_li: Vec<ParamDef>,
  /// Result shape.
  pub ret: RetKind,
  /// Result columns.
  pub out_col_li: Vec<OutCol>,
  /// Entry block executed by the shared VM.
  pub block: RoutineBlock,
  /// Original `CREATE` text.
  pub source: String,
  /// Original body text.
  pub body_src: String,
}

impl CompiledFunction {
  /// Number of input parameters, including `VARIADIC`.
  pub fn input_cnt(&self) -> usize {
    self
      .param_li
      .iter()
      .filter(|param| param.mode.is_input())
      .count()
  }

  /// Number of required input parameters before defaults apply.
  pub fn required_cnt(&self) -> usize {
    self
      .param_li
      .iter()
      .filter(|param| param.mode.is_input() && !param.has_default)
      .count()
  }

  /// Whether the function is a set-returning form.
  pub fn is_set(&self) -> bool {
    matches!(self.ret, RetKind::SetOfScalar | RetKind::Table)
  }
}
