//! PL/pgSQL compiler for PostgreSQL 19 on top of the shared `sql/vm` routine
//! interpreter.
//!
//! A `CREATE FUNCTION ... LANGUAGE plpgsql` body is parsed once, lowered to an
//! `anydb_sql_vm::RoutineBlock`, and cached per core. Execution then runs that
//! block on `RoutineVm<H, PgDialect>` where `H: RoutineHostSpi`; this crate owns
//! only parsing, lowering and the VM binding. Variable scoping, loop control,
//! exception dispatch and savepoint placement all come from the shared VM.
//!
//! A `BEGIN ... EXCEPTION` block pushes an implicit subtransaction on entry.
//! When it catches an error the VM drops only that block's writes, restores the
//! outer transaction and fills `GET STACKED DIAGNOSTICS`.
//!
//! The host seam stays `!Send`: every session, cached plan and storage handle
//! is owned by one `hio` reactor, so no `Arc`, lock or atomic reaches the
//! routine path.

mod ast;
mod cache;
mod call;
mod compile;
mod error;
mod host;
mod inline;
mod ir;
mod lex;
mod parse;
mod run;
mod value;

pub use ast::{
  BlockAst, ExprAst, ExprKind, FunctionAst, FunctionKind, ParamAst, ParamMode, RaiseLevel,
  RaiseOption, ReturnAst, SqlAst, SqlPiece, Stmt, Volatility,
};
pub use cache::{FnCache, key_for_oid, key_for_source};
pub use call::{CallCfg, CallResult, Record, TriggerCtx};
pub use compile::compile_function;
pub use error::{Error, Result, condition_sqlstate, is_txn_failure, sqlstate_match};
pub use host::{Notice, NoticeLevel, notice_level};
pub use inline::{CallGraph, FnProfile, InlineBlocker, InlineEligibility};
pub use ir::{CompiledFunction, OutCol, ParamDef, RetKind};
pub use parse::{parse_body, parse_do, parse_function};
pub use run::{invoke_async, invoke_do_async, invoke_trigger_async};
pub use value::{format_datum, like};

/// Parses and compiles one `CREATE FUNCTION` / `CREATE PROCEDURE` statement.
pub fn compile_create(src: &str) -> Result<CompiledFunction> {
  let ast = parse_function(src)?;
  compile_function(&ast, src)
}

/// Parses and compiles one anonymous `DO` block.
pub fn compile_do_block(src: &str) -> Result<CompiledFunction> {
  let ast = parse_do(src)?;
  compile_function(&ast, src)
}

/// Parses and compiles a bare PL/pgSQL body.
///
/// This is the form used by the catalog when it stores only the body text.
pub fn compile_body(src: &str) -> Result<CompiledFunction> {
  let ast = parse_body(src)?;
  let header = FunctionAst {
    name: String::new(),
    kind: FunctionKind::Do,
    param_li: Vec::new(),
    ret: ReturnAst::Void,
    lang: String::from("plpgsql"),
    volatility: Volatility::Volatile,
    strict: false,
    security_definer: false,
    set_guc: false,
    body: ast,
    body_src: src.to_owned(),
  };
  compile_function(&header, src)
}
