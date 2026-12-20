//! Iterative drop checks for deeply nested PL/pgSQL AST nodes.

use std::thread;

use anydb_pg_plpgsql::{BlockAst, ExprAst, ExprKind, Stmt, parse_body};

#[test]
fn deep_expr_and_stmt_drop_iteratively_on_small_stack() {
  let seed = parse_body("DECLARE x int := 1; BEGIN NULL; END;").expect("parse seed body");
  let span = seed.decl_li[0]
    .default
    .as_ref()
    .expect("default expression")
    .span;
  let handle = thread::Builder::new()
    .stack_size(512 * 1024)
    .spawn(move || {
      let mut expr = ExprAst {
        kind: ExprKind::Arg(1),
        span,
      };
      for _ in 0..10_000 {
        expr = ExprAst {
          kind: ExprKind::IsNull(Box::new(expr), false),
          span,
        };
      }
      drop(expr);

      let mut block = BlockAst {
        label: None,
        decl_li: Vec::new(),
        stmt_li: vec![Stmt::Null],
        handler_li: Vec::new(),
      };
      for _ in 0..10_000 {
        block = BlockAst {
          label: None,
          decl_li: Vec::new(),
          stmt_li: vec![Stmt::Block(Box::new(block))],
          handler_li: Vec::new(),
        };
      }
      drop(Stmt::Block(Box::new(block)));
    })
    .expect("spawn small stack thread");
  handle.join().expect("iterative drop must not overflow");
}
