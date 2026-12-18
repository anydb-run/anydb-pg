//! `DO` block expression spans stay relative to the body text.

use anydb_pg_plpgsql::{Stmt, parse_do};

#[test]
fn if_condition_span_slices_the_body() {
  let src = "DO $body$\nBEGIN\n  -- a comment\n  IF (SELECT true) THEN\n    NULL;\n  END IF;\nEND;\n$body$ LANGUAGE 'plpgsql';";
  let func = parse_do(src).expect("parse DO");
  let Stmt::If { branch_li, .. } = &func.body.stmt_li[0] else {
    panic!("expected IF");
  };
  let (cond, _) = &branch_li[0];
  let text = cond.span.slice(func.body_src.as_str());
  assert_eq!(text.trim(), "(SELECT true)", "body_src={:?}", func.body_src);
}
