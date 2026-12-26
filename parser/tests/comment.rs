//! Comment stripping shared by the wire front end and the executors.

use std::{borrow::Cow, error::Error};

use anydb_pg_parser::{ErrorKind, Lexer, TokenKind, strip_sql_comments};

#[test]
fn without_comments_borrows_the_input() {
  let sql = "SELECT 1";
  assert!(matches!(strip_sql_comments(sql), Cow::Borrowed(_)));
}

#[test]
fn line_and_nested_block_comments_are_removed() {
  assert_eq!(strip_sql_comments("a -- x\nb").as_ref(), "a \nb");
  assert_eq!(
    strip_sql_comments("a /* x /* y */ z */ b").as_ref(),
    "a   b"
  );
}

#[test]
fn quoted_and_dollar_bodies_are_preserved() {
  assert_eq!(strip_sql_comments("a '-- x' b").as_ref(), "a '-- x' b");
  assert_eq!(
    strip_sql_comments(r#"a "/* x */" b"#).as_ref(),
    r#"a "/* x */" b"#
  );
  assert_eq!(
    strip_sql_comments("$tag$ -- x /* y */ $tag$").as_ref(),
    "$tag$ -- x /* y */ $tag$"
  );
}

#[test]
fn non_ascii_comment_text_is_skipped_safely() {
  assert_eq!(strip_sql_comments("a -- 注释\nb").as_ref(), "a \nb");
  assert_eq!(strip_sql_comments("a /* 注释 */ b").as_ref(), "a   b");
}

#[test]
fn cr_comment_dollar_tag_and_e_prefix_match_pg_sql_lex() -> Result<(), Box<dyn Error>> {
  let cr_sql = "-- comment\rDROP TABLE users;";
  assert_eq!(strip_sql_comments(cr_sql).as_ref(), "\rDROP TABLE users;");
  let mut lexer = Lexer::new(cr_sql);
  let mut words = Vec::new();
  loop {
    let tok = lexer.next_token()?;
    match tok.kind {
      TokenKind::Keyword { text, .. } => words.push(text.to_owned()),
      TokenKind::Ident { name, .. } => words.push(name.as_str().to_owned()),
      TokenKind::Semicolon => words.push(";".to_owned()),
      TokenKind::Eof => break,
      other => return Err(format!("unexpected token: {other:?}").into()),
    }
  }
  assert_eq!(words, ["drop", "table", "users", ";"]);

  assert_eq!(
    strip_sql_comments("$1$ /* comment */ $2$").as_ref(),
    "$1$   $2$"
  );
  let non_ascii_tag = "$ä$ -- c\n SELECT 1; $ä$";
  assert_eq!(strip_sql_comments(non_ascii_tag).as_ref(), non_ascii_tag);

  for sql in [r#"a$e'\''' /* c */"#, r#"äe'\''' /* c */"#] {
    let stripped = strip_sql_comments(sql);
    assert!(
      !stripped.contains("/* c */"),
      "comment leaked in {stripped}"
    );
  }

  for sql in [r#"a$e'\'' /* hidden */"#, r#"äe'\'' /* hidden */"#] {
    assert_eq!(strip_sql_comments(sql).as_ref(), sql);
    let mut lex = Lexer::new(sql);
    let _ = lex.next_token()?;
    assert!(matches!(
      lex.next_token(),
      Err(err) if err.kind == ErrorKind::Unterminated
    ));
  }
  Ok(())
}
