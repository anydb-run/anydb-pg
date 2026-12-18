//! Comment stripping shared by the wire front end and the executors.

use std::borrow::Cow;

use anydb_pg_parser::strip_sql_comments;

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
}
