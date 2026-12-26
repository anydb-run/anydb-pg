//! Lexical edge cases from PostgreSQL `scan.l`.

mod common;

use anydb_pg_parser::{ErrorKind, KeywordCategory, Lexer, NumKind, StrKind, Tag, Token, TokenKind};

fn lex(src: &str) -> Vec<Token<'_>> {
  let mut lexer = Lexer::new(src);
  let mut token_li = Vec::new();
  loop {
    let token = lexer.next_token().expect("lexer error");
    let end = matches!(token.kind, TokenKind::Eof);
    token_li.push(token);
    if end {
      return token_li;
    }
  }
}

#[test]
fn keywords_and_identifiers_fold_ascii() {
  let token_li = lex("SeLeCt AbC \"AbC\"");
  assert!(matches!(
    &token_li[0].kind,
    TokenKind::Keyword {
      text: "select",
      info
    } if info.category == KeywordCategory::Reserved
  ));
  let TokenKind::Ident { name, quoted } = &token_li[1].kind else {
    panic!("expected folded identifier");
  };
  assert_eq!(name.as_str(), "abc");
  assert!(!quoted);
  let TokenKind::Ident { name, quoted } = &token_li[2].kind else {
    panic!("expected quoted identifier");
  };
  assert_eq!(name.as_str(), "AbC");
  assert!(quoted);
}

#[test]
fn numeric_forms_and_separators() {
  let token_li = lex("0xFF_FF 1_000_000 0o7_7 0b1010 1.5e-3 .5 1..2");
  assert!(matches!(
    &token_li[0].kind,
    TokenKind::Number {
      text: "0xFF_FF",
      kind: NumKind::Hex
    }
  ));
  assert!(matches!(
    &token_li[1].kind,
    TokenKind::Number {
      text: "1_000_000",
      kind: NumKind::Int
    }
  ));
  assert!(matches!(
    &token_li[2].kind,
    TokenKind::Number {
      kind: NumKind::Oct,
      ..
    }
  ));
  assert!(matches!(
    &token_li[3].kind,
    TokenKind::Number {
      kind: NumKind::Bin,
      ..
    }
  ));
  assert!(matches!(
    &token_li[4].kind,
    TokenKind::Number {
      kind: NumKind::Float,
      ..
    }
  ));
  assert!(matches!(
    &token_li[5].kind,
    TokenKind::Number {
      kind: NumKind::Float,
      ..
    }
  ));
  assert!(matches!(
    token_li[6].kind,
    TokenKind::Number { text: "1", .. }
  ));
  assert!(matches!(token_li[7].kind, TokenKind::DotDot));
  assert!(matches!(
    token_li[8].kind,
    TokenKind::Number { text: "2", .. }
  ));
}

#[test]
fn strings_and_escapes() {
  let token_li = lex(r#"'it''s' E'a\nb' $$raw $x$ text$$ $tag$body$tag$ U&'\0041'"#);
  assert!(matches!(
    &token_li[0].kind,
    TokenKind::String {
      value,
      kind: StrKind::Standard
    } if value.as_str() == "it's"
  ));
  assert!(matches!(
    &token_li[1].kind,
    TokenKind::String {
      value,
      kind: StrKind::Escape
    } if value.as_str() == "a\nb"
  ));
  assert!(matches!(
    &token_li[2].kind,
    TokenKind::String { value, .. } if value.as_str() == "raw $x$ text"
  ));
  assert!(matches!(
    &token_li[3].kind,
    TokenKind::String { value, .. } if value.as_str() == "body"
  ));
  assert!(matches!(
    &token_li[4].kind,
    TokenKind::String {
      value,
      kind: StrKind::Unicode
    } if value.as_str() == "A"
  ));
}

#[test]
fn named_parameters_avoid_casts_and_slices() {
  let token_li = lex(":name :: u64 a[lo:hi] :2");
  let tag_li: Vec<Tag> = token_li.iter().map(|token| token.tag()).collect();
  assert_eq!(
    tag_li,
    [
      Tag::NamedParam,
      Tag::Typecast,
      Tag::Ident,
      Tag::Ident,
      Tag::LBracket,
      Tag::Ident,
      Tag::Colon,
      Tag::Ident,
      Tag::RBracket,
      Tag::Colon,
      Tag::Number,
      Tag::Eof,
    ]
  );
  assert!(matches!(&token_li[0].kind, TokenKind::NamedParam(name) if name.as_str() == "name"));
}

#[test]
fn quoted_named_parameters_strip_the_delimiter() {
  let token_li = lex(r#":'name' :"other""#);
  assert!(matches!(&token_li[0].kind, TokenKind::NamedParam(name) if name.as_str() == "name"));
  assert!(matches!(&token_li[1].kind, TokenKind::NamedParam(name) if name.as_str() == "other"));
}

#[test]
fn comments_nest_and_operators_stop_before_them() {
  let token_li = lex("a /* x /* y */ z */ +-- rest\nb +/*c*/d");
  let tag_li: Vec<Tag> = token_li.iter().map(|token| token.tag()).collect();
  assert_eq!(
    tag_li,
    [
      Tag::Ident,
      Tag::Plus,
      Tag::Ident,
      Tag::Plus,
      Tag::Ident,
      Tag::Eof
    ]
  );
}

#[test]
fn unterminated_tokens_report_positions() {
  let error = {
    let mut lexer = Lexer::new("SELECT 'x");
    lexer.next_token().unwrap();
    lexer.next_token().unwrap_err()
  };
  assert_eq!(error.kind, ErrorKind::Unterminated);
  assert_eq!((error.line, error.column), (1, 8));
  assert!(error.message.contains("unterminated quoted string"));

  let error = {
    let mut lexer = Lexer::new("SELECT 1 /*");
    lexer.next_token().unwrap();
    lexer.next_token().unwrap();
    lexer.next_token().unwrap_err()
  };
  assert_eq!(error.kind, ErrorKind::Unterminated);
  assert_eq!((error.line, error.column), (1, 10));
  assert!(error.message.contains("unterminated /* comment"));
}

#[test]
fn unicode_escapes_and_large_parameters() {
  let token_li = lex(r#"E'\uD83D\uDE00' U&'a\\b'"#);
  assert!(matches!(
    &token_li[0].kind,
    TokenKind::String { value, .. } if value.as_str() == "\u{1f600}"
  ));
  assert!(matches!(
    &token_li[1].kind,
    TokenKind::String { value, .. } if value.as_str() == "a\\b"
  ));

  let error = Lexer::new("$4294967296").next_token().unwrap_err();
  assert!(error.message.contains("parameter number too large"));
}

#[test]
fn numeric_junk_is_rejected() {
  for (src, message) in [
    ("1abc", "trailing junk after numeric literal"),
    ("0x", "invalid hexadecimal integer"),
    ("$1a", "trailing junk after parameter"),
  ] {
    let error = Lexer::new(src).next_token().unwrap_err();
    assert_eq!(error.kind, ErrorKind::BadNumber);
    assert!(error.message.contains(message), "{}", error.message);
  }
}

#[test]
fn for_is_a_keyword_inside_substring() {
  let token_li = lex("substring('a' for 3)");
  assert!(token_li.iter().any(|token| matches!(
    &token.kind,
    TokenKind::Keyword { text: "for", info } if info.category == KeywordCategory::Reserved
  )));
}

#[test]
fn ar102_04_unicode_nul_numeric_underscores_and_linear_scans() {
  for bad_escape in [
    r#"U&'\0000'"#,
    r#"U&"\0000""#,
    r#"U&'\+000000'"#,
    r#"U&'\D800'"#,
    r#"U&'\D83D\0041'"#,
    r#"E'\uD800'"#,
  ] {
    let err = Lexer::new(bad_escape).next_token();
    assert!(
      matches!(err, Err(e) if e.kind == ErrorKind::BadEscape && e.sqlstate() == "22025"),
      "input={bad_escape}"
    );
  }

  for bad_num in [
    "1._2", "0x_1", "0o_1", "0b_1", "1_", "1__2", "0x1__2", "1.5e_1",
  ] {
    let err = Lexer::new(bad_num).next_token();
    assert!(
      matches!(err, Err(e) if e.kind == ErrorKind::BadNumber && e.sqlstate() == "42601"),
      "input={bad_num}"
    );
  }

  let mut many = "E'abc' ".repeat(10_000);
  many.push_str(r"E'x\ny'");
  let token_li = lex(&many);
  assert_eq!(token_li.len(), 10_002);
  assert!(matches!(
    &token_li[10_000].kind,
    TokenKind::String { value, kind: StrKind::Escape } if value.as_str() == "x\ny"
  ));

  let tag = format!("${}$", "a".repeat(200));
  let near_miss = format!("${}b", "a".repeat(199));
  let body = near_miss.repeat(200);
  let dollar_sql = format!("{tag}{body}{tag}");
  let d_tokens = lex(&dollar_sql);
  assert!(matches!(
    &d_tokens[0].kind,
    TokenKind::String { value, .. } if value.as_str() == body
  ));
}
