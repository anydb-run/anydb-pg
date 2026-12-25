//! ParsedType root encapsulation and error-path tests (r17p14).

use anydb_base::SqlType;
use anydb_pg_parser::{ErrorKind, Node, ParseOpt, parse_type, parse_type_with};

fn name_parts(src: &str) -> (Vec<String>, u16, usize, Option<SqlType>) {
  let parsed = parse_type(src).expect("valid type");
  let ty = parsed.type_name();
  let part_li = parsed
    .arena()
    .list_slice(ty.name)
    .iter()
    .map(|&id| match parsed.arena().node(id) {
      Node::Ident(ident) => ident.as_str().to_owned(),
      other => panic!("expected ident part, got {other:?}"),
    })
    .collect();
  (part_li, ty.array_dim, ty.typmod_li.len(), ty.builtin)
}

#[test]
fn parsed_type_preserves_ordinary_qualified_array_and_typmod() {
  assert_eq!(
    name_parts("int4"),
    (vec!["int4".to_owned()], 0, 0, Some(SqlType::Int4))
  );
  assert_eq!(
    name_parts("pg_catalog.int8"),
    (vec!["pg_catalog".to_owned(), "int8".to_owned()], 0, 0, None)
  );
  assert_eq!(
    name_parts("text[][]"),
    (vec!["text".to_owned()], 2, 0, Some(SqlType::Text))
  );
  assert_eq!(
    name_parts("numeric(10, 2)"),
    (vec!["numeric".to_owned()], 0, 2, Some(SqlType::Numeric))
  );
  assert_eq!(
    name_parts("varchar(32)[]"),
    (vec!["varchar".to_owned()], 1, 1, Some(SqlType::Varchar))
  );
}

#[test]
fn parsed_type_rejects_trailing_and_deep_nesting_then_recovers() {
  let err = parse_type("int4 extra").expect_err("expected trailing token Syntax error");
  assert_eq!(err.kind, ErrorKind::Syntax);
  let err = parse_type("varchar(10),").expect_err("expected trailing comma Syntax error");
  assert_eq!(err.kind, ErrorKind::Syntax);
  let deep = format!("numeric({})", "(".repeat(64) + "1" + &")".repeat(64));
  let opt = ParseOpt { max_depth: 8 };
  let err = parse_type_with(&deep, opt).expect_err("expected depth Limit error");
  assert_eq!(err.kind, ErrorKind::Limit);
  assert_eq!(
    name_parts("bigint"),
    (vec!["bigint".to_owned()], 0, 0, Some(SqlType::Int8))
  );
}
