//! Scalar value helpers shared by the parser, compiler and host adapter.
//!
//! Operator evaluation itself lives in the shared `sql/vm`; this module keeps
//! the operator spellings the AST records and the text formatting the host
//! adapter still needs for `LIKE` and notice arguments.

use anydb_base::{OwnedDatum, write_date, write_time, write_time_tz};

/// Binary operators recognised by the parser.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BinOp {
  /// `+`.
  Add,
  /// `-`.
  Sub,
  /// `*`.
  Mul,
  /// `/`.
  Div,
  /// `%`.
  Rem,
  /// `^`.
  Pow,
  /// `||`.
  Concat,
  /// `=`.
  Eq,
  /// `<>` or `!=`.
  Ne,
  /// `<`.
  Lt,
  /// `<=`.
  Le,
  /// `>`.
  Gt,
  /// `>=`.
  Ge,
  /// SQL `AND`.
  And,
  /// SQL `OR`.
  Or,
}

impl BinOp {
  /// SQL spelling used when an operator is delegated to the host.
  pub const fn sql_text(self) -> &'static str {
    match self {
      Self::Add => "+",
      Self::Sub => "-",
      Self::Mul => "*",
      Self::Div => "/",
      Self::Rem => "%",
      Self::Pow => "^",
      Self::Concat => "||",
      Self::Eq => "=",
      Self::Ne => "<>",
      Self::Lt => "<",
      Self::Le => "<=",
      Self::Gt => ">",
      Self::Ge => ">=",
      Self::And => "AND",
      Self::Or => "OR",
    }
  }
}

/// Unary operators recognised by the parser.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnOp {
  /// Unary `+`.
  Plus,
  /// Unary `-`.
  Neg,
  /// Boolean `NOT`.
  Not,
}

impl UnOp {
  /// SQL spelling used when an operator is delegated to the host.
  pub const fn sql_text(self) -> &'static str {
    match self {
      Self::Plus => "+",
      Self::Neg => "-",
      Self::Not => "NOT",
    }
  }
}

/// Formats a datum as PostgreSQL text for messages and dynamic SQL.
pub fn format_datum(value: &OwnedDatum) -> String {
  match value {
    OwnedDatum::Null => String::new(),
    OwnedDatum::Bool(value) => (if *value { "true" } else { "false" }).to_owned(),
    OwnedDatum::Int1(value) => value.to_string(),
    OwnedDatum::Uint1(value) => value.to_string(),
    OwnedDatum::Int2(value) => value.to_string(),
    OwnedDatum::Uint2(value) => value.to_string(),
    OwnedDatum::Int4(value) => value.to_string(),
    OwnedDatum::Uint4(value) => value.to_string(),
    OwnedDatum::Int8(value) => value.to_string(),
    OwnedDatum::Uint8(value) => value.to_string(),
    OwnedDatum::Int128(value) => value.to_string(),
    OwnedDatum::Uint128(value) => value.to_string(),
    OwnedDatum::Float4(value) => value.to_string(),
    OwnedDatum::Float8(value) => value.to_string(),
    OwnedDatum::Text(value) => value.to_string(),
    OwnedDatum::Bytea(value) => {
      let mut out = String::with_capacity(value.len() * 2 + 2);
      out.push_str("\\x");
      for byte in value.as_slice() {
        out.push(char::from_digit(u32::from(*byte >> 4), 16).unwrap_or('0'));
        out.push(char::from_digit(u32::from(*byte & 0xf), 16).unwrap_or('0'));
      }
      out
    }
    OwnedDatum::Uuid(value) => value.to_string(),
    OwnedDatum::Timestamp(value) => value.to_string(),
    OwnedDatum::Date(value) => {
      let mut out = String::new();
      let _ = write_date(&mut out, *value);
      out
    }
    OwnedDatum::Time(value) => {
      let mut out = String::new();
      let _ = write_time(&mut out, *value);
      out
    }
    OwnedDatum::TimeTz(value, offset) => {
      let mut out = String::new();
      let _ = write_time_tz(&mut out, *value, *offset);
      out
    }
    OwnedDatum::Interval(value) => value.to_string(),
    OwnedDatum::Vector(value) => {
      let mut out = String::from("[");
      for (idx, item) in value.iter().enumerate() {
        if idx != 0 {
          out.push(',');
        }
        out.push_str(&item.to_string());
      }
      out.push(']');
      out
    }
    OwnedDatum::Oid(value) => value.to_string(),
    OwnedDatum::Jsonb(value) => {
      let mut out = String::with_capacity(value.as_bytes().len());
      value.as_ref().write_json_string(&mut out);
      out
    }
    OwnedDatum::Inet(value) => value.to_string(),
    OwnedDatum::Numeric(value) => value.to_string(),
    OwnedDatum::Array(value) => value.to_string(),
  }
}

/// One decoded `LIKE` pattern element.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Pat {
  /// `%`.
  Star,
  /// `_`.
  One,
  /// Literal character.
  Lit(char),
}

/// Decodes a pattern with the default backslash escape.
fn decode_pattern(pattern: &str) -> Vec<Pat> {
  let char_li: Vec<char> = pattern.chars().collect();
  let mut out = Vec::with_capacity(char_li.len());
  let mut idx = 0usize;
  while idx < char_li.len() {
    match char_li[idx] {
      '\\' if idx + 1 < char_li.len() => {
        out.push(Pat::Lit(char_li[idx + 1]));
        idx += 2;
      }
      '%' => {
        out.push(Pat::Star);
        idx += 1;
      }
      '_' => {
        out.push(Pat::One);
        idx += 1;
      }
      ch => {
        out.push(Pat::Lit(ch));
        idx += 1;
      }
    }
  }
  out
}

/// SQL `LIKE` / `ILIKE` matcher with greedy `%` backtracking.
///
/// Runs in `O(text + pattern)` time and space: no regular expression and no
/// recursive retry. A backslash escapes the next pattern character.
pub fn like(text: &str, pattern: &str, case_insensitive: bool) -> bool {
  let text_li: Vec<char> = text.chars().collect();
  let pattern_li = decode_pattern(pattern);
  let eq = |left: char, right: char| {
    left == right || (case_insensitive && left.eq_ignore_ascii_case(&right))
  };
  let (mut ti, mut pi) = (0usize, 0usize);
  let mut star: Option<usize> = None;
  let mut mark = 0usize;
  while ti < text_li.len() {
    match pattern_li.get(pi) {
      Some(Pat::Star) => {
        star = Some(pi);
        mark = ti;
        pi += 1;
      }
      Some(Pat::One) => {
        pi += 1;
        ti += 1;
      }
      Some(Pat::Lit(expected)) if eq(*expected, text_li[ti]) => {
        pi += 1;
        ti += 1;
      }
      _ => {
        let Some(star_pi) = star else {
          return false;
        };
        mark += 1;
        ti = mark;
        pi = star_pi + 1;
      }
    }
  }
  while pattern_li.get(pi) == Some(&Pat::Star) {
    pi += 1;
  }
  pi == pattern_li.len()
}
