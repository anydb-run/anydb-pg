//! Scalar value helpers shared by the parser, compiler and host adapter.
//!
//! Operator evaluation itself lives in the shared `sql/vm`; this module keeps
//! the operator spellings the AST records and the text formatting the host
//! adapter still needs for `LIKE` operands and notice arguments.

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
    OwnedDatum::Bytea(value) => pg_bytea::encode(value.as_slice()),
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
