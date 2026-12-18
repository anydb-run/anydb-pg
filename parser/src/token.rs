//! Lexer token kinds and their allocation-free tags.

use hipstr::LocalHipStr;

use crate::{keyword::KeywordInfo, span::Span};

/// Numeric literal family; the text still carries its original spelling.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum NumKind {
  /// Decimal integer, possibly with `_` separators.
  Int,
  /// `0x` prefixed integer.
  Hex,
  /// `0o` prefixed integer.
  Oct,
  /// `0b` prefixed integer.
  Bin,
  /// Decimal value with a fraction and/or exponent.
  Float,
}

/// Decoded string literal family.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StrKind {
  /// Standard `'...'` string.
  Standard,
  /// `E'...'` string with backslash escapes.
  Escape,
  /// `U&'...'` Unicode string.
  Unicode,
  /// `B'...'` bit string.
  Bit,
  /// `X'...'` hexadecimal bit string.
  Hex,
}

/// Payload-free token discriminant for lookahead without cloning payloads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Tag {
  /// Identifier.
  Ident,
  /// Keyword.
  Keyword,
  /// Numeric literal.
  Number,
  /// String literal.
  String,
  /// `$n` positional parameter.
  Param,
  /// `:name` named parameter.
  NamedParam,
  /// User-defined operator.
  Operator,
  /// `::`.
  Typecast,
  /// `..`.
  DotDot,
  /// `:=`.
  ColonEquals,
  /// `=>`.
  EqualsGreater,
  /// `<=`.
  LessEquals,
  /// `>=`.
  GreaterEquals,
  /// `<>` or `!=`.
  NotEquals,
  /// `(`.
  LParen,
  /// `)`.
  RParen,
  /// `[`.
  LBracket,
  /// `]`.
  RBracket,
  /// `,`.
  Comma,
  /// `;`.
  Semicolon,
  /// `:`.
  Colon,
  /// `.`.
  Dot,
  /// `+`.
  Plus,
  /// `-`.
  Minus,
  /// `*`.
  Star,
  /// `/`.
  Slash,
  /// `%`.
  Percent,
  /// `^`.
  Caret,
  /// `<`.
  Lt,
  /// `>`.
  Gt,
  /// `=`.
  Eq,
  /// End of input.
  Eof,
}

/// One lexical token borrowing the source where possible.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TokenKind<'a> {
  /// Unquoted, case-folded or quoted identifier.
  Ident {
    /// Normalized or quoted name.
    name: LocalHipStr<'a>,
    /// Whether the identifier was double-quoted.
    quoted: bool,
  },
  /// Keyword with its interned spelling and grammar class.
  Keyword {
    /// Lower-case canonical spelling.
    text: &'static str,
    /// Grammar class and bare-label flag.
    info: KeywordInfo,
  },
  /// Numeric literal; `text` keeps the original spelling.
  Number {
    /// Source slice of the literal.
    text: &'a str,
    /// Literal family.
    kind: NumKind,
  },
  /// Decoded string literal.
  String {
    /// Decoded contents.
    value: LocalHipStr<'a>,
    /// Literal family.
    kind: StrKind,
  },
  /// `$n` positional parameter.
  Param(u32),
  /// `:name` named parameter; case is preserved.
  NamedParam(LocalHipStr<'a>),
  /// User-defined operator, borrowed from the source.
  Operator(&'a str),
  /// `::` type cast.
  Typecast,
  /// `..` range or slice separator.
  DotDot,
  /// `:=` named argument.
  ColonEquals,
  /// `=>` named argument.
  EqualsGreater,
  /// `<=`.
  LessEquals,
  /// `>=`.
  GreaterEquals,
  /// `<>` or `!=`.
  NotEquals,
  /// `(`.
  LParen,
  /// `)`.
  RParen,
  /// `[`.
  LBracket,
  /// `]`.
  RBracket,
  /// `,`.
  Comma,
  /// `;`.
  Semicolon,
  /// `:`.
  Colon,
  /// `.`.
  Dot,
  /// `+`.
  Plus,
  /// `-`.
  Minus,
  /// `*`.
  Star,
  /// `/`.
  Slash,
  /// `%`.
  Percent,
  /// `^`.
  Caret,
  /// `<`.
  Lt,
  /// `>`.
  Gt,
  /// `=`.
  Eq,
  /// End of input.
  Eof,
}

impl TokenKind<'_> {
  /// Payload-free discriminant.
  pub const fn tag(&self) -> Tag {
    match self {
      Self::Ident { .. } => Tag::Ident,
      Self::Keyword { .. } => Tag::Keyword,
      Self::Number { .. } => Tag::Number,
      Self::String { .. } => Tag::String,
      Self::Param(_) => Tag::Param,
      Self::NamedParam(_) => Tag::NamedParam,
      Self::Operator(_) => Tag::Operator,
      Self::Typecast => Tag::Typecast,
      Self::DotDot => Tag::DotDot,
      Self::ColonEquals => Tag::ColonEquals,
      Self::EqualsGreater => Tag::EqualsGreater,
      Self::LessEquals => Tag::LessEquals,
      Self::GreaterEquals => Tag::GreaterEquals,
      Self::NotEquals => Tag::NotEquals,
      Self::LParen => Tag::LParen,
      Self::RParen => Tag::RParen,
      Self::LBracket => Tag::LBracket,
      Self::RBracket => Tag::RBracket,
      Self::Comma => Tag::Comma,
      Self::Semicolon => Tag::Semicolon,
      Self::Colon => Tag::Colon,
      Self::Dot => Tag::Dot,
      Self::Plus => Tag::Plus,
      Self::Minus => Tag::Minus,
      Self::Star => Tag::Star,
      Self::Slash => Tag::Slash,
      Self::Percent => Tag::Percent,
      Self::Caret => Tag::Caret,
      Self::Lt => Tag::Lt,
      Self::Gt => Tag::Gt,
      Self::Eq => Tag::Eq,
      Self::Eof => Tag::Eof,
    }
  }
}

/// A token plus its byte span.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Token<'a> {
  /// Token payload.
  pub kind: TokenKind<'a>,
  /// Byte range in the source.
  pub span: Span,
}

impl<'a> Token<'a> {
  /// Payload-free discriminant.
  #[inline]
  pub const fn tag(&self) -> Tag {
    self.kind.tag()
  }

  /// Source text used by `syntax error at or near "..."`.
  #[inline]
  pub fn near<'s>(&self, src: &'s str) -> &'s str {
    if matches!(self.kind, TokenKind::Eof) {
      ""
    } else {
      self.span.slice(src)
    }
  }
}
