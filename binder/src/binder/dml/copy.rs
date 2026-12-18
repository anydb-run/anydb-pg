//! `COPY` binding.

use anydb_base::{
  SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_SYNTAX_ERROR, SqlDiag,
};
use anydb_pg_parser::{AstArena, CopyDirection, CopyStmt, CopyValue, Node, NodeList};
use anydb_plan::{
  Error, Result,
  catalog::CatalogView,
  ir::{CopyConfig, CopyFormat, CopyNode, PlanId, PlanNode},
  shared::push_table_source,
};
use hipstr::LocalHipStr;

use super::{Binder, OutCol, ResolvedRelation, column_name_text, name_text};

/// Option presence bits used to reject duplicate or conflicting options.
const SEEN_FORMAT: u16 = 1 << 0;
const SEEN_DELIMITER: u16 = 1 << 1;
const SEEN_NULL: u16 = 1 << 2;
const SEEN_HEADER: u16 = 1 << 3;
const SEEN_QUOTE: u16 = 1 << 4;
const SEEN_ESCAPE: u16 = 1 << 5;
const SEEN_FORCE_NULL: u16 = 1 << 6;
const SEEN_FORCE_NOT_NULL: u16 = 1 << 7;

/// Option names recognized by the binder, matched case-insensitively.
const OPTION_NAME_LI: [&str; 12] = [
  "binary",
  "csv",
  "text",
  "format",
  "delimiter",
  "null",
  "header",
  "quote",
  "escape",
  "force_null",
  "force_not_null",
  "force_quote",
];

/// Raw values collected from one `COPY` option list before validation.
struct CopyOptionOut {
  format: CopyFormat,
  delimiter: Option<u8>,
  null_str: Option<String>,
  quote: Option<u8>,
  escape: Option<u8>,
  header: bool,
  force_null_name_li: Vec<String>,
  force_not_null_name_li: Vec<String>,
  seen: u16,
}

impl<'c, C: CatalogView> Binder<'c, C> {
  #[inline(never)]
  pub(crate) fn bind_copy(
    &mut self,
    arena: &AstArena<'_>,
    copy: &CopyStmt,
  ) -> Result<(PlanId, Vec<OutCol>)> {
    let from_stdin = matches!(copy.direction, CopyDirection::From);
    let raw = parse_copy_option(arena, copy.option_li)?;
    let has_force = !raw.force_null_name_li.is_empty() || !raw.force_not_null_name_li.is_empty();
    let need_col_name = !from_stdin || has_force;
    let mut table_id = None;
    let mut schema_sig = 0;
    let mut scope_id = None;
    let mut col_range = 0..0;
    let mut col_name_li: Vec<String> = Vec::new();
    if let Some(name_li) = copy.relation {
      let part_li = name_text(arena, name_li);
      let relation = self.resolve_relation(&part_li)?;
      match self.relation_of(&relation)? {
        ResolvedRelation::Table(table) => {
          if self.role_subject_to_rls(table) {
            return Err(Error::Unsupported(
              "COPY of a table protected by row-level security",
            ));
          }
          table_id = Some(table.meta.table_id);
          schema_sig = table.meta.table_version;
          scope_id = table.meta.scope_id;
          push_table_source(&mut self.plan, table)?;
          let col_start = self.plan.mark_col_ref();
          if copy.column_li.is_empty() {
            for col in table.active_col_li() {
              self.plan.push_col_ref(col.col_id)?;
              if need_col_name {
                col_name_li.push(col.name.as_str().to_owned());
              }
            }
          } else {
            for name in column_name_text(arena, copy.column_li) {
              let col = table
                .col_by_name(name)
                .ok_or_else(|| Error::UndefinedColumn {
                  name: name.to_owned().into(),
                })?;
              self.plan.push_col_ref(col.col_id)?;
              if need_col_name {
                col_name_li.push(col.name.as_str().to_owned());
              }
            }
          }
          col_range = self.plan.col_range_tail(col_start)?;
        }
        ResolvedRelation::Virtual(table) => {
          return Err(Error::InsufficientPrivilege(Box::new(
            anydb_plan::InsufficientPrivilegeError {
              relation: table.meta.name.clone(),
              reason: "COPY may not target a system or billing view",
            },
          )));
        }
        ResolvedRelation::View(_) => {
          return Err(Error::Unsupported("COPY of a non-table relation"));
        }
      }
    }
    let mut header_name_li: Vec<Box<str>> = Vec::new();
    let query = match copy.query {
      Some(stmt_id) => {
        let out = self.bind_query_stmt(arena, stmt_id)?;
        if !from_stdin {
          header_name_li = out
            .col_li
            .iter()
            .map(|col| {
              self
                .plan
                .name_li
                .get(col.name_id as usize)
                .map_or_else(String::new, |name| name.as_str().to_owned())
                .into()
            })
            .collect();
        }
        Some(out.plan)
      }
      None => None,
    };
    let config = finish_copy_option(raw, from_stdin, &col_name_li)?;
    if !from_stdin && header_name_li.is_empty() {
      header_name_li = col_name_li.into_iter().map(Into::into).collect();
    }
    let plan = self.make_node(PlanNode::Copy(Box::new(CopyNode {
      table_id,
      schema_sig,
      scope_id,
      col_li: col_range,
      query,
      from_stdin,
      config,
      header_name_li,
    })))?;
    Ok((plan, Vec::new()))
  }
}

/// Extracts the text of one option value.
fn option_text<'a>(value: &'a CopyValue<'_>) -> Option<&'a str> {
  match value {
    CopyValue::Name(ident) => Some(ident.as_str()),
    CopyValue::String(text) => Some(text.as_str()),
    _ => None,
  }
}

/// Reads a required textual option value.
fn required_text<'a>(message: &'static str, value: Option<&'a CopyValue<'_>>) -> Result<&'a str> {
  value
    .and_then(option_text)
    .ok_or(Error::InvalidParameter(message))
}

/// Builds one dynamic binder diagnostic with an explicit SQLSTATE.
fn copy_error(sqlstate: &'static str, message: impl Into<LocalHipStr<'static>>) -> Error {
  Error::Parse(Box::new(SqlDiag::new(sqlstate, message)))
}

/// Reads a boolean option value; a bare option means `true`.
fn option_bool(message: &'static str, value: Option<&CopyValue<'_>>) -> Result<bool> {
  match value {
    None => Ok(true),
    Some(CopyValue::Bool(value)) => Ok(*value),
    Some(CopyValue::Name(ident)) => {
      let text = ident.as_str();
      if text.eq_ignore_ascii_case("true") {
        Ok(true)
      } else if text.eq_ignore_ascii_case("false") {
        Ok(false)
      } else if text.eq_ignore_ascii_case("match") {
        Err(Error::Unsupported("COPY HEADER MATCH"))
      } else {
        Err(Error::InvalidParameter(message))
      }
    }
    Some(_) => Err(Error::InvalidParameter(message)),
  }
}

/// Reads a single-byte option value.
fn single_byte(message: &'static str, text: &str) -> Result<u8> {
  let bytes = text.as_bytes();
  if bytes.len() != 1 || matches!(bytes[0], b'\n' | b'\r') {
    return Err(Error::InvalidParameter(message));
  }
  Ok(bytes[0])
}

/// Reads the parenthesized column list of one option.
fn option_column(arena: &AstArena<'_>, value: Option<&CopyValue<'_>>) -> Result<Vec<String>> {
  let Some(CopyValue::Column(column_li)) = value else {
    return Err(Error::InvalidParameter(
      "COPY option requires a column list",
    ));
  };
  Ok(
    column_name_text(arena, *column_li)
      .into_iter()
      .map(str::to_owned)
      .collect(),
  )
}

/// Parses every `COPY` option into its raw intermediate form.
fn parse_copy_option(arena: &AstArena<'_>, option_li: NodeList) -> Result<CopyOptionOut> {
  let mut out = CopyOptionOut {
    format: CopyFormat::Text,
    delimiter: None,
    null_str: None,
    quote: None,
    escape: None,
    header: false,
    force_null_name_li: Vec::new(),
    force_not_null_name_li: Vec::new(),
    seen: 0,
  };
  for &option_id in arena.list_slice(option_li) {
    let Node::CopyOption(option) = arena.node(option_id) else {
      continue;
    };
    let name = option.name.as_str();
    let Some(key) = OPTION_NAME_LI
      .iter()
      .copied()
      .find(|key| name.eq_ignore_ascii_case(key))
    else {
      return Err(copy_error(
        SQLSTATE_SYNTAX_ERROR,
        format!("option \"{name}\" not recognized"),
      ));
    };
    match key {
      "binary" => {
        mark_option(&mut out.seen, SEEN_FORMAT)?;
        let value = option_bool("COPY BINARY value is invalid", option.value.as_ref())?;
        if !value {
          return Err(Error::InvalidParameter("COPY BINARY value is invalid"));
        }
        out.format = CopyFormat::Binary;
      }
      "csv" => {
        mark_option(&mut out.seen, SEEN_FORMAT)?;
        out.format = CopyFormat::Csv;
      }
      "text" => {
        mark_option(&mut out.seen, SEEN_FORMAT)?;
        out.format = CopyFormat::Text;
      }
      "format" => {
        mark_option(&mut out.seen, SEEN_FORMAT)?;
        let text = required_text("COPY FORMAT value is invalid", option.value.as_ref())?;
        out.format = if text.eq_ignore_ascii_case("csv") {
          CopyFormat::Csv
        } else if text.eq_ignore_ascii_case("text") {
          CopyFormat::Text
        } else if text.eq_ignore_ascii_case("binary") {
          CopyFormat::Binary
        } else {
          return Err(copy_error(
            SQLSTATE_INVALID_PARAMETER_VALUE,
            format!("COPY format \"{text}\" not recognized"),
          ));
        };
      }
      "delimiter" => {
        mark_option(&mut out.seen, SEEN_DELIMITER)?;
        let text = required_text("COPY DELIMITER value is invalid", option.value.as_ref())?;
        out.delimiter = Some(single_byte(
          "COPY delimiter must be a single one-byte character",
          text,
        )?);
      }
      "null" => {
        mark_option(&mut out.seen, SEEN_NULL)?;
        let text = required_text("COPY NULL value is invalid", option.value.as_ref())?;
        if text.bytes().any(|byte| matches!(byte, b'\n' | b'\r')) {
          return Err(Error::InvalidParameter(
            "COPY null representation cannot use newline or carriage return",
          ));
        }
        out.null_str = Some(text.to_owned());
      }
      "header" => {
        mark_option(&mut out.seen, SEEN_HEADER)?;
        out.header = option_bool("COPY HEADER value is invalid", option.value.as_ref())?;
      }
      "quote" => {
        mark_option(&mut out.seen, SEEN_QUOTE)?;
        let text = required_text("COPY QUOTE value is invalid", option.value.as_ref())?;
        out.quote = Some(single_byte(
          "COPY quote must be a single one-byte character",
          text,
        )?);
      }
      "escape" => {
        mark_option(&mut out.seen, SEEN_ESCAPE)?;
        let text = required_text("COPY ESCAPE value is invalid", option.value.as_ref())?;
        out.escape = Some(single_byte(
          "COPY escape must be a single one-byte character",
          text,
        )?);
      }
      "force_null" => {
        mark_option(&mut out.seen, SEEN_FORCE_NULL)?;
        out
          .force_null_name_li
          .extend(option_column(arena, option.value.as_ref())?);
      }
      "force_not_null" => {
        mark_option(&mut out.seen, SEEN_FORCE_NOT_NULL)?;
        out
          .force_not_null_name_li
          .extend(option_column(arena, option.value.as_ref())?);
      }
      "force_quote" => return Err(Error::Unsupported("COPY FORCE_QUOTE")),
      _ => {
        return Err(copy_error(
          SQLSTATE_FEATURE_NOT_SUPPORTED,
          format!("option \"{name}\" not recognized"),
        ));
      }
    }
  }
  Ok(out)
}

/// Rejects a second occurrence of the same option.
fn mark_option(seen: &mut u16, flag: u16) -> Result<()> {
  if *seen & flag != 0 {
    return Err(copy_error(
      SQLSTATE_SYNTAX_ERROR,
      "conflicting or redundant options",
    ));
  }
  *seen |= flag;
  Ok(())
}

/// Non-CSV delimiters that collide with PostgreSQL text escapes.
const fn is_unsafe_text_delimiter(byte: u8) -> bool {
  matches!(byte, b'\\' | b'.' | b'a'..=b'z' | b'0'..=b'9')
}

/// Validates one `FORCE_*` option against format, direction and target.
fn check_force_option(
  name_li: &[String],
  format: CopyFormat,
  from_stdin: bool,
  col_name_li: &[String],
  option: &str,
) -> Result<()> {
  if name_li.is_empty() {
    return Ok(());
  }
  if format != CopyFormat::Csv {
    return Err(copy_error(
      SQLSTATE_FEATURE_NOT_SUPPORTED,
      format!("COPY {option} requires CSV mode"),
    ));
  }
  if !from_stdin {
    return Err(copy_error(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      format!("COPY {option} cannot be used with COPY TO"),
    ));
  }
  if col_name_li.is_empty() {
    return Err(copy_error(
      SQLSTATE_FEATURE_NOT_SUPPORTED,
      format!("COPY {option} requires a target table"),
    ));
  }
  Ok(())
}

/// Validates parsed options against the format, direction and target columns.
fn finish_copy_option(
  raw: CopyOptionOut,
  from_stdin: bool,
  col_name_li: &[String],
) -> Result<CopyConfig> {
  let CopyOptionOut {
    format,
    delimiter,
    null_str,
    quote,
    escape,
    header,
    force_null_name_li,
    force_not_null_name_li,
    seen: _,
  } = raw;
  if format == CopyFormat::Binary
    && (delimiter.is_some() || null_str.is_some() || quote.is_some() || escape.is_some() || header)
  {
    return Err(copy_error(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "COPY DELIMITER, NULL, QUOTE, ESCAPE and HEADER are not allowed in BINARY format",
    ));
  }
  if format != CopyFormat::Csv && quote.is_some() {
    return Err(Error::Unsupported("COPY QUOTE requires CSV mode"));
  }
  if format != CopyFormat::Csv && escape.is_some() {
    return Err(Error::Unsupported("COPY ESCAPE requires CSV mode"));
  }
  check_force_option(
    &force_null_name_li,
    format,
    from_stdin,
    col_name_li,
    "FORCE_NULL",
  )?;
  check_force_option(
    &force_not_null_name_li,
    format,
    from_stdin,
    col_name_li,
    "FORCE_NOT_NULL",
  )?;
  let mut config = CopyConfig::new(format);
  if let Some(delimiter) = delimiter {
    config.delimiter = delimiter;
  }
  if let Some(null_str) = null_str {
    config.null_str = null_str.as_str().into();
  }
  if format != CopyFormat::Csv && is_unsafe_text_delimiter(config.delimiter) {
    return Err(copy_error(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      format!(
        "COPY delimiter cannot be \"{}\"",
        char::from(config.delimiter)
      ),
    ));
  }
  if format == CopyFormat::Csv {
    if let Some(quote) = quote {
      config.quote = quote;
    }
    config.escape = match escape {
      Some(escape) => escape,
      None => config.quote,
    };
    if config.delimiter == config.quote {
      return Err(Error::InvalidParameter(
        "COPY delimiter and quote must be different",
      ));
    }
  }
  if config
    .null_str
    .as_str()
    .as_bytes()
    .contains(&config.delimiter)
  {
    return Err(copy_error(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "COPY delimiter character must not appear in the NULL specification",
    ));
  }
  if format == CopyFormat::Csv && config.null_str.as_str().as_bytes().contains(&config.quote) {
    return Err(copy_error(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "CSV quote character must not appear in the NULL specification",
    ));
  }
  config.header = header;
  config.force_null_idx_li = force_col_idx(force_null_name_li, col_name_li, "FORCE_NULL")?;
  config.force_not_null_idx_li =
    force_col_idx(force_not_null_name_li, col_name_li, "FORCE_NOT_NULL")?;
  Ok(config)
}

/// Resolves option column names to zero-based positions in the COPY column list.
fn force_col_idx(name_li: Vec<String>, col_name_li: &[String], option: &str) -> Result<Vec<u32>> {
  let mut out = Vec::with_capacity(name_li.len());
  for name in name_li {
    let Some(idx) = col_name_li.iter().position(|col| col == &name) else {
      return Err(copy_error(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        format!("COPY {option} column is not in the COPY column list"),
      ));
    };
    out.push(
      u32::try_from(idx).map_err(|_| Error::InvalidParameter("COPY column index is too large"))?,
    );
  }
  Ok(out)
}
