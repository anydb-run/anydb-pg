//! SQL text helpers, prepared-statement bookkeeping and `SHOW` replies.

use core::slice;

use anydb_base::{Oid, SqlType};
use anydb_pg_net::Conn;
use anydb_pg_parser::strip_sql_comments;
use anydb_pg_proto::{ExecOutput, FieldDescription, FormatCode};
use hipstr::LocalHipStr;

use super::Control;
use crate::{
  encode,
  error::Result,
  query::{PrepEntry, PrepTable},
};

/// Hard cap on named prepared statements per connection.
pub(crate) const PREP_CAP: usize = 1_024;

/// Verbs that open, close or bracket a transaction block, so a fragment
/// carrying one must not join an implicit batch transaction.
const TXN_CONTROL_VERB_LI: [&str; 8] = [
  "begin",
  "start",
  "commit",
  "end",
  "rollback",
  "savepoint",
  "release",
  "copy",
];

/// Command verbs that change a session GUC or a transaction-local set.
const GUC_CMD_VERB_LI: [&str; 7] = [
  "set",
  "reset",
  "discard",
  "rollback",
  "commit",
  "release",
  "savepoint",
];

/// ASCII bytes that continue a SQL keyword inside one token.
///
/// Multibyte sequences stay inside the token, so an identifier cannot be split
/// into a keyword prefix mid-character.
fn keyword_byte(byte: u8) -> bool {
  byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'$' || byte >= 0x80
}

/// Keyword run at the start of `text`, ending at the first delimiter byte.
///
/// Returns the empty slice when `text` opens with a delimiter such as `(`.
fn keyword_prefix(text: &str) -> &str {
  let end = text
    .as_bytes()
    .iter()
    .position(|byte| !keyword_byte(*byte))
    .unwrap_or(text.len());
  &text[..end]
}

/// Whether the keyword after `offset` whitespace equals `verb`.
fn keyword_follows(text: &str, offset: usize, verb: &str) -> bool {
  let rest = text[offset..].trim_start();
  let keyword = keyword_prefix(rest);
  !keyword.is_empty() && keyword.eq_ignore_ascii_case(verb)
}

/// Whether one simple-query fragment may join an implicit batch transaction.
///
/// Leading comments are stripped before the first keyword is read, so
/// `/* ok */ BEGIN` is recognized as transaction control instead of matching
/// the `/*` token.
pub fn sql_is_batchable(sql: &str) -> bool {
  let text = strip_sql_comments(sql);
  let keyword = keyword_prefix(text.trim_start());
  !TXN_CONTROL_VERB_LI
    .iter()
    .any(|verb| keyword.eq_ignore_ascii_case(verb))
}

/// Whether `sql` is a `SET LOCAL` statement.
pub(crate) fn is_set_local(sql: &str) -> bool {
  // Keep the common path allocation-free for the zero-alloc execution gate.
  let stripped;
  let text = if sql.contains("--") || sql.contains("/*") {
    stripped = strip_sql_comments(sql);
    stripped.as_ref()
  } else {
    sql
  };
  let text = text.trim();
  text
    .get(..9)
    .is_some_and(|head| head.eq_ignore_ascii_case("SET LOCAL"))
    && text.as_bytes().get(9).is_some_and(u8::is_ascii_whitespace)
}

/// Whether `sql` mentions `set_config` (ASCII case-insensitive), zero-alloc.
pub(crate) fn contains_set_config(sql: &str) -> bool {
  const NEEDLE: &[u8] = b"set_config";
  sql
    .as_bytes()
    .windows(NEEDLE.len())
    .any(|window| window.eq_ignore_ascii_case(NEEDLE))
}

/// Whether one statement changes a session GUC or transaction-local set.
///
/// The verdict reads the first full keyword after comment stripping and stops
/// at a token boundary, so `SETUP ...` never matches `SET` and
/// `/* ok */ SET x = 1` still does. `SET CONSTRAINTS` only re-arms
/// transaction-local constraint checking and therefore never syncs a GUC.
pub fn sql_syncs_guc(sql: &str) -> bool {
  let text = strip_sql_comments(sql);
  let text = text.trim_start();
  let keyword = keyword_prefix(text);
  if !GUC_CMD_VERB_LI
    .iter()
    .any(|verb| keyword.eq_ignore_ascii_case(verb))
  {
    return false;
  }
  !(keyword.eq_ignore_ascii_case("set") && keyword_follows(text, keyword.len(), "constraints"))
}

/// Whether one executor output changes a session GUC or transaction-local set.
pub(super) fn output_syncs_guc(out: &ExecOutput<'_>) -> bool {
  let ExecOutput::Command { cmd_tag } = out else {
    return false;
  };
  GUC_CMD_VERB_LI.iter().any(|prefix| {
    cmd_tag
      .get(..prefix.len())
      .is_some_and(|head| head.eq_ignore_ascii_case(prefix))
  })
}

/// Inserts or updates one prepared-statement entry.
///
/// The existing entry is probed before the owned key is built, so a client that
/// re-parses the same name performs no heap work even when the statement text
/// is longer than the inline string capacity.
#[doc(hidden)]
pub fn prep_upsert(prep: &mut PrepTable, stmt: &str, sql: &str, param_oid_li: &[Oid]) {
  let syncs_guc = sql_syncs_guc(sql) || contains_set_config(sql);
  let set_local = syncs_guc && is_set_local(sql);
  match prep.get_mut(stmt) {
    Some(entry) => {
      entry.sql.clear();
      entry.sql.push_str(sql);
      entry.param_oid_li.clear();
      entry.param_oid_li.extend_from_slice(param_oid_li);
      entry.syncs_guc = syncs_guc;
      entry.is_set_local = set_local;
    }
    None => {
      prep.insert(
        LocalHipStr::from(stmt),
        PrepEntry {
          sql: sql.to_owned(),
          param_oid_li: param_oid_li.to_vec(),
          syncs_guc,
          is_set_local: set_local,
        },
      );
    }
  }
}

/// Sends a row description or `NoData` for one described object.
pub(super) fn send_field_list(
  conn: &mut Conn,
  field_li: &[FieldDescription<'_>],
) -> Result<Control> {
  if field_li.is_empty() {
    encode::send_no_data(conn)?;
  } else {
    encode::send_row_description(conn, field_li)?;
  }
  Ok(Control::Continue)
}

/// Extracts the setting name from a `SHOW name` statement.
///
/// Returns `None` for other statements and for `SHOW ALL`, which returns a
/// two-column row set that the executor still describes itself.
#[must_use]
pub fn show_setting_key(sql: &str) -> Option<String> {
  let text = strip_sql_comments(sql);
  let text = text.trim().trim_end_matches(';').trim();
  let mut word_iter = text.split_whitespace();
  if !word_iter.next()?.eq_ignore_ascii_case("show") {
    return None;
  }
  let setting: Vec<&str> = word_iter.collect();
  if setting.is_empty() || (setting.len() == 1 && setting[0].eq_ignore_ascii_case("all")) {
    return None;
  }
  // PostgreSQL canonicalizes these multi-word names in its column header.
  let joined = setting.join(" ").to_ascii_lowercase();
  Some(match joined.as_str() {
    "time zone" => String::from("timezone"),
    "transaction isolation level" => String::from("transaction_isolation"),
    _ => joined,
  })
}

/// Sends the single text column a `SHOW` statement returns.
pub(super) fn send_show_description(conn: &mut Conn, name: &str) -> Result<Control> {
  let field = FieldDescription::new(name, SqlType::Text, FormatCode::Text);
  encode::send_row_description(conn, slice::from_ref(&field))?;
  Ok(Control::Continue)
}
