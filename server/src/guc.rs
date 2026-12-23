//! Session GUC handling that belongs to the wire front end.
//!
//! The engine owns most run-time parameters, but a few describe behaviour of the
//! session state machine itself. `anydb.on_conflict_defer_autoid` is one of
//! them: it gates whether an `AUTOINCREMENT` value is deferred until the
//! conflicting row is resolved. The server therefore answers `SET`, `SHOW` and
//! `RESET` for that name directly instead of forwarding them to the executor.
//!
//! The wire store is a [`SessionVarStore<PgDialect>`]: its global layer holds the
//! PostgreSQL 19 defaults, its session layer mirrors the executor values, and
//! `RESET` only drops the session layer so the default remains. Tracking the
//! advertised values and the server-owned GUC in one store keeps `SHOW`,
//! `ParameterStatus` and idle dehydration consistent.

use core::str::from_utf8;

use anydb_base::{DatabaseId, OrgId};
use anydb_pg_parser::{AstArena, Expr, Literal, Node, NodeId, NodeList, Stmt, parse};
use anydb_pg_proto::{
  CLIENT_ENCODING, DATE_STYLE, GucDelta, GucSetting, STANDARD_CONFORMING_STRINGS, SqlSessionSpi,
  TIME_ZONE,
};
use anydb_spi_tenant::SessionIdentity;
use anydb_sql_dialect::{PgDialect, SessionVarStore, VarValue};
use hipstr::LocalHipStr;

use crate::error::Result;

/// Wire parameter names in PostgreSQL 19 login `ParameterStatus` order.
///
/// The first element is the exact `ParameterStatus` name sent to the client;
/// the second is the lower-case key the store and the executor overlay use.
/// Only the parameters a session may change are tracked, in the same relative
/// order as the login burst.
pub const PARAM_STATUS_KEY_LI: [(&str, &str); 8] = [
  ("client_encoding", "client_encoding"),
  ("DateStyle", "datestyle"),
  ("TimeZone", "timezone"),
  ("standard_conforming_strings", "standard_conforming_strings"),
  ("IntervalStyle", "intervalstyle"),
  ("application_name", "application_name"),
  ("is_superuser", "is_superuser"),
  ("session_authorization", "session_authorization"),
];

/// Default `IntervalStyle` of the PostgreSQL 19 login burst.
pub const INTERVAL_STYLE: &str = "postgres";

/// Deferred auto-id behaviour exposed as a session GUC.
pub const ON_CONFLICT_DEFER_AUTOID: &str = "anydb.on_conflict_defer_autoid";
/// Value reported by `SHOW` for a boolean GUC that is enabled.
pub const GUC_ON: &str = "on";
/// Value reported by `SHOW` for a boolean GUC that is disabled.
pub const GUC_OFF: &str = "off";

/// Builds the wire store seeded with the PostgreSQL 19 defaults and login facts.
#[must_use]
pub fn store_new(auth: &SessionIdentity) -> SessionVarStore<PgDialect> {
  let mut store = SessionVarStore::new(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
  );
  for &(_, key) in &PARAM_STATUS_KEY_LI {
    store.set_global(key, default_parameter(auth, key));
  }
  store.set_global(ON_CONFLICT_DEFER_AUTOID, true);
  store
}

/// Builds the wire store that mirrors one executor's current GUC state.
///
/// # Errors
///
/// Returns the failure of the change callback; this variant passes an
/// infallible one, so it never fails.
pub fn store_from_session<S: SqlSessionSpi>(
  auth: &SessionIdentity,
  session: &S,
) -> Result<SessionVarStore<PgDialect>> {
  let mut store = store_new(auth);
  sync_from_session(&mut store, session, auth)?;
  Ok(store)
}

/// Mirrors every tracked executor GUC into the wire store.
///
/// # Errors
///
/// Returns the failure of the change callback; this variant passes an
/// infallible one, so it never fails.
pub fn sync_from_session<S: SqlSessionSpi>(
  store: &mut SessionVarStore<PgDialect>,
  session: &S,
  auth: &SessionIdentity,
) -> Result<()> {
  sync_from_session_with(store, session, auth, |_, _| Ok(()))
}

/// Mirrors every tracked executor GUC into the wire store.
///
/// A value the executor no longer retains falls back to the store's global
/// default, which is exactly what `RESET` must advertise. A parameter whose
/// advertised value is unchanged neither rewrites the store nor reports a
/// change, so a steady state costs one lookup per parameter.
///
/// # Errors
///
/// Returns the first failure of `on_change`.
pub fn sync_from_session_with<S, F>(
  store: &mut SessionVarStore<PgDialect>,
  session: &S,
  auth: &SessionIdentity,
  mut on_change: F,
) -> Result<()>
where
  S: SqlSessionSpi,
  F: FnMut(&str, &str) -> Result<()>,
{
  for &(wire, key) in &PARAM_STATUS_KEY_LI {
    let value = session.get_guc(key).filter(|value| !value.is_empty());
    match value {
      Some(value) => {
        if store.get_str(key) == Some(value.as_ref()) {
          continue;
        }
        store.set_session(key, value.as_ref());
        on_change(wire, value.as_ref())?;
      }
      None => {
        let default = default_parameter(auth, key);
        if store.get_str(key) == Some(default) {
          continue;
        }
        store.reset_session(key);
        on_change(wire, default)?;
      }
    }
  }
  // The server-owned policy is not advertised through `ParameterStatus`; only
  // an explicit falsy executor value overrides the global default.
  let enabled = session
    .get_guc(ON_CONFLICT_DEFER_AUTOID)
    .is_none_or(|value| boolean_value(value.as_ref()) != Some(false));
  if enabled != defer_autoid_enabled(store) {
    if enabled {
      reset_defer_autoid(store);
    } else {
      set_defer_autoid(store, false);
    }
  }
  Ok(())
}

/// Default value of one tracked parameter, matching [`store_new`].
fn default_parameter<'a>(auth: &'a SessionIdentity, key: &str) -> &'a str {
  match key {
    "client_encoding" => CLIENT_ENCODING,
    "datestyle" => DATE_STYLE,
    "timezone" => TIME_ZONE,
    "standard_conforming_strings" => STANDARD_CONFORMING_STRINGS,
    "intervalstyle" => INTERVAL_STYLE,
    "application_name" => "",
    "is_superuser" => {
      if auth.is_superuser {
        GUC_ON
      } else {
        GUC_OFF
      }
    }
    "session_authorization" => auth.principal_name.as_ref(),
    _ => "",
  }
}

/// Wire value of one tracked parameter, or `None` for an untracked name.
#[must_use]
pub fn parameter<'a>(store: &'a SessionVarStore<PgDialect>, wire_name: &str) -> Option<&'a str> {
  let key = PARAM_STATUS_KEY_LI
    .iter()
    .find(|(wire, _)| wire.eq_ignore_ascii_case(wire_name))?
    .1;
  store.get_str(key)
}

/// Whether `ON CONFLICT` defers the auto-id allocation.
#[must_use]
pub fn defer_autoid_enabled(store: &SessionVarStore<PgDialect>) -> bool {
  store
    .get(ON_CONFLICT_DEFER_AUTOID)
    .and_then(VarValue::as_bool)
    .unwrap_or(true)
}

/// Value of `anydb.on_conflict_defer_autoid` as wire text.
#[must_use]
pub fn defer_autoid_text(store: &SessionVarStore<PgDialect>) -> &'static str {
  if defer_autoid_enabled(store) {
    GUC_ON
  } else {
    GUC_OFF
  }
}

/// Writes the `ON CONFLICT` auto-id policy to the store's session layer.
pub fn set_defer_autoid(store: &mut SessionVarStore<PgDialect>, enabled: bool) {
  store.set_session(ON_CONFLICT_DEFER_AUTOID, enabled);
}

/// Drops the session policy so the default (`on`) applies again.
pub fn reset_defer_autoid(store: &mut SessionVarStore<PgDialect>) {
  store.reset_session(ON_CONFLICT_DEFER_AUTOID);
}

/// One server-owned GUC command.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GucCmd {
  /// Assign a boolean value.
  Set(bool),
  /// Reset to the built-in default.
  Reset,
  /// Report the current value.
  Show,
}

impl GucCmd {
  /// Completion tag PostgreSQL uses for this command.
  #[inline]
  pub const fn tag(self) -> &'static str {
    match self {
      Self::Set(_) => "SET",
      Self::Show => "SHOW",
      Self::Reset => "RESET",
    }
  }
}

/// Recognizes `SET`/`SHOW`/`RESET` of [`ON_CONFLICT_DEFER_AUTOID`].
///
/// The cheap byte scan keeps the parser off the hot path for every other
/// statement. A parse failure is reported as "not this GUC", so the engine
/// produces the authoritative syntax diagnostic.
#[must_use]
pub fn detect_guc_cmd(sql: &str) -> Option<GucCmd> {
  // A SET/SHOW/RESET first word is a cheap O(1) rejection for the vast majority
  // of statements, before any full-text scan.
  if !starts_with_guc_verb(sql) {
    return None;
  }
  if !contains_ascii_ci(sql.as_bytes(), ON_CONFLICT_DEFER_AUTOID.as_bytes()) {
    return None;
  }
  let parsed = parse(sql).ok()?;
  let stmt = parsed.stmt(*parsed.stmt_li.first()?);
  match stmt {
    Stmt::Set(set) => {
      // `SET LOCAL` is transaction-scoped and must reach the executor so its
      // rollback semantics stay authoritative.
      if set.local || !name_is_guc(&parsed.arena, set.name) {
        return None;
      }
      if set.is_default {
        // `SET ... TO DEFAULT` keeps the `SET` command tag.
        return Some(GucCmd::Set(true));
      }
      let value = first_value(&parsed.arena, set.value_li)?;
      boolean_value(value).map(GucCmd::Set)
    }
    Stmt::Show(show) => name_is_guc(&parsed.arena, show.name).then_some(GucCmd::Show),
    Stmt::Reset(reset) => name_is_guc(&parsed.arena, reset.name).then_some(GucCmd::Reset),
    _ => None,
  }
}

/// Whether `sql` begins with `SET`, `SHOW` or `RESET` after whitespace/comments.
fn starts_with_guc_verb(sql: &str) -> bool {
  let mut rest = sql.trim_start();
  loop {
    if let Some(tail) = rest.strip_prefix("--") {
      rest = tail
        .split_once('\n')
        .map_or("", |(_, next)| next)
        .trim_start();
    } else if let Some(tail) = rest.strip_prefix("/*") {
      rest = tail
        .split_once("*/")
        .map_or("", |(_, next)| next)
        .trim_start();
    } else {
      break;
    }
  }
  let bytes = rest.as_bytes();
  [b"set".as_slice(), b"show".as_slice(), b"reset".as_slice()]
    .iter()
    .any(|verb| {
      bytes.len() > verb.len()
        && bytes[..verb.len()].eq_ignore_ascii_case(verb)
        && (bytes[verb.len()].is_ascii_whitespace() || matches!(bytes[verb.len()], b'\'' | b'"'))
    })
}

/// Case-insensitive byte substring search.
fn contains_ascii_ci(haystack: &[u8], needle: &[u8]) -> bool {
  if needle.is_empty() || needle.len() > haystack.len() {
    return needle.is_empty();
  }
  haystack
    .windows(needle.len())
    .any(|window| window.eq_ignore_ascii_case(needle))
}

/// Whether a parsed name resolves to the server-owned GUC.
fn name_is_guc(arena: &AstArena<'_>, name: NodeList) -> bool {
  let mut part_li = NamePart::default();
  for id in arena.list_iter(name) {
    push_name_part(arena, id, &mut part_li);
  }
  part_li.matches(ON_CONFLICT_DEFER_AUTOID)
}

/// Fixed-size holder for the two-part qualified GUC name.
#[derive(Default)]
struct NamePart<'a> {
  /// First component.
  first: Option<&'a str>,
  /// Second component.
  second: Option<&'a str>,
  /// Whether a third or later component appeared.
  extra: bool,
}

impl NamePart<'_> {
  /// Whether the two components spell `anydb.on_conflict_defer_autoid`.
  fn matches(&self, full: &str) -> bool {
    let (schema, name) = match full.split_once('.') {
      Some(pair) => pair,
      None => return false,
    };
    !self.extra
      && matches!(
        (self.first, self.second),
        (Some(first), Some(second))
          if first.eq_ignore_ascii_case(schema) && second.eq_ignore_ascii_case(name)
      )
  }
}

/// Records one name component from an arena node.
fn push_name_part<'a>(arena: &'a AstArena<'a>, id: NodeId, out: &mut NamePart<'a>) {
  match arena.node(id) {
    Node::Ident(ident) => set_part(out, ident.name.as_str()),
    Node::Name { part_li, .. } => {
      for part in arena.list_iter(*part_li) {
        push_name_part(arena, part, out);
      }
    }
    _ => {}
  }
}

/// Stores the next free component.
fn set_part<'a>(out: &mut NamePart<'a>, part: &'a str) {
  if out.first.is_none() {
    out.first = Some(part);
  } else if out.second.is_none() {
    out.second = Some(part);
  } else {
    out.extra = true;
  }
}

/// Extracts the text of the first assignment value.
fn first_value<'a>(arena: &'a AstArena<'a>, value_li: NodeList) -> Option<&'a str> {
  let id = *arena.list_slice(value_li).first()?;
  match arena.node(id) {
    Node::Ident(ident) => Some(ident.name.as_str()),
    Node::Expr(Expr::Literal { lit, .. }) => literal_text(lit),
    _ => None,
  }
}

/// Text of a literal assignment value.
fn literal_text<'a>(lit: &'a Literal<'a>) -> Option<&'a str> {
  match lit {
    Literal::String { value, .. } => Some(value.as_str()),
    Literal::Number { text, .. } => Some(text),
    Literal::Bool(true) => Some("true"),
    Literal::Bool(false) => Some("false"),
    Literal::Null => None,
  }
}

/// Parses a PostgreSQL boolean assignment.
fn boolean_value(value: &str) -> Option<bool> {
  let value = value.trim();
  if value.eq_ignore_ascii_case("on")
    || value.eq_ignore_ascii_case("true")
    || value.eq_ignore_ascii_case("yes")
    || value == "1"
  {
    Some(true)
  } else if value.eq_ignore_ascii_case("off")
    || value.eq_ignore_ascii_case("false")
    || value.eq_ignore_ascii_case("no")
    || value == "0"
  {
    Some(false)
  } else {
    None
  }
}

/// Appends one setting to a copy-on-write session overlay.
#[inline]
pub fn push_setting(delta: &mut GucDelta, key: &str, val: &str) {
  for setting in &mut delta.setting_li {
    if setting.key.as_str() == key {
      setting.val = LocalHipStr::from(val.to_owned());
      return;
    }
  }
  delta.setting_li.push(GucSetting {
    key: LocalHipStr::from(key.to_owned()),
    val: LocalHipStr::from(val.to_owned()),
  });
}

/// Decodes verifier bytes as UTF-8 wire text.
#[inline]
pub fn verifier_text(raw: &[u8]) -> Option<&str> {
  from_utf8(raw).ok()
}
