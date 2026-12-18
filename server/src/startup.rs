//! Startup packet parsing and listener policy.
//!
//! PostgreSQL clients may send `StartupMessage`, `SSLRequest`, a direct TLS
//! `ClientHello` or a `CancelRequest` before any typed frame. The listener owns
//! the byte-level negotiation; this module turns the resulting parameters into
//! the login request the org router consumes.

use core::{iter::from_fn, str::from_utf8, time::Duration};

use anydb_net::TlsMode;
use anydb_pg_net::{DEFAULT_STARTUP_TIMEOUT, NetCfg};
use anydb_pg_proto::{PROTOCOL_VERSION_3, PROTOCOL_VERSION_3_2, ProtocolVersion};
use hipstr::LocalHipStr;

use crate::error::{Error, Result};

/// Listener and session tuning owned by the server.
#[derive(Debug, Clone)]
pub struct ServerCfg {
  /// Compute node id stamped into every wire backend pid.
  pub node_id: u32,
  /// Transport security the server enforces after negotiation.
  pub tls_mode: TlsMode,
  /// Org used when the client names none.
  pub default_org: Option<LocalHipStr<'static>>,
  /// Coarse interval of the idle-connection sweep.
  pub idle_sweep: Duration,
  /// Idle time after which metadata moves to a cold page arena.
  pub deep_idle: Duration,
  /// Connections harvested from one idle readiness wait.
  pub idle_batch: usize,
  /// Whether a session parks itself after `ReadyForQuery('I')`.
  ///
  /// An embedded server that drives one connection at a time can disable this
  /// to keep the session active; a network server keeps it enabled so idle
  /// connections leave the reactor.
  pub idle_park: bool,
  /// Hot-connection grace period served in place before dehydration.
  ///
  /// A session at a clean `ReadyForQuery('I')` boundary keeps its socket and
  /// executor for this long, so a short follow-up query is answered without
  /// unparking or reserializing `GucDelta`/`PrepTable`. `Duration::ZERO`
  /// dehydrates immediately, which the idle tests use to force a park.
  pub idle_park_delay: Duration,
  /// Maximum time allowed for client startup and SCRAM authentication.
  pub startup_timeout: Duration,
  /// Time active sessions may finish after a shutdown request before their
  /// abort tokens are triggered.
  pub shutdown_grace: Duration,
}

impl Default for ServerCfg {
  #[inline]
  fn default() -> Self {
    Self {
      // A wire pid always names a real compute node; multi-node deployments
      // override this with their configured identifier.
      node_id: 1,
      tls_mode: TlsMode::Allow,
      default_org: None,
      idle_sweep: Duration::from_secs(1),
      deep_idle: Duration::from_secs(60),
      idle_batch: 16,
      idle_park: true,
      idle_park_delay: Duration::from_millis(100),
      startup_timeout: DEFAULT_STARTUP_TIMEOUT,
      shutdown_grace: Duration::from_secs(30),
    }
  }
}

impl ServerCfg {
  /// Prepares a listener configuration for the enforced TLS policy.
  ///
  /// A `Require` policy keeps the listener in `Allow` mode on purpose: the
  /// listener must still read the plaintext `StartupMessage` so the server can
  /// answer with SQLSTATE `28000` instead of closing the socket silently.
  /// `Disabled` drops every certificate and answers `SSLRequest` with `'N'`.
  #[must_use]
  pub fn listener_cfg(&self, mut net: NetCfg) -> NetCfg {
    match self.tls_mode {
      TlsMode::Disabled => {
        net.tls = None;
        net.tls_mode = TlsMode::Disabled;
      }
      TlsMode::Allow | TlsMode::Require => {
        net.tls_mode = TlsMode::Allow;
      }
    }
    net
  }

  /// Whether a plaintext startup must be rejected.
  #[inline]
  pub const fn requires_tls(&self) -> bool {
    matches!(self.tls_mode, TlsMode::Require)
  }
}

/// Startup parameters as `name\0value` pairs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StartupParam<'a> {
  /// Validated parameter text without the final NUL.
  raw: &'a str,
}

impl<'a> StartupParam<'a> {
  /// Parses the body of a `StartupMessage`.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Startup`] when the body is not UTF-8, lacks the final NUL
  /// or holds an odd number of components.
  pub fn parse(body: &'a [u8]) -> Result<Self> {
    let Some((&0, head)) = body.split_last() else {
      return Err(Error::Startup("startup packet is not NUL terminated"));
    };
    let raw = from_utf8(head).map_err(|_| Error::Startup("startup packet is not UTF-8"))?;
    let mut part_iter = raw.split_terminator('\0');
    loop {
      match (part_iter.next(), part_iter.next()) {
        (None, None) => break,
        (Some(""), Some(_)) => return Err(Error::Startup("empty startup parameter name")),
        (Some(_), Some(_)) => {}
        _ => return Err(Error::Startup("startup parameters are incomplete")),
      }
    }
    Ok(Self { raw })
  }

  /// Iterates the parameters in wire order.
  pub fn iter(&self) -> impl Iterator<Item = (&'a str, &'a str)> + '_ {
    let mut part_iter = self.raw.split_terminator('\0');
    from_fn(move || Some((part_iter.next()?, part_iter.next()?)))
  }

  /// First value named `name`.
  #[inline]
  pub fn get(&self, name: &str) -> Option<&'a str> {
    self
      .iter()
      .find_map(|(key, value)| (key == name).then_some(value))
  }

  /// Login user.
  #[inline]
  pub fn user(&self) -> Option<&'a str> {
    self.get("user")
  }

  /// Requested database; PostgreSQL falls back to the user name.
  #[inline]
  pub fn database(&self) -> Option<&'a str> {
    self.get("database")
  }

  /// libpq option string.
  #[inline]
  pub fn option_text(&self) -> Option<&'a str> {
    self.get("options")
  }

  /// Explicit org startup parameter.
  #[inline]
  pub fn org(&self) -> Option<&'a str> {
    self.get("org")
  }

  /// Replication mode requested by `pg_recvlogical` or a logical worker.
  #[inline]
  pub fn replication(&self) -> Option<&'a str> {
    self.get("replication")
  }
}

/// Settings extracted from the libpq `options` string.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StartupOption<'a> {
  /// Org selected with `-c org=...` or `-c anydb.org=...`.
  pub org: Option<&'a str>,
  /// `session_replication_role`, preserved for the executor.
  pub session_replication_role: Option<&'a str>,
  /// Every other `-c key=value` assignment forwarded as a session GUC.
  pub guc_li: Vec<(&'a str, &'a str)>,
}

impl<'a> StartupOption<'a> {
  /// Scans the shell-like option string.
  ///
  /// Only `-c key=value` and `--key=value` forms are interpreted; every other
  /// token is ignored because the engine validates the remaining parameters.
  #[must_use]
  pub fn parse(option_text: &'a str) -> Self {
    let mut out = Self::default();
    let mut tok = Tok::new(option_text);
    while let Some(token) = tok.next() {
      if token == "-c" || token == "--" {
        if let Some(assign) = tok.next() {
          apply_assignment(assign, &mut out);
        }
        continue;
      }
      if let Some(assign) = token.strip_prefix("-c").filter(|rest| !rest.is_empty()) {
        apply_assignment(assign, &mut out);
      } else if let Some(assign) = token.strip_prefix("--") {
        apply_assignment(assign, &mut out);
      }
    }
    out
  }
}

/// Applies one `key=value` option assignment.
fn apply_assignment<'a>(assign: &'a str, out: &mut StartupOption<'a>) {
  let Some((key, value)) = assign.split_once('=') else {
    return;
  };
  let value = strip_quote(value);
  if key.eq_ignore_ascii_case("org") || key.eq_ignore_ascii_case("anydb.org") {
    out.org = Some(value);
  } else if key.eq_ignore_ascii_case("session_replication_role") {
    out.session_replication_role = Some(value);
  } else {
    out.guc_li.push((key, value));
  }
}

/// Strips one matching pair of surrounding quotes.
#[inline]
fn strip_quote(value: &str) -> &str {
  let raw = value.as_bytes();
  if raw.len() >= 2 {
    let first = raw[0];
    let last = raw[raw.len() - 1];
    if (first == b'\'' && last == b'\'') || (first == b'"' && last == b'"') {
      return &value[1..value.len() - 1];
    }
  }
  value
}

/// Whitespace separated option tokenizer that honours quotes and escapes.
struct Tok<'a> {
  /// Remaining input.
  rest: &'a str,
}

impl<'a> Tok<'a> {
  /// Creates a tokenizer.
  #[inline]
  const fn new(src: &'a str) -> Self {
    Self { rest: src }
  }

  /// Returns the next token, or `None` at the end.
  fn next(&mut self) -> Option<&'a str> {
    let raw = self.rest.as_bytes();
    let mut start = 0usize;
    while start < raw.len() && raw[start].is_ascii_whitespace() {
      start += 1;
    }
    if start == raw.len() {
      self.rest = "";
      return None;
    }
    let mut idx = start;
    let mut quote = 0u8;
    while idx < raw.len() {
      let byte = raw[idx];
      if quote != 0 {
        if byte == b'\\' {
          idx += 2;
          continue;
        }
        if byte == quote {
          quote = 0;
        }
      } else if byte == b'\'' || byte == b'"' {
        quote = byte;
      } else if byte == b'\\' {
        idx += 2;
        continue;
      } else if byte.is_ascii_whitespace() {
        break;
      }
      idx += 1;
    }
    let end = idx.min(raw.len());
    let token = &self.rest[start..end];
    self.rest = &self.rest[end..];
    Some(token)
  }
}

/// Startup request after negotiation.
#[derive(Debug, Clone)]
pub struct StartupReq<'a> {
  /// Startup parameters.
  pub param: StartupParam<'a>,
  /// Options parsed from the `options` parameter.
  pub opt: StartupOption<'a>,
  /// Effective protocol version, clamped to the newest minor the server knows.
  pub proto_ver: u32,
  /// `_pq_.*` parameters this server does not recognize.
  pub unrecognized_option_li: Vec<&'a str>,
  /// Whether `NegotiateProtocolVersion` must precede the authentication exchange.
  pub negotiate: bool,
}

impl<'a> StartupReq<'a> {
  /// Validates the protocol version and parses the parameter bodies.
  ///
  /// A client minor version newer than 3.2 is clamped to 3.2, and every
  /// `_pq_.*` parameter is reported as unrecognized; both cases require a
  /// `NegotiateProtocolVersion` reply before authentication starts.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Startup`] for an unsupported major version or malformed
  /// parameters.
  pub fn parse(code: u32, body: &'a [u8]) -> Result<Self> {
    let version = ProtocolVersion::from_u32(code);
    if version.major() != ProtocolVersion::from_u32(PROTOCOL_VERSION_3 as u32).major() {
      return Err(Error::Startup("unsupported frontend protocol"));
    }
    let latest = ProtocolVersion::from_u32(PROTOCOL_VERSION_3_2 as u32);
    let clamped = version.minor() > latest.minor();
    let proto_ver = if clamped {
      PROTOCOL_VERSION_3_2 as u32
    } else {
      code
    };
    let param = StartupParam::parse(body)?;
    let unrecognized_option_li: Vec<&'a str> = param
      .iter()
      .filter_map(|(name, _)| name.starts_with("_pq_.").then_some(name))
      .collect();
    let opt = StartupOption::parse(param.option_text().unwrap_or(""));
    Ok(Self {
      param,
      opt,
      proto_ver,
      negotiate: clamped || !unrecognized_option_li.is_empty(),
      unrecognized_option_li,
    })
  }

  /// Protocol version reported in `NegotiateProtocolVersion`, if needed.
  #[must_use]
  pub fn negotiate_version(&self) -> Option<ProtocolVersion> {
    self
      .negotiate
      .then_some(ProtocolVersion::from_u32(PROTOCOL_VERSION_3_2 as u32))
  }

  /// Login role name, required by every non-cancel startup.
  #[inline]
  pub fn user(&self) -> Result<&'a str> {
    self
      .param
      .user()
      .filter(|name| !name.is_empty())
      .ok_or(Error::Startup("no PostgreSQL user name specified"))
  }

  /// Database name, defaulting to the role name.
  #[inline]
  pub fn database(&self) -> &'a str {
    match self.param.database() {
      Some(name) if !name.is_empty() => name,
      _ => self.param.user().unwrap_or(""),
    }
  }

  /// Org hinted by a startup parameter or an option assignment.
  #[inline]
  pub fn org_hint(&self) -> Option<&'a str> {
    self
      .param
      .org()
      .filter(|org| !org.is_empty())
      .or(self.opt.org.filter(|org| !org.is_empty()))
  }

  /// Whether logical replication is requested on this connection.
  #[inline]
  pub fn replication(&self) -> bool {
    match self.param.replication() {
      Some(value) => {
        value.eq_ignore_ascii_case("database")
          || value.eq_ignore_ascii_case("true")
          || value.eq_ignore_ascii_case("on")
          || value == "1"
      }
      None => false,
    }
  }
}
