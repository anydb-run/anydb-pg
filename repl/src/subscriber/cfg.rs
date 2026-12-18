//! Subscription connection policy and TLS negotiation.

use core::str::FromStr;

use anydb_pg_net::Error as NetError;
use anydb_pg_proto::PgOutputVersion;
use hio::tls::TlsConnector;

use crate::{
  error::{Error, Result},
  repl_client::ReplCfg,
};

/// Whether a publisher rejection reports that it requires TLS.
fn reports_tls_required(message: &str) -> bool {
  ["SSL", "ssl", "TLS", "tls"]
    .iter()
    .any(|hint| message.contains(hint))
}

/// PostgreSQL `sslmode` setting of a subscription connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SslMode {
  /// Never negotiate TLS.
  Disable,
  /// Use TLS when the connection succeeds, otherwise plaintext.
  Allow,
  /// Prefer TLS, falling back to plaintext.
  #[default]
  Prefer,
  /// Require TLS without a certificate check.
  Require,
  /// Require TLS and verify the certificate authority.
  VerifyCa,
  /// Require TLS and verify the authority and host name.
  VerifyFull,
}

impl SslMode {
  /// Whether a usable connector is mandatory.
  #[inline]
  pub const fn requires_tls(self) -> bool {
    matches!(self, Self::Require | Self::VerifyCa | Self::VerifyFull)
  }

  /// Whether a plaintext fallback is acceptable.
  #[inline]
  pub const fn allows_plaintext(self) -> bool {
    matches!(self, Self::Allow | Self::Prefer)
  }

  /// Wire spelling used in connection strings.
  #[inline]
  pub const fn as_str(self) -> &'static str {
    match self {
      Self::Disable => "disable",
      Self::Allow => "allow",
      Self::Prefer => "prefer",
      Self::Require => "require",
      Self::VerifyCa => "verify-ca",
      Self::VerifyFull => "verify-full",
    }
  }
}

impl FromStr for SslMode {
  type Err = Error;

  fn from_str(text: &str) -> Result<Self> {
    match text.trim().to_ascii_lowercase().as_str() {
      "disable" => Ok(Self::Disable),
      "allow" => Ok(Self::Allow),
      "prefer" => Ok(Self::Prefer),
      "require" => Ok(Self::Require),
      "verify-ca" => Ok(Self::VerifyCa),
      "verify-full" => Ok(Self::VerifyFull),
      _ => Err(Error::Syntax(format!("unknown sslmode {text}"))),
    }
  }
}

/// Connection settings of one subscription.
#[derive(Clone)]
pub struct SubscriberCfg {
  /// Publisher host.
  pub host: String,
  /// Publisher port.
  pub port: u16,
  /// Login role.
  pub user: String,
  /// Publisher database.
  pub database: String,
  /// Login password.
  pub password: String,
  /// Reported `application_name`.
  pub application_name: Option<String>,
  /// TLS policy.
  pub ssl_mode: SslMode,
  /// TLS connector for every mode except `disable`.
  pub tls: Option<TlsConnector>,
  /// Certificate host name override.
  pub server_name: Option<String>,
  /// Slot to create or reuse.
  pub slot_name: String,
  /// Negotiated `pgoutput` version.
  pub proto_version: PgOutputVersion,
  /// Publications to replicate.
  pub publication_li: Vec<String>,
  /// Whether `START_REPLICATION` and initial `COPY` negotiate binary format.
  pub binary: bool,
}

impl SubscriberCfg {
  /// Builds a plaintext configuration.
  #[must_use]
  pub fn new(
    host: &str,
    port: u16,
    user: &str,
    database: &str,
    password: &str,
    slot_name: &str,
  ) -> Self {
    Self {
      host: host.to_owned(),
      port,
      user: user.to_owned(),
      database: database.to_owned(),
      password: password.to_owned(),
      application_name: Some("anydb".into()),
      ssl_mode: SslMode::Prefer,
      tls: None,
      server_name: None,
      slot_name: slot_name.to_owned(),
      proto_version: PgOutputVersion::V4,
      publication_li: Vec::new(),
      binary: false,
    }
  }

  /// Validates the TLS policy and materializes the client configuration.
  ///
  /// `prefer`, `require`, `verify-ca` and `verify-full` dial TLS first;
  /// `allow` starts in plaintext, as libpq does.
  pub(crate) fn repl_cfg(&self) -> Result<ReplCfg> {
    let use_tls = matches!(
      self.ssl_mode,
      SslMode::Prefer | SslMode::Require | SslMode::VerifyCa | SslMode::VerifyFull
    );
    self.repl_cfg_with(use_tls)
  }

  /// Whether a failed first dial should be retried with the other transport.
  ///
  /// `allow` starts in plaintext, so a publisher that rejects plaintext must be
  /// retried over TLS. `prefer` starts over TLS only when a connector exists;
  /// without one the first attempt was already plaintext, so retrying plaintext
  /// would only repeat the failure.
  #[must_use]
  pub fn tls_retry_use_tls(&self, error: &NetError) -> Option<bool> {
    let tls_required = match error {
      NetError::TlsRequired => true,
      // A plaintext startup rejected by `hostssl` arrives as the server's
      // `ErrorResponse`, not as `TlsRequired`.
      NetError::ReplRejected(message) => reports_tls_required(message),
      _ => false,
    };
    if !tls_required {
      return None;
    }
    match self.ssl_mode {
      SslMode::Allow => Some(true),
      SslMode::Prefer => self.tls.as_ref().map(|_| false),
      SslMode::Disable | SslMode::Require | SslMode::VerifyCa | SslMode::VerifyFull => None,
    }
  }

  /// Materializes the configuration with or without a TLS connector.
  pub(crate) fn repl_cfg_with(&self, use_tls: bool) -> Result<ReplCfg> {
    if use_tls && self.ssl_mode.requires_tls() && self.tls.is_none() {
      return Err(Error::Protocol(format!(
        "sslmode={} requires a TLS connector",
        self.ssl_mode.as_str()
      )));
    }
    let mut cfg = ReplCfg::new(
      self.host.as_str(),
      self.port,
      self.user.as_str(),
      self.database.as_str(),
      self.password.as_str(),
    );
    if let Some(name) = self.application_name.as_deref() {
      cfg = cfg.with_application_name(name);
    }
    if use_tls
      && self.ssl_mode != SslMode::Disable
      && let Some(connector) = self.tls.clone()
    {
      cfg = cfg.with_tls(connector);
    }
    if let Some(name) = self.server_name.as_deref() {
      cfg = cfg.with_server_name(name);
    }
    Ok(cfg)
  }
}
