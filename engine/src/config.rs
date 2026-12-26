//! Embedded PostgreSQL engine configuration.

use core::ops::Deref;
use std::{net::SocketAddr, path::PathBuf, time::Duration};

use anydb_autoid::AutoIdCfg;
use anydb_base::TimeoutCeiling;
pub use anydb_store::{
  DEFAULT_RESOURCE_GROUP_EXTERNAL, DEFAULT_RESOURCE_GROUP_INTERNAL,
  DEFAULT_RESOURCE_GROUP_INTERNAL_BG, DEFAULT_RESOURCE_GROUP_OLAP_BATCH,
  DEFAULT_RESOURCE_GROUP_OLTP_HIGH, DEFAULT_RESOURCE_GROUP_THROTTLED, ResourceGroupPolicy,
  TrafficClass,
};
use hio_conn::TlsMode;

use crate::{
  engine::{DEFAULT_ORG_CACHE_BYTE_CAP, DEFAULT_ORG_CACHE_ENTRY_CAP},
  error::{Error, Result},
};

/// Default shared keyspace prefix.
pub const DEFAULT_KEYSPACE: &str = "anydb";
/// One worker's operator memory budget: 64 MiB.
pub const DEFAULT_WORK_MEM: usize = 64 * 1024 * 1024;
/// Rows requested by the first scan paging batch.
pub const DEFAULT_PAGING_MIN: usize = 64;
/// Rows requested once the paging ramp reaches its ceiling.
pub const DEFAULT_PAGING_MAX: usize = 1024;
/// Default interval between two usage flushes.
pub const DEFAULT_USAGE_FLUSH_MS: u64 = 120_000;
/// Hourly usage buckets kept online.
pub const DEFAULT_USAGE_HOURLY_RETENTION_DAY: u32 = 90;

/// Retry and reconnect backoff policy shared by runtime loops.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetryCfg {
  /// Initial delay before the first retry.
  pub base_delay: Duration,
  /// Maximum delay ceiling between attempts.
  pub max_delay: Duration,
  /// Maximum retry count before surfacing the error.
  pub max_attempt: u32,
  /// Uniform jitter percentage applied to each delay (`0..=100`).
  pub jitter_pct: u8,
}

impl Default for RetryCfg {
  #[inline]
  fn default() -> Self {
    Self {
      base_delay: Duration::from_millis(2),
      max_delay: Duration::from_millis(100),
      max_attempt: 8,
      jitter_pct: 25,
    }
  }
}

/// Alias preserving the backoff configuration name.
pub type BackoffCfg = RetryCfg;

/// Complete embedded PostgreSQL engine configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AnyDbConfig {
  /// Local data directory for embedded storage state, if persistent.
  pub data_dir: Option<PathBuf>,
  /// Cluster peer node endpoints for multi-node assembly.
  pub peer_endpoint_li: Vec<String>,
  /// Keyspace name prefix (`<prefix>_sys` and `<prefix>_<engine>`).
  pub keyspace: String,
  /// Auto-register missing keyspace slots during node startup.
  pub auto_create_keyspace: bool,
  /// Globally unique compute-node identifier, or `None` to derive one at boot.
  pub node_id: Option<u32>,
  /// SQL worker core count; the instance also pins one Infra core.
  pub worker_core_cnt: usize,
  /// Explicit CPU ids; empty selects performance cores first.
  pub pin_cpu_li: Vec<u16>,
  /// Per-operator memory budget in bytes.
  pub work_mem: usize,
  /// Prefer the IME collation for text comparisons.
  pub ime_preferred: bool,
  /// First scan paging batch size.
  pub paging_min: usize,
  /// Maximum scan paging batch size.
  pub paging_max: usize,
  /// Whether read-committed retries perform a fresh latest timestamp check.
  pub enable_rc_check_ts: bool,
  /// Resource group of user traffic.
  pub resource_group_external: String,
  /// Resource group of priority OLTP traffic.
  pub resource_group_oltp_high: String,
  /// Resource group of large scans, aggregation and bulk loads.
  pub resource_group_olap_batch: String,
  /// Resource group of throttled noisy-tenant traffic.
  pub resource_group_throttled: String,
  /// Resource group of internal maintenance traffic.
  pub resource_group_internal: String,
  /// Resource group of background DDL, GC and backfill work.
  pub resource_group_internal_bg: String,
  /// Retry and reconnect backoff policy.
  pub backoff_cfg: BackoffCfg,
  /// Creation-time timeout ceiling template for tenants; zero means unlimited.
  pub default_org_timeout: TimeoutCeiling,
  /// Auto-increment cache tuning.
  pub autoid: AutoIdCfg,
  /// Allocate an identity only after the conflict probe found no match.
  pub on_conflict_defer_autoid: bool,
  /// Transport security policy.
  pub tls_mode: TlsMode,
  /// Server certificate path.
  pub tls_cert: Option<PathBuf>,
  /// Server private key path.
  pub tls_key: Option<PathBuf>,
  /// Plaintext PostgreSQL listener address.
  pub plain_listen: Option<SocketAddr>,
  /// Dedicated TLS PostgreSQL listener address.
  pub tls_listen: Option<SocketAddr>,
  /// Milliseconds between usage flushes.
  pub usage_flush_interval_ms: u64,
  /// Hourly usage retention in days.
  pub usage_hourly_retention_day: u32,
  /// Maximum resident entries retained in one worker core's org auth cache.
  pub org_cache_max_entry_cnt: usize,
  /// Maximum estimated byte footprint retained in one worker core's org auth cache.
  pub org_cache_max_byte_cnt: usize,
}

impl Default for AnyDbConfig {
  #[inline]
  fn default() -> Self {
    Self {
      data_dir: None,
      peer_endpoint_li: Vec::new(),
      keyspace: DEFAULT_KEYSPACE.to_owned(),
      auto_create_keyspace: true,
      node_id: None,
      worker_core_cnt: 1,
      pin_cpu_li: Vec::new(),
      work_mem: DEFAULT_WORK_MEM,
      ime_preferred: false,
      paging_min: DEFAULT_PAGING_MIN,
      paging_max: DEFAULT_PAGING_MAX,
      enable_rc_check_ts: true,
      resource_group_external: String::from(DEFAULT_RESOURCE_GROUP_EXTERNAL),
      resource_group_oltp_high: String::from(DEFAULT_RESOURCE_GROUP_OLTP_HIGH),
      resource_group_olap_batch: String::from(DEFAULT_RESOURCE_GROUP_OLAP_BATCH),
      resource_group_throttled: String::from(DEFAULT_RESOURCE_GROUP_THROTTLED),
      resource_group_internal: String::from(DEFAULT_RESOURCE_GROUP_INTERNAL),
      resource_group_internal_bg: String::from(DEFAULT_RESOURCE_GROUP_INTERNAL_BG),
      backoff_cfg: BackoffCfg::default(),
      default_org_timeout: TimeoutCeiling::default(),
      autoid: AutoIdCfg::default(),
      on_conflict_defer_autoid: true,
      tls_mode: TlsMode::Disabled,
      tls_cert: None,
      tls_key: None,
      plain_listen: None,
      tls_listen: None,
      usage_flush_interval_ms: DEFAULT_USAGE_FLUSH_MS,
      usage_hourly_retention_day: DEFAULT_USAGE_HOURLY_RETENTION_DAY,
      org_cache_max_entry_cnt: DEFAULT_ORG_CACHE_ENTRY_CAP,
      org_cache_max_byte_cnt: DEFAULT_ORG_CACHE_BYTE_CAP,
    }
  }
}

impl AnyDbConfig {
  /// Validates invariants and returns a [`ValidatedConfig`].
  pub fn validate(mut self) -> Result<ValidatedConfig> {
    if self.worker_core_cnt == 0 {
      return Err(Error::config("worker_core_cnt must be at least one"));
    }
    if self.work_mem == 0 {
      return Err(Error::config("work_mem must be positive"));
    }
    if self.paging_min > self.paging_max {
      return Err(Error::config("paging_min must not exceed paging_max"));
    }
    if self.keyspace.is_empty() {
      return Err(Error::config("keyspace must not be empty"));
    }
    if self.backoff_cfg.base_delay > self.backoff_cfg.max_delay {
      return Err(Error::config(
        "backoff_cfg.base_delay must not exceed backoff_cfg.max_delay",
      ));
    }
    let resource_group = self.resource_group_policy()?;
    self.resource_group_external = resource_group.external().to_owned();
    self.resource_group_oltp_high = resource_group.oltp_high().to_owned();
    self.resource_group_olap_batch = resource_group.olap_batch().to_owned();
    self.resource_group_throttled = resource_group.throttled().to_owned();
    self.resource_group_internal = resource_group.internal().to_owned();
    self.resource_group_internal_bg = resource_group.internal_bg().to_owned();
    self.autoid.validate()?;
    let tls = match (self.tls_mode, self.tls_cert.clone(), self.tls_key.clone()) {
      (TlsMode::Disabled, ..) => TlsPolicy::Disabled,
      (mode, Some(cert), Some(key)) => TlsPolicy::Enabled { mode, cert, key },
      (..) => {
        return Err(Error::config(
          "tls_cert and tls_key are required unless tls_mode is disabled",
        ));
      }
    };
    Ok(ValidatedConfig {
      inner: self,
      tls,
      resource_group,
    })
  }

  /// Validates the resource group policy without consuming the configuration.
  pub fn resource_group_policy(&self) -> Result<ResourceGroupPolicy> {
    ResourceGroupPolicy::from_fields(
      &self.resource_group_external,
      &self.resource_group_oltp_high,
      &self.resource_group_olap_batch,
      &self.resource_group_throttled,
      &self.resource_group_internal,
      &self.resource_group_internal_bg,
    )
    .map_err(Error::config)
  }

  /// Keyspace prefix shared by every engine.
  #[inline]
  #[must_use]
  pub fn keyspace_prefix(&self) -> &str {
    &self.keyspace
  }

  /// Total pinned cores, including the dedicated Infra core.
  #[inline]
  pub const fn core_cnt(&self) -> usize {
    self.worker_core_cnt + 1
  }
}

/// Transport security policy proven by [`AnyDbConfig::validate`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TlsPolicy {
  /// Plaintext only.
  Disabled,
  /// Secure listeners with the validated certificate pair.
  Enabled {
    /// Selected TLS mode.
    mode: TlsMode,
    /// Server certificate path.
    cert: PathBuf,
    /// Server private key path.
    key: PathBuf,
  },
}

impl TlsPolicy {
  /// Whether TLS listeners are enabled.
  #[inline]
  #[must_use]
  pub const fn is_enabled(&self) -> bool {
    matches!(self, Self::Enabled { .. })
  }

  /// Selected mode, or [`TlsMode::Disabled`] for a plaintext policy.
  #[inline]
  #[must_use]
  pub const fn mode(&self) -> TlsMode {
    match self {
      Self::Disabled => TlsMode::Disabled,
      Self::Enabled { mode, .. } => *mode,
    }
  }
}

/// Configuration that passed [`AnyDbConfig::validate`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValidatedConfig {
  inner: AnyDbConfig,
  tls: TlsPolicy,
  resource_group: ResourceGroupPolicy,
}

impl Deref for ValidatedConfig {
  type Target = AnyDbConfig;

  #[inline]
  fn deref(&self) -> &Self::Target {
    &self.inner
  }
}

impl ValidatedConfig {
  /// Borrows the validated configuration.
  #[inline]
  #[must_use]
  pub const fn as_inner(&self) -> &AnyDbConfig {
    &self.inner
  }

  /// Consumes the wrapper and returns the validated configuration.
  #[inline]
  #[must_use]
  pub fn into_inner(self) -> AnyDbConfig {
    self.inner
  }

  /// Transport security policy derived from the validated fields.
  #[inline]
  #[must_use]
  pub const fn tls_policy(&self) -> &TlsPolicy {
    &self.tls
  }

  /// Validated QoS resource group policy.
  #[inline]
  #[must_use]
  pub const fn resource_groups(&self) -> &ResourceGroupPolicy {
    &self.resource_group
  }

  /// Keyspace prefix shared by every engine.
  #[inline]
  #[must_use]
  pub fn keyspace_prefix(&self) -> &str {
    self.inner.keyspace_prefix()
  }

  /// Total pinned cores, including the dedicated Infra core.
  #[inline]
  #[must_use]
  pub const fn core_cnt(&self) -> usize {
    self.inner.core_cnt()
  }
}
