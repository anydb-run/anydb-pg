//! Embedded PostgreSQL engine configuration.

use core::ops::Deref;
use std::{net::SocketAddr, path::PathBuf, time::Duration};

use anydb_autoid::AutoIdCfg;
use anydb_base::TimeoutCeiling;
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
/// Default resource group of user traffic.
pub const DEFAULT_RESOURCE_GROUP_EXTERNAL: &str = "anydb_external";
/// Default resource group of internal maintenance traffic.
pub const DEFAULT_RESOURCE_GROUP_INTERNAL: &str = "anydb_internal";
/// Default resource group of priority OLTP traffic.
pub const DEFAULT_RESOURCE_GROUP_OLTP_HIGH: &str = "anydb_oltp_high";
/// Default resource group of large scans, aggregation and bulk loads.
pub const DEFAULT_RESOURCE_GROUP_OLAP_BATCH: &str = "anydb_olap_batch";
/// Default resource group of throttled noisy-tenant traffic.
pub const DEFAULT_RESOURCE_GROUP_THROTTLED: &str = "anydb_throttled";
/// Default resource group of background DDL, GC and backfill work.
pub const DEFAULT_RESOURCE_GROUP_INTERNAL_BG: &str = "anydb_internal_bg";
/// Reserved resource group name.
const RESERVED_RESOURCE_GROUP: &str = "default";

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

/// Traffic class used to select one configured QoS resource group.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TrafficClass {
  /// User-facing protocol traffic of authenticated tenants.
  External,
  /// Internal background work such as GC, sync and maintenance.
  Internal,
  /// Interactive priority OLTP work.
  OltpHigh,
  /// Standard OLTP work.
  OltpStd,
  /// Large scans, aggregation and bulk loads.
  OlapBatch,
  /// Throttled noisy-tenant work.
  Throttled,
  /// Internal metadata maintenance.
  InternalMeta,
  /// Internal DDL, GC and backfill work.
  InternalBg,
}

/// Validated fixed bounded pool of dedicated QoS resource groups.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResourceGroupPolicy {
  external: String,
  oltp_high: String,
  olap_batch: String,
  throttled: String,
  internal: String,
  internal_bg: String,
}

impl ResourceGroupPolicy {
  /// Validates and normalizes the pair of configured resource groups.
  pub fn new(external: &str, internal: &str) -> Result<Self> {
    Self::from_fields(
      external,
      DEFAULT_RESOURCE_GROUP_OLTP_HIGH,
      DEFAULT_RESOURCE_GROUP_OLAP_BATCH,
      DEFAULT_RESOURCE_GROUP_THROTTLED,
      internal,
      DEFAULT_RESOURCE_GROUP_INTERNAL_BG,
    )
  }

  /// Validates the six bounded resource groups of the layered policy.
  pub fn from_fields(
    external: &str,
    oltp_high: &str,
    olap_batch: &str,
    throttled: &str,
    internal: &str,
    internal_bg: &str,
  ) -> Result<Self> {
    let field_li = [
      ("resource_group_external", external),
      ("resource_group_oltp_high", oltp_high),
      ("resource_group_olap_batch", olap_batch),
      ("resource_group_throttled", throttled),
      ("resource_group_internal", internal),
      ("resource_group_internal_bg", internal_bg),
    ];
    let mut name_li = [""; 6];
    for (idx, (field, name)) in field_li.iter().enumerate() {
      let name = check_resource_group(field, name)?;
      if let Some(prev) = name_li[..idx].iter().find(|prev| **prev == name) {
        return Err(Error::config(format!(
          "{field} conflicts with `{prev}`; every resource group must be distinct"
        )));
      }
      name_li[idx] = name;
    }
    Ok(Self {
      external: name_li[0].to_owned(),
      oltp_high: name_li[1].to_owned(),
      olap_batch: name_li[2].to_owned(),
      throttled: name_li[3].to_owned(),
      internal: name_li[4].to_owned(),
      internal_bg: name_li[5].to_owned(),
    })
  }

  /// Resource group of user traffic.
  #[inline]
  pub fn external(&self) -> &str {
    &self.external
  }

  /// Resource group of internal background traffic.
  #[inline]
  pub fn internal(&self) -> &str {
    &self.internal
  }

  /// Resource group of priority OLTP traffic.
  #[inline]
  pub fn oltp_high(&self) -> &str {
    &self.oltp_high
  }

  /// Resource group of standard OLTP traffic.
  #[inline]
  pub fn oltp_std(&self) -> &str {
    &self.external
  }

  /// Resource group of large scans, aggregation and bulk loads.
  #[inline]
  pub fn olap_batch(&self) -> &str {
    &self.olap_batch
  }

  /// Resource group of throttled noisy-tenant traffic.
  #[inline]
  pub fn throttled(&self) -> &str {
    &self.throttled
  }

  /// Resource group of internal metadata traffic.
  #[inline]
  pub fn internal_meta(&self) -> &str {
    &self.internal
  }

  /// Resource group of internal DDL, GC and backfill work.
  #[inline]
  pub fn internal_bg(&self) -> &str {
    &self.internal_bg
  }

  /// Resolves `class` to its configured TiKV resource group name.
  #[inline]
  pub fn group_for(&self, class: TrafficClass) -> &str {
    match class {
      TrafficClass::External | TrafficClass::OltpStd => self.oltp_std(),
      TrafficClass::OltpHigh => self.oltp_high(),
      TrafficClass::OlapBatch => self.olap_batch(),
      TrafficClass::Throttled => self.throttled(),
      TrafficClass::Internal | TrafficClass::InternalMeta => self.internal_meta(),
      TrafficClass::InternalBg => self.internal_bg(),
    }
  }
}

fn check_resource_group<'a>(field: &str, name: &'a str) -> Result<&'a str> {
  let trimmed = name.trim();
  if trimmed.is_empty() {
    return Err(Error::config(format!("{field} must not be empty")));
  }
  if trimmed.eq_ignore_ascii_case(RESERVED_RESOURCE_GROUP) {
    return Err(Error::config(format!(
      "{field} must not select the reserved `{RESERVED_RESOURCE_GROUP}` group"
    )));
  }
  Ok(trimmed)
}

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
