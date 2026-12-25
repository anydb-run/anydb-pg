//! Fluent instance builder and core topology selection.

use std::{env, time::Duration};

use anydb_base::OrgId;
use anydb_catalog::Error as CatalogError;
use anydb_pg_proto::ServerSecret;
use anydb_spi_kv::{KvErr, KvStore};
use anydb_spi_rel::RelErr;
use anydb_store::Error as StoreError;
use anydb_tenant::Error as TenantError;
use hio_exec::sleep;

use super::*;

/// Attempts granted to the default catalog bootstrap on a shared cluster.
///
/// A fresh TiKV cluster needs its directory initialized by whichever core wins
/// the race; with 8+ cores booting concurrently, three attempts are exhausted
/// before the directory is ready.
const BOOTSTRAP_ATTEMPT_CNT: usize = 32;
/// Base delay (ms) between conflicting catalog bootstrap attempts.
const BOOTSTRAP_RETRY_BASE_MS: u64 = 80;
/// Deterministic per-node/attempt jitter window (ms) breaking multi-node lockstep.
const BOOTSTRAP_RETRY_JITTER_MS: u64 = 160;
/// Salt of the default login verifier.
const DEFAULT_PASSWORD_SALT: &[u8] = b"anydb-salt";
/// Iteration count of the default login verifier.
const DEFAULT_PASSWORD_ITERATION: u32 = 4096;

/// Fluent builder assembling a [`AnyDbInstance`] with Rust-as-config plugins.
pub struct AnyDbBuilder {
  cfg: AnyDbConfig,
  plugin_set: PluginSet,
  seed: bool,
}

impl AnyDbBuilder {
  /// Starts a builder configured with all feature-enabled built-in plugins and default native ABI.
  #[must_use]
  pub fn new(cfg: AnyDbConfig) -> Self {
    Self {
      cfg,
      plugin_set: anydb_plugin::builtin_plugin_set(),
      seed: true,
    }
  }

  /// Controls whether the default `org`/`db`/`role` catalog is seeded on boot.
  #[must_use]
  pub const fn with_seed(mut self, seed: bool) -> Self {
    self.seed = seed;
    self
  }

  /// Controls whether feature-enabled built-in extensions (`pg_trgm`, `pgvector`, etc.) are included.
  #[must_use]
  pub fn with_default_builtin_li(mut self, enabled: bool) -> Self {
    if enabled {
      self.plugin_set = anydb_plugin::builtin_plugin_set();
    } else {
      let native = self.plugin_set.native_abi_enabled();
      let dir_li = self.plugin_set.native_dir_li().to_vec();
      let mut fresh = PluginSet::new().with_native_abi(native);
      for dir in dir_li {
        fresh = fresh.with_native_dir(dir);
      }
      self.plugin_set = fresh;
    }
    self
  }

  /// Registers a custom Rust [`anydb_spi_plugin::PgPlugin`] as available for `CREATE EXTENSION`.
  #[must_use]
  pub fn with_plugin<P>(mut self, plugin: P) -> Self
  where
    P: anydb_spi_plugin::PgPlugin + Clone + Send + Sync + 'static,
  {
    self.plugin_set = self.plugin_set.with_plugin(plugin);
    self
  }

  /// Registers a custom Rust plugin and automatically installs it on core boot.
  #[must_use]
  pub fn with_auto_plugin<P>(mut self, plugin: P) -> Self
  where
    P: anydb_spi_plugin::PgPlugin + Clone + Send + Sync + 'static,
  {
    self.plugin_set = self.plugin_set.with_auto_plugin(plugin);
    self
  }

  /// Registers a per-core factory for plugins holding `!Send` / `Rc` state.
  #[must_use]
  pub fn with_plugin_factory<P, F>(mut self, factory: F) -> Self
  where
    P: anydb_spi_plugin::PgPlugin + 'static,
    F: Fn() -> P + Send + Sync + 'static,
  {
    self.plugin_set = self.plugin_set.with_plugin_factory(factory);
    self
  }

  /// Registers a per-core factory whose plugin is automatically installed on core boot.
  #[must_use]
  pub fn with_auto_plugin_factory<P, F>(mut self, factory: F) -> Self
  where
    P: anydb_spi_plugin::PgPlugin + 'static,
    F: Fn() -> P + Send + Sync + 'static,
  {
    self.plugin_set = self.plugin_set.with_auto_plugin_factory(factory);
    self
  }

  /// Replaces the full [`PluginSet`] configuration.
  #[must_use]
  pub fn with_plugin_set(mut self, plugin_set: PluginSet) -> Self {
    self.plugin_set = plugin_set;
    self
  }

  /// Enables or disables native PG 19 `.control`/`.so` discovery when `pg_abi` is compiled in.
  #[must_use]
  pub fn with_native_abi(mut self, enabled: bool) -> Self {
    self.plugin_set = self.plugin_set.with_native_abi(enabled);
    self
  }

  /// Adds a search directory containing native `.control`, `--ver.sql`, and `.so` artifacts.
  #[must_use]
  pub fn with_native_dir(mut self, dir: impl Into<PathBuf>) -> Self {
    self.plugin_set = self.plugin_set.with_native_dir(dir);
    self
  }

  /// Configured instance options.
  #[inline]
  #[must_use]
  pub fn cfg(&self) -> &AnyDbConfig {
    &self.cfg
  }

  /// Boots the instance over an already built engine.
  ///
  /// The configured plugin set is applied to the injected engine, so an
  /// embedded or test caller keeps the same extension surface as [`AnyDbInstance`]
  /// without connecting to PD.
  ///
  /// # Errors
  ///
  /// Returns a configuration, topology, catalog, plugin or watcher failure.
  pub async fn build_with_engine<B: KvStore + Clone + 'static, S: CdcFeedSpi + CdcOpen<B>>(
    self,
    engine: EngineCtx<B>,
    cdc_start_ts: Tso,
  ) -> Result<AnyDbInstance<B, S>> {
    pinned(|| {
      AnyDbInstance::from_engine_opt(self.cfg, engine, &self.plugin_set, cdc_start_ts, self.seed)
    })
    .await
  }
}

/// Seeds the default org, database, login role and verifier on one core.
///
/// Sibling cores bootstrap concurrently against the same cluster, so a
/// retryable lock or fence conflict is backed off until the winning commit
/// becomes visible. A fatal failure such as a malformed row or a rejected
/// configuration is returned immediately instead of being retried.
pub(crate) async fn bootstrap_default_catalog<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
) -> Result<(SessionIdentity, bool)> {
  let mut attempt = 1;
  loop {
    match pinned(|| seed_default_catalog(engine)).await {
      Ok(seeded) => return Ok(seeded),
      Err(err) if attempt < BOOTSTRAP_ATTEMPT_CNT && is_bootstrap_conflict(&err) => {
        attempt += 1;
        // Clear stale local org/role snapshots accumulated before the event
        // loop starts draining cross-core invalidations.
        engine.clear_local_org_cache();
        log::debug!("anydb: catalog bootstrap conflict, retrying: {err}");
        sleep(bootstrap_retry_delay(engine.node_id.get(), attempt)).await;
      }
      Err(err) => return Err(err),
    }
  }
}

fn bootstrap_retry_delay(node_id: u64, attempt: usize) -> Duration {
  let step = u64::try_from(attempt).unwrap_or(0);
  let jitter =
    node_id.wrapping_mul(43).wrapping_add(step.wrapping_mul(59)) % BOOTSTRAP_RETRY_JITTER_MS;
  Duration::from_millis(BOOTSTRAP_RETRY_BASE_MS.saturating_add(jitter))
}

/// Whether one bootstrap failure is a conflict a sibling core can resolve.
///
/// A retryable lock or fence conflict clears once the winning commit becomes
/// visible. An `AlreadyExist` or taken-name failure means a sibling core won the
/// same deterministic create race, so the retry observes its committed row.
fn is_kv_bootstrap_conflict(err: &KvErr) -> bool {
  err.is_retryable() || matches!(err, KvErr::AlreadyExists | KvErr::LockTimeout)
}

fn is_rel_conflict(err: &RelErr) -> bool {
  matches!(
    err,
    RelErr::AlreadyExists(_) | RelErr::UniqueViolation { .. } | RelErr::SchemaFence(_)
  ) || matches!(
    err,
    RelErr::Kv(kv) if is_kv_bootstrap_conflict(kv)
  )
}

fn is_tenant_conflict(err: &TenantError) -> bool {
  match err {
    TenantError::Conflict | TenantError::GateBlocked => true,
    TenantError::Kv(kv) => is_kv_bootstrap_conflict(kv),
    TenantError::Rel(rel) => is_rel_conflict(rel),
    _ => false,
  }
}

fn is_bootstrap_conflict(err: &Error) -> bool {
  match err {
    Error::Kv(err) => is_kv_bootstrap_conflict(err),
    Error::Catalog(err) => match err.as_ref() {
      CatalogError::Kv(err) => is_kv_bootstrap_conflict(err),
      CatalogError::DatabaseExists { .. } => true,
      other => other.is_retryable(),
    },
    Error::Store(err) => {
      err.is_retryable() || matches!(err.as_ref(), StoreError::LockUnavailable(_))
    }
    Error::Tenant(err) => is_tenant_conflict(err.as_ref()),
    Error::Rel(err) => is_rel_conflict(err.as_ref()),
    _ => false,
  }
}

/// Performs one idempotent default catalog bootstrap pass.
async fn seed_default_catalog<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
) -> Result<(SessionIdentity, bool)> {
  let (org, database, mut role) = pinned(|| {
    engine.seed(
      DEFAULT_ORG,
      DEFAULT_DATABASE,
      DEFAULT_ROLE,
      engine.runtime.default_org_timeout,
    )
  })
  .await?;
  let org_id = OrgId::new(org.tenant_id);
  // Seed standard `/postgres` and `/test` databases alongside `DEFAULT_DATABASE`.
  pinned(|| engine.ensure_database(org_id, DEFAULT_PG_DATABASE, role.role_id)).await?;
  pinned(|| engine.ensure_database(org_id, DEFAULT_TEST_DATABASE, role.role_id)).await?;
  if role.scram_verifier().is_none() {
    let pass = env::var("ANYDB_POSTGRESQL_PASSWORD").unwrap_or_else(|_| String::from("secret"));
    let secret = ServerSecret::from_password(
      pass.as_bytes(),
      DEFAULT_PASSWORD_SALT,
      DEFAULT_PASSWORD_ITERATION,
    )
    .map_err(|err| Error::Session(Box::new(err.to_string())))?;
    role.scram_verifier = Some(secret.encode().into_bytes());
    engine.alter_role(&role).await?;
  }
  Ok((session_auth(&org, &database, &role), role.bypass_rls))
}

pub(crate) fn session_auth(
  org: &TenantMeta,
  database: &DatabaseMeta,
  role: &PgRoleRecord,
) -> SessionIdentity {
  session_identity(org, database, role)
}

/// Selects `worker_core_cnt + 1` CPUs for the instance.
pub(crate) fn select_core_li(cfg: &AnyDbConfig) -> Result<Vec<CoreSpec>> {
  let topo =
    probe().map_err(|err| Error::Runtime(Box::new(format!("topology probe failed: {err}"))))?;
  let place = if cfg.pin_cpu_li.is_empty() {
    Placement::Auto
  } else {
    Placement::PinList(cfg.pin_cpu_li.clone())
  };
  let cpu_li = topo.select_core_li(cfg.core_cnt(), place);
  if cpu_li.is_empty() {
    return Err(Error::Runtime(Box::new(String::from(
      "no eligible CPU for the requested core placement",
    ))));
  }
  // A restricted container may deny the affinity syscall. The launcher keeps
  // the selected ids and reports the fallback instead of failing boot.
  if cpu_li.iter().any(|cpu| !pin_verify(cpu.id)) {
    log::warn!(
      "anydb: CPU pinning is restricted; selected cores {:?} run unpinned",
      cpu_li.iter().map(|cpu| cpu.id).collect::<Vec<_>>()
    );
  }
  Ok(
    cpu_li
      .into_iter()
      .enumerate()
      .map(|(idx, cpu)| CoreSpec {
        idx,
        cpu_id: cpu.id,
      })
      .collect(),
  )
}
