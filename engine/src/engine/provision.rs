//! PostgreSQL adapter for a trusted system directory. The caller supplies
//! a SCRAM verifier, never a cleartext password.
use std::str::from_utf8;

use anydb_base::{AuthCredential, EngineKind, KeyspaceId, MetaUsageCtx, TimeoutBudget};
use anydb_catalog::{Catalog, Error as CatalogError, is_cas_conflict};
use anydb_spi_kv::KvStore;
use anydb_org::{DbEngine, DbInstall, Error, InstallFuture, Result};
use anydb_pg_proto::{SCRAM_DEFAULT_ITERATION, ServerSecret};

use super::database::database_seed;

pub struct PgProvision<B: KvStore + Clone + 'static> {
  client: B,
  keyspace: KeyspaceId,
  meta_usage: MetaUsageCtx,
}

impl<B: KvStore + Clone + 'static> PgProvision<B> {
  pub fn new(client: B, keyspace: KeyspaceId) -> Self {
    Self {
      client,
      keyspace,
      meta_usage: MetaUsageCtx::new(),
    }
  }

  /// Routes provisioned catalog deltas into an explicit metadata context.
  #[must_use]
  pub fn with_meta_usage(mut self, meta_usage: MetaUsageCtx) -> Self {
    self.meta_usage = meta_usage;
    self
  }
}

fn catalog_error(err: CatalogError) -> Error {
  match err {
    CatalogError::DatabaseNotFound { .. } => Error::Retired,
    CatalogError::DatabaseExists { .. } => Error::DatabaseExists,
    CatalogError::Kv(err) => Error::Kv(err),
    _ => Error::CorruptValue,
  }
}

impl<B: KvStore + Clone + 'static> DbEngine for PgProvision<B> {
  fn kind(&self) -> EngineKind {
    EngineKind::Pg
  }

  fn keyspace_id(&self) -> u32 {
    self.keyspace.get()
  }

  fn credential(&self, verifier: &[u8]) -> Result<AuthCredential> {
    let text = from_utf8(verifier).map_err(|_| Error::InvalidReservation)?;
    let secret = ServerSecret::parse(text).map_err(|_| Error::InvalidReservation)?;
    if secret.iteration_count() < SCRAM_DEFAULT_ITERATION {
      return Err(Error::InvalidReservation);
    }
    Ok(AuthCredential::ScramSha256(secret.encode().into_bytes()))
  }

  fn install<'a>(&'a self, job: &'a DbInstall, budget: TimeoutBudget) -> InstallFuture<'a> {
    Box::pin(async move {
      let catalog = Catalog::with_capacity_and_meta_usage(
        self.client.clone(),
        1,
        self.meta_usage.clone(),
      )
      .map_err(catalog_error)?;
      let org = job.reservation.org_id;
      let name = job.physical_name();
      let (db, schema, marker) = database_seed(org, &name, job.db_id, job.role_id);
      if !job.ready {
        match catalog
          .register_database_seeded(org, &db, &schema, &marker, budget)
          .await
        {
          Ok(_) => return Ok(()),
          Err(CatalogError::DatabaseExists { .. }) => {}
          Err(CatalogError::Kv(err)) if is_cas_conflict(&err) => {}
          Err(err) => return Err(catalog_error(err)),
        }
      }
      // Re-read after an ambiguous commit. Never adopt someone else's database,
      // recreate a retired generation or overwrite later grants.
      match catalog.check_database_seed(org, &db, &marker, budget).await {
        Ok(()) => Ok(()),
        Err(CatalogError::DatabaseExists { .. }) if job.ready => Err(Error::Retired),
        Err(err) => Err(catalog_error(err)),
      }
    })
  }
}
