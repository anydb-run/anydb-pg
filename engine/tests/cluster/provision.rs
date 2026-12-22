//! Recovery between engine commit and directory publication.
use std::{cell::Cell, error};

use anydb_base::{AuthCredential, DatabaseId, EngineKind, KeyspaceId, SchemaId, TimeoutBudget};
use anydb_catalog::{Catalog, MetaKind, MetaObjectKey};
use anydb_kv_mock::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_org::{
  DbEngine, DbInstall, DbRequest, Error, InstallFuture, OrgStore, Result as OrgResult,
};
use anydb_pg_engine::engine::PgProvision;
use anydb_pg_proto::{SCRAM_DEFAULT_ITERATION, ServerSecret};
use hio::MockRuntime;

struct Interrupted<'a>(
  &'a PgProvision<ScopedMemKvStore>,
  Option<&'a Cell<Option<DatabaseId>>>,
);

impl DbEngine for Interrupted<'_> {
  fn kind(&self) -> EngineKind {
    self.0.kind()
  }

  fn keyspace_id(&self) -> u32 {
    self.0.keyspace_id()
  }

  fn credential(&self, verifier: &[u8]) -> OrgResult<AuthCredential> {
    self.0.credential(verifier)
  }

  fn install<'a>(&'a self, job: &'a DbInstall, budget: TimeoutBudget) -> InstallFuture<'a> {
    Box::pin(async move {
      if let Some(slot) = self.1 {
        slot.set(Some(job.db_id));
      } else {
        self.0.install(job, budget).await?;
      }
      Err(Error::ProvisionPending)
    })
  }
}

struct FakeValkey;

impl DbEngine for FakeValkey {
  fn kind(&self) -> EngineKind {
    EngineKind::Valkey
  }

  fn keyspace_id(&self) -> u32 {
    4
  }

  fn credential(&self, _verifier: &[u8]) -> OrgResult<AuthCredential> {
    Ok(AuthCredential::ValkeySha256([0; 32]))
  }

  fn install<'a>(&'a self, _job: &'a DbInstall, _budget: TimeoutBudget) -> InstallFuture<'a> {
    Box::pin(async { Ok(()) })
  }
}

#[test]
fn recover_without_reviving_a_revoked_login_or_deleted_database()
-> Result<(), Box<dyn error::Error>> {
  MockRuntime::new()?.block_on(async {
    let cluster = MockKvCluster::new();
    let anydb_ks = cluster.register_keyspace("anydb")?;
    let pg_ks = cluster.register_keyspace("pg")?;
    let sys = cluster.scoped(anydb_ks);
    let pg = cluster.scoped(pg_ks);
    let store = OrgStore::new(sys);
    let engine = PgProvision::new(pg.clone(), KeyspaceId::new(3).expect("valid keyspace"));
    let budget = TimeoutBudget::empty();
    let req = DbRequest {
      source: 1,
      namespace: 0,
      binding: 2,
      ticket: 3,
    };
    let org = store
      .ensure_bound_org(req.source, req.binding, budget)
      .await?;
    let secret =
      ServerSecret::from_password(b"secret", b"fixture", SCRAM_DEFAULT_ITERATION)?.encode();
    let verifier = secret.as_bytes();
    assert!(matches!(
      store
        .create_db(req, &Interrupted(&engine, None), "shop", verifier, budget)
        .await,
      Err(Error::ProvisionPending)
    ));
    assert!(matches!(
      store.lookup_db(req, budget).await,
      Err(Error::ProvisionPending)
    ));
    assert!(store.list_role_li(org, budget).await?.is_empty());
    let receipt = store
      .create_db(req, &engine, "shop", verifier, budget)
      .await?;
    assert_eq!(
      receipt,
      store
        .create_db(req, &engine, "shop", verifier, budget)
        .await?
    );
    assert_eq!(store.lookup_db(req, budget).await?, Some(receipt.clone()));
    let other = store
      .create_db(
        DbRequest {
          namespace: 8,
          ..req
        },
        &engine,
        "shop",
        verifier,
        budget,
      )
      .await?;
    assert_ne!(other.resource.db_id, receipt.resource.db_id);
    assert_ne!(other.login, receipt.login);
    let mut role = store
      .get_role(org, EngineKind::Pg, receipt.resource.role_id, budget)
      .await?
      .expect("published login");
    assert_eq!(role.user_id, Some(receipt.resource.user_id));
    role.can_login = false;
    store.alter_role(&role, budget).await?;
    assert!(matches!(
      store
        .create_db(req, &engine, "shop", verifier, budget)
        .await,
      Err(Error::Retired)
    ));
    assert!(
      !store
        .get_role(org, EngineKind::Pg, role.role_id, budget)
        .await?
        .expect("disabled")
        .can_login
    );
    let catalog = Catalog::new(pg)?;
    let mut external = catalog
      .get_database(org, receipt.resource.db_id, budget)
      .await?
      .expect("database");
    assert_eq!(
      external.name.as_str(),
      receipt.resource.physical_name().as_str()
    );
    // Claim the generated catalog name before the interrupted install resumes.
    let rejected = DbRequest { ticket: 4, ..req };
    let pending = Cell::new(None);
    assert!(matches!(
      store
        .create_db(
          rejected,
          &Interrupted(&engine, Some(&pending)),
          "external",
          verifier,
          budget
        )
        .await,
      Err(Error::ProvisionPending)
    ));
    external.db_id = DatabaseId::new(8888);
    external.name = format!("db_{}", pending.get().expect("handoff").get()).into();
    catalog
      .register_database(org, &external, None, budget)
      .await?;
    assert!(matches!(
      store
        .create_db(rejected, &engine, "external", verifier, budget)
        .await,
      Err(Error::DatabaseExists)
    ));
    catalog.delete_database(org, external.db_id, budget).await?;
    assert!(matches!(
      store
        .create_db(rejected, &engine, "external", verifier, budget)
        .await,
      Err(Error::Retired)
    ));
    let fresh = DbRequest { ticket: 5, ..req };
    let reused = store
      .create_db(fresh, &engine, "external", verifier, budget)
      .await?;
    assert_ne!(reused.resource.db_id, external.db_id);
    let mut stale = receipt.resource;
    catalog.delete_database(org, stale.db_id, budget).await?;
    assert!(matches!(
      engine.install(&stale, budget).await,
      Err(Error::Retired)
    ));
    stale.ready = false;
    assert!(matches!(
      engine.install(&stale, budget).await,
      Err(Error::Retired)
    ));
    assert!(
      catalog
        .get_database(org, stale.db_id, budget)
        .await?
        .is_none()
    );
    Ok(())
  })
}

#[test]
fn provision_is_isolated_from_same_name_valkey_database_and_seeds_strict_acl()
-> Result<(), Box<dyn error::Error>> {
  MockRuntime::new()?.block_on(async {
    let cluster = MockKvCluster::new();
    let anydb_ks = cluster.register_keyspace("anydb")?;
    let pg_ks = cluster.register_keyspace("pg")?;
    let sys = cluster.scoped(anydb_ks);
    let pg = cluster.scoped(pg_ks);
    let store = OrgStore::new(sys);
    let engine = PgProvision::new(pg.clone(), KeyspaceId::new(3).expect("valid keyspace"));
    let budget = TimeoutBudget::empty();
    let req = DbRequest {
      source: 1,
      namespace: 0,
      binding: 2,
      ticket: 3,
    };
    let org = store
      .ensure_bound_org(req.source, req.binding, budget)
      .await?;
    let valkey = store
      .create_db(
        DbRequest { ticket: 7, ..req },
        &FakeValkey,
        "shared_name",
        b"valkey-fixture",
        budget,
      )
      .await?;
    let secret =
      ServerSecret::from_password(b"secret", b"fixture", SCRAM_DEFAULT_ITERATION)?.encode();
    let pg_receipt = store
      .create_db(req, &engine, "shared_name", secret.as_bytes(), budget)
      .await?;
    assert_ne!(valkey.resource.db_id, pg_receipt.resource.db_id);
    assert_ne!(valkey.login, pg_receipt.login);
    let catalog = Catalog::new(pg)?;
    let db = catalog
      .get_database(org, pg_receipt.resource.db_id, budget)
      .await?
      .expect("pg database");
    assert_eq!(
      db.name.as_str(),
      pg_receipt.resource.physical_name().as_str()
    );
    assert!(
      catalog
        .get_schema(org, db.db_id, SchemaId::new(1), budget)
        .await?
        .is_some(),
      "provisioned database must include its public schema"
    );
    let marker_key = MetaObjectKey::new(
      MetaKind::Extension,
      org,
      db.db_id,
      SchemaId::new(0),
      u64::MAX,
    );
    assert!(
      catalog.get_meta_object(marker_key, budget).await?.is_some(),
      "provisioned database must carry the strict ACL marker"
    );
    Ok(())
  })
}
