use anydb_base::{EngineKind, TimeoutBudget};
use anydb_engine_spi::{EngineAuthSpi, EngineLoginReq, SessionIdentity};
use anydb_spi_kv::KvStore;
use anydb_pg_engine::PgOrgAuth;
use hio_sync::AbortSource;

pub(super) async fn login<B: KvStore + Clone + 'static>(
  auth: &PgOrgAuth<B>,
  org: &str,
  role: &str,
  db: &str,
) -> Result<SessionIdentity, String> {
  let abort = AbortSource::new();
  let req = EngineLoginReq {
    engine: EngineKind::Pg,
    role_name: role,
    database_name: db,
    org_hint: Some(org),
    sni_host: None,
    is_tls: false,
    default_org: Some(org),
  };
  auth
    .resolve_auth(&req, TimeoutBudget::empty(), &abort.token())
    .await
    .map(|lookup| lookup.identity)
    .map_err(|err| format!("{err:?}"))
}
