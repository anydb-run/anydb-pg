use anydb_pg_engine::PgOrgAuth;
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::{EngineAuthSpi, EngineLoginReq, SessionIdentity};
use anydb_spi_type::EngineId;
use hio_sync::AbortSource;

pub(super) async fn login<B: KvStore + Clone + 'static>(
  auth: &PgOrgAuth<B>,
  org: &str,
  role: &str,
  db: &str,
) -> Result<SessionIdentity, String> {
  let abort = AbortSource::new();
  let req = EngineLoginReq {
    engine_id: EngineId::PG,
    principal_name: role,
    database_name: db,
    tenant_hint: Some(org),
    sni_host: None,
    is_tls: false,
    default_tenant: Some(org),
  };
  auth
    .resolve_auth(&req, None, &abort.token())
    .await
    .map(|lookup| lookup.identity)
    .map_err(|err| format!("{err:?}"))
}
