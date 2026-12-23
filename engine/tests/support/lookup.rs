use std::error;

use anydb_pg_engine::{EmbedSqlSession, PgOrgAuth};
use anydb_pg_proto::AuthLookup;
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::{EngineAuthSpi, EngineLoginReq, Error as TenantErr};
use anydb_spi_type::EngineId;
use hio_sync::AbortSource;

use crate::simple;

pub(super) async fn exec<B: KvStore + Clone + 'static>(
  session: &mut EmbedSqlSession<B>,
  query: &str,
) -> Result<(), Box<dyn error::Error>> {
  simple::exec(session, query).await.map(|_| ())
}

pub(super) async fn login_with<B: KvStore + Clone + 'static>(
  auth: &PgOrgAuth<B>,
  role: &str,
  database: &str,
  org: &str,
) -> Result<AuthLookup, TenantErr> {
  let abort = AbortSource::new();
  let token = abort.token();
  auth
    .resolve_auth(
      &EngineLoginReq {
        engine_id: EngineId::PG,
        principal_name: role,
        database_name: database,
        tenant_hint: Some(org),
        sni_host: None,
        is_tls: false,
        default_tenant: Some(org),
      },
      None,
      &token,
    )
    .await
}
