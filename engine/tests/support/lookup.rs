use std::error;

use anydb_base::{EngineKind, TimeoutBudget};
use anydb_engine_spi::{EngineAuthSpi, EngineLoginReq};
use anydb_kv_spi::KvStore;
use anydb_pg_engine::{EmbedSqlSession, PgOrgAuth};
use anydb_pg_proto::AuthLookup;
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
) -> Result<AuthLookup, anydb_base::Error> {
  let abort = AbortSource::new();
  let token = abort.token();
  auth
    .resolve_auth(
      &EngineLoginReq {
        engine: EngineKind::Pg,
        role_name: role,
        database_name: database,
        org_hint: Some(org),
        sni_host: None,
        is_tls: false,
        default_org: Some(org),
      },
      TimeoutBudget::empty(),
      &token,
    )
    .await
}
