//! Ordered CDC invalidation delivery across independent nodes.
//!
//! Two `EngineCtx<MockTiKvClient>` nodes share only the TiKV mock cluster. The Infra core polls
//! the committed stream through `engine/cdc`, projects each change onto the
//! worker invalidation families, and the second node applies the drained events
//! without any node-to-node RPC.

use std::{error, rc::Rc};

use anydb_autoid::{AutoIdKey, AutoIdKind, AutoIdStore, TiKvAutoIdStore};
use anydb_base::{
  ColId, DatabaseId, EngineKind, Error, OrgId, RoleId, RoleScope, SchemaId, SqlType, TableId,
  TierPolicy, TimeoutBudget, TimeoutCeiling, Tso, now_ms,
};
use anydb_catalog::{ColumnMeta, ReplicaIdentity, TableKey};
use anydb_cdc::{InvalidationKey, WatchPayload};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_net::CancelRegistry;
use anydb_pg_engine::{
  AnyDbBuilder, EmbedSqlSession, RuntimeInvalidation, auth::auth_lookup, cluster::LocalAbortHook,
};
use anydb_pg_proto::SqlSessionSpi;
use anydb_pg_server::{CancelSecret, IdlePoolGroup};
use anydb_runtime::{AnyDbConfig, Error as AnydbError};
use cdc::{rt, scalar};
use flaky_feed::FlakyFeed;
use hio_sync::AbortSource;
use hipstr::LocalHipStr;
use simple::exec;
use support::SimEngine;
use watch::{drain_after_commit, drain_in_order};

use crate::{cdc, flaky_feed, simple, support, watch};

type TestResult = Result<(), Box<dyn error::Error>>;

/// Worker cores needed to prove per-core invalidation delivery.
const WORKER_CORE_CNT: usize = 3;


fn partition_table(
  org_id: u64,
  db_id: u64,
  schema_id: u64,
  table_id: u64,
) -> anydb_catalog::TableMeta {
  anydb_catalog::TableMeta {
    org_id: OrgId::new(org_id),
    db_id: DatabaseId::new(db_id),
    schema_id: SchemaId::new(schema_id),
    table_id: TableId::new(table_id),
    name: "t".into(),
    pg_oid: 20_000,
    phys_table_id: 1024,
    scope_id: None,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: vec![ColumnMeta::new(ColId::new(1), "id", SqlType::Int8)],
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}


async fn lookup(
  auth: &anydb_pg_engine::PgOrgAuth<MockTiKvClient>,
  role: &str,
  database: &str,
  org: &str,
) -> Result<anydb_pg_proto::AuthLookup, anydb_base::Error> {
  use anydb_engine_spi::EngineAuthSpi;
  let abort = AbortSource::new();
  let token = abort.token();
  auth
    .resolve_auth(
      &anydb_engine_spi::EngineLoginReq {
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


async fn bind_disabled_user_session(
  engine: &Rc<support::MockEngine>,
  instance: &mut support::MockInstance,
  org: &anydb_org::OrgMeta,
  db: &anydb_catalog::DatabaseMeta,
  role_name: &str,
  user_name: &str,
) -> Result<
  (
    anydb_base::UserId,
    anydb_pg_engine::EmbedSqlSession<MockTiKvClient>,
  ),
  Box<dyn error::Error>,
> {
  let store = engine.org_store()?;
  let budget = TimeoutBudget::empty();
  let role = engine
    .create_role(
      org.org_id,
      db.db_id,
      role_name,
      RoleScope::DatabaseScoped,
      None,
    )
    .await?;
  let (user, _) = store
    .create_user(org.org_id, user_name, Some(db.db_id), budget)
    .await?;
  store
    .bind_login(
      org.org_id,
      user.user_id,
      EngineKind::Pg,
      role.role_id,
      budget,
    )
    .await?;
  let bound = store
    .get_role(org.org_id, EngineKind::Pg, role.role_id, budget)
    .await?
    .ok_or("missing bound role")?;
  let auth = auth_lookup(org.clone(), db.clone(), bound).identity;
  assert_eq!(auth.user_id, Some(user.user_id));
  let event_li = drain_after_commit(instance).await?;
  for (_, event) in event_li {
    engine.apply_invalidation(event);
  }
  let mut session = EmbedSqlSession::new(Rc::clone(engine), auth);
  exec(&mut session, "SELECT 1").await?;
  Ok((user.user_id, session))
}


#[path = "cdc_invalidation/core_cases.rs"]
mod core_cases;
#[path = "cdc_invalidation/scope_cases.rs"]
mod scope_cases;
#[path = "cdc_invalidation/user_and_gap.rs"]
mod user_and_gap;
