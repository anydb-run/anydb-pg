//! Attached tenant-scope idle-pool abort and slot reuse integration test.

use core::cell::Cell;
use std::time::Duration;

use anydb_base::{AuthCredential, OrgId};
use anydb_net::Shutdown;
use anydb_pg_proto::{AuthLookup, FeMessage, ServerSecret};
use anydb_pg_server::{IdlePoolGroup, Server};
use anydb_spi_tenant::{
  AuthSession, CapMask, ConnLease, EngineAuthSpi, EngineLoginReq, SessionIdentity, TenantGate,
  TenantResult,
};
use anydb_spi_type::{
  DatabaseId as SpiDatabaseId, DeadlineMs, EngineId, PrincipalId, ResourceId, TenantId,
};
use hio_exec::sleep;
use hio_sync::AbortToken;
use support::{
  PASSWORD, USER,
  client::Client,
  harness::{bind, cfg},
  hook::NoHook,
  repl::MockOpen,
  wire::{expect_command, expect_ready, expect_tag, expect_value},
};

use crate::support;

struct MultiTenantAuth {
  cred: AuthCredential,
  seq: Cell<u64>,
}

impl EngineAuthSpi for MultiTenantAuth {
  type Lookup = AuthLookup;

  fn check_gate(&self, _tenant_id: TenantId) -> TenantGate {
    TenantGate::default()
  }

  async fn authorize(
    &self,
    _session: &AuthSession,
    _resource_id: ResourceId,
    _cap: CapMask,
    _deadline: Option<DeadlineMs>,
    _abort: &AbortToken,
  ) -> TenantResult<bool> {
    Ok(true)
  }

  async fn resolve_auth(
    &self,
    req: &EngineLoginReq<'_>,
    _deadline: Option<DeadlineMs>,
    _abort: &AbortToken,
  ) -> TenantResult<Self::Lookup> {
    let org_name = req.resolve().tenant_name.unwrap_or("acme");
    let tenant_id = match org_name {
      "org_a" => TenantId::new(10).expect("tenant 10"),
      "org_b" => TenantId::new(20).expect("tenant 20"),
      _ => return Err(anydb_spi_tenant::TenantErr::InvalidCredential),
    };
    Ok(AuthLookup {
      identity: SessionIdentity {
        engine_id: EngineId::PG,
        tenant_id,
        tenant_name: org_name.into(),
        db_id: SpiDatabaseId::new(1),
        db_name: "appdb".into(),
        principal_id: PrincipalId::new(3).expect("principal"),
        principal_name: USER.into(),
        is_superuser: false,
        is_system: false,
        can_replicate: false,
        require_tls: false,
        timeout_ceiling_ms: u64::MAX,
      },
      valid_until_us: None,
      credential: self.cred.clone(),
      bypass_rls: false,
      org_cap: 0,
      engine_cap: 0,
      db_cap: 0,
      role_cap: None,
    })
  }

  async fn acquire_conn_lease(
    &self,
    lookup: &Self::Lookup,
    _deadline: Option<DeadlineMs>,
    _abort: &AbortToken,
  ) -> TenantResult<ConnLease> {
    let next = self.seq.get() + 1;
    self.seq.set(next);
    Ok(ConnLease::new(
      lookup.identity.tenant_id,
      lookup.identity.principal_id,
      EngineId::PG,
      next,
    ))
  }

  async fn release_conn_lease(&self, _lease: ConnLease) -> TenantResult<()> {
    Ok(())
  }
}

#[hio::test]
async fn idle_pool_group_attach_tenant_scope_abort_and_slot_reuse() {
  let mut config = cfg(true);
  config.idle_sweep = Duration::from_millis(10);
  config.idle_park_delay = Duration::ZERO;
  config.deep_idle = Duration::from_secs(30);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let stop = Shutdown::new();
  let server_stop = stop.clone();
  let idle_group = IdlePoolGroup::default();
  let secret =
    ServerSecret::from_password(PASSWORD.as_bytes(), b"0123456789abcdef", 4_096).expect("secret");
  let auth = MultiTenantAuth {
    cred: AuthCredential::ScramSha256(secret.encode().into_bytes()),
    seq: Cell::new(0),
  };
  let server = Server::new(config, auth, None, NoHook)
    .expect("server")
    .with_idle_group(idle_group.clone());
  let server_task = async move {
    server
      .run(listener, server_stop, MockOpen)
      .await
      .expect("server run");
  };

  let client_stop = stop.clone();
  let client = async move {
    let org_a = OrgId::new(10);
    let org_b = OrgId::new(20);
    let org_c = OrgId::new(30);

    let mut a1 = Client::dial(addr).await.expect("dial a1");
    a1.login_with(
      &[("user", "alice@org_a"), ("database", "appdb")],
      PASSWORD,
      0x0003_0000,
    )
    .await
    .expect("login a1");
    let mut a2 = Client::dial(addr).await.expect("dial a2");
    a2.login_with(
      &[("user", "alice@org_a"), ("database", "appdb")],
      PASSWORD,
      0x0003_0000,
    )
    .await
    .expect("login a2");
    let mut b1 = Client::dial(addr).await.expect("dial b1");
    b1.login_with(
      &[("user", "alice@org_b"), ("database", "appdb")],
      PASSWORD,
      0x0003_0000,
    )
    .await
    .expect("login b1");

    // Wait until all three idle connections park under the listener's attached tenant index.
    for _ in 0..100 {
      if idle_group.count_scope(org_a, None, None) == 2
        && idle_group.count_scope(org_b, None, None) == 1
      {
        break;
      }
      sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(idle_group.count_scope(org_a, None, None), 2);
    assert_eq!(idle_group.count_scope(org_b, None, None), 1);

    // Unknown tenant abort affects zero slots and leaves `org_b` parked cleanly.
    assert_eq!(idle_group.abort_scope(org_c, None, None), 0);

    // Abort only `org_a` via the attached tenant index (`wake.is_some()`).
    assert_eq!(idle_group.abort_scope(org_a, None, None), 2);
    for _ in 0..100 {
      if idle_group.count_scope(org_a, None, None) == 0 {
        break;
      }
      sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(idle_group.count_scope(org_a, None, None), 0);
    assert_eq!(idle_group.count_scope(org_b, None, None), 1);

    // Duplicate abort for `org_a` touches zero slots; `b1` remains usable.
    assert_eq!(idle_group.abort_scope(org_a, None, None), 0);
    b1.query("SELECT 1").await.expect("b1 survives");
    assert_eq!(expect_tag(&mut b1, b'T').await.tag(), b'T');
    assert_eq!(expect_value(&mut b1).await, "1");
    assert_eq!(expect_command(&mut b1).await, "SELECT 1");
    assert_eq!(expect_ready(&mut b1).await, b'I');

    // Reusing a slot for `org_a` keeps tenant isolation intact.
    let mut a3 = Client::dial(addr).await.expect("dial a3");
    a3.login_with(
      &[("user", "alice@org_a"), ("database", "appdb")],
      PASSWORD,
      0x0003_0000,
    )
    .await
    .expect("login a3");
    for _ in 0..100 {
      if idle_group.count_scope(org_a, None, None) == 1 {
        break;
      }
      sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(idle_group.count_scope(org_a, None, None), 1);
    assert_eq!(idle_group.abort_scope(org_c, None, None), 0);
    assert_eq!(idle_group.abort_scope(org_a, None, None), 1);

    drop((a1, a2, a3));
    b1.send(&FeMessage::Terminate).await.expect("terminate b1");
    client_stop.trigger();
  };
  hio::join(server_task, client).await;
}
