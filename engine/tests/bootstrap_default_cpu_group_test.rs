//! Default CPU group seeding during fresh cluster bootstrap.

use std::{error, rc::Rc};

use anydb_admin_core::{AdminIdentity, GroupAdminSpi as _};
use anydb_base::{KeyspaceId, RoleId, RoleScope, TimeoutBudget, Tso, cpu::ORG_WEIGHT_DEFAULT};
use anydb_kv::KeyspaceCodec;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_org::{DEFAULT_ORG, seed_org_id};
use anydb_pg_engine::{AnyDbInstance, EngineCtx};
use anydb_plugin_spi::PluginSet;
use anydb_runtime::AnyDbConfig;
use anydb_runtime_mock::MockCdcFeed;
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;
type MockSetup = (MockCluster, EngineCtx<MockTiKvClient>);

fn platform_identity() -> AdminIdentity {
  AdminIdentity {
    org_id: seed_org_id(DEFAULT_ORG),
    org_name: DEFAULT_ORG.to_owned(),
    role_id: RoleId::new(1),
    role_name: String::from("system"),
    user_id: None,
    scope: RoleScope::ClusterSuperuser,
    platform: true,
  }
}

fn mock_engine(cfg: &AnyDbConfig) -> Result<MockSetup, Box<dyn error::Error>> {
  let cluster = MockCluster::new();
  let codec = cluster.add_keyspace(&cfg.keyspace);
  let id = KeyspaceId::new(codec.id.unwrap_or(1).min(0x00FF_FFFF))?;
  let keyspace = KeyspaceCodec::new(id, &codec.name);
  let engine = EngineCtx::from_backend(MockTiKvClient::new(cluster.clone(), keyspace), cfg)?;
  Ok((cluster, engine))
}

#[test]
fn bootstrap_seeds_default_cpu_groups_and_preserves_operator_override() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let (cluster, engine) = mock_engine(&cfg)?;
    let instance: AnyDbInstance<MockTiKvClient, MockCdcFeed, MockCluster> =
      AnyDbInstance::from_engine(
        cfg,
        engine,
        &PluginSet::new(),
        Tso::ZERO,
        Rc::new(cluster),
      )
      .await?;
    let engine = instance.engine_handle();
    let plane = engine.admin_plane();
    let budget = TimeoutBudget::empty();
    let default_org = seed_org_id(DEFAULT_ORG);

    // Fresh bootstrap seeds built-in groups 1 and 2.
    let g1 = plane.get_group(1, budget).await?;
    let g2 = plane.get_group(2, budget).await?;
    assert_eq!(g1.map(|g| g.cpu_ms), Some(1_000));
    assert_eq!(g2.map(|g| g.cpu_ms), Some(30_000));

    let (limit, weight) = plane.effective_policy(None, default_org, budget).await?;
    assert_eq!(limit.get(), 1_000);
    assert_eq!(weight, ORG_WEIGHT_DEFAULT);

    // Re-running bootstrap must not overwrite operator-configured limits.
    let plat = platform_identity();
    plane.set_group(&plat, 1, 600_000, budget).await?;
    engine.init_default_cpu_groups().await?;
    let g1_after = plane.get_group(1, budget).await?;
    assert_eq!(g1_after.map(|g| g.cpu_ms), Some(600_000));

    instance.shutdown().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))
}
