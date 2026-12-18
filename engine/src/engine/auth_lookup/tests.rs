//! Authentication cache tests.

use std::{error, rc::Rc};

use anydb_base::{EngineKind, KeyspaceId, TimeoutBudget, TimeoutCeiling, Tso};
use anydb_cdc::InvalidationKey;
use anydb_engine_spi::{EngineAuthSpi, EngineLoginReq};
use anydb_kv::KeyspaceCodec;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use hio_sync::AbortSource;

use crate::{EngineCtx, PgOrgAuth, RuntimeInvalidation};

type TestResult = Result<(), Box<dyn error::Error>>;

fn mock_engine() -> Result<EngineCtx<MockTiKvClient>, Box<dyn error::Error>> {
  let cluster = MockCluster::new();
  let cfg = AnyDbConfig::default();
  let codec = cluster.add_keyspace(&cfg.keyspace);
  let id = KeyspaceId::new(codec.id.unwrap_or(1).min(0x00FF_FFFF))?;
  let keyspace = KeyspaceCodec::new(id, &codec.name);
  Ok(EngineCtx::from_backend(
    MockTiKvClient::new(cluster, keyspace),
    &cfg,
  )?)
}

async fn login_with(
  auth: &PgOrgAuth<MockTiKvClient>,
  role: &str,
  db: &str,
  org: &str,
) -> Result<String, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let token = abort.token();
  let res = auth
    .resolve_auth(
      &EngineLoginReq {
        engine: EngineKind::Pg,
        role_name: role,
        database_name: db,
        org_hint: Some(org),
        sni_host: None,
        is_tls: false,
        default_org: Some(org),
      },
      TimeoutBudget::empty(),
      &token,
    )
    .await?;
  Ok(res.identity.db_name.to_string())
}

#[test]
fn org_cache_dual_limit_eviction_and_domain_isolation() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(mock_engine()?);
    let auth = PgOrgAuth::new(Rc::clone(&engine), 0, None)?;

    for idx in 0..5 {
      let t_name = format!("cap_t_{idx}");
      let d_name = format!("cap_db_{idx}");
      let r_name = format!("cap_u_{idx}");
      let _ = engine
        .seed(&t_name, &d_name, &r_name, TimeoutCeiling::default())
        .await?;
    }

    engine.set_org_cache_limit(3, 64 * 1024 * 1024);
    for idx in 0..5 {
      let t_name = format!("cap_t_{idx}");
      let d_name = format!("cap_db_{idx}");
      let r_name = format!("cap_u_{idx}");
      assert_eq!(login_with(&auth, &r_name, &d_name, &t_name).await?, d_name);
    }
    let stat_entry = engine.org_cache_stat();
    assert!(stat_entry.entry_cnt <= 3);
    assert!(stat_entry.evict_cnt > 0);
    assert_eq!(
      login_with(&auth, "cap_u_0", "cap_db_0", "cap_t_0").await?,
      "cap_db_0"
    );

    engine.set_org_cache_limit(1_024, 64 * 1024 * 1024);
    let _ = login_with(&auth, "cap_u_0", "cap_db_0", "cap_t_0").await?;
    let single_org_bytes = engine.org_cache_stat().byte_cnt;
    let tight_byte_cap = single_org_bytes.saturating_add(128);
    engine.set_org_cache_limit(1_024, tight_byte_cap);
    let baseline_evict = engine.org_cache_stat().evict_cnt;
    for idx in 1..5 {
      let t_name = format!("cap_t_{idx}");
      let d_name = format!("cap_db_{idx}");
      let r_name = format!("cap_u_{idx}");
      assert_eq!(login_with(&auth, &r_name, &d_name, &t_name).await?, d_name);
    }
    let stat_byte = engine.org_cache_stat();
    assert!(stat_byte.byte_cnt <= tight_byte_cap);
    assert!(stat_byte.entry_cnt < 1_024);
    assert!(stat_byte.evict_cnt > baseline_evict);

    let (org, db, _) = engine
      .seed("dom_t", "dom_db", "dom_u", TimeoutCeiling::default())
      .await?;
    engine.set_org_cache_limit(1_024, 64 * 1024 * 1024);
    let _ = login_with(&auth, "dom_u", "dom_db", "dom_t").await?;
    let warm = engine.org_cache_stat();
    assert!(warm.sys_entry_cnt >= 1);
    assert!(warm.pg_entry_cnt >= 1);

    engine.apply_runtime_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::Database {
        org_id: org.org_id,
        db_id: db.db_id,
      },
      Tso::new(10),
    ));
    assert_eq!(engine.org_cache_stat().sys_entry_cnt, warm.sys_entry_cnt);

    let pg_before_sys = engine.org_cache_stat().pg_entry_cnt;
    engine.apply_runtime_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::Org { org_id: org.org_id },
      Tso::new(20),
    ));
    let after_sys = engine.org_cache_stat();
    assert_eq!(after_sys.sys_entry_cnt, warm.sys_entry_cnt - 1);
    assert_eq!(after_sys.pg_entry_cnt, pg_before_sys);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
