//! r15p4: `refresh_cluster_view` fails loudly on malformed `SYS_REPL_SLOT` keys
//! and corrupt `SlotState` rows instead of silently skipping them.

mod support;

use std::{error, rc::Rc};

use anydb_base::{TimeoutBudget, TimeoutCeiling, tso_physical_ms};
use anydb_catalog::{SYS_REPL_SLOT, repl_slot_key, table_prefix_with};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, auth::try_auth_lookup};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_pg_repl::SlotState;
use hio::MockRuntime;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn error::Error>>;

fn hex_of(key: &[u8]) -> String {
  const HEX: &[u8; 16] = b"0123456789abcdef";
  let mut out = String::with_capacity(key.len().saturating_mul(2));
  for &byte in key {
    out.push(HEX[usize::from(byte >> 4)] as char);
    out.push(HEX[usize::from(byte & 0x0f)] as char);
  }
  out
}

async fn repl_slot_name_li(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
) -> Result<Vec<String>, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let out_li = session
    .execute_simple(
      "SELECT application_name FROM pg_stat_replication",
      TimeoutBudget::empty(),
      &abort.token(),
    )
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
  let mut name_li = Vec::new();
  for out in out_li {
    if let ExecOutput::RowSet(batch) = out {
      for row in batch.row_li {
        if let Some(Some(raw)) = row.first() {
          name_li.push(String::from_utf8_lossy(raw).into_owned());
        }
      }
    }
  }
  name_li.sort();
  Ok(name_li)
}

#[test]
fn refresh_cluster_view_rejects_malformed_slot_key() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg)?);
    let (org, db, role) = engine
      .seed(
        "r15p4_k_t",
        "r15p4_k_db",
        "r15p4_k_u",
        TimeoutCeiling::default(),
      )
      .await?;
    let org_id = org.tenant_id;
    let db_id = db.db_id.get();
    let mut auth = try_auth_lookup(org, db, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity
      .clone();
    auth.is_superuser = true;

    let ts = engine.probe().tso.tso().await?;
    let now_ms = tso_physical_ms(ts);
    let mut live = SlotState::try_new("slot_live", "pgoutput", 0x1000)?;
    live.acquire(7, now_ms, 60_000)?;
    let mut expired = SlotState::try_new("slot_expired", "pgoutput", 0x1000)?;
    expired.acquire(8, 0, 0)?;

    // Expect `SlotState::encode(&self) -> Result<Vec<u8>>` from sibling r15p3.
    let live_raw = live.encode()?;
    let expired_raw = expired.encode()?;
    engine
      .probe()
      .kv
      .put_raw(
        &repl_slot_key(org_id, db_id, &live.name),
        &live_raw,
        TimeoutBudget::empty(),
      )
      .await?;
    engine
      .probe()
      .kv
      .put_raw(
        &repl_slot_key(org_id, db_id, &expired.name),
        &expired_raw,
        TimeoutBudget::empty(),
      )
      .await?;

    // Baseline: only the live slot is visible after refresh.
    engine.refresh_cluster_view(TimeoutBudget::empty()).await?;
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
    assert_eq!(repl_slot_name_li(&mut session).await?, vec!["slot_live"]);

    // Inject a truncated SYS_REPL_SLOT key that fails `parse_repl_slot_key`.
    let mut bad_key = table_prefix_with(SYS_REPL_SLOT, 5);
    bad_key.extend_from_slice(&[0x01, 0x02, 0x03, 0x04, 0x05]);
    engine
      .probe()
      .kv
      .put_raw(&bad_key, &live_raw, TimeoutBudget::empty())
      .await?;

    let err = engine
      .refresh_cluster_view(TimeoutBudget::empty())
      .await
      .err()
      .ok_or("malformed SYS_REPL_SLOT key must fail refresh_cluster_view")?;
    let msg = err.to_string();
    let bad_hex = hex_of(&bad_key);
    assert!(
      msg.contains("malformed SYS_REPL_SLOT key") && msg.contains(&bad_hex),
      "unexpected error message: {msg}"
    );

    // Removing the malformed key restores clean refresh with unchanged liveness filtering.
    engine
      .probe()
      .kv
      .delete_raw_li(&[bad_key], TimeoutBudget::empty())
      .await?;
    engine.refresh_cluster_view(TimeoutBudget::empty()).await?;
    assert_eq!(repl_slot_name_li(&mut session).await?, vec!["slot_live"]);
    Ok::<(), Box<dyn error::Error>>(())
  })
}

#[test]
fn refresh_cluster_view_rejects_corrupt_slot_state() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg)?);
    let (org, db, role) = engine
      .seed(
        "r15p4_v_t",
        "r15p4_v_db",
        "r15p4_v_u",
        TimeoutCeiling::default(),
      )
      .await?;
    let org_id = org.tenant_id;
    let db_id = db.db_id.get();
    let mut auth = try_auth_lookup(org, db, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity
      .clone();
    auth.is_superuser = true;

    let ts = engine.probe().tso.tso().await?;
    let now_ms = tso_physical_ms(ts);
    let mut live = SlotState::try_new("slot_live", "pgoutput", 0x1000)?;
    live.acquire(7, now_ms, 60_000)?;
    let unleased = SlotState::try_new("slot_unleased", "pgoutput", 0x1000)?;

    // Expect `SlotState::encode(&self) -> Result<Vec<u8>>` from sibling r15p3.
    let live_raw = live.encode()?;
    let unleased_raw = unleased.encode()?;
    engine
      .probe()
      .kv
      .put_raw(
        &repl_slot_key(org_id, db_id, &live.name),
        &live_raw,
        TimeoutBudget::empty(),
      )
      .await?;
    engine
      .probe()
      .kv
      .put_raw(
        &repl_slot_key(org_id, db_id, &unleased.name),
        &unleased_raw,
        TimeoutBudget::empty(),
      )
      .await?;

    let corrupt_key = repl_slot_key(org_id, db_id, "slot_corrupt");
    engine
      .probe()
      .kv
      .put_raw(&corrupt_key, &live_raw[..8], TimeoutBudget::empty())
      .await?;

    let err = engine
      .refresh_cluster_view(TimeoutBudget::empty())
      .await
      .err()
      .ok_or("corrupt SlotState must fail refresh_cluster_view")?;
    let msg = err.to_string();
    let corrupt_hex = hex_of(&corrupt_key);
    assert!(
      msg.contains("corrupt SlotState")
        && msg.contains(&corrupt_hex)
        && msg.contains("slot truncated"),
      "unexpected error message: {msg}"
    );

    // Replacing the corrupt row with a valid live slot restores clean refresh.
    let mut repaired = SlotState::try_new("slot_corrupt", "pgoutput", 0x1000)?;
    repaired.acquire(9, now_ms, 60_000)?;
    engine
      .probe()
      .kv
      .put_raw(&corrupt_key, &repaired.encode()?, TimeoutBudget::empty())
      .await?;
    engine.refresh_cluster_view(TimeoutBudget::empty()).await?;
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
    assert_eq!(
      repl_slot_name_li(&mut session).await?,
      vec!["slot_corrupt", "slot_live"]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })
}
