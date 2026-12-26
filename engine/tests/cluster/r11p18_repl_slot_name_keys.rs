//! r11p18: the cluster coordination cache decodes full-name slot keys.

use std::{error, rc::Rc};

use anydb_base::{OrgId, TimeoutBudget, TimeoutCeiling, tso_physical_ms};
use anydb_catalog::repl_slot_key;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, QueryOutcome, auth::try_auth_lookup};
use anydb_pg_repl::SlotState;
use hio::MockRuntime;

use crate::{
  simple::exec,
  stack::on_test_stack,
  support::{self, SimEngine},
};

type TestResult = Result<(), Box<dyn error::Error>>;

fn slot_names(out: &QueryOutcome) -> Vec<String> {
  let mut name_li: Vec<String> = out
    .row_li
    .iter()
    .filter_map(|row| row.first().and_then(|value| value.as_ref()))
    .map(|raw| String::from_utf8_lossy(raw).into_owned())
    .collect();
  name_li.sort();
  name_li
}

#[test]
fn cluster_view_lists_distinct_slot_names_after_restart() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node = Rc::new(support::mock_engine(&cfg)?);
      let peer = Rc::new(node.clone_core(&cfg)?);
      let (org, db, role) = node
        .seed(
          "r11p18_t",
          "r11p18_db",
          "r11p18_u",
          TimeoutCeiling::default(),
        )
        .await?;
      let tid = OrgId::new(org.tenant_id);
      let did = db.db_id;
      let mut auth = try_auth_lookup(org, db, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity
        .clone();
      auth.is_superuser = true;
      let max_name = "a".repeat(63);
      let name_li = ["slot_pref", "slot_pref_x", max_name.as_str()];
      let ts = node.probe().tso.tso().await?;
      let now_ms = tso_physical_ms(ts);
      for name in name_li {
        let mut slot = SlotState::try_new(name, "pgoutput", 0x1000)?;
        slot.acquire(7, now_ms, 60_000)?;
        node
          .probe()
          .kv
          .put_raw(
            &repl_slot_key(tid.get(), did.get(), name),
            &slot.encode()?,
            TimeoutBudget::empty(),
          )
          .await?;
      }

      // A fresh core rebuilding the cache after a restart must decode every
      // row from its own full-name key.
      peer.refresh_cluster_view(TimeoutBudget::empty()).await?;
      let mut sess = EmbedSqlSession::new(Rc::clone(&peer), auth);
      let out = exec(
        &mut sess,
        "SELECT application_name FROM pg_stat_replication",
      )
      .await?;
      let mut want = name_li
        .iter()
        .map(|name| (*name).to_owned())
        .collect::<Vec<_>>();
      want.sort();
      assert_eq!(slot_names(&out), want);

      // Removing one row leaves the other prefix-sharing slots intact.
      peer
        .probe()
        .kv
        .delete_raw_li(
          &[repl_slot_key(tid.get(), did.get(), "slot_pref")],
          TimeoutBudget::empty(),
        )
        .await?;
      peer.refresh_cluster_view(TimeoutBudget::empty()).await?;
      let out = exec(
        &mut sess,
        "SELECT application_name FROM pg_stat_replication",
      )
      .await?;
      let mut remaining = vec![String::from("slot_pref_x"), max_name];
      remaining.sort();
      assert_eq!(slot_names(&out), remaining);
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}
