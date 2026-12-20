//! Per-topology wiring for the lock-free sharded coprocessor cache mesh.

use anydb_kv::{CoprCacheCfg, TiKvClient};
use anydb_runtime::{Error, Result};
use hio::chan::{MAsyncRx, mpmc};

/// One worker core's installer closure for its coprocessor cache shard.
pub(super) type Installer = Box<dyn FnOnce() + Send>;

/// Single-slot handoff delivering one cache shard installer to its worker core.
pub(super) type SlotRx = MAsyncRx<mpmc::One<Installer>>;

/// RAII guard stopping the current core's cache shard task on every exit path.
pub(super) struct ShardGuard {
  active: bool,
}

impl Drop for ShardGuard {
  fn drop(&mut self) {
    if self.active {
      TiKvClient::clear_copr_cache_shard();
    }
  }
}

/// Builds the cross-core SPSC mesh slots for `worker_cnt` SQL worker cores.
pub(super) fn prepare_slots(cfg: CoprCacheCfg, worker_cnt: usize) -> Result<Vec<SlotRx>> {
  let installer_li = TiKvClient::build_copr_cache_mesh(cfg, worker_cnt)
    .map_err(|err| Error::Runtime(Box::new(format!("copr cache mesh init failed: {err}"))))?;
  let mut slot_li = Vec::with_capacity(installer_li.len());
  for installer in installer_li {
    let (tx, rx) = mpmc::one_async::<Installer>();
    tx.try_send(Box::new(installer)).map_err(|_| {
      Error::Runtime(Box::new(String::from(
        "copr cache installer routing failed",
      )))
    })?;
    slot_li.push(rx);
  }
  Ok(slot_li)
}

/// Installs one worker core's cache shard before its `TiKvClient` is created.
pub(super) fn install(installer: Option<Installer>) -> ShardGuard {
  let Some(run) = installer else {
    return ShardGuard { active: false };
  };
  run();
  ShardGuard { active: true }
}
