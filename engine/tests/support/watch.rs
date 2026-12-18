use std::error;

use anydb_cdc::WatchEvent;

use crate::support::MockInstance;

/// Drain each virtual worker in publication order.
pub(super) fn drain_in_order(instance: &MockInstance) -> Vec<(usize, WatchEvent)> {
  let mut out_li = Vec::new();
  for core in 1..instance.core_cnt() {
    out_li.extend(
      instance
        .drain_watch(core)
        .into_iter()
        .map(|event| (core, event)),
    );
  }
  out_li
}

pub(super) async fn drain_after_commit(
  instance: &mut MockInstance,
) -> Result<Vec<(usize, WatchEvent)>, Box<dyn error::Error>> {
  let mut out_li = Vec::new();
  let mut idle = 0_u32;
  for _ in 0..64 {
    instance.infra_tick().await?;
    let batch = drain_in_order(instance);
    if batch.is_empty() {
      idle += 1;
      if idle >= 3 {
        break;
      }
    } else {
      idle = 0;
      out_li.extend(batch);
    }
  }
  Ok(out_li)
}
