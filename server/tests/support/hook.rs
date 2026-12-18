//! Cluster hook of a server under test that wires no cluster stream.

use anydb_pg_server::{
  Result,
  cluster::{CancelListenerSpi, ClusterHookSpi, NotifyListenerSpi, WireCancel},
};

/// Listener that never observes a cluster change.
pub struct NoListener;

impl NotifyListenerSpi for NoListener {
  async fn poll(&mut self) -> Result<()> {
    Ok(())
  }
}

impl CancelListenerSpi for NoListener {
  async fn poll(&mut self) -> Result<()> {
    Ok(())
  }

  fn take_pid_li(&mut self) -> Vec<u32> {
    Vec::new()
  }

  fn take_wire_cancel_li(&mut self) -> Vec<WireCancel> {
    Vec::new()
  }
}

/// Hook of a standalone server: every builder explicitly wires nothing.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoHook;

impl ClusterHookSpi for NoHook {
  type Notify = NoListener;
  type Cancel = NoListener;

  async fn notify_listener(&mut self) -> Result<Option<Self::Notify>> {
    Ok(None)
  }

  async fn cancel_listener(&mut self) -> Result<Option<Self::Cancel>> {
    Ok(None)
  }

  async fn forward_cancel(&self, _target_node_id: u32, _pid: u32, _secret: &[u8]) -> Result<()> {
    Ok(())
  }
}
