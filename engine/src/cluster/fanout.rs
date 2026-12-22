//! Lock-free single-producer-single-consumer fanout of `SYS_NOTIFY_LOG` and
//! `SYS_CANCEL_SIGNAL` events from the Infra core's single CDC stream to each
//! SQL worker core.

use core::slice::from_ref;

use anydb_base::{DatabaseId, OrgId, TimeoutBudget, Tso, tso_physical_ms};
use anydb_catalog::{CancelAuth, CancelReason, CancelSignal, WireSecret, cancel_signal_prefix};
use anydb_cdc::CdcChange;
use anydb_engine_spi::ChangeOp;
use anydb_spi_kv::KvStore;
use anydb_pg_server::{
  Error as AnydbPgServerError, Result as ServerResult,
  cluster::WireCancel,
  notify::{Notification, NotifySender, decode_notification_tag, parse_notify_log_key},
};
use hio_chan::{AsyncRx, AsyncTx, spsc};

use crate::engine::{EngineCtx, node_id_wire};

/// Capacity of each per-worker notification or cancel fanout ring.
pub(crate) const SIGNAL_FANOUT_CAP: usize = 256;

/// One decoded `SYS_NOTIFY_LOG` row broadcast by the Infra core.
///
/// Uses owned `String` fields so the message is `Send` across `hio` SPSC rings.
#[derive(Debug, Clone)]
pub struct NodeNotifyMsg {
  /// Wire sender pid encoded in the notification value.
  pub sender_pid: u32,
  /// Full `(node_id, core_id, pid)` sender identity for echo suppression.
  pub sender: NotifySender,
  /// Owning organization.
  pub org: OrgId,
  /// Owning database.
  pub db: DatabaseId,
  /// Notification channel name.
  pub channel: String,
  /// Notification payload text.
  pub payload: String,
}

/// One decoded `SYS_CANCEL_SIGNAL` action fanned out by the Infra core.
#[derive(Debug, Clone)]
pub enum NodeCancelMsg {
  /// Node-wide broadcast (row already deleted once on Infra).
  Node(CancelReason),
  /// Wire cancel request verified against each worker's registry (row deleted once on Infra).
  Wire {
    /// Target wire backend pid.
    pid: u32,
    /// Cancel secret sent by the client.
    secret: WireSecret,
  },
  /// Trusted in-process cancel signal (row deleted by whichever worker owns `pid`).
  Trusted {
    /// Storage key to reclaim once matched.
    key: Vec<u8>,
    /// Target backend pid.
    pid: u32,
    /// Cancel or terminate reason.
    reason: CancelReason,
  },
}

/// Infra-side sender pair delivering notify and cancel events to one worker core.
pub(crate) struct NodeSignalTx {
  pub(crate) notify_tx: AsyncTx<spsc::Ring<NodeNotifyMsg>>,
  pub(crate) cancel_tx: AsyncTx<spsc::Ring<NodeCancelMsg>>,
}

/// Worker-side receiver pair fed by the Infra core's single CDC stream.
pub struct NodeSignalRx {
  /// Lock-free notification stream.
  pub notify_rx: AsyncRx<spsc::Ring<NodeNotifyMsg>>,
  /// Lock-free cancel-signal stream.
  pub cancel_rx: AsyncRx<spsc::Ring<NodeCancelMsg>>,
}

/// Allocates one lock-free `(tx, rx)` fanout pair for one SQL worker core.
#[must_use]
pub(crate) fn signal_fanout_pair() -> (NodeSignalTx, NodeSignalRx) {
  let (notify_tx, notify_rx) = spsc::bounded_async::<NodeNotifyMsg>(SIGNAL_FANOUT_CAP);
  let (cancel_tx, cancel_rx) = spsc::bounded_async::<NodeCancelMsg>(SIGNAL_FANOUT_CAP);
  (
    NodeSignalTx {
      notify_tx,
      cancel_tx,
    },
    NodeSignalRx {
      notify_rx,
      cancel_rx,
    },
  )
}

/// Delivers one fanned-out notification to `engine`, suppressing publisher echo.
pub(super) fn deliver_fanout_notify<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  msg: NodeNotifyMsg,
) {
  if msg.sender.node_id == node_id_wire(engine.node_id)
    && u32::try_from(engine.cluster.core_id.get()).ok() == Some(msg.sender.core_id)
  {
    return;
  }
  let Ok(notification) = Notification::new(&msg.channel, &msg.payload) else {
    return;
  };
  engine
    .tier2
    .deliver_from(msg.sender_pid, msg.org, msg.db, from_ref(&notification));
}

/// Applies one fanned-out cancel message to `engine`, populating `pid_li` or `wire_li`.
pub(super) async fn apply_fanout_cancel<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  msg: NodeCancelMsg,
  pid_li: &mut Vec<u32>,
  wire_li: &mut Vec<WireCancel>,
) -> ServerResult<()> {
  match msg {
    NodeCancelMsg::Node(reason) => {
      pid_li.extend(engine.cancel_node_backend_li(reason));
    }
    NodeCancelMsg::Wire { pid, secret } => {
      wire_li.push(WireCancel { pid, secret });
    }
    NodeCancelMsg::Trusted { key, pid, reason } => {
      if engine.cancel_backend_with(pid, reason) {
        engine
          .catalog
          .kv
          .delete_raw_li(&[key], TimeoutBudget::empty())
          .await
          .map_err(|_| AnydbPgServerError::State("cancel signal delete failed"))?;
        pid_li.push(pid);
      }
    }
  }
  Ok(())
}

/// Decodes and fans out `SYS_NOTIFY_LOG` and `SYS_CANCEL_SIGNAL` rows from the
/// Infra core's single CDC batch to every worker core's lock-free ring.
///
/// Prefers `resolved_ts` for cancel-signal expiry checks so idle heartbeats
/// Never allocates external TSO timestamps inside the hot fanout path.
pub(crate) async fn dispatch_infra_signal_li<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  change_li: &[CdcChange],
  resolved_ts: Tso,
  tx_li: &mut [Option<NodeSignalTx>],
) {
  if change_li.is_empty() || tx_li.is_empty() {
    return;
  }
  let node_pid = engine.node_pid_u32();
  let cancel_prefix = cancel_signal_prefix(super::node_id_of_pid(node_pid));
  let mut cached_now_ms: Option<u64> =
    (resolved_ts.get() != 0).then(|| tso_physical_ms(resolved_ts.get()));
  let mut delete_li: Vec<Vec<u8>> = Vec::new();
  let mut cancel_out_li: Vec<NodeCancelMsg> = Vec::new();

  for change in change_li {
    if change.op != ChangeOp::Put {
      continue;
    }
    let Some(value) = change.value.as_deref() else {
      continue;
    };
    if let Some(parsed) = parse_notify_log_key(&change.key) {
      if let Ok((sender_pid, sender, notification)) = decode_notification_tag(value) {
        let msg = NodeNotifyMsg {
          sender_pid,
          sender,
          org: parsed.org,
          db: parsed.db,
          channel: notification.channel().to_owned(),
          payload: notification.payload().to_owned(),
        };
        for tx in tx_li.iter().flatten() {
          let _ = tx.notify_tx.try_send(msg.clone());
        }
      }
      continue;
    }
    if !change.key.starts_with(&cancel_prefix) {
      continue;
    }
    let now_ms = match cached_now_ms {
      Some(ms) => ms,
      None => match engine.store.tso.tso().await {
        Ok(ts) => {
          let ms = tso_physical_ms(ts);
          cached_now_ms = Some(ms);
          ms
        }
        Err(err) => {
          log::warn!("anydb: infra cancel signal timestamp failed: {err}");
          continue;
        }
      },
    };
    let Ok(signal) = CancelSignal::decode(value) else {
      delete_li.push(change.key.clone());
      continue;
    };
    if !signal.is_live(now_ms) {
      delete_li.push(change.key.clone());
      continue;
    }
    if signal.pid == node_pid {
      delete_li.push(change.key.clone());
      if signal.admits(signal.pid, None) {
        cancel_out_li.push(NodeCancelMsg::Node(signal.reason));
      }
      continue;
    }
    match signal.auth {
      CancelAuth::WireSecret(secret) => {
        delete_li.push(change.key.clone());
        cancel_out_li.push(NodeCancelMsg::Wire {
          pid: signal.pid,
          secret,
        });
      }
      CancelAuth::Trusted => {
        cancel_out_li.push(NodeCancelMsg::Trusted {
          key: change.key.clone(),
          pid: signal.pid,
          reason: signal.reason,
        });
      }
    }
  }

  if !delete_li.is_empty()
    && let Err(err) = engine
      .catalog
      .kv
      .delete_raw_li(&delete_li, TimeoutBudget::empty())
      .await
  {
    log::warn!("anydb: infra cancel signal delete failed: {err}");
    // Preserve delete-before-deliver semantics for wire/node signals on failure.
    cancel_out_li.retain(|msg| matches!(msg, NodeCancelMsg::Trusted { .. }));
  }

  for msg in cancel_out_li {
    for tx in tx_li.iter().flatten() {
      let _ = tx.cancel_tx.try_send(msg.clone());
    }
  }
}
