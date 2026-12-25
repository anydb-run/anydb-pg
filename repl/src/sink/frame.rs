//! Frame queue, backpressure bound and keepalive emission.

use anydb_pg_proto::{PgOutputMsg, ReplMsg};

use crate::{
  error::{Error, Result},
  lsn::LsnTsoCodec,
  pgoutput::with_stream_xid,
  sink::{PgReplSink, ReplBackend, now_ms},
};

impl<B: ReplBackend + 'static> PgReplSink<B> {
  /// Queues one `pgoutput` message as an `XLogData` frame.
  ///
  /// The `'w'` header and the message body are written into one buffer, so the
  /// payload is never copied between a scratch vector and the frame.
  pub(super) fn queue_msg(&mut self, commit_ts: u64, message: PgOutputMsg<'_>) -> Result<()> {
    let body = self.encode_msg_body(commit_ts, message)?;
    self.push_body(body)
  }

  /// Encodes one `pgoutput` message as an `XLogData` payload without queueing it.
  pub(super) fn encode_msg_body(
    &mut self,
    commit_ts: u64,
    message: PgOutputMsg<'_>,
  ) -> Result<Vec<u8>> {
    let message = with_stream_xid(message, self.txn.active_xid());
    let mut body = self.take_frame_buffer();
    body.push(b'w');
    body.extend_from_slice(&LsnTsoCodec::commit_lsn(commit_ts).to_be_bytes());
    body.extend_from_slice(&LsnTsoCodec::end_lsn(commit_ts).to_be_bytes());
    body.extend_from_slice(&LsnTsoCodec::now_micro().to_be_bytes());
    if let Err(err) = message.encode(self.version, &mut body) {
      self.recycle(body);
      return Err(Error::Protocol(err.to_string()));
    }
    Ok(body)
  }

  /// Appends one encoded payload while enforcing the 64 MiB bound.
  fn push_body(&mut self, body: Vec<u8>) -> Result<()> {
    let next = self.pending_byte_cnt.saturating_add(body.len());
    if next > self.cfg.max_buffer_len {
      self.recycle(body);
      return Err(Error::BufferOverflow(self.cfg.max_buffer_len));
    }
    self.pending_byte_cnt = next;
    self.queued.push_back(body);
    Ok(())
  }

  /// Appends a multi-frame group atomically; overflows leave the queue untouched.
  pub(super) fn push_body_atomic(&mut self, body_li: Vec<Vec<u8>>) -> Result<()> {
    let mut total = 0_usize;
    for body in &body_li {
      total = total.saturating_add(body.len());
    }
    let next = self.pending_byte_cnt.saturating_add(total);
    if next > self.cfg.max_buffer_len {
      for body in body_li {
        self.recycle(body);
      }
      return Err(Error::BufferOverflow(self.cfg.max_buffer_len));
    }
    self.pending_byte_cnt = next;
    self.queued.extend(body_li);
    Ok(())
  }

  /// Queues a keepalive when the transaction watermark moved or the lease needs
  /// a heartbeat.
  ///
  /// An idle stream still emits a `reply_requested` heartbeat every third of the
  /// lease TTL, which keeps both the PostgreSQL `wal_sender_timeout` and the
  /// slot lease fresh without any committed transaction.
  pub fn queue_keepalive(&mut self) -> Result<bool> {
    let now_ms = now_ms();
    let interval = (self.cfg.lease_ttl_ms / 3).max(1);
    let periodic = now_ms.saturating_sub(self.last_keepalive_ms) >= interval;
    let wal_end = self.safe_wal_end()?;
    if wal_end <= self.last_keepalive_lsn && !periodic {
      return Ok(false);
    }
    self.emit_keepalive(wal_end, periodic)?;
    Ok(true)
  }

  /// Emits one keepalive immediately, for example after a subscriber asked for
  /// an immediate reply.
  pub(super) fn emit_keepalive(&mut self, wal_end: u64, reply_requested: bool) -> Result<()> {
    let frame = ReplMsg::PrimaryKeepalive {
      wal_end,
      send_time: LsnTsoCodec::now_micro(),
      reply_requested,
    };
    let mut body = self.take_frame_buffer();
    frame
      .encode(&mut body)
      .map_err(|err| Error::Protocol(err.to_string()))?;
    self.push_body(body)?;
    self.last_keepalive_lsn = self.last_keepalive_lsn.max(wal_end);
    self.last_keepalive_ms = now_ms();
    Ok(())
  }

  /// Safe `wal_end` that never acknowledges an in-flight transaction.
  pub(super) fn safe_wal_end(&self) -> Result<u64> {
    let safe_ts = match self.min_unflushed {
      Some(unflushed) => LsnTsoCodec::lsn_to_commit_ts(LsnTsoCodec::keepalive_wal_end(unflushed)?)?,
      None => self.last_commit_ts,
    };
    Ok(LsnTsoCodec::commit_lsn(safe_ts))
  }
}
