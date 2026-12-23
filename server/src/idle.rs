//! Compact PostgreSQL session state parked inside the shared idle pool.

use core::{
  fmt::{Display, Formatter, Result as FmtResult},
  mem::size_of,
};
use std::{net::SocketAddr, rc::Rc};

use anydb_base::{Oid, Tso};
use anydb_net::{OverlayReader, OverlayWriter};
use anydb_pg_proto::{GucDelta, GucSetting};
use anydb_spi_net::{DehydratedOverlay, IdleSessionSpi, IdleSlotMeta, NetErr, NetResult};
use anydb_spi_tenant::SessionIdentity;
use anydb_spi_type::{DeadlineMs, OrgId as SpiOrgId, Tso as SpiTso};
use hipstr::LocalHipStr;
use ihash::HashMap;

use crate::{
  cancel::CancelSecret,
  query::{PrepEntry, PrepTable},
};

/// Initial capacity when encoding a non-empty PostgreSQL session overlay.
pub const OVERLAY_INITIAL_CAPACITY: usize = 256;
/// Serialized overlay flag: section present.
const SECTION_PRESENT: u8 = 1;
/// Smallest encoded width of one GUC setting: two `u32` length prefixes.
const GUC_MIN_WIDTH: usize = 8;
/// Smallest encoded width of one prepared entry: name/sql lengths and OID count.
const PREP_MIN_WIDTH: usize = 12;

/// Copied session overlay recovered from an idle connection.
pub type Overlay = (Option<Box<GucDelta>>, Option<Box<PrepTable>>);

/// Failure reported when one serialized overlay section is malformed.
///
/// The codec deliberately keeps the failure opaque: a corrupt overlay is
/// always a coding bug or a tampered payload, and the caller maps it onto its
/// own diagnostic without inspecting the cause.
#[derive(Debug)]
pub struct OverlayCodecError;

impl Display for OverlayCodecError {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.write_str("corrupt idle overlay")
  }
}

/// Deferred protocol state moved into the overlay on the first park.
pub struct PendingOverlay {
  /// Copy-on-write GUC overlay.
  pub guc: Option<Box<GucDelta>>,
  /// Prepared statement table.
  pub prep: Option<Box<PrepTable>>,
}

/// PostgreSQL session state parked inside [`anydb_net::IdleConnPool`].
pub struct PgIdleSession {
  /// Backend process id.
  pub pid: u32,
  /// Cancellation generation used by the stateless key derivation.
  pub conn_epoch: u64,
  /// Negotiated frontend protocol version.
  pub proto_ver: u32,
  /// Whether the connection accepts replication commands.
  pub replication: bool,
  /// Cancellation secret derived for this connection generation.
  pub secret: CancelSecret,
  /// Immutable authentication facts shared by every rehydration.
  pub auth: Rc<SessionIdentity>,
  /// PostgreSQL row-level security bypass privilege of the role.
  pub bypass_rls: bool,
  /// Deferred GUC and prepared-statement state, absent once dehydrated.
  pub pending: Option<Box<PendingOverlay>>,
  /// Peer address.
  pub peer: Option<SocketAddr>,
  /// Resolved relative `idle_session_timeout` in milliseconds (`0` = unlimited).
  pub idle_timeout_ms: u64,
  /// Admission snapshot recorded when the connection passed org admission.
  pub admitted: Tso,
}

/// A parked protocol session must stay inside one 112-byte slot.
const _: () = assert!(size_of::<PgIdleSession>() <= 112);

impl IdleSessionSpi for PgIdleSession {
  #[inline]
  fn idle_timeout_ms(&self) -> u64 {
    self.idle_timeout_ms
  }

  fn dehydrate_overlay(&mut self) -> Option<DehydratedOverlay> {
    let pending = self.pending.as_deref();
    let has_guc = pending
      .and_then(|pending| pending.guc.as_deref())
      .is_some_and(|guc| !guc.setting_li.is_empty());
    let has_prep = pending
      .and_then(|pending| pending.prep.as_deref())
      .is_some_and(|prep| !prep.is_empty());
    if !has_guc && !has_prep {
      self.pending = None;
      return None;
    }
    let payload = encode_overlay(
      self.conn_epoch,
      pending.and_then(|pending| pending.guc.as_deref()),
      pending.and_then(|pending| pending.prep.as_deref()),
    )?;
    self.pending = None;
    Some(DehydratedOverlay { payload })
  }

  fn rehydrate_overlay(&mut self, payload: &[u8]) -> NetResult<()> {
    let Some((head, rest)) = payload.split_first_chunk::<8>() else {
      return Err(NetErr::Protocol("corrupt idle overlay".into()));
    };
    if u64::from_be_bytes(*head) != self.conn_epoch {
      return Err(NetErr::Protocol("idle overlay epoch mismatch".into()));
    }
    let (guc, prep) =
      decode_overlay(rest).map_err(|_| NetErr::Protocol("corrupt idle overlay".into()))?;
    self.pending =
      (guc.is_some() || prep.is_some()).then(|| Box::new(PendingOverlay { guc, prep }));
    Ok(())
  }

  fn idle_meta(&self) -> Option<IdleSlotMeta> {
    Some(IdleSlotMeta {
      pid: self.pid,
      tenant_id: self.auth.tenant_id,
      org_id: SpiOrgId::new(self.auth.tenant_id.get()),
      db_id: self.auth.db_id,
      admitted: SpiTso::from_part(
        self.admitted.physical_ms(),
        (self.admitted.get() & 0x3_ffff) as u32,
      ),
      deadline_ms: DeadlineMs::new(self.idle_timeout_ms),
    })
  }

  fn verify_cancel(&self, secret: &[u8]) -> bool {
    self.secret.verify(secret)
  }
}

/// Serializes the generation and both overlay sections with the shared codec.
///
/// Returns `None` when a length field overflows `u32`; the caller keeps the
/// live state instead of silently truncating it.
#[doc(hidden)]
pub fn encode_overlay(
  conn_epoch: u64,
  guc: Option<&GucDelta>,
  prep: Option<&PrepTable>,
) -> Option<Box<[u8]>> {
  let writer = OverlayWriter::with_capacity(OVERLAY_INITIAL_CAPACITY).u64(conn_epoch);
  let writer = encode_guc(writer, guc)?;
  let writer = encode_prep(writer, prep)?;
  Some(writer.finish().payload)
}

/// Appends the GUC overlay section; `None` when a length overflows `u32`.
fn encode_guc(mut writer: OverlayWriter, guc: Option<&GucDelta>) -> Option<OverlayWriter> {
  match guc {
    Some(guc) if !guc.setting_li.is_empty() => {
      writer = writer
        .u8(SECTION_PRESENT)
        .u32(u32::try_from(guc.setting_li.len()).ok()?);
      for setting in &guc.setting_li {
        writer = push_str(writer, setting.key.as_str())?;
        writer = push_str(writer, setting.val.as_str())?;
      }
    }
    _ => writer = writer.u8(0),
  }
  Some(writer)
}

/// Appends the prepared statement section.
fn encode_prep(mut writer: OverlayWriter, prep: Option<&PrepTable>) -> Option<OverlayWriter> {
  match prep {
    Some(prep) if !prep.is_empty() => {
      writer = writer
        .u8(SECTION_PRESENT)
        .u32(u32::try_from(prep.len()).ok()?);
      for (name, entry) in prep {
        writer = push_str(writer, name.as_str())?;
        writer = push_str(writer, &entry.sql)?;
        writer = writer.u32(u32::try_from(entry.param_oid_li.len()).ok()?);
        for oid in &entry.param_oid_li {
          writer = writer.u32(oid.get());
        }
      }
    }
    _ => writer = writer.u8(0),
  }
  Some(writer)
}

/// Appends a length-prefixed string; `None` when the length overflows.
fn push_str(writer: OverlayWriter, value: &str) -> Option<OverlayWriter> {
  writer.str(value).ok()
}

/// Decodes both overlay sections; malformed input is an error, never silent.
#[doc(hidden)]
pub fn decode_overlay(raw: &[u8]) -> Result<Overlay, OverlayCodecError> {
  let mut reader = OverlayReader::new(raw);
  let guc = decode_guc(&mut reader)?;
  let prep = decode_prep(&mut reader)?;
  if !reader.is_empty() {
    return Err(OverlayCodecError);
  }
  Ok((guc, prep))
}

/// Reads the GUC section.
fn decode_guc(reader: &mut OverlayReader<'_>) -> Result<Option<Box<GucDelta>>, OverlayCodecError> {
  if reader.u8().map_err(|_| OverlayCodecError)? == 0 {
    return Ok(None);
  }
  let cnt =
    usize::try_from(reader.u32().map_err(|_| OverlayCodecError)?).map_err(|_| OverlayCodecError)?;
  if cnt > reader.remaining() / GUC_MIN_WIDTH {
    return Err(OverlayCodecError);
  }
  let mut setting_li = Vec::with_capacity(cnt);
  for _ in 0..cnt {
    let key = reader.str().map_err(|_| OverlayCodecError)?;
    let val = reader.str().map_err(|_| OverlayCodecError)?;
    setting_li.push(GucSetting {
      key: LocalHipStr::from(key.to_owned()),
      val: LocalHipStr::from(val.to_owned()),
    });
  }
  Ok(Some(Box::new(GucDelta { setting_li })))
}

/// Reads the prepared statement section.
fn decode_prep(
  reader: &mut OverlayReader<'_>,
) -> Result<Option<Box<PrepTable>>, OverlayCodecError> {
  if reader.u8().map_err(|_| OverlayCodecError)? == 0 {
    return Ok(None);
  }
  let cnt =
    usize::try_from(reader.u32().map_err(|_| OverlayCodecError)?).map_err(|_| OverlayCodecError)?;
  if cnt > reader.remaining() / PREP_MIN_WIDTH {
    return Err(OverlayCodecError);
  }
  let mut table: PrepTable = HashMap::default();
  for _ in 0..cnt {
    let name = reader.str().map_err(|_| OverlayCodecError)?;
    let sql = reader.str().map_err(|_| OverlayCodecError)?;
    let oid_cnt = usize::try_from(reader.u32().map_err(|_| OverlayCodecError)?)
      .map_err(|_| OverlayCodecError)?;
    if oid_cnt > reader.remaining() / 4 {
      return Err(OverlayCodecError);
    }
    let mut param_oid_li = Vec::with_capacity(oid_cnt);
    for _ in 0..oid_cnt {
      param_oid_li.push(Oid::new(reader.u32().map_err(|_| OverlayCodecError)?));
    }
    table.insert(
      LocalHipStr::from(name.to_owned()),
      PrepEntry::new(sql.to_owned(), param_oid_li),
    );
  }
  Ok(Some(Box::new(table)))
}
