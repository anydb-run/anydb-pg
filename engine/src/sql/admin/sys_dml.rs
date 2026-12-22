//! Generic CRUD over the 16 DNS and mail `anydb_sys_table` tables.

use anydb_spi_tenant::sys_table_id;
use anydb_admin_core::AdminIdentity;
use anydb_base::OwnedDatum;
use anydb_spi_kv::KvStore;
use anydb_pg_proto::pg_error;
use anydb_pg_sysview::{ANYDB_SCHEMA, AdminKind, relation_in};
use anydb_sys_table::{IndexEntry, PutReq, WritePolicy};
use anydb_spi_type::{TableId, TenantId};
use ordkey::KeyEncoder;
use std::net::{Ipv4Addr, Ipv6Addr};
use std::time::{SystemTime, UNIX_EPOCH};

use super::{
  ast::{ScalarVal, find_col, require_col},
  sys_rows::{
    AccountRecord, AttachmentRecord, BlobRef, CnameBaseRecord, DkimKeyRecord,
    DomainCheckRecord, HostHealthRecord, HostIpRecord, IpPoolMemberRecord, IpPoolRecord,
    MailDomainRecord, MessageRecord, OutboxRecord, RecordRecord, RouteRuleRecord,
    V6LeaseRecord, ZoneRecord, kind_of_table, row_from_payload, scan_raw, table_def, table_id_of,
  },
};
use crate::sql::EmbedSqlSession;

fn err(msg: impl Into<String>) -> Box<anydb_base::PgDiag> {
  pg_error("22023", msg.into())
}

fn req_u64(pair_li: &[(String, ScalarVal)], col: &str) -> anydb_pg_proto::PgResult<u64> {
  require_col(pair_li, col)?.as_u64()
}

fn req_str<'a>(pair_li: &'a [(String, ScalarVal)], col: &str) -> anydb_pg_proto::PgResult<&'a str> {
  require_col(pair_li, col)?.as_str()
}

fn opt_u64(pair_li: &[(String, ScalarVal)], col: &str) -> anydb_pg_proto::PgResult<Option<u64>> {
  find_col(pair_li, col)
    .map(ScalarVal::as_opt_u64)
    .transpose()
    .map(Option::flatten)
}

fn opt_str(pair_li: &[(String, ScalarVal)], col: &str) -> anydb_pg_proto::PgResult<Option<String>> {
  match find_col(pair_li, col) {
    None | Some(ScalarVal::Null) => Ok(None),
    Some(val) => Ok(Some(val.as_str()?.to_owned())),
  }
}

fn opt_bool(
  pair_li: &[(String, ScalarVal)],
  col: &str,
  default: bool,
) -> anydb_pg_proto::PgResult<bool> {
  match find_col(pair_li, col) {
    None | Some(ScalarVal::Null) => Ok(default),
    Some(val) => val.as_bool(),
  }
}

fn opt_bytes(
  pair_li: &[(String, ScalarVal)],
  col: &str,
) -> anydb_pg_proto::PgResult<Option<Vec<u8>>> {
  match find_col(pair_li, col) {
    None | Some(ScalarVal::Null) => Ok(None),
    Some(val) => Ok(Some(val.as_bytes()?)),
  }
}

fn opt_fixed<const N: usize>(
  pair_li: &[(String, ScalarVal)],
  col: &str,
) -> anydb_pg_proto::PgResult<Option<[u8; N]>> {
  match opt_bytes(pair_li, col)? {
    None => Ok(None),
    Some(raw) => raw
      .try_into()
      .map(Some)
      .map_err(|_| err(format!("column `{col}` requires {N} bytes"))),
  }
}

fn parse_v4_text(raw: &str) -> anydb_pg_proto::PgResult<[u8; 4]> {
  raw
    .parse::<Ipv4Addr>()
    .map(|v| v.octets())
    .map_err(|_| err(format!("invalid IPv4 address `{raw}`")))
}

fn parse_v6_text(raw: &str) -> anydb_pg_proto::PgResult<[u8; 16]> {
  raw
    .parse::<Ipv6Addr>()
    .map(|v| v.octets())
    .map_err(|_| err(format!("invalid IPv6 address `{raw}`")))
}

fn parse_v4_opt(pair_li: &[(String, ScalarVal)], col: &str) -> anydb_pg_proto::PgResult<Option<[u8; 4]>> {
  match find_col(pair_li, col) {
    None | Some(ScalarVal::Null) => Ok(None),
    Some(ScalarVal::Text(raw)) => Ok(Some(parse_v4_text(raw)?)),
    Some(ScalarVal::Bytea(raw)) if raw.len() == 4 => {
      Ok(Some(raw.clone().try_into().unwrap_or([0; 4])))
    }
    Some(_) => Err(err(format!("column `{col}` requires IPv4 bytes or text"))),
  }
}

fn parse_v6_opt(pair_li: &[(String, ScalarVal)], col: &str) -> anydb_pg_proto::PgResult<Option<[u8; 16]>> {
  match find_col(pair_li, col) {
    None | Some(ScalarVal::Null) => Ok(None),
    Some(ScalarVal::Text(raw)) => Ok(Some(parse_v6_text(raw)?)),
    Some(ScalarVal::Bytea(raw)) if raw.len() == 16 => {
      Ok(Some(raw.clone().try_into().unwrap_or([0; 16])))
    }
    Some(_) => Err(err(format!("column `{col}` requires IPv6 bytes or text"))),
  }
}

fn parse_prefix_opt(pair_li: &[(String, ScalarVal)], col: &str) -> anydb_pg_proto::PgResult<Option<[u8; 8]>> {
  match find_col(pair_li, col) {
    None | Some(ScalarVal::Null) => Ok(None),
    Some(ScalarVal::Text(raw)) => parse_prefix_scalar(&ScalarVal::Text(raw.clone())),
    Some(ScalarVal::Bytea(raw)) if raw.len() == 8 => {
      Ok(Some(raw.clone().try_into().unwrap_or([0; 8])))
    }
    Some(ScalarVal::Bytea(raw)) if raw.len() == 16 => {
      let mut out = [0_u8; 8];
      out.copy_from_slice(&raw[..8]);
      Ok(Some(out))
    }
    Some(_) => Err(err(format!("column `{col}` requires /64 prefix bytes"))),
  }
}

fn split_list(raw: &str) -> Vec<String> {
  raw.split(',').filter(|item| !item.is_empty()).map(str::to_owned).collect()
}

fn reverse_owner_key(name: &str) -> Vec<u8> {
  let trimmed = name.trim_matches('.').to_ascii_lowercase();
  if trimmed.is_empty() {
    return Vec::new();
  }
  let mut out = Vec::with_capacity(trimmed.len() + 1);
  for label in trimmed.rsplit('.') {
    out.extend(label.bytes());
    out.push(0);
  }
  out
}

pub(super) enum AnyRec {
  DnsZone(ZoneRecord),
  DnsRecord(RecordRecord),
  MailCnameBase(CnameBaseRecord),
  MailDomain(MailDomainRecord),
  MailDomainCheck(DomainCheckRecord),
  MailDkimKey(DkimKeyRecord),
  MailAccount(AccountRecord),
  MailRouteRule(RouteRuleRecord),
  MailMessage(MessageRecord),
  MailAttachment(AttachmentRecord),
  MailOutbox(OutboxRecord),
  MailHostIp(HostIpRecord),
  MailHostHealth(HostHealthRecord),
  MailIpPool(IpPoolRecord),
  MailIpPoolMember(IpPoolMemberRecord),
  MailV6Lease(V6LeaseRecord),
}

impl AnyRec {
  pub(super) fn decode(kind: AdminKind, payload: &[u8]) -> anydb_pg_proto::PgResult<Self> {
    let bad = |name: &str| pg_error("XX001", format!("corrupt {name} row"));
    Ok(match kind {
      AdminKind::DnsZone => Self::DnsZone(icode::decode(payload).map_err(|_| bad("dns_zone"))?),
      AdminKind::DnsRecord => Self::DnsRecord(icode::decode(payload).map_err(|_| bad("dns_record"))?),
      AdminKind::MailCnameBase => Self::MailCnameBase(icode::decode(payload).map_err(|_| bad("mail_cname_base"))?),
      AdminKind::MailDomain => Self::MailDomain(icode::decode(payload).map_err(|_| bad("mail_domain"))?),
      AdminKind::MailDomainCheck => Self::MailDomainCheck(icode::decode(payload).map_err(|_| bad("mail_domain_check"))?),
      AdminKind::MailDkimKey => Self::MailDkimKey(icode::decode(payload).map_err(|_| bad("mail_dkim_key"))?),
      AdminKind::MailAccount => Self::MailAccount(icode::decode(payload).map_err(|_| bad("mail_account"))?),
      AdminKind::MailRouteRule => Self::MailRouteRule(icode::decode(payload).map_err(|_| bad("mail_route_rule"))?),
      AdminKind::MailMessage => Self::MailMessage(icode::decode(payload).map_err(|_| bad("mail_message"))?),
      AdminKind::MailAttachment => Self::MailAttachment(icode::decode(payload).map_err(|_| bad("mail_attachment"))?),
      AdminKind::MailOutbox => Self::MailOutbox(icode::decode(payload).map_err(|_| bad("mail_outbox"))?),
      AdminKind::MailHostIp => Self::MailHostIp(icode::decode(payload).map_err(|_| bad("mail_host_ip"))?),
      AdminKind::MailHostHealth => Self::MailHostHealth(icode::decode(payload).map_err(|_| bad("mail_host_health"))?),
      AdminKind::MailIpPool => Self::MailIpPool(icode::decode(payload).map_err(|_| bad("mail_ip_pool"))?),
      AdminKind::MailIpPoolMember => Self::MailIpPoolMember(icode::decode(payload).map_err(|_| bad("mail_ip_pool_member"))?),
      AdminKind::MailV6Lease => Self::MailV6Lease(icode::decode(payload).map_err(|_| bad("mail_v6_lease"))?),
      _ => return Err(pg_error("XX001", "not a sys table kind")),
    })
  }

  fn kind(&self) -> AdminKind {
    match self {
      Self::DnsZone(_) => AdminKind::DnsZone,
      Self::DnsRecord(_) => AdminKind::DnsRecord,
      Self::MailCnameBase(_) => AdminKind::MailCnameBase,
      Self::MailDomain(_) => AdminKind::MailDomain,
      Self::MailDomainCheck(_) => AdminKind::MailDomainCheck,
      Self::MailDkimKey(_) => AdminKind::MailDkimKey,
      Self::MailAccount(_) => AdminKind::MailAccount,
      Self::MailRouteRule(_) => AdminKind::MailRouteRule,
      Self::MailMessage(_) => AdminKind::MailMessage,
      Self::MailAttachment(_) => AdminKind::MailAttachment,
      Self::MailOutbox(_) => AdminKind::MailOutbox,
      Self::MailHostIp(_) => AdminKind::MailHostIp,
      Self::MailHostHealth(_) => AdminKind::MailHostHealth,
      Self::MailIpPool(_) => AdminKind::MailIpPool,
      Self::MailIpPoolMember(_) => AdminKind::MailIpPoolMember,
      Self::MailV6Lease(_) => AdminKind::MailV6Lease,
    }
  }

  fn payload(&self) -> Vec<u8> {
    match self {
      Self::DnsZone(r) => icode::encode(r),
      Self::DnsRecord(r) => icode::encode(r),
      Self::MailCnameBase(r) => icode::encode(r),
      Self::MailDomain(r) => icode::encode(r),
      Self::MailDomainCheck(r) => icode::encode(r),
      Self::MailDkimKey(r) => icode::encode(r),
      Self::MailAccount(r) => icode::encode(r),
      Self::MailRouteRule(r) => icode::encode(r),
      Self::MailMessage(r) => icode::encode(r),
      Self::MailAttachment(r) => icode::encode(r),
      Self::MailOutbox(r) => icode::encode(r),
      Self::MailHostIp(r) => icode::encode(r),
      Self::MailHostHealth(r) => icode::encode(r),
      Self::MailIpPool(r) => icode::encode(r),
      Self::MailIpPoolMember(r) => icode::encode(r),
      Self::MailV6Lease(r) => icode::encode(r),
    }
  }

  fn pk(&self) -> Vec<u8> {
    match self {
      Self::DnsZone(r) => KeyEncoder::new().u64(r.zone_id).finish(),
      Self::DnsRecord(r) => {
        let rev = reverse_owner_key(&r.owner_norm);
        let mut out = KeyEncoder::new().u64(r.zone_id).finish();
        out.extend_from_slice(&(rev.len() as u16).to_be_bytes());
        out.extend_from_slice(&rev);
        out.extend_from_slice(&KeyEncoder::new().u16(r.rtype).u64(r.record_id).finish());
        out
      }
      Self::MailCnameBase(r) => KeyEncoder::new().u64(r.base_id).finish(),
      Self::MailDomain(r) => KeyEncoder::new().u64(r.domain_id).finish(),
      Self::MailDomainCheck(r) => KeyEncoder::new().u64(r.domain_id).finish(),
      Self::MailDkimKey(r) => KeyEncoder::new().u64(r.domain_id).u8(r.slot).finish(),
      Self::MailAccount(r) => KeyEncoder::new().u64(r.account_id).finish(),
      Self::MailRouteRule(r) => KeyEncoder::new().u64(r.domain_id).u32(r.priority).u64(r.rule_id).finish(),
      Self::MailMessage(r) => KeyEncoder::new().u64(r.account_id).u64(r.message_id).finish(),
      Self::MailAttachment(r) => KeyEncoder::new().u64(r.account_id).u64(r.message_id).u16(r.part_idx).finish(),
      Self::MailOutbox(r) => KeyEncoder::new().u64(r.outbox_id).finish(),
      Self::MailHostIp(r) => KeyEncoder::new().u64(r.host_id).finish(),
      Self::MailHostHealth(r) => KeyEncoder::new().u64(r.host_id).finish(),
      Self::MailIpPool(r) => KeyEncoder::new().u64(r.pool_id).finish(),
      Self::MailIpPoolMember(r) => KeyEncoder::new().u64(r.pool_id).u64(r.host_id).u8(r.family_u8).bytes(&r.addr_key).finish(),
      Self::MailV6Lease(r) => KeyEncoder::new().u64(r.domain_id).u64(r.host_id).finish(),
    }
  }

  pub(super) fn index_li(&self) -> Vec<IndexEntry> {
    let mut out = Vec::new();
    match self {
      Self::DnsZone(r) => out.push(IndexEntry {
        id: 1,
        key: KeyEncoder::new().bytes(r.zone_norm.as_bytes()).finish(),
      }),
      Self::DnsRecord(r) => {
        let rev = reverse_owner_key(&r.owner_norm);
        out.push(IndexEntry {
          id: 1,
          key: KeyEncoder::new().u16(r.rtype).bytes(&rev).finish(),
        });
      }
      Self::MailCnameBase(r) => out.push(IndexEntry {
        id: 1,
        key: KeyEncoder::new().bytes(r.base_domain_norm.as_bytes()).finish(),
      }),
      Self::MailDomain(r) => out.push(IndexEntry {
        id: 1,
        key: KeyEncoder::new().bytes(r.domain_norm.as_bytes()).finish(),
      }),
      Self::MailDomainCheck(r) => out.push(IndexEntry {
        id: 1,
        key: KeyEncoder::new().u64(r.next_check_ms).finish(),
      }),
      Self::MailAccount(r) => {
        out.push(IndexEntry {
          id: 1,
          key: KeyEncoder::new()
            .u64(r.domain_id)
            .bytes(r.local_part_norm.as_bytes())
            .finish(),
        });
        if let Some(principal_id) = r.principal_id {
          out.push(IndexEntry {
            id: 2,
            key: KeyEncoder::new().u64(principal_id).finish(),
          });
        }
      }
      Self::MailMessage(r) => {
        out.push(IndexEntry {
          id: 1,
          key: KeyEncoder::new()
            .u64(r.account_id)
            .u64_desc(r.created_ms)
            .finish(),
        });
        out.push(IndexEntry {
          id: 2,
          key: KeyEncoder::new()
            .u64(r.account_id)
            .u32(r.folder_id)
            .u64(r.mailbox_uid)
            .finish(),
        });
        out.push(IndexEntry {
          id: 3,
          key: KeyEncoder::new()
            .u64(r.domain_id)
            .u64(ihash::hash64(r.rfc_message_id.as_bytes()))
            .finish(),
        });
      }
      Self::MailOutbox(r) => out.push(IndexEntry {
        id: 1,
        key: KeyEncoder::new()
          .u16(r.shard_bucket)
          .u64(r.next_attempt_ms)
          .finish(),
      }),
      Self::MailHostIp(r) => out.push(IndexEntry {
        id: 1,
        key: KeyEncoder::new().bytes(r.host_name.as_bytes()).finish(),
      }),
      Self::MailIpPool(r) => out.push(IndexEntry {
        id: 1,
        key: KeyEncoder::new().bytes(r.pool_name.as_bytes()).finish(),
      }),
      Self::MailV6Lease(r) => out.push(IndexEntry {
        id: 1,
        key: KeyEncoder::new().bytes(&r.ipv6_addr).finish(),
      }),
      Self::MailDkimKey(_)
      | Self::MailRouteRule(_)
      | Self::MailAttachment(_)
      | Self::MailHostHealth(_)
      | Self::MailIpPoolMember(_) => {}
    }
    out
  }

  fn apply(&mut self, col: &str, val: &ScalarVal) -> anydb_pg_proto::PgResult<()> {
    macro_rules! set_u64 {
      ($field:expr) => {{
        $field = if matches!(val, ScalarVal::Null) { 0 } else { val.as_u64()? };
      }};
    }
    macro_rules! set_opt_u64 {
      ($field:expr) => {{
        $field = val.as_opt_u64()?;
      }};
    }
    macro_rules! set_u32 { ($field:expr) => {{ $field = val.as_u32()?; }}; }
    macro_rules! set_str { ($field:expr) => {{ $field = val.as_str()?.to_owned(); }}; }
    macro_rules! set_opt_str {
      ($field:expr) => {{
        $field = if matches!(val, ScalarVal::Null) { None } else { Some(val.as_str()?.to_owned()) };
      }};
    }
    macro_rules! set_bool { ($field:expr) => {{ $field = val.as_bool()?; }}; }
    macro_rules! set_u16 { ($field:expr) => {{ $field = u16::try_from(val.as_u64()?).map_err(|_| err("u16 overflow"))?; }}; }
    macro_rules! set_opt_u16 {
      ($field:expr) => {{
        $field = match val.as_opt_u64()? {
          Some(v) => Some(u16::try_from(v).map_err(|_| err("u16 overflow"))?),
          None => None,
        };
      }};
    }
    macro_rules! set_u8 { ($field:expr) => {{ $field = u8::try_from(val.as_u64()?).map_err(|_| err("u8 overflow"))?; }}; }
    macro_rules! set_bytes {
      ($field:expr, $n:expr) => {{
        $field = val.as_bytes()?.try_into().map_err(|_| err(format!("column `{col}` requires {} bytes", $n)))?;
      }};
    }
    match self {
      Self::DnsZone(r) => match col {
        "zone_id" => set_u64!(r.zone_id),
        "tenant_id" => set_u64!(r.tenant_id),
        "zone_norm" => set_str!(r.zone_norm),
        "zone_kind" => set_u8!(r.zone_kind),
        "created_ms" => set_u64!(r.created_ms),
        "updated_ms" => set_u64!(r.updated_ms),
        _ => return Err(err(format!("column `{col}` is not editable"))),
      },
      Self::DnsRecord(r) => match col {
        "record_id" => set_u64!(r.record_id),
        "zone_id" => set_u64!(r.zone_id),
        "owner_norm" => set_str!(r.owner_norm),
        "rtype" => set_u16!(r.rtype),
        "ttl" => set_u32!(r.ttl),
        "rdata_wire" => bytes_assign(&mut r.rdata_wire, val)?,
        "created_ms" => set_u64!(r.created_ms),
        "updated_ms" => set_u64!(r.updated_ms),
        _ => return Err(err(format!("column `{col}` is not editable"))),
      },
      Self::MailCnameBase(r) => match col {
        "base_id" => set_u64!(r.base_id),
        "tenant_id" => set_u64!(r.tenant_id),
        "base_domain_norm" => set_str!(r.base_domain_norm),
        "scope" => set_u8!(r.scope),
        "is_root_ptr_base" => set_bool!(r.is_root_ptr_base),
        "ns_verified" => set_bool!(r.ns_verified),
        "created_ms" => set_u64!(r.created_ms),
        "updated_ms" => set_u64!(r.updated_ms),
        _ => return Err(err(format!("column `{col}` is not editable"))),
      },
      Self::MailDomain(r) => match col {
        "domain_id" => set_u64!(r.domain_id),
        "tenant_id" => set_u64!(r.tenant_id),
        "domain_norm" => set_str!(r.domain_norm),
        "cname_base_id" => set_u64!(r.cname_base_id),
        "verify_token" => set_bytes!(r.verify_token, 16),
        "ipv4_pool_id" => set_u64!(r.ipv4_pool_id),
        "preferred_host_id" => set_opt_u64!(r.preferred_host_id),
        "user_send_enabled" => set_bool!(r.user_send_enabled),
        "user_recv_enabled" => set_bool!(r.user_recv_enabled),
        "daily_send_quota" => set_u32!(r.daily_send_quota),
        "created_ms" => set_u64!(r.created_ms),
        "updated_ms" => set_u64!(r.updated_ms),
        _ => return Err(err(format!("column `{col}` is not editable"))),
      },
      Self::MailDomainCheck(r) => match col {
        "domain_id" => set_u64!(r.domain_id),
        "verify_state" => set_u8!(r.verify_state),
        "send_gate_ok" => set_bool!(r.send_gate_ok),
        "ownership_ok" => set_bool!(r.ownership_ok),
        "dkim_s1_ok" => set_bool!(r.dkim_s1_ok),
        "dkim_s2_ok" => set_bool!(r.dkim_s2_ok),
        "rp_ok" => set_bool!(r.rp_ok),
        "spf_ok" => set_bool!(r.spf_ok),
        "dmarc_ok" => set_bool!(r.dmarc_ok),
        "mx_ok" => set_bool!(r.mx_ok),
        "spf_lookup_cnt" => set_u8!(r.spf_lookup_cnt),
        "consecutive_fail_cnt" => set_u16!(r.consecutive_fail_cnt),
        "grace_until_ms" => set_u64!(r.grace_until_ms),
        "next_check_ms" => set_u64!(r.next_check_ms),
        "last_check_code" => set_u16!(r.last_check_code),
        "last_check_ms" => set_u64!(r.last_check_ms),
        _ => return Err(err(format!("column `{col}` is not editable"))),
      },
      Self::MailDkimKey(r) => match col {
        "domain_id" => set_u64!(r.domain_id),
        "slot" => set_u8!(r.slot),
        "alg" => set_u8!(r.alg),
        "generation" => set_u32!(r.generation),
        "state" => set_u8!(r.state),
        "enc_key_ver" => set_u8!(r.enc_key_ver),
        "promoted_ms" => set_u64!(r.promoted_ms),
        "retire_until_ms" => set_u64!(r.retire_until_ms),
        _ => return Err(err(format!("column `{col}` is not editable"))),
      },
      Self::MailAccount(r) => match col {
        "account_id" => set_u64!(r.account_id),
        "tenant_id" => set_u64!(r.tenant_id),
        "domain_id" => set_u64!(r.domain_id),
        "local_part_norm" => set_str!(r.local_part_norm),
        "principal_id" => set_opt_u64!(r.principal_id),
        "pw_hash" => set_bytes!(r.pw_hash, 49),
        "password" => r.pw_hash = hash_password(val.as_str()?)?,
        "storage_quota_byte" => set_u64!(r.storage_quota_byte),
        "storage_used_byte" => set_u64!(r.storage_used_byte),
        "daily_send_limit" => set_u32!(r.daily_send_limit),
        "send_enabled" => set_bool!(r.send_enabled),
        "recv_enabled" => set_bool!(r.recv_enabled),
        "enabled" => set_bool!(r.enabled),
        "uid_validity" => set_u32!(r.uid_validity),
        "next_uid" => set_u64!(r.next_uid),
        "created_ms" => set_u64!(r.created_ms),
        "updated_ms" => set_u64!(r.updated_ms),
        _ => return Err(err(format!("column `{col}` is not editable"))),
      },
      Self::MailRouteRule(r) => match col {
        "rule_id" => set_u64!(r.rule_id),
        "domain_id" => set_u64!(r.domain_id),
        "priority" => set_u32!(r.priority),
        "match_kind" => set_u8!(r.match_kind),
        "match_pattern" => set_str!(r.match_pattern),
        "action" => set_u8!(r.action),
        "action_target" => set_str!(r.action_target),
        "stop_on_match" => set_bool!(r.stop_on_match),
        "enabled" => set_bool!(r.enabled),
        _ => return Err(err(format!("column `{col}` is not editable"))),
      },
      Self::MailMessage(r) => match col {
        "message_id" => set_u64!(r.message_id),
        "account_id" => set_u64!(r.account_id),
        "domain_id" => set_u64!(r.domain_id),
        "direction" => set_u8!(r.direction),
        "state" => set_u8!(r.state),
        "envelope_from" => set_str!(r.envelope_from),
        "envelope_to_li" => r.envelope_to_li = split_list(val.as_str()?),
        "rfc_message_id" => set_str!(r.rfc_message_id),
        "subject" => set_str!(r.subject),
        "snippet" => set_str!(r.snippet),
        "auth_result_mask" => set_u16!(r.auth_result_mask),
        "total_size_byte" => set_u64!(r.total_size_byte),
        "attachment_cnt" => set_u16!(r.attachment_cnt),
        "folder_id" => set_u32!(r.folder_id),
        "uid_validity" => set_u32!(r.uid_validity),
        "mailbox_uid" => set_u64!(r.mailbox_uid),
        "flag_mask" => set_u32!(r.flag_mask),
        "mod_seq" => set_u64!(r.mod_seq),
        "created_ms" => set_u64!(r.created_ms),
        _ => return Err(err(format!("column `{col}` is not editable"))),
      },
      Self::MailAttachment(r) => match col {
        "account_id" => set_u64!(r.account_id),
        "message_id" => set_u64!(r.message_id),
        "part_idx" => set_u16!(r.part_idx),
        "file_name" => set_str!(r.file_name),
        "content_type_code" => set_u16!(r.content_type_code),
        "content_type_raw" => set_opt_str!(r.content_type_raw),
        "disposition" => set_u8!(r.disposition),
        "size_byte" => set_u64!(r.size_byte),
        _ => return Err(err(format!("column `{col}` is not editable"))),
      },
      Self::MailOutbox(r) => match col {
        "outbox_id" => set_u64!(r.outbox_id),
        "shard_bucket" => set_u16!(r.shard_bucket),
        "domain_id" => set_u64!(r.domain_id),
        "account_id" => set_opt_u64!(r.account_id),
        "message_id" => set_u64!(r.message_id),
        "envelope_from" => set_str!(r.envelope_from),
        "rcpt_domain" => set_str!(r.rcpt_domain),
        "rcpt_to_li" => r.rcpt_to_li = split_list(val.as_str()?),
        "state" => set_u8!(r.state),
        "attempt_cnt" => set_u16!(r.attempt_cnt),
        "next_attempt_ms" => set_u64!(r.next_attempt_ms),
        "lease_owner_host_id" => set_u64!(r.lease_owner_host_id),
        "lease_until_ms" => set_u64!(r.lease_until_ms),
        "last_host_id" => set_opt_u64!(r.last_host_id),
        "last_src_v4" => r.last_src_v4 = parse_v4_scalar(val)?,
        "last_src_v6" => r.last_src_v6 = parse_v6_scalar(val)?,
        "last_mx_host" => set_str!(r.last_mx_host),
        "last_smtp_code" => set_opt_u16!(r.last_smtp_code),
        "last_err_code" => set_u16!(r.last_err_code),
        "trace_id" => set_u64!(r.trace_id),
        "hop_depth" => set_u8!(r.hop_depth),
        "created_ms" => set_u64!(r.created_ms),
        "updated_ms" => set_u64!(r.updated_ms),
        _ => return Err(err(format!("column `{col}` is not editable"))),
      },
      Self::MailHostIp(r) => match col {
        "host_id" => set_u64!(r.host_id),
        "host_name" => set_str!(r.host_name),
        "role_mask" => set_u16!(r.role_mask),
        "ipv4_li" => {
          let mut out = Vec::new();
          for item in split_list(val.as_str()?) {
            out.push(parse_v4_text(&item)?);
          }
          r.ipv4_li = out;
        }
        "v6_prefix" => r.v6_prefix = parse_prefix_scalar(val)?,
        "v6_ptr_delegated" => set_bool!(r.v6_ptr_delegated),
        "weight" => set_u16!(r.weight),
        "reported_ms" => set_u64!(r.reported_ms),
        _ => return Err(err(format!("column `{col}` is not editable"))),
      },
      Self::MailHostHealth(r) => match col {
        "host_id" => set_u64!(r.host_id),
        "health_state" => set_u8!(r.health_state),
        "v6_egress_ok" => set_bool!(r.v6_egress_ok),
        "v6_ptr_ready" => set_bool!(r.v6_ptr_ready),
        "last_heartbeat_ms" => set_u64!(r.last_heartbeat_ms),
        "last_self_check_ms" => set_u64!(r.last_self_check_ms),
        "last_ptr_check_ms" => set_u64!(r.last_ptr_check_ms),
        _ => return Err(err(format!("column `{col}` is not editable"))),
      },
      Self::MailIpPool(r) => match col {
        "pool_id" => set_u64!(r.pool_id),
        "pool_name" => set_str!(r.pool_name),
        "prefer_v6" => set_bool!(r.prefer_v6),
        "enabled" => set_bool!(r.enabled),
        "updated_ms" => set_u64!(r.updated_ms),
        _ => return Err(err(format!("column `{col}` is not editable"))),
      },
      Self::MailIpPoolMember(r) => match col {
        "pool_id" => set_u64!(r.pool_id),
        "host_id" => set_u64!(r.host_id),
        "family_u8" => set_u8!(r.family_u8),
        "addr_key" => bytes_assign(&mut r.addr_key, val)?,
        "addr_v4" => r.addr_v4 = parse_v4_scalar(val)?,
        "v6_prefix" => r.v6_prefix = parse_prefix_scalar(val)?,
        "weight" => set_u16!(r.weight),
        "enabled" => set_bool!(r.enabled),
        _ => return Err(err(format!("column `{col}` is not editable"))),
      },
      Self::MailV6Lease(r) => match col {
        "domain_id" => set_u64!(r.domain_id),
        "host_id" => set_u64!(r.host_id),
        "ipv6_addr" => r.ipv6_addr = parse_v6_scalar(val)?.ok_or_else(|| err("ipv6_addr is not null"))?,
        "iid" => set_u64!(r.iid),
        "state" => set_u8!(r.state),
        "cooldown_until_ms" => set_u64!(r.cooldown_until_ms),
        "soft_bounce_cnt" => set_u32!(r.soft_bounce_cnt),
        "hard_bounce_cnt" => set_u32!(r.hard_bounce_cnt),
        "updated_ms" => set_u64!(r.updated_ms),
        _ => return Err(err(format!("column `{col}` is not editable"))),
      },
    }
    Ok(())
  }
}

fn bytes_assign(field: &mut Vec<u8>, val: &ScalarVal) -> anydb_pg_proto::PgResult<()> {
  *field = val.as_bytes()?;
  Ok(())
}

fn parse_v4_scalar(val: &ScalarVal) -> anydb_pg_proto::PgResult<Option<[u8; 4]>> {
  match val {
    ScalarVal::Null => Ok(None),
    ScalarVal::Bytea(raw) if raw.len() == 4 => Ok(Some(raw.clone().try_into().unwrap_or([0; 4]))),
    ScalarVal::Text(text) => Ok(Some(parse_v4_text(text)?)),
    _ => Err(err("expected IPv4 value")),
  }
}

fn parse_v6_scalar(val: &ScalarVal) -> anydb_pg_proto::PgResult<Option<[u8; 16]>> {
  match val {
    ScalarVal::Null => Ok(None),
    ScalarVal::Bytea(raw) if raw.len() == 16 => Ok(Some(raw.clone().try_into().unwrap_or([0; 16]))),
    ScalarVal::Text(text) => Ok(Some(parse_v6_text(text)?)),
    _ => Err(err("expected IPv6 value")),
  }
}

fn parse_prefix_scalar(val: &ScalarVal) -> anydb_pg_proto::PgResult<Option<[u8; 8]>> {
  match val {
    ScalarVal::Null => Ok(None),
    ScalarVal::Bytea(raw) if raw.len() == 8 => Ok(Some(raw.clone().try_into().unwrap_or([0; 8]))),
    ScalarVal::Bytea(raw) if raw.len() == 16 => {
      let mut out = [0_u8; 8];
      out.copy_from_slice(&raw[..8]);
      Ok(Some(out))
    }
    ScalarVal::Text(text) => {
      let addr = parse_v6_text(text.split('/').next().unwrap_or(text))?;
      let mut out = [0_u8; 8];
      out.copy_from_slice(&addr[..8]);
      Ok(Some(out))
    }
    _ => Err(err("expected /64 prefix value")),
  }
}

fn hash_password(raw: &str) -> anydb_pg_proto::PgResult<[u8; 49]> {
  drs_kdf::hash(raw.as_bytes()).map_err(|_| err("password hash failed"))
}

fn blob_from_size(size: u64) -> BlobRef {
  BlobRef {
    size_byte: size,
    ..BlobRef::default()
  }
}

fn insert_rec(
  table: &str,
  pair_li: &[(String, ScalarVal)],
  tenant_default: u64,
) -> anydb_pg_proto::PgResult<AnyRec> {
  Ok(match table {
    "dns_zone" => AnyRec::DnsZone(ZoneRecord {
      zone_id: req_u64(pair_li, "zone_id")?,
      tenant_id: opt_u64(pair_li, "tenant_id")?.unwrap_or(tenant_default),
      zone_norm: req_str(pair_li, "zone_norm")?.to_ascii_lowercase(),
      zone_kind: opt_u64(pair_li, "zone_kind")?.unwrap_or(0) as u8,
      created_ms: opt_u64(pair_li, "created_ms")?.unwrap_or(0),
      updated_ms: opt_u64(pair_li, "updated_ms")?.unwrap_or(0),
    }),
    "dns_record" => AnyRec::DnsRecord(RecordRecord {
      record_id: req_u64(pair_li, "record_id")?,
      zone_id: req_u64(pair_li, "zone_id")?,
      owner_norm: req_str(pair_li, "owner_norm")?.to_ascii_lowercase(),
      rtype: u16::try_from(opt_u64(pair_li, "rtype")?.unwrap_or(1)).map_err(|_| err("invalid rtype"))?,
      ttl: opt_u64(pair_li, "ttl")?.unwrap_or(300) as u32,
      rdata_wire: opt_bytes(pair_li, "rdata_wire")?.unwrap_or_default(),
      created_ms: opt_u64(pair_li, "created_ms")?.unwrap_or(0),
      updated_ms: opt_u64(pair_li, "updated_ms")?.unwrap_or(0),
    }),
    "mail_cname_base" => AnyRec::MailCnameBase(CnameBaseRecord {
      base_id: req_u64(pair_li, "base_id")?,
      tenant_id: opt_u64(pair_li, "tenant_id")?.unwrap_or(tenant_default),
      base_domain_norm: req_str(pair_li, "base_domain_norm")?.to_ascii_lowercase(),
      scope: opt_u64(pair_li, "scope")?.unwrap_or(0) as u8,
      is_root_ptr_base: opt_bool(pair_li, "is_root_ptr_base", false)?,
      ns_verified: opt_bool(pair_li, "ns_verified", false)?,
      created_ms: opt_u64(pair_li, "created_ms")?.unwrap_or(0),
      updated_ms: opt_u64(pair_li, "updated_ms")?.unwrap_or(0),
    }),
    "mail_domain" => AnyRec::MailDomain(MailDomainRecord {
      domain_id: req_u64(pair_li, "domain_id")?,
      tenant_id: opt_u64(pair_li, "tenant_id")?.unwrap_or(tenant_default),
      domain_norm: req_str(pair_li, "domain_norm")?.to_ascii_lowercase(),
      cname_base_id: opt_u64(pair_li, "cname_base_id")?.unwrap_or(0),
      verify_token: opt_fixed(pair_li, "verify_token")?.unwrap_or([0; 16]),
      ipv4_pool_id: opt_u64(pair_li, "ipv4_pool_id")?.unwrap_or(0),
      preferred_host_id: opt_u64(pair_li, "preferred_host_id")?,
      user_send_enabled: opt_bool(pair_li, "user_send_enabled", true)?,
      user_recv_enabled: opt_bool(pair_li, "user_recv_enabled", true)?,
      daily_send_quota: opt_u64(pair_li, "daily_send_quota")?.unwrap_or(0) as u32,
      created_ms: opt_u64(pair_li, "created_ms")?.unwrap_or(0),
      updated_ms: opt_u64(pair_li, "updated_ms")?.unwrap_or(0),
    }),
    "mail_domain_check" => AnyRec::MailDomainCheck(DomainCheckRecord {
      domain_id: req_u64(pair_li, "domain_id")?,
      verify_state: opt_u64(pair_li, "verify_state")?.unwrap_or(0) as u8,
      send_gate_ok: opt_bool(pair_li, "send_gate_ok", false)?,
      ownership_ok: opt_bool(pair_li, "ownership_ok", false)?,
      dkim_s1_ok: opt_bool(pair_li, "dkim_s1_ok", false)?,
      dkim_s2_ok: opt_bool(pair_li, "dkim_s2_ok", false)?,
      rp_ok: opt_bool(pair_li, "rp_ok", false)?,
      spf_ok: opt_bool(pair_li, "spf_ok", false)?,
      dmarc_ok: opt_bool(pair_li, "dmarc_ok", false)?,
      mx_ok: opt_bool(pair_li, "mx_ok", false)?,
      spf_lookup_cnt: opt_u64(pair_li, "spf_lookup_cnt")?.unwrap_or(0) as u8,
      consecutive_fail_cnt: opt_u64(pair_li, "consecutive_fail_cnt")?.unwrap_or(0) as u16,
      grace_until_ms: opt_u64(pair_li, "grace_until_ms")?.unwrap_or(0),
      next_check_ms: opt_u64(pair_li, "next_check_ms")?.unwrap_or(0),
      last_check_code: opt_u64(pair_li, "last_check_code")?.unwrap_or(0) as u16,
      last_check_ms: opt_u64(pair_li, "last_check_ms")?.unwrap_or(0),
    }),
    "mail_dkim_key" => AnyRec::MailDkimKey(DkimKeyRecord {
      domain_id: req_u64(pair_li, "domain_id")?,
      slot: opt_u64(pair_li, "slot")?.unwrap_or(0) as u8,
      alg: opt_u64(pair_li, "alg")?.unwrap_or(1) as u8,
      generation: opt_u64(pair_li, "generation")?.unwrap_or(1) as u32,
      state: opt_u64(pair_li, "state")?.unwrap_or(1) as u8,
      enc_key_ver: opt_u64(pair_li, "enc_key_ver")?.unwrap_or(1) as u8,
      enc_secret: Vec::new(),
      promoted_ms: opt_u64(pair_li, "promoted_ms")?.unwrap_or(0),
      retire_until_ms: opt_u64(pair_li, "retire_until_ms")?.unwrap_or(0),
    }),
    "mail_account" => {
      let pw_hash = if let Some(val) = find_col(pair_li, "pw_hash") {
        let raw = val.as_bytes()?;
        raw.try_into().map_err(|_| err("pw_hash requires 49 bytes"))?
      } else if let Some(val) = find_col(pair_li, "password") {
        hash_password(val.as_str()?)?
      } else {
        return Err(err("mail_account requires password or 49-byte pw_hash"));
      };
      AnyRec::MailAccount(AccountRecord {
        account_id: req_u64(pair_li, "account_id")?,
        tenant_id: opt_u64(pair_li, "tenant_id")?.unwrap_or(tenant_default),
        domain_id: req_u64(pair_li, "domain_id")?,
        local_part_norm: req_str(pair_li, "local_part_norm")?.to_ascii_lowercase(),
        principal_id: opt_u64(pair_li, "principal_id")?,
        pw_hash,
        storage_quota_byte: opt_u64(pair_li, "storage_quota_byte")?.unwrap_or(0),
        storage_used_byte: opt_u64(pair_li, "storage_used_byte")?.unwrap_or(0),
        daily_send_limit: opt_u64(pair_li, "daily_send_limit")?.unwrap_or(500) as u32,
        send_enabled: opt_bool(pair_li, "send_enabled", true)?,
        recv_enabled: opt_bool(pair_li, "recv_enabled", true)?,
        enabled: opt_bool(pair_li, "enabled", true)?,
        uid_validity: opt_u64(pair_li, "uid_validity")?.unwrap_or(1) as u32,
        next_uid: opt_u64(pair_li, "next_uid")?.unwrap_or(1),
        created_ms: opt_u64(pair_li, "created_ms")?.unwrap_or(0),
        updated_ms: opt_u64(pair_li, "updated_ms")?.unwrap_or(0),
      })
    }
    "mail_route_rule" => AnyRec::MailRouteRule(RouteRuleRecord {
      rule_id: req_u64(pair_li, "rule_id")?,
      domain_id: req_u64(pair_li, "domain_id")?,
      priority: opt_u64(pair_li, "priority")?.unwrap_or(0) as u32,
      match_kind: opt_u64(pair_li, "match_kind")?.unwrap_or(0) as u8,
      match_pattern: req_str(pair_li, "match_pattern")?.to_owned(),
      action: opt_u64(pair_li, "action")?.unwrap_or(0) as u8,
      action_target: opt_str(pair_li, "action_target")?.unwrap_or_default(),
      stop_on_match: opt_bool(pair_li, "stop_on_match", false)?,
      enabled: opt_bool(pair_li, "enabled", true)?,
    }),
    "mail_message" => AnyRec::MailMessage(MessageRecord {
      message_id: req_u64(pair_li, "message_id")?,
      account_id: req_u64(pair_li, "account_id")?,
      domain_id: opt_u64(pair_li, "domain_id")?.unwrap_or(0),
      direction: opt_u64(pair_li, "direction")?.unwrap_or(0) as u8,
      state: opt_u64(pair_li, "state")?.unwrap_or(1) as u8,
      envelope_from: opt_str(pair_li, "envelope_from")?.unwrap_or_default(),
      envelope_to_li: split_list(&opt_str(pair_li, "envelope_to_li")?.unwrap_or_default()),
      rfc_message_id: opt_str(pair_li, "rfc_message_id")?.unwrap_or_default(),
      subject: opt_str(pair_li, "subject")?.unwrap_or_default(),
      snippet: opt_str(pair_li, "snippet")?.unwrap_or_default(),
      auth_result_mask: opt_u64(pair_li, "auth_result_mask")?.unwrap_or(0) as u16,
      raw_blob_ref: blob_from_size(opt_u64(pair_li, "total_size_byte")?.unwrap_or(0)),
      total_size_byte: opt_u64(pair_li, "total_size_byte")?.unwrap_or(0),
      attachment_cnt: opt_u64(pair_li, "attachment_cnt")?.unwrap_or(0) as u16,
      folder_id: opt_u64(pair_li, "folder_id")?.unwrap_or(0) as u32,
      uid_validity: opt_u64(pair_li, "uid_validity")?.unwrap_or(1) as u32,
      mailbox_uid: opt_u64(pair_li, "mailbox_uid")?.unwrap_or(1),
      flag_mask: opt_u64(pair_li, "flag_mask")?.unwrap_or(0) as u32,
      mod_seq: opt_u64(pair_li, "mod_seq")?.unwrap_or(1),
      created_ms: opt_u64(pair_li, "created_ms")?.unwrap_or(0),
    }),
    "mail_attachment" => AnyRec::MailAttachment(AttachmentRecord {
      account_id: req_u64(pair_li, "account_id")?,
      message_id: req_u64(pair_li, "message_id")?,
      part_idx: opt_u64(pair_li, "part_idx")?.unwrap_or(0) as u16,
      file_name: req_str(pair_li, "file_name")?.to_owned(),
      content_type_code: opt_u64(pair_li, "content_type_code")?.unwrap_or(3) as u16,
      content_type_raw: opt_str(pair_li, "content_type_raw")?,
      disposition: opt_u64(pair_li, "disposition")?.unwrap_or(0) as u8,
      size_byte: opt_u64(pair_li, "size_byte")?.unwrap_or(0),
      blob_ref: blob_from_size(opt_u64(pair_li, "size_byte")?.unwrap_or(0)),
    }),
    "mail_outbox" => AnyRec::MailOutbox(OutboxRecord {
      outbox_id: req_u64(pair_li, "outbox_id")?,
      shard_bucket: opt_u64(pair_li, "shard_bucket")?.unwrap_or(0) as u16,
      domain_id: opt_u64(pair_li, "domain_id")?.unwrap_or(0),
      account_id: opt_u64(pair_li, "account_id")?,
      message_id: opt_u64(pair_li, "message_id")?.unwrap_or(0),
      envelope_from: req_str(pair_li, "envelope_from")?.to_owned(),
      rcpt_domain: opt_str(pair_li, "rcpt_domain")?.unwrap_or_default(),
      rcpt_to_li: split_list(&opt_str(pair_li, "rcpt_to_li")?.unwrap_or_default()),
      raw_blob_ref: BlobRef::default(),
      state: opt_u64(pair_li, "state")?.unwrap_or(0) as u8,
      attempt_cnt: opt_u64(pair_li, "attempt_cnt")?.unwrap_or(0) as u16,
      next_attempt_ms: opt_u64(pair_li, "next_attempt_ms")?.unwrap_or(0),
      lease_owner_host_id: opt_u64(pair_li, "lease_owner_host_id")?.unwrap_or(0),
      lease_until_ms: opt_u64(pair_li, "lease_until_ms")?.unwrap_or(0),
      last_host_id: opt_u64(pair_li, "last_host_id")?,
      last_src_v4: parse_v4_opt(pair_li, "last_src_v4")?,
      last_src_v6: parse_v6_opt(pair_li, "last_src_v6")?,
      last_mx_host: opt_str(pair_li, "last_mx_host")?.unwrap_or_default(),
      last_smtp_code: opt_u64(pair_li, "last_smtp_code")?.map(|v| v as u16),
      last_err_code: opt_u64(pair_li, "last_err_code")?.unwrap_or(0) as u16,
      trace_id: opt_u64(pair_li, "trace_id")?.unwrap_or(0),
      hop_depth: opt_u64(pair_li, "hop_depth")?.unwrap_or(0) as u8,
      created_ms: opt_u64(pair_li, "created_ms")?.unwrap_or(0),
      updated_ms: opt_u64(pair_li, "updated_ms")?.unwrap_or(0),
    }),
    "mail_host_ip" => AnyRec::MailHostIp(HostIpRecord {
      host_id: req_u64(pair_li, "host_id")?,
      host_name: req_str(pair_li, "host_name")?.to_owned(),
      role_mask: opt_u64(pair_li, "role_mask")?.unwrap_or(0) as u16,
      ipv4_li: {
        let mut out = Vec::new();
        if let Some(raw) = opt_str(pair_li, "ipv4_li")? {
          for item in split_list(&raw) {
            out.push(parse_v4_text(&item)?);
          }
        }
        out
      },
      v6_prefix: parse_prefix_opt(pair_li, "v6_prefix")?,
      v6_ptr_delegated: opt_bool(pair_li, "v6_ptr_delegated", false)?,
      weight: opt_u64(pair_li, "weight")?.unwrap_or(1) as u16,
      reported_ms: opt_u64(pair_li, "reported_ms")?.unwrap_or(0),
    }),
    "mail_host_health" => AnyRec::MailHostHealth(HostHealthRecord {
      host_id: req_u64(pair_li, "host_id")?,
      health_state: opt_u64(pair_li, "health_state")?.unwrap_or(0) as u8,
      v6_egress_ok: opt_bool(pair_li, "v6_egress_ok", false)?,
      v6_ptr_ready: opt_bool(pair_li, "v6_ptr_ready", false)?,
      last_heartbeat_ms: opt_u64(pair_li, "last_heartbeat_ms")?.unwrap_or(0),
      last_self_check_ms: opt_u64(pair_li, "last_self_check_ms")?.unwrap_or(0),
      last_ptr_check_ms: opt_u64(pair_li, "last_ptr_check_ms")?.unwrap_or(0),
    }),
    "mail_ip_pool" => AnyRec::MailIpPool(IpPoolRecord {
      pool_id: req_u64(pair_li, "pool_id")?,
      pool_name: req_str(pair_li, "pool_name")?.to_owned(),
      prefer_v6: opt_bool(pair_li, "prefer_v6", true)?,
      enabled: opt_bool(pair_li, "enabled", true)?,
      updated_ms: opt_u64(pair_li, "updated_ms")?.unwrap_or(0),
    }),
    "mail_ip_pool_member" => AnyRec::MailIpPoolMember(IpPoolMemberRecord {
      pool_id: req_u64(pair_li, "pool_id")?,
      host_id: req_u64(pair_li, "host_id")?,
      family_u8: opt_u64(pair_li, "family_u8")?.unwrap_or(0) as u8,
      addr_key: opt_bytes(pair_li, "addr_key")?.unwrap_or_default(),
      addr_v4: parse_v4_opt(pair_li, "addr_v4")?,
      v6_prefix: parse_prefix_opt(pair_li, "v6_prefix")?,
      weight: opt_u64(pair_li, "weight")?.unwrap_or(1) as u16,
      enabled: opt_bool(pair_li, "enabled", true)?,
    }),
    "mail_v6_lease" => AnyRec::MailV6Lease(V6LeaseRecord {
      domain_id: req_u64(pair_li, "domain_id")?,
      host_id: req_u64(pair_li, "host_id")?,
      ipv6_addr: parse_v6_opt(pair_li, "ipv6_addr")?
        .ok_or_else(|| err("mail_v6_lease requires ipv6_addr"))?,
      iid: opt_u64(pair_li, "iid")?.unwrap_or(0),
      state: opt_u64(pair_li, "state")?.unwrap_or(0) as u8,
      cooldown_until_ms: opt_u64(pair_li, "cooldown_until_ms")?.unwrap_or(0),
      soft_bounce_cnt: opt_u64(pair_li, "soft_bounce_cnt")?.unwrap_or(0) as u32,
      hard_bounce_cnt: opt_u64(pair_li, "hard_bounce_cnt")?.unwrap_or(0) as u32,
      updated_ms: opt_u64(pair_li, "updated_ms")?.unwrap_or(0),
    }),
    other => return Err(err(format!("unknown sys table `{other}`"))),
  })
}

fn datum_matches(datum: &OwnedDatum, val: &ScalarVal) -> bool {
  match (datum, val) {
    (_, ScalarVal::Null) => datum.is_null(),
    (OwnedDatum::Bool(left), ScalarVal::Bool(right)) => left == right,
    (OwnedDatum::Int8(left), ScalarVal::Int(right)) => i128::from(*left) == *right,
    (OwnedDatum::Int4(left), ScalarVal::Int(right)) => i128::from(*left) == *right,
    (OwnedDatum::Int2(left), ScalarVal::Int(right)) => i128::from(*left) == *right,
    (OwnedDatum::Text(left), ScalarVal::Text(right)) => left.as_str() == right,
    (OwnedDatum::Bytea(left), ScalarVal::Bytea(right)) => left.as_slice() == right.as_slice(),
    _ => false,
  }
}

fn where_matches(
  table: &str,
  kind: AdminKind,
  payload: &[u8],
  where_li: &[(String, ScalarVal)],
) -> anydb_pg_proto::PgResult<bool> {
  if where_li.is_empty() {
    return Ok(true);
  }
  let row = row_from_payload(kind, payload)?;
  let spec = relation_in(ANYDB_SCHEMA, table).ok_or_else(|| err("missing relation spec"))?;
  for (col, val) in where_li {
    let idx = spec.column_index(col).ok_or_else(|| err(format!("unknown column `{col}`")))?;
    if !row.get(idx).is_some_and(|datum| datum_matches(datum, val)) {
      return Ok(false);
    }
  }
  Ok(true)
}

async fn write_rec<B: KvStore + Clone + 'static>(
  session: &EmbedSqlSession<B>,
  identity: &AdminIdentity,
  rec: &AnyRec,
) -> anydb_pg_proto::PgResult<()> {
  let table_id = rec_table_id(rec)?;
  let table = table_def(table_id).ok_or_else(|| err("invalid sys table"))?;
  let tenant = TenantId::new(identity.org_id.get()).unwrap_or(TenantId::ROOT);
  let backend = session.engine.kv_backend();
  table
    .put(
      &backend,
      PutReq {
        tenant_id: tenant,
        primary_key: rec.pk(),
        payload: rec.payload(),
        index_li: rec.index_li(),
        policy: WritePolicy::Upsert,
      },
    )
    .await
    .map_err(|err| pg_error("XX001", format!("sys table write failed: {err}")))?;
  Ok(())
}

fn rec_table_id(rec: &AnyRec) -> anydb_pg_proto::PgResult<TableId> {
  let name = match rec.kind() {
    AdminKind::DnsZone => "dns_zone",
    AdminKind::DnsRecord => "dns_record",
    AdminKind::MailCnameBase => "mail_cname_base",
    AdminKind::MailDomain => "mail_domain",
    AdminKind::MailDomainCheck => "mail_domain_check",
    AdminKind::MailDkimKey => "mail_dkim_key",
    AdminKind::MailAccount => "mail_account",
    AdminKind::MailRouteRule => "mail_route_rule",
    AdminKind::MailMessage => "mail_message",
    AdminKind::MailAttachment => "mail_attachment",
    AdminKind::MailOutbox => "mail_outbox",
    AdminKind::MailHostIp => "mail_host_ip",
    AdminKind::MailHostHealth => "mail_host_health",
    AdminKind::MailIpPool => "mail_ip_pool",
    AdminKind::MailIpPoolMember => "mail_ip_pool_member",
    AdminKind::MailV6Lease => "mail_v6_lease",
    _ => return Err(err("invalid sys table kind")),
  };
  table_id_of(name).ok_or_else(|| err("invalid sys table"))
}

fn owner_tenant_of(rec: &AnyRec) -> Option<u64> {
  match rec {
    AnyRec::DnsZone(r) => Some(r.tenant_id),
    AnyRec::MailCnameBase(r) => Some(r.tenant_id),
    AnyRec::MailDomain(r) => Some(r.tenant_id),
    AnyRec::MailAccount(r) => Some(r.tenant_id),
    _ => None,
  }
}

fn validate_owner(identity: &AdminIdentity, rec: &AnyRec) -> anydb_pg_proto::PgResult<()> {
  let expected = identity.org_id.get();
  if let Some(tenant_id) = owner_tenant_of(rec)
    && tenant_id != expected
  {
    return Err(pg_error(
      "42501",
      "row tenant_id does not match the authenticated organization",
    ));
  }
  if let AnyRec::MailCnameBase(base) = rec
    && base.is_root_ptr_base
    && expected != TenantId::ROOT.get()
  {
    return Err(pg_error(
      "42501",
      "only the root tenant may create an ip6.arpa CNAME base",
    ));
  }
  Ok(())
}

async fn domain_exists<B: KvStore + Clone + 'static>(
  session: &EmbedSqlSession<B>,
  org_id: u64,
  domain_id: u64,
) -> anydb_pg_proto::PgResult<bool> {
  let backend = session.engine.kv_backend();
  let rows = scan_raw(&backend, org_id, sys_table_id::MAIL_DOMAIN, None).await?;
  Ok(rows.into_iter().any(|(_, payload)| {
    icode::decode::<MailDomainRecord>(&payload)
      .is_ok_and(|domain| domain.domain_id == domain_id)
  }))
}

async fn inheritable_base_id<B: KvStore + Clone + 'static>(
  session: &EmbedSqlSession<B>,
  identity: &AdminIdentity,
  explicit: Option<u64>,
) -> anydb_pg_proto::PgResult<Option<u64>> {
  let org_id = identity.org_id.get();
  let backend = session.engine.kv_backend();
  let mut shards = vec![org_id];
  if org_id != TenantId::ROOT.get() {
    shards.push(TenantId::ROOT.get());
  }
  let mut found_explicit = false;
  for shard in &shards {
    let rows = scan_raw(&backend, *shard, sys_table_id::MAIL_CNAME_BASE, None).await?;
    for (_, payload) in rows {
      let Ok(base) = icode::decode::<CnameBaseRecord>(&payload) else {
        continue;
      };
      if let Some(want) = explicit {
        if base.base_id == want {
          if !base.ns_verified || base.scope != 1 {
            return Err(pg_error(
              "42501",
              "mail_domain cname_base_id must reference a verified inheritable base",
            ));
          }
          found_explicit = true;
        }
      } else if base.ns_verified && base.scope == 1 {
        return Ok(Some(base.base_id));
      }
    }
  }
  if explicit.is_some() && !found_explicit {
    return Err(pg_error(
      "42501",
      "mail_domain cname_base_id is not an authorized inheritable base",
    ));
  }
  if explicit.is_some() {
    return Ok(explicit);
  }
  Ok(None)
}

fn now_ms() -> u64 {
  SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map(|dur| dur.as_millis() as u64)
    .unwrap_or(0)
}

async fn put_rec<B: KvStore + Clone + 'static>(
  session: &EmbedSqlSession<B>,
  org_id: u64,
  rec: &AnyRec,
) -> anydb_pg_proto::PgResult<()> {
  let table_id = rec_table_id(rec)?;
  let table = table_def(table_id).ok_or_else(|| err("invalid sys table"))?;
  let tenant = TenantId::new(org_id).unwrap_or(TenantId::ROOT);
  let backend = session.engine.kv_backend();
  table
    .put(
      &backend,
      PutReq {
        tenant_id: tenant,
        primary_key: rec.pk(),
        payload: rec.payload(),
        index_li: rec.index_li(),
        policy: WritePolicy::Upsert,
      },
    )
    .await
    .map_err(|err| pg_error("XX001", format!("sys table write failed: {err}")))?;
  Ok(())
}

pub(super) async fn exec_insert<B: KvStore + Clone + 'static>(
  session: &EmbedSqlSession<B>,
  identity: &AdminIdentity,
  table: &str,
  pair_li: &[(String, ScalarVal)],
  pairs_for_domain: Option<&[(String, ScalarVal)]>,
) -> anydb_pg_proto::PgResult<Option<Vec<OwnedDatum>>> {
  let mut rec = insert_rec(table, pairs_for_domain.unwrap_or(pair_li), identity.org_id.get())?;
  validate_owner(identity, &rec)?;
  match &mut rec {
    AnyRec::MailDomain(domain) => {
      let explicit = if domain.cname_base_id == 0 {
        None
      } else {
        Some(domain.cname_base_id)
      };
      let Some(base_id) = inheritable_base_id(session, identity, explicit).await? else {
        return Err(pg_error(
          "42501",
          "no verified inheritable mail_cname_base is available",
        ));
      };
      domain.cname_base_id = base_id;
    }
    AnyRec::MailDomainCheck(check) => {
      if !domain_exists(session, identity.org_id.get(), check.domain_id).await? {
        return Err(pg_error("23503", "mail_domain_check references unknown domain"));
      }
    }
    AnyRec::MailDkimKey(key) => {
      if !domain_exists(session, identity.org_id.get(), key.domain_id).await? {
        return Err(pg_error("23503", "mail_dkim_key references unknown domain"));
      }
    }
    AnyRec::MailAccount(account) => {
      if !domain_exists(session, identity.org_id.get(), account.domain_id).await? {
        return Err(pg_error("23503", "mail_account references unknown domain"));
      }
    }
    AnyRec::MailRouteRule(rule) => {
      if !domain_exists(session, identity.org_id.get(), rule.domain_id).await? {
        return Err(pg_error("23503", "mail_route_rule references unknown domain"));
      }
    }
    _ => {}
  }
  write_rec(session, identity, &rec).await?;
  if let AnyRec::MailDomain(domain) = &rec {
    let check = DomainCheckRecord {
      domain_id: domain.domain_id,
      verify_state: 0,
      send_gate_ok: false,
      ownership_ok: false,
      dkim_s1_ok: false,
      dkim_s2_ok: false,
      rp_ok: false,
      spf_ok: false,
      dmarc_ok: false,
      mx_ok: false,
      spf_lookup_cnt: 0,
      consecutive_fail_cnt: 0,
      grace_until_ms: 0,
      next_check_ms: now_ms(),
      last_check_code: 0,
      last_check_ms: 0,
    };
    put_rec(session, identity.org_id.get(), &AnyRec::MailDomainCheck(check)).await?;
  }
  let row = row_from_payload(rec.kind(), &rec.payload())?;
  Ok(Some(row))
}

const DKIM_RETIRE_MS: u64 = 48 * 60 * 60 * 1000;

async fn apply_dkim_transition<B: KvStore + Clone + 'static>(
  session: &EmbedSqlSession<B>,
  identity: &AdminIdentity,
  old: &DkimKeyRecord,
  new: &DkimKeyRecord,
) -> anydb_pg_proto::PgResult<()> {
  if old.state == new.state {
    return Ok(());
  }
  let now = now_ms();
  let mut updated = new.clone();
  if new.state == 1 {
    if !matches!(old.state, 0 | 4) {
      return Err(pg_error("22023", "DKIM warmup requires an empty or revoked slot"));
    }
    updated.generation = updated.generation.saturating_add(1).max(1);
    updated.promoted_ms = 0;
    updated.retire_until_ms = 0;
    put_rec(session, identity.org_id.get(), &AnyRec::MailDkimKey(updated.clone())).await?;
  } else if new.state == 2 {
    if old.state != 1 {
      return Err(pg_error("22023", "DKIM promote requires a warmup slot"));
    }
    updated.promoted_ms = now;
    updated.retire_until_ms = 0;
    put_rec(session, identity.org_id.get(), &AnyRec::MailDkimKey(updated.clone())).await?;
    let backend = session.engine.kv_backend();
    let table = table_def(sys_table_id::MAIL_DKIM_KEY).ok_or_else(|| err("invalid sys table"))?;
    let tenant = TenantId::new(identity.org_id.get()).unwrap_or(TenantId::ROOT);
    let other_slot = 1 - updated.slot;
    let other_pk = KeyEncoder::new()
      .u64(updated.domain_id)
      .u8(other_slot)
      .finish();
    if let Some(raw) = table
      .get(&backend, tenant, &other_pk)
      .await
      .map_err(|err| pg_error("XX001", format!("dkim slot read failed: {err}")))?
      && let Ok(mut other) = icode::decode::<DkimKeyRecord>(&raw)
      && matches!(other.state, 1 | 2)
    {
      other.state = 3;
      other.retire_until_ms = now.saturating_add(DKIM_RETIRE_MS);
      put_rec(session, identity.org_id.get(), &AnyRec::MailDkimKey(other)).await?;
    }
  } else if new.state == 4 {
    updated.enc_secret.clear();
    updated.retire_until_ms = 0;
    put_rec(session, identity.org_id.get(), &AnyRec::MailDkimKey(updated.clone())).await?;
    if old.state == 2 {
      let backend = session.engine.kv_backend();
      let table = table_def(sys_table_id::MAIL_DKIM_KEY).ok_or_else(|| err("invalid sys table"))?;
      let tenant = TenantId::new(identity.org_id.get()).unwrap_or(TenantId::ROOT);
      let other_slot = 1 - updated.slot;
      let other_pk = KeyEncoder::new()
        .u64(updated.domain_id)
        .u8(other_slot)
        .finish();
      if let Some(raw) = table
        .get(&backend, tenant, &other_pk)
        .await
        .map_err(|err| pg_error("XX001", format!("dkim slot read failed: {err}")))?
        && let Ok(mut other) = icode::decode::<DkimKeyRecord>(&raw)
        && other.state == 1
      {
        other.state = 2;
        other.promoted_ms = now;
        other.retire_until_ms = 0;
        put_rec(session, identity.org_id.get(), &AnyRec::MailDkimKey(other)).await?;
      }
    }
  } else if new.state == 3 {
    if old.state != 2 {
      return Err(pg_error("22023", "only an active DKIM slot may retire"));
    }
    updated.retire_until_ms = now.saturating_add(DKIM_RETIRE_MS);
    put_rec(session, identity.org_id.get(), &AnyRec::MailDkimKey(updated.clone())).await?;
  } else if new.state == 0 {
    updated.enc_secret.clear();
    updated.promoted_ms = 0;
    updated.retire_until_ms = 0;
    put_rec(session, identity.org_id.get(), &AnyRec::MailDkimKey(updated.clone())).await?;
  }
  Ok(())
}

pub(super) async fn exec_update<B: KvStore + Clone + 'static>(
  session: &EmbedSqlSession<B>,
  identity: &AdminIdentity,
  table: &str,
  set_li: &[(String, ScalarVal)],
  where_li: &[(String, ScalarVal)],
) -> anydb_pg_proto::PgResult<Option<Vec<OwnedDatum>>> {
  let Some(table_id) = table_id_of(table) else {
    return Ok(None);
  };
  let Some(kind) = kind_of_table(table_id) else {
    return Ok(None);
  };
  let backend = session.engine.kv_backend();
  let raw_li = scan_raw(&backend, identity.org_id.get(), table_id, None).await?;
  let mut updated_row = None;
  for (key, payload) in raw_li {
    if !where_matches(table, kind, &payload, where_li)? {
      continue;
    }
    let mut rec = AnyRec::decode(kind, &payload)?;
    let old_rec = AnyRec::decode(kind, &payload)?;
    for (col, val) in set_li {
      rec.apply(col, val)?;
    }
    validate_owner(identity, &rec)?;
    if let (AnyRec::MailDkimKey(old_key), AnyRec::MailDkimKey(new_key)) = (&old_rec, &rec) {
      apply_dkim_transition(session, identity, old_key, new_key).await?;
    }
    let tenant = TenantId::new(identity.org_id.get()).unwrap_or(TenantId::ROOT);
    let old_pk = AnyRec::decode(kind, &payload)?.pk();
    let table = table_def(table_id).ok_or_else(|| err("invalid sys table"))?;
    table
      .put(
        &backend,
        PutReq {
          tenant_id: tenant,
          primary_key: rec.pk(),
          payload: rec.payload(),
          index_li: rec.index_li(),
          policy: WritePolicy::Upsert,
        },
      )
      .await
      .map_err(|err| pg_error("XX001", format!("sys table update failed: {err}")))?;
    if old_pk != rec.pk() {
      table
        .delete(&backend, tenant, &old_pk)
        .await
        .map_err(|err| pg_error("XX001", format!("sys table update cleanup failed: {err}")))?;
    }
    let _ = key;
    updated_row = Some(row_from_payload(kind, &rec.payload())?);
    break;
  }
  Ok(updated_row)
}

pub(super) async fn exec_delete<B: KvStore + Clone + 'static>(
  session: &EmbedSqlSession<B>,
  identity: &AdminIdentity,
  table: &str,
  where_li: &[(String, ScalarVal)],
) -> anydb_pg_proto::PgResult<Option<Vec<OwnedDatum>>> {
  let Some(table_id) = table_id_of(table) else {
    return Ok(None);
  };
  let Some(kind) = kind_of_table(table_id) else {
    return Ok(None);
  };
  let backend = session.engine.kv_backend();
  let raw_li = scan_raw(&backend, identity.org_id.get(), table_id, None).await?;
  let mut deleted_row = None;
  for (key, payload) in raw_li {
    if !where_matches(table, kind, &payload, where_li)? {
      continue;
    }
    let _ = key;
    let tenant = TenantId::new(identity.org_id.get()).unwrap_or(TenantId::ROOT);
    let table = table_def(table_id).ok_or_else(|| err("invalid sys table"))?;
    let pk = AnyRec::decode(kind, &payload)?.pk();
    table
      .delete(&backend, tenant, &pk)
      .await
      .map_err(|err| pg_error("XX001", format!("sys table delete failed: {err}")))?;
    deleted_row = Some(row_from_payload(kind, &payload)?);
    break;
  }
  Ok(deleted_row)
}
