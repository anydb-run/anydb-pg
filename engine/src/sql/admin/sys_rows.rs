//! SQL projection codecs for the 16 DNS and mail `anydb_sys_table` tables.

use anydb_base::OwnedDatum;
use anydb_exec::DataRow;
use anydb_spi_kv::KvStore;
use anydb_pg_proto::{PgResult, pg_error};
use anydb_pg_sysview::AdminKind;
use anydb_sys_table::{IndexDef, SysRecordTable, decode_stored};
use anydb_spi_type::{TableId, TenantId};
use anydb_spi_tenant::{SysScanReq, SysTableSpi, sys_table_id};
use ipnet::IpNet;
use std::net::{Ipv4Addr, Ipv6Addr};

use super::scan::AdminScanFilter;

pub(super) const MAX_ROWS: usize = 100_000;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, icode::Encode, icode::Decode)]
pub(super) enum Placement {
  #[default]
  Inline = 0,
  Pack = 1,
  Erase = 2,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, icode::Encode, icode::Decode)]
pub(super) struct BlobRef {
  pub bucket_resource_id: u64,
  pub obj_key_hash: u64,
  pub size_byte: u64,
  pub content_hash: [u8; 32],
  pub placement: Placement,
}

#[derive(Clone, Debug, Default, icode::Encode, icode::Decode)]
pub(super) struct ZoneRecord {
  pub zone_id: u64,
  pub tenant_id: u64,
  pub zone_norm: String,
  pub zone_kind: u8,
  pub created_ms: u64,
  pub updated_ms: u64,
}

#[derive(Clone, Debug, Default, icode::Encode, icode::Decode)]
pub(super) struct RecordRecord {
  pub record_id: u64,
  pub zone_id: u64,
  pub owner_norm: String,
  pub rtype: u16,
  pub ttl: u32,
  pub rdata_wire: Vec<u8>,
  pub created_ms: u64,
  pub updated_ms: u64,
}

#[derive(Clone, Debug, Default, icode::Encode, icode::Decode)]
pub(super) struct CnameBaseRecord {
  pub base_id: u64,
  pub tenant_id: u64,
  pub base_domain_norm: String,
  pub scope: u8,
  pub is_root_ptr_base: bool,
  pub ns_verified: bool,
  pub created_ms: u64,
  pub updated_ms: u64,
}

#[derive(Clone, Debug, Default, icode::Encode, icode::Decode)]
pub(super) struct MailDomainRecord {
  pub domain_id: u64,
  pub tenant_id: u64,
  pub domain_norm: String,
  pub cname_base_id: u64,
  pub verify_token: [u8; 16],
  pub ipv4_pool_id: u64,
  pub preferred_host_id: Option<u64>,
  pub user_send_enabled: bool,
  pub user_recv_enabled: bool,
  pub daily_send_quota: u32,
  pub created_ms: u64,
  pub updated_ms: u64,
}

#[derive(Clone, Debug, Default, icode::Encode, icode::Decode)]
pub(super) struct DomainCheckRecord {
  pub domain_id: u64,
  pub verify_state: u8,
  pub send_gate_ok: bool,
  pub ownership_ok: bool,
  pub dkim_s1_ok: bool,
  pub dkim_s2_ok: bool,
  pub rp_ok: bool,
  pub spf_ok: bool,
  pub dmarc_ok: bool,
  pub mx_ok: bool,
  pub spf_lookup_cnt: u8,
  pub consecutive_fail_cnt: u16,
  pub grace_until_ms: u64,
  pub next_check_ms: u64,
  pub last_check_code: u16,
  pub last_check_ms: u64,
}

#[derive(Clone, Debug, Default, icode::Encode, icode::Decode)]
pub(super) struct DkimKeyRecord {
  pub domain_id: u64,
  pub slot: u8,
  pub alg: u8,
  pub generation: u32,
  pub state: u8,
  pub enc_key_ver: u8,
  pub enc_secret: Vec<u8>,
  pub promoted_ms: u64,
  pub retire_until_ms: u64,
}

#[derive(Clone, Debug, icode::Encode, icode::Decode)]
pub(super) struct AccountRecord {
  pub account_id: u64,
  pub tenant_id: u64,
  pub domain_id: u64,
  pub local_part_norm: String,
  pub principal_id: Option<u64>,
  pub pw_hash: [u8; 49],
  pub storage_quota_byte: u64,
  pub storage_used_byte: u64,
  pub daily_send_limit: u32,
  pub send_enabled: bool,
  pub recv_enabled: bool,
  pub enabled: bool,
  pub uid_validity: u32,
  pub next_uid: u64,
  pub created_ms: u64,
  pub updated_ms: u64,
}

#[derive(Clone, Debug, Default, icode::Encode, icode::Decode)]
pub(super) struct RouteRuleRecord {
  pub rule_id: u64,
  pub domain_id: u64,
  pub priority: u32,
  pub match_kind: u8,
  pub match_pattern: String,
  pub action: u8,
  pub action_target: String,
  pub stop_on_match: bool,
  pub enabled: bool,
}

#[derive(Clone, Debug, Default, icode::Encode, icode::Decode)]
pub(super) struct MessageRecord {
  pub message_id: u64,
  pub account_id: u64,
  pub domain_id: u64,
  pub direction: u8,
  pub state: u8,
  pub envelope_from: String,
  pub envelope_to_li: Vec<String>,
  pub rfc_message_id: String,
  pub subject: String,
  pub snippet: String,
  pub auth_result_mask: u16,
  pub raw_blob_ref: BlobRef,
  pub total_size_byte: u64,
  pub attachment_cnt: u16,
  pub folder_id: u32,
  pub uid_validity: u32,
  pub mailbox_uid: u64,
  pub flag_mask: u32,
  pub mod_seq: u64,
  pub created_ms: u64,
}

#[derive(Clone, Debug, Default, icode::Encode, icode::Decode)]
pub(super) struct AttachmentRecord {
  pub account_id: u64,
  pub message_id: u64,
  pub part_idx: u16,
  pub file_name: String,
  pub content_type_code: u16,
  pub content_type_raw: Option<String>,
  pub disposition: u8,
  pub size_byte: u64,
  pub blob_ref: BlobRef,
}

#[derive(Clone, Debug, Default, icode::Encode, icode::Decode)]
pub(super) struct OutboxRecord {
  pub outbox_id: u64,
  pub shard_bucket: u16,
  pub domain_id: u64,
  pub account_id: Option<u64>,
  pub message_id: u64,
  pub envelope_from: String,
  pub rcpt_domain: String,
  pub rcpt_to_li: Vec<String>,
  pub raw_blob_ref: BlobRef,
  pub state: u8,
  pub attempt_cnt: u16,
  pub next_attempt_ms: u64,
  pub lease_owner_host_id: u64,
  pub lease_until_ms: u64,
  pub last_host_id: Option<u64>,
  pub last_src_v4: Option<[u8; 4]>,
  pub last_src_v6: Option<[u8; 16]>,
  pub last_mx_host: String,
  pub last_smtp_code: Option<u16>,
  pub last_err_code: u16,
  pub trace_id: u64,
  pub hop_depth: u8,
  pub created_ms: u64,
  pub updated_ms: u64,
}

#[derive(Clone, Debug, Default, icode::Encode, icode::Decode)]
pub(super) struct HostIpRecord {
  pub host_id: u64,
  pub host_name: String,
  pub role_mask: u16,
  pub ipv4_li: Vec<[u8; 4]>,
  pub v6_prefix: Option<[u8; 8]>,
  pub v6_ptr_delegated: bool,
  pub weight: u16,
  pub reported_ms: u64,
}

#[derive(Clone, Debug, Default, icode::Encode, icode::Decode)]
pub(super) struct HostHealthRecord {
  pub host_id: u64,
  pub health_state: u8,
  pub v6_egress_ok: bool,
  pub v6_ptr_ready: bool,
  pub last_heartbeat_ms: u64,
  pub last_self_check_ms: u64,
  pub last_ptr_check_ms: u64,
}

#[derive(Clone, Debug, Default, icode::Encode, icode::Decode)]
pub(super) struct IpPoolRecord {
  pub pool_id: u64,
  pub pool_name: String,
  pub prefer_v6: bool,
  pub enabled: bool,
  pub updated_ms: u64,
}

#[derive(Clone, Debug, Default, icode::Encode, icode::Decode)]
pub(super) struct IpPoolMemberRecord {
  pub pool_id: u64,
  pub host_id: u64,
  pub family_u8: u8,
  pub addr_key: Vec<u8>,
  pub addr_v4: Option<[u8; 4]>,
  pub v6_prefix: Option<[u8; 8]>,
  pub weight: u16,
  pub enabled: bool,
}

#[derive(Clone, Debug, Default, icode::Encode, icode::Decode)]
pub(super) struct V6LeaseRecord {
  pub domain_id: u64,
  pub host_id: u64,
  pub ipv6_addr: [u8; 16],
  pub iid: u64,
  pub state: u8,
  pub cooldown_until_ms: u64,
  pub soft_bounce_cnt: u32,
  pub hard_bounce_cnt: u32,
  pub updated_ms: u64,
}

impl Default for AccountRecord {
  fn default() -> Self {
    Self {
      account_id: 0,
      tenant_id: 0,
      domain_id: 0,
      local_part_norm: String::new(),
      principal_id: None,
      pw_hash: [0; 49],
      storage_quota_byte: 0,
      storage_used_byte: 0,
      daily_send_limit: 0,
      send_enabled: false,
      recv_enabled: false,
      enabled: false,
      uid_validity: 0,
      next_uid: 0,
      created_ms: 0,
      updated_ms: 0,
    }
  }
}

fn i8v(v: u64) -> OwnedDatum {
  OwnedDatum::Int8(v as i64)
}

fn i4v(v: u32) -> OwnedDatum {
  OwnedDatum::Int4(v as i32)
}

fn i2v(v: u16) -> OwnedDatum {
  OwnedDatum::Int2(v as i16)
}

fn i2u(v: u8) -> OwnedDatum {
  OwnedDatum::Int2(i16::from(v))
}

fn text(v: &str) -> OwnedDatum {
  OwnedDatum::Text(v.to_owned().into())
}

fn bytes(v: &[u8]) -> OwnedDatum {
  OwnedDatum::Bytea(v.to_vec().into())
}

fn inet_v4(v: [u8; 4]) -> OwnedDatum {
  OwnedDatum::Inet(IpNet::new(Ipv4Addr::from(v).into(), 32).expect("v4 net"))
}

fn inet_v6(v: [u8; 16]) -> OwnedDatum {
  OwnedDatum::Inet(IpNet::new(Ipv6Addr::from(v).into(), 128).expect("v6 net"))
}

fn cidr_v6(v: [u8; 8]) -> OwnedDatum {
  let mut full = [0_u8; 16];
  full[..8].copy_from_slice(&v);
  OwnedDatum::Inet(IpNet::new(Ipv6Addr::from(full).into(), 64).expect("v6 cidr"))
}

fn opt_i8(v: Option<u64>) -> OwnedDatum {
  v.map_or(OwnedDatum::Null, i8v)
}

fn opt_i2(v: Option<u16>) -> OwnedDatum {
  v.map_or(OwnedDatum::Null, i2v)
}

fn list_text(v: &[String]) -> OwnedDatum {
  text(&v.join(","))
}

fn v4_list(v: &[[u8; 4]]) -> OwnedDatum {
  let parts: Vec<String> = v
    .iter()
    .map(|b| Ipv4Addr::from(*b).to_string())
    .collect();
  text(&parts.join(","))
}

pub(super) fn table_def(table: TableId) -> Option<SysRecordTable> {
  let idx = |id: u8, unique: bool| IndexDef { id, unique };
  let defs = |list: &[(u8, bool)]| -> Vec<IndexDef> {
    list.iter().map(|(id, unique)| idx(*id, *unique)).collect()
  };
  let index_li = match table.get() {
    16 => defs(&[(1, true)]),
    17 => defs(&[(1, false)]),
    18 => defs(&[(1, true)]),
    32 => defs(&[(1, true)]),
    33 => defs(&[(1, false)]),
    35 => defs(&[(1, true), (2, false)]),
    37 => defs(&[(1, false), (2, false), (3, false)]),
    39 => defs(&[(1, false)]),
    40 => defs(&[(1, true)]),
    42 => defs(&[(1, true)]),
    44 => defs(&[(1, true)]),
    34 | 36 | 38 | 41 | 43 => Vec::new(),
    _ => return None,
  };
  SysRecordTable::new(table, index_li).ok()
}

pub(super) fn table_id_of(name: &str) -> Option<TableId> {
  Some(match name {
    "dns_zone" => sys_table_id::DNS_ZONE,
    "dns_record" => sys_table_id::DNS_RECORD,
    "mail_cname_base" => sys_table_id::MAIL_CNAME_BASE,
    "mail_domain" => sys_table_id::MAIL_DOMAIN,
    "mail_domain_check" => sys_table_id::MAIL_DOMAIN_CHECK,
    "mail_dkim_key" => sys_table_id::MAIL_DKIM_KEY,
    "mail_account" => sys_table_id::MAIL_ACCOUNT,
    "mail_route_rule" => sys_table_id::MAIL_ROUTE_RULE,
    "mail_message" => sys_table_id::MAIL_MESSAGE,
    "mail_attachment" => sys_table_id::MAIL_ATTACHMENT,
    "mail_outbox" => sys_table_id::MAIL_OUTBOX,
    "mail_host_ip" => sys_table_id::MAIL_HOST_IP,
    "mail_host_health" => sys_table_id::MAIL_HOST_HEALTH,
    "mail_ip_pool" => sys_table_id::MAIL_IP_POOL,
    "mail_ip_pool_member" => sys_table_id::MAIL_IP_POOL_MEMBER,
    "mail_v6_lease" => sys_table_id::MAIL_V6_LEASE,
    _ => return None,
  })
}

pub(super) fn kind_of_table(table: TableId) -> Option<AdminKind> {
  Some(match table.get() {
    16 => AdminKind::DnsZone,
    17 => AdminKind::DnsRecord,
    18 => AdminKind::MailCnameBase,
    32 => AdminKind::MailDomain,
    33 => AdminKind::MailDomainCheck,
    34 => AdminKind::MailDkimKey,
    35 => AdminKind::MailAccount,
    36 => AdminKind::MailRouteRule,
    37 => AdminKind::MailMessage,
    38 => AdminKind::MailAttachment,
    39 => AdminKind::MailOutbox,
    40 => AdminKind::MailHostIp,
    41 => AdminKind::MailHostHealth,
    42 => AdminKind::MailIpPool,
    43 => AdminKind::MailIpPoolMember,
    44 => AdminKind::MailV6Lease,
    _ => return None,
  })
}

pub(super) fn kind_table_id(kind: AdminKind) -> Option<TableId> {
  Some(match kind {
    AdminKind::DnsZone => sys_table_id::DNS_ZONE,
    AdminKind::DnsRecord => sys_table_id::DNS_RECORD,
    AdminKind::MailCnameBase => sys_table_id::MAIL_CNAME_BASE,
    AdminKind::MailDomain => sys_table_id::MAIL_DOMAIN,
    AdminKind::MailDomainCheck => sys_table_id::MAIL_DOMAIN_CHECK,
    AdminKind::MailDkimKey => sys_table_id::MAIL_DKIM_KEY,
    AdminKind::MailAccount => sys_table_id::MAIL_ACCOUNT,
    AdminKind::MailRouteRule => sys_table_id::MAIL_ROUTE_RULE,
    AdminKind::MailMessage => sys_table_id::MAIL_MESSAGE,
    AdminKind::MailAttachment => sys_table_id::MAIL_ATTACHMENT,
    AdminKind::MailOutbox => sys_table_id::MAIL_OUTBOX,
    AdminKind::MailHostIp => sys_table_id::MAIL_HOST_IP,
    AdminKind::MailHostHealth => sys_table_id::MAIL_HOST_HEALTH,
    AdminKind::MailIpPool => sys_table_id::MAIL_IP_POOL,
    AdminKind::MailIpPoolMember => sys_table_id::MAIL_IP_POOL_MEMBER,
    AdminKind::MailV6Lease => sys_table_id::MAIL_V6_LEASE,
    _ => return None,
  })
}

pub(super) fn row_from_payload(kind: AdminKind, payload: &[u8]) -> PgResult<DataRow> {
  let bad = |what: &str| pg_error("XX001", format!("corrupt {what} row"));
  Ok(match kind {
    AdminKind::DnsZone => {
      let r: ZoneRecord = icode::decode(payload).map_err(|_| bad("dns_zone"))?;
      vec![i8v(r.zone_id), i8v(r.tenant_id), text(&r.zone_norm), i2u(r.zone_kind), i8v(r.created_ms), i8v(r.updated_ms)]
    }
    AdminKind::DnsRecord => {
      let r: RecordRecord = icode::decode(payload).map_err(|_| bad("dns_record"))?;
      vec![i8v(r.record_id), i8v(r.zone_id), text(&r.owner_norm), i2v(r.rtype), i4v(r.ttl), bytes(&r.rdata_wire), i8v(r.created_ms), i8v(r.updated_ms)]
    }
    AdminKind::MailCnameBase => {
      let r: CnameBaseRecord = icode::decode(payload).map_err(|_| bad("mail_cname_base"))?;
      vec![i8v(r.base_id), i8v(r.tenant_id), text(&r.base_domain_norm), i2u(r.scope), OwnedDatum::Bool(r.is_root_ptr_base), OwnedDatum::Bool(r.ns_verified), i8v(r.created_ms), i8v(r.updated_ms)]
    }
    AdminKind::MailDomain => {
      let r: MailDomainRecord = icode::decode(payload).map_err(|_| bad("mail_domain"))?;
      vec![i8v(r.domain_id), i8v(r.tenant_id), text(&r.domain_norm), i8v(r.cname_base_id), bytes(&r.verify_token), i8v(r.ipv4_pool_id), opt_i8(r.preferred_host_id), OwnedDatum::Bool(r.user_send_enabled), OwnedDatum::Bool(r.user_recv_enabled), i4v(r.daily_send_quota), i8v(r.created_ms), i8v(r.updated_ms)]
    }
    AdminKind::MailDomainCheck => {
      let r: DomainCheckRecord = icode::decode(payload).map_err(|_| bad("mail_domain_check"))?;
      vec![i8v(r.domain_id), i2u(r.verify_state), OwnedDatum::Bool(r.send_gate_ok), OwnedDatum::Bool(r.ownership_ok), OwnedDatum::Bool(r.dkim_s1_ok), OwnedDatum::Bool(r.dkim_s2_ok), OwnedDatum::Bool(r.rp_ok), OwnedDatum::Bool(r.spf_ok), OwnedDatum::Bool(r.dmarc_ok), OwnedDatum::Bool(r.mx_ok), i2u(r.spf_lookup_cnt), i2v(r.consecutive_fail_cnt), i8v(r.grace_until_ms), i8v(r.next_check_ms), i2v(r.last_check_code), i8v(r.last_check_ms)]
    }
    AdminKind::MailDkimKey => {
      let r: DkimKeyRecord = icode::decode(payload).map_err(|_| bad("mail_dkim_key"))?;
      vec![i8v(r.domain_id), i2u(r.slot), i2u(r.alg), i4v(r.generation), i2u(r.state), i2u(r.enc_key_ver), i8v(r.promoted_ms), i8v(r.retire_until_ms)]
    }
    AdminKind::MailAccount => {
      let r: AccountRecord = icode::decode(payload).map_err(|_| bad("mail_account"))?;
      vec![i8v(r.account_id), i8v(r.tenant_id), i8v(r.domain_id), text(&r.local_part_norm), opt_i8(r.principal_id), bytes(&r.pw_hash), i8v(r.storage_quota_byte), i8v(r.storage_used_byte), i4v(r.daily_send_limit), OwnedDatum::Bool(r.send_enabled), OwnedDatum::Bool(r.recv_enabled), OwnedDatum::Bool(r.enabled), i4v(r.uid_validity), i8v(r.next_uid), i8v(r.created_ms), i8v(r.updated_ms)]
    }
    AdminKind::MailRouteRule => {
      let r: RouteRuleRecord = icode::decode(payload).map_err(|_| bad("mail_route_rule"))?;
      vec![i8v(r.rule_id), i8v(r.domain_id), i4v(r.priority), i2u(r.match_kind), text(&r.match_pattern), i2u(r.action), text(&r.action_target), OwnedDatum::Bool(r.stop_on_match), OwnedDatum::Bool(r.enabled)]
    }
    AdminKind::MailMessage => {
      let r: MessageRecord = icode::decode(payload).map_err(|_| bad("mail_message"))?;
      vec![i8v(r.message_id), i8v(r.account_id), i8v(r.domain_id), i2u(r.direction), i2u(r.state), text(&r.envelope_from), list_text(&r.envelope_to_li), text(&r.rfc_message_id), text(&r.subject), text(&r.snippet), i2v(r.auth_result_mask), i8v(r.total_size_byte), i2v(r.attachment_cnt), i4v(r.folder_id), i4v(r.uid_validity), i8v(r.mailbox_uid), i4v(r.flag_mask), i8v(r.mod_seq), i8v(r.created_ms)]
    }
    AdminKind::MailAttachment => {
      let r: AttachmentRecord = icode::decode(payload).map_err(|_| bad("mail_attachment"))?;
      vec![i8v(r.account_id), i8v(r.message_id), i2v(r.part_idx), text(&r.file_name), i2v(r.content_type_code), r.content_type_raw.as_deref().map_or(OwnedDatum::Null, text), i2u(r.disposition), i8v(r.size_byte)]
    }
    AdminKind::MailOutbox => {
      let r: OutboxRecord = icode::decode(payload).map_err(|_| bad("mail_outbox"))?;
      vec![i8v(r.outbox_id), i2v(r.shard_bucket), i8v(r.domain_id), opt_i8(r.account_id), i8v(r.message_id), text(&r.envelope_from), text(&r.rcpt_domain), list_text(&r.rcpt_to_li), i2u(r.state), i2v(r.attempt_cnt), i8v(r.next_attempt_ms), i8v(r.lease_owner_host_id), i8v(r.lease_until_ms), opt_i8(r.last_host_id), r.last_src_v4.map_or(OwnedDatum::Null, inet_v4), r.last_src_v6.map_or(OwnedDatum::Null, inet_v6), text(&r.last_mx_host), opt_i2(r.last_smtp_code), i2v(r.last_err_code), i8v(r.trace_id), i2u(r.hop_depth), i8v(r.created_ms), i8v(r.updated_ms)]
    }
    AdminKind::MailHostIp => {
      let r: HostIpRecord = icode::decode(payload).map_err(|_| bad("mail_host_ip"))?;
      vec![i8v(r.host_id), text(&r.host_name), i2v(r.role_mask), v4_list(&r.ipv4_li), r.v6_prefix.map_or(OwnedDatum::Null, cidr_v6), OwnedDatum::Bool(r.v6_ptr_delegated), i2v(r.weight), i8v(r.reported_ms)]
    }
    AdminKind::MailHostHealth => {
      let r: HostHealthRecord = icode::decode(payload).map_err(|_| bad("mail_host_health"))?;
      vec![i8v(r.host_id), i2u(r.health_state), OwnedDatum::Bool(r.v6_egress_ok), OwnedDatum::Bool(r.v6_ptr_ready), i8v(r.last_heartbeat_ms), i8v(r.last_self_check_ms), i8v(r.last_ptr_check_ms)]
    }
    AdminKind::MailIpPool => {
      let r: IpPoolRecord = icode::decode(payload).map_err(|_| bad("mail_ip_pool"))?;
      vec![i8v(r.pool_id), text(&r.pool_name), OwnedDatum::Bool(r.prefer_v6), OwnedDatum::Bool(r.enabled), i8v(r.updated_ms)]
    }
    AdminKind::MailIpPoolMember => {
      let r: IpPoolMemberRecord = icode::decode(payload).map_err(|_| bad("mail_ip_pool_member"))?;
      vec![i8v(r.pool_id), i8v(r.host_id), i2u(r.family_u8), bytes(&r.addr_key), r.addr_v4.map_or(OwnedDatum::Null, inet_v4), r.v6_prefix.map_or(OwnedDatum::Null, cidr_v6), i2v(r.weight), OwnedDatum::Bool(r.enabled)]
    }
    AdminKind::MailV6Lease => {
      let r: V6LeaseRecord = icode::decode(payload).map_err(|_| bad("mail_v6_lease"))?;
      vec![i8v(r.domain_id), i8v(r.host_id), inet_v6(r.ipv6_addr), i8v(r.iid), i2u(r.state), i8v(r.cooldown_until_ms), i4v(r.soft_bounce_cnt), i4v(r.hard_bounce_cnt), i8v(r.updated_ms)]
    }
    _ => return Err(pg_error("XX001", "not a sys table kind")),
  })
}

pub(super) async fn scan_raw<B: KvStore + Clone + 'static>(
  store: &B,
  org_id: u64,
  table: TableId,
  limit: Option<usize>,
) -> PgResult<Vec<(Vec<u8>, Vec<u8>)>> {
  let table_def = table_def(table).ok_or_else(|| pg_error("XX001", "unknown sys table"))?;
  let tenant = TenantId::new(org_id).unwrap_or(TenantId::ROOT);
  let cap = limit.unwrap_or(MAX_ROWS).min(MAX_ROWS);
  let mut req = SysScanReq::new(table, tenant);
  req.limit = cap;
  let _ = table_def;
  let mut cursor = super::sys_spi::PgSysTables::new(store.clone())
    .scan_stream(req)
    .await
    .map_err(|err| pg_error("XX001", format!("sys table scan failed: {err}")))?;
  let mut out = Vec::new();
  while out.len() < cap {
    let row = cursor
      .next_spi()
      .await
      .map_err(|err| pg_error("XX001", format!("sys table cursor failed: {err}")))?;
    let Some(row) = row else {
      break;
    };
    let stored = decode_stored(&row.value)
      .map_err(|_| pg_error("XX001", "corrupt stored row envelope"))?;
    let prefix_len = anydb_sys_table::tenant_main_prefix(tenant, table).len();
    let key = row
      .key
      .get(prefix_len..)
      .map(<[u8]>::to_vec)
      .unwrap_or(row.key);
    out.push((key, stored.payload));
  }
  Ok(out)
}

pub(super) async fn load_row_li<B: KvStore + Clone + 'static>(
  store: &B,
  org_id: u64,
  kind: AdminKind,
  filter: &AdminScanFilter,
) -> PgResult<Vec<DataRow>> {
  let Some(table) = kind_table_id(kind) else {
    return Ok(Vec::new());
  };
  let raw_li = scan_raw(store, org_id, table, filter.limit).await?;
  let mut out = Vec::with_capacity(raw_li.len());
  for (_, payload) in raw_li {
    out.push(row_from_payload(kind, &payload)?);
  }
  Ok(out)
}

