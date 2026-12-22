use super::*;

/// DNS and mail orthogonal control tables exposed under the `anydb` schema.
pub(super) const RELATION_CHUNK_5: &[RelationSpec] = &[
  rel!(
    9_401, ANYDB_SCHEMA, "dns_zone", Table, RelSource::Admin(AdminKind::DnsZone),
    [
      c!("zone_id", Int8), c!("tenant_id", Int8), c!("zone_norm", Text),
      c!("zone_kind", Int2), c!("created_ms", Int8), c!("updated_ms", Int8),
    ]
  ),
  rel!(
    9_402, ANYDB_SCHEMA, "dns_record", Table, RelSource::Admin(AdminKind::DnsRecord),
    [
      c!("record_id", Int8), c!("zone_id", Int8), c!("owner_norm", Text),
      c!("rtype", Int2), c!("ttl", Int4), c!("rdata_wire", Bytea),
      c!("created_ms", Int8), c!("updated_ms", Int8),
    ]
  ),
  rel!(
    9_403, ANYDB_SCHEMA, "mail_cname_base", Table, RelSource::Admin(AdminKind::MailCnameBase),
    [
      c!("base_id", Int8), c!("tenant_id", Int8), c!("base_domain_norm", Text),
      c!("scope", Int2), c!("is_root_ptr_base", Bool), c!("ns_verified", Bool),
      c!("created_ms", Int8), c!("updated_ms", Int8),
    ]
  ),
  rel!(
    9_404, ANYDB_SCHEMA, "mail_domain", Table, RelSource::Admin(AdminKind::MailDomain),
    [
      c!("domain_id", Int8), c!("tenant_id", Int8), c!("domain_norm", Text),
      c!("cname_base_id", Int8), c!("verify_token", Bytea), c!("ipv4_pool_id", Int8),
      c!("preferred_host_id", Int8, null), c!("user_send_enabled", Bool),
      c!("user_recv_enabled", Bool), c!("daily_send_quota", Int4),
      c!("created_ms", Int8), c!("updated_ms", Int8),
    ]
  ),
  rel!(
    9_405, ANYDB_SCHEMA, "mail_domain_check", Table, RelSource::Admin(AdminKind::MailDomainCheck),
    [
      c!("domain_id", Int8), c!("verify_state", Int2), c!("send_gate_ok", Bool),
      c!("ownership_ok", Bool), c!("dkim_s1_ok", Bool), c!("dkim_s2_ok", Bool),
      c!("rp_ok", Bool), c!("spf_ok", Bool), c!("dmarc_ok", Bool), c!("mx_ok", Bool),
      c!("spf_lookup_cnt", Int2), c!("consecutive_fail_cnt", Int2),
      c!("grace_until_ms", Int8), c!("next_check_ms", Int8),
      c!("last_check_code", Int2), c!("last_check_ms", Int8),
    ]
  ),
  rel!(
    9_406, ANYDB_SCHEMA, "mail_dkim_key", Table, RelSource::Admin(AdminKind::MailDkimKey),
    [
      c!("domain_id", Int8), c!("slot", Int2), c!("alg", Int2),
      c!("generation", Int4), c!("state", Int2), c!("enc_key_ver", Int2),
      c!("promoted_ms", Int8), c!("retire_until_ms", Int8),
    ]
  ),
  rel!(
    9_407, ANYDB_SCHEMA, "mail_account", Table, RelSource::Admin(AdminKind::MailAccount),
    [
      c!("account_id", Int8), c!("tenant_id", Int8), c!("domain_id", Int8),
      c!("local_part_norm", Text), c!("principal_id", Int8, null), c!("pw_hash", Bytea),
      c!("storage_quota_byte", Int8), c!("storage_used_byte", Int8),
      c!("daily_send_limit", Int4), c!("send_enabled", Bool), c!("recv_enabled", Bool),
      c!("enabled", Bool), c!("uid_validity", Int4), c!("next_uid", Int8),
      c!("created_ms", Int8), c!("updated_ms", Int8),
    ]
  ),
  rel!(
    9_408, ANYDB_SCHEMA, "mail_route_rule", Table, RelSource::Admin(AdminKind::MailRouteRule),
    [
      c!("rule_id", Int8), c!("domain_id", Int8), c!("priority", Int4),
      c!("match_kind", Int2), c!("match_pattern", Text), c!("action", Int2),
      c!("action_target", Text), c!("stop_on_match", Bool), c!("enabled", Bool),
    ]
  ),
  rel!(
    9_409, ANYDB_SCHEMA, "mail_message", Table, RelSource::Admin(AdminKind::MailMessage),
    [
      c!("message_id", Int8), c!("account_id", Int8), c!("domain_id", Int8),
      c!("direction", Int2), c!("state", Int2), c!("envelope_from", Text),
      c!("envelope_to_li", Text), c!("rfc_message_id", Text), c!("subject", Text),
      c!("snippet", Text), c!("auth_result_mask", Int2), c!("total_size_byte", Int8),
      c!("attachment_cnt", Int2), c!("folder_id", Int4), c!("uid_validity", Int4),
      c!("mailbox_uid", Int8), c!("flag_mask", Int4), c!("mod_seq", Int8),
      c!("created_ms", Int8),
    ]
  ),
  rel!(
    9_410, ANYDB_SCHEMA, "mail_attachment", Table, RelSource::Admin(AdminKind::MailAttachment),
    [
      c!("account_id", Int8), c!("message_id", Int8), c!("part_idx", Int2),
      c!("file_name", Text), c!("content_type_code", Int2),
      c!("content_type_raw", Text, null), c!("disposition", Int2),
      c!("size_byte", Int8),
    ]
  ),
  rel!(
    9_411, ANYDB_SCHEMA, "mail_outbox", Table, RelSource::Admin(AdminKind::MailOutbox),
    [
      c!("outbox_id", Int8), c!("shard_bucket", Int2), c!("domain_id", Int8),
      c!("account_id", Int8, null), c!("message_id", Int8), c!("envelope_from", Text),
      c!("rcpt_domain", Text), c!("rcpt_to_li", Text), c!("state", Int2),
      c!("attempt_cnt", Int2), c!("next_attempt_ms", Int8),
      c!("lease_owner_host_id", Int8), c!("lease_until_ms", Int8),
      c!("last_host_id", Int8, null), c!("last_src_v4", Inet, null),
      c!("last_src_v6", Inet, null), c!("last_mx_host", Text),
      c!("last_smtp_code", Int2, null), c!("last_err_code", Int2),
      c!("trace_id", Int8), c!("hop_depth", Int2), c!("created_ms", Int8),
      c!("updated_ms", Int8),
    ]
  ),
  rel!(
    9_412, ANYDB_SCHEMA, "mail_host_ip", Table, RelSource::Admin(AdminKind::MailHostIp),
    [
      c!("host_id", Int8), c!("host_name", Text), c!("role_mask", Int2),
      c!("ipv4_li", Text), c!("v6_prefix", Cidr, null),
      c!("v6_ptr_delegated", Bool), c!("weight", Int2), c!("reported_ms", Int8),
    ]
  ),
  rel!(
    9_413, ANYDB_SCHEMA, "mail_host_health", Table, RelSource::Admin(AdminKind::MailHostHealth),
    [
      c!("host_id", Int8), c!("health_state", Int2), c!("v6_egress_ok", Bool),
      c!("v6_ptr_ready", Bool), c!("last_heartbeat_ms", Int8),
      c!("last_self_check_ms", Int8), c!("last_ptr_check_ms", Int8),
    ]
  ),
  rel!(
    9_414, ANYDB_SCHEMA, "mail_ip_pool", Table, RelSource::Admin(AdminKind::MailIpPool),
    [
      c!("pool_id", Int8), c!("pool_name", Text), c!("prefer_v6", Bool),
      c!("enabled", Bool), c!("updated_ms", Int8),
    ]
  ),
  rel!(
    9_415, ANYDB_SCHEMA, "mail_ip_pool_member", Table, RelSource::Admin(AdminKind::MailIpPoolMember),
    [
      c!("pool_id", Int8), c!("host_id", Int8), c!("family_u8", Int2),
      c!("addr_key", Bytea), c!("addr_v4", Inet, null), c!("v6_prefix", Cidr, null),
      c!("weight", Int2), c!("enabled", Bool),
    ]
  ),
  rel!(
    9_416, ANYDB_SCHEMA, "mail_v6_lease", Table, RelSource::Admin(AdminKind::MailV6Lease),
    [
      c!("domain_id", Int8), c!("host_id", Int8), c!("ipv6_addr", Inet),
      c!("iid", Int8), c!("state", Int2), c!("cooldown_until_ms", Int8),
      c!("soft_bounce_cnt", Int4), c!("hard_bounce_cnt", Int4),
      c!("updated_ms", Int8),
    ]
  ),
];
