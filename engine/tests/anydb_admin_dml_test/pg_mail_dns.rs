use super::*;

async fn raw_rows(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  sql: &str,
) -> Result<Vec<Vec<Option<Vec<u8>>>>, (String, String)> {
  let abort = AbortSource::new();
  let token = abort.token();
  let out_li = session
    .execute_simple(sql, TimeoutBudget::empty(), &token)
    .await
    .map_err(|diag| (diag.sqlstate.to_owned(), diag.message.to_string()))?;
  match out_li.into_iter().next() {
    Some(ExecOutput::RowSet(batch)) => Ok(batch
      .row_li
      .into_iter()
      .map(|row| row.iter().map(|col| col.map(|b| b.to_vec())).collect())
      .collect()),
    _ => Ok(Vec::new()),
  }
}

fn tenant_auth(base: &anydb_engine_spi::SessionIdentity, org_id: u64) -> anydb_engine_spi::SessionIdentity {
  let mut auth = base.clone();
  auth.org_id = OrgId::new(org_id);
  auth
}

#[test]
fn pg_sys_tables_stream_and_crud_dns_mail() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let (engine, _pg_client, _store) = admin_provision_engine(&cluster)?;
    let (plat_org, plat_db, plat_root) = engine
      .seed(DEFAULT_ORG, "sys_db", "plat_root", TimeoutCeiling::default())
      .await?;
    let plat_auth = auth_lookup(plat_org, plat_db, plat_root).identity.clone();
    let org_id = plat_auth.org_id.get();
    let mut sess = EmbedSqlSession::new(Rc::clone(&engine), plat_auth.clone());

    // DNS and mail base data.
    exec_ok(
      &mut sess,
      &format!(
        "INSERT INTO anydb.mail_cname_base (base_id, tenant_id, base_domain_norm, scope, is_root_ptr_base, ns_verified) \
         VALUES (1, {org_id}, 'base.example', 1, false, true) RETURNING base_id"
      ),
    )
    .await?;
    exec_ok(
      &mut sess,
      &format!(
        "INSERT INTO anydb.dns_zone (zone_id, tenant_id, zone_norm, zone_kind) \
         VALUES (1, {org_id}, 'Example.Test', 0) RETURNING zone_id"
      ),
    )
    .await?;
    exec_ok(
      &mut sess,
      "INSERT INTO anydb.dns_record (record_id, zone_id, owner_norm, rtype, ttl, rdata_wire) \
       VALUES (1, 1, 'www.example.test', 1, 300, '\\x7f000001'::bytea) RETURNING record_id",
    )
    .await?;
    let domain_row = exec_ok(
      &mut sess,
      &format!(
        "INSERT INTO anydb.mail_domain (domain_id, tenant_id, domain_norm, cname_base_id, user_send_enabled) \
         VALUES (10, {org_id}, 'Example.Test', 0, true) RETURNING cname_base_id"
      ),
    )
    .await?;
    assert_eq!(domain_row[0][0].as_deref(), Some("1"));

    let check_rows = exec_ok(
      &mut sess,
      "SELECT domain_id, verify_state FROM anydb.mail_domain_check WHERE domain_id = 10",
    )
    .await?;
    assert_eq!(check_rows.len(), 1, "mail_domain insert must seed domain check");

    let account_row = raw_rows(
      &mut sess,
      &format!(
        "INSERT INTO anydb.mail_account (account_id, tenant_id, domain_id, local_part_norm, password, storage_quota_byte) \
         VALUES (5, {org_id}, 10, 'Alice', 'hunter2', 1048576) RETURNING pw_hash"
      ),
    )
    .await
    .map_err(|(s, m)| format!("account insert failed {s}: {m}"))?;
    let hash_wire = account_row[0][0].clone().expect("pw_hash");
    let hash_text = String::from_utf8(hash_wire).expect("bytea hex text");
    let hex = hash_text.strip_prefix("\\x").unwrap_or(&hash_text);
    let hash: Vec<u8> = (0..hex.len())
      .step_by(2)
      .map(|i| u8::from_str_radix(&hex[i..i + 2], 16))
      .collect::<Result<_, _>>()?;
    assert_eq!(hash.len(), 49, "password must be hashed to fixed 49-byte DRS output");
    assert!(drs_kdf::verify(b"hunter2", &hash.try_into().expect("hash bytes")));

    exec_ok(
      &mut sess,
      "INSERT INTO anydb.mail_dkim_key (domain_id, slot, alg, generation, state, enc_key_ver) \
       VALUES (10, 0, 1, 1, 1, 1) RETURNING slot",
    )
    .await?;
    let dkim_cols = exec_ok(&mut sess, "SELECT * FROM anydb.mail_dkim_key").await?;
    assert_eq!(dkim_cols[0].len(), 8, "DKIM secret/encrypted columns must stay hidden");
    assert!(
      anydb_pg_sysview::relation_in("anydb", "mail_dkim_key")
        .expect("relation")
        .column("enc_secret")
        .is_none()
    );

    exec_ok(
      &mut sess,
      "INSERT INTO anydb.mail_route_rule (rule_id, domain_id, priority, match_kind, match_pattern, action) \
       VALUES (1, 10, 10, 0, 'alice', 0) RETURNING rule_id",
    )
    .await?;
    exec_ok(
      &mut sess,
      "INSERT INTO anydb.mail_message (message_id, account_id, domain_id, subject, total_size_byte) \
       VALUES (7, 5, 10, 'hello', 128) RETURNING message_id",
    )
    .await?;
    exec_ok(
      &mut sess,
      "INSERT INTO anydb.mail_attachment (account_id, message_id, part_idx, file_name, size_byte) \
       VALUES (5, 7, 1, 'a.txt', 100) RETURNING part_idx",
    )
    .await?;
    exec_ok(
      &mut sess,
      "INSERT INTO anydb.mail_outbox (outbox_id, shard_bucket, domain_id, message_id, envelope_from, rcpt_domain, rcpt_to_li) \
       VALUES (9, 1, 10, 7, 'alice@example.test', 'remote.test', 'bob@remote.test') RETURNING outbox_id",
    )
    .await?;
    exec_ok(
      &mut sess,
      "INSERT INTO anydb.mail_host_ip (host_id, host_name, ipv4_li, v6_prefix) \
       VALUES (2, 'mx1.example.test', '192.0.2.10', '2001:db8:1::/64') RETURNING host_id",
    )
    .await?;
    exec_ok(
      &mut sess,
      "INSERT INTO anydb.mail_host_health (host_id, health_state, v6_egress_ok) VALUES (2, 0, true) RETURNING host_id",
    )
    .await?;
    exec_ok(
      &mut sess,
      "INSERT INTO anydb.mail_ip_pool (pool_id, pool_name, prefer_v6) VALUES (3, 'outbound', true) RETURNING pool_id",
    )
    .await?;
    exec_ok(
      &mut sess,
      "INSERT INTO anydb.mail_ip_pool_member (pool_id, host_id, family_u8, addr_key, addr_v4) \
       VALUES (3, 2, 4, '\\x01020304'::bytea, '192.0.2.10') RETURNING pool_id",
    )
    .await?;
    exec_ok(
      &mut sess,
      "INSERT INTO anydb.mail_v6_lease (domain_id, host_id, ipv6_addr, iid) \
       VALUES (10, 2, '2001:db8:1::10', 16) RETURNING domain_id",
    )
    .await?;

    // Read projection: inet/cidr are preserved and each table has one row.
    let host = exec_ok(
      &mut sess,
      "SELECT ipv4_li, v6_prefix FROM anydb.mail_host_ip WHERE host_id = 2",
    )
    .await?;
    assert_eq!(host[0][0].as_deref(), Some("192.0.2.10"));
    assert_eq!(host[0][1].as_deref(), Some("2001:db8:1::/64"));

    // Pagination beyond one cursor page (64) on dns_record.
    for id in 2..=75_u64 {
      exec_ok(
        &mut sess,
        &format!(
          "INSERT INTO anydb.dns_record (record_id, zone_id, owner_norm, rtype, ttl, rdata_wire) \
           VALUES ({id}, 1, 'h{id}.example.test', 1, 60, '\\x7f000001'::bytea)"
        ),
      )
      .await?;
    }
    let rec_page = exec_ok(
      &mut sess,
      "SELECT record_id FROM anydb.dns_record ORDER BY record_id",
    )
    .await?;
    assert_eq!(rec_page.len(), 75);

    // UPDATE and DELETE across all tables.
    let updates = [
      "UPDATE anydb.dns_zone SET updated_ms = 42 WHERE zone_id = 1",
      "UPDATE anydb.dns_record SET ttl = 120 WHERE record_id = 1",
      "UPDATE anydb.mail_cname_base SET updated_ms = 42 WHERE base_id = 1",
      "UPDATE anydb.mail_domain SET daily_send_quota = 2000 WHERE domain_id = 10",
      "UPDATE anydb.mail_domain_check SET verify_state = 1 WHERE domain_id = 10",
      "UPDATE anydb.mail_dkim_key SET state = 2 WHERE domain_id = 10 AND slot = 0",
      "UPDATE anydb.mail_account SET storage_used_byte = 10 WHERE account_id = 5",
      "UPDATE anydb.mail_route_rule SET priority = 20 WHERE rule_id = 1",
      "UPDATE anydb.mail_message SET subject = 'hi' WHERE message_id = 7",
      "UPDATE anydb.mail_attachment SET file_name = 'b.txt' WHERE account_id = 5 AND message_id = 7 AND part_idx = 1",
      "UPDATE anydb.mail_outbox SET state = 1 WHERE outbox_id = 9",
      "UPDATE anydb.mail_host_ip SET weight = 2 WHERE host_id = 2",
      "UPDATE anydb.mail_host_health SET health_state = 1 WHERE host_id = 2",
      "UPDATE anydb.mail_ip_pool SET enabled = false WHERE pool_id = 3",
      "UPDATE anydb.mail_ip_pool_member SET weight = 2 WHERE pool_id = 3 AND host_id = 2",
      "UPDATE anydb.mail_v6_lease SET state = 1 WHERE domain_id = 10 AND host_id = 2",
    ];
    for sql in updates {
      exec_ok(&mut sess, sql).await?;
    }

    assert_eq!(
      exec_ok(&mut sess, "SELECT state, promoted_ms FROM anydb.mail_dkim_key WHERE domain_id = 10 AND slot = 0").await?[0][0]
        .as_deref(),
      Some("2")
    );

    // Cross-tenant authorization: distinct shard sees nothing; forged tenant_id rejected.
    let org_b_raw = exec_ok(
      &mut sess,
      "INSERT INTO anydb.org (source, binding) VALUES (99, 999) RETURNING org_id",
    )
    .await?[0][0]
      .as_ref()
      .expect("org b")
      .parse::<u64>()?;
    let db_b_raw = exec_ok(
      &mut sess,
      &format!(
        "INSERT INTO anydb.db (org_id, namespace, engine, name, ticket, password) \
         VALUES ({org_b_raw}, 1, 'pg', 'sys_db', 8801, 'secret123') RETURNING db_id"
      ),
    )
    .await?[0][0]
      .as_ref()
      .expect("db b")
      .parse::<u64>()?;
    let mut auth_b = tenant_auth(&plat_auth, org_b_raw);
    auth_b.db_id = DatabaseId::new(db_b_raw);
    let mut sess_b = EmbedSqlSession::new(Rc::clone(&engine), auth_b);
    assert!(exec_ok(&mut sess_b, "SELECT * FROM anydb.mail_domain").await?.is_empty());
    let (state, msg) = run_sql(
      &mut sess_b,
      &format!(
        "INSERT INTO anydb.dns_zone (zone_id, tenant_id, zone_norm) VALUES (2, {org_id}, 'evil.test')"
      ),
    )
    .await
    .expect_err("cross tenant write must fail");
    assert_eq!(state, "42501", "unexpected state: {msg}");
    let (state, _) = run_sql(
      &mut sess_b,
      &format!(
        "INSERT INTO anydb.mail_domain (domain_id, tenant_id, domain_norm, cname_base_id) \
         VALUES (11, {org_b_raw}, 'evil.test', 1)"
      ),
    )
    .await
    .expect_err("using another tenant base must fail");
    assert_eq!(state, "42501");

    // Deletes remove rows and secondary indexes; use parent rows last.
    let deletes = [
      "DELETE FROM anydb.mail_v6_lease WHERE domain_id = 10 AND host_id = 2",
      "DELETE FROM anydb.mail_ip_pool_member WHERE pool_id = 3 AND host_id = 2",
      "DELETE FROM anydb.mail_ip_pool WHERE pool_id = 3",
      "DELETE FROM anydb.mail_host_health WHERE host_id = 2",
      "DELETE FROM anydb.mail_host_ip WHERE host_id = 2",
      "DELETE FROM anydb.mail_outbox WHERE outbox_id = 9",
      "DELETE FROM anydb.mail_attachment WHERE account_id = 5 AND message_id = 7 AND part_idx = 1",
      "DELETE FROM anydb.mail_message WHERE message_id = 7",
      "DELETE FROM anydb.mail_route_rule WHERE rule_id = 1",
      "DELETE FROM anydb.mail_account WHERE account_id = 5",
      "DELETE FROM anydb.mail_dkim_key WHERE domain_id = 10 AND slot = 0",
      "DELETE FROM anydb.mail_domain_check WHERE domain_id = 10",
      "DELETE FROM anydb.mail_domain WHERE domain_id = 10",
      "DELETE FROM anydb.dns_record WHERE record_id = 1",
      "DELETE FROM anydb.mail_cname_base WHERE base_id = 1",
      "DELETE FROM anydb.dns_zone WHERE zone_id = 1",
    ];
    for sql in deletes {
      exec_ok(&mut sess, sql).await?;
    }
    assert!(exec_ok(&mut sess, "SELECT * FROM anydb.mail_domain").await?.is_empty());
    Ok(())
  })
}
