//! Startup negotiation, login routing and the PostgreSQL 19 parameter burst.

use core::{cell::RefCell, str::from_utf8};
use std::{rc::Rc, time::Duration};

use anydb_net::Shutdown;
use anydb_pg_proto::{BeMessage, ClientExchange, FeMessage, SaslInitialResponse, SaslResponse};
use anydb_pg_server::Server;
use hio::join;
use hio_conn::TlsMode;
use hio_exec::{sleep, timeout, try_set_wall_clock_us};
use support::{
  ORG, PASSWORD, USER,
  auth::{AuthProbe, MockAuth},
  client::Client,
  harness::{bind, cfg, serve_one},
  hook::NoHook,
  repl::MockOpen,
  wire::{
    error_response, expect_command, expect_ready, expect_row_description, expect_tag, expect_value,
  },
};

use crate::support;

#[hio::test]
async fn plain_login_and_parameter_burst() {
  let mut config = cfg(false);
  config.tls_mode = TlsMode::Allow;
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let server = Server::new(config.clone(), MockAuth::new(), None, NoHook).expect("server");
  let server = async move { serve_one(&listener, server, None).await };
  let client = async move {
    let mut client = Client::dial(addr).await.expect("dial");
    let info = client
      .login(USER, PASSWORD, 0x0003_0000)
      .await
      .expect("login");
    let key_li: Vec<&str> = info.param_li.iter().map(|(key, _)| key.as_str()).collect();
    assert_eq!(
      key_li,
      [
        "server_version",
        "server_version_num",
        "server_encoding",
        "client_encoding",
        "DateStyle",
        "TimeZone",
        "integer_datetimes",
        "standard_conforming_strings",
        "default_transaction_read_only",
        "in_hot_standby",
        "IntervalStyle",
        "application_name",
        "is_superuser",
        "scram_iterations",
        "session_authorization",
      ]
    );
    assert_eq!(info.param("server_version"), Some("19.0"));
    assert_eq!(info.param("server_version_num"), Some("190000"));
    assert_eq!(info.param("client_encoding"), Some("UTF8"));
    assert_eq!(info.param("DateStyle"), Some("ISO, MDY"));
    assert_eq!(info.param("TimeZone"), Some("UTC"));
    assert_eq!(info.param("integer_datetimes"), Some("on"));
    assert_eq!(info.param("standard_conforming_strings"), Some("on"));
    assert_eq!(info.param("default_transaction_read_only"), Some("off"));
    assert_eq!(info.param("in_hot_standby"), Some("off"));
    assert_eq!(info.param("IntervalStyle"), Some("postgres"));
    assert_eq!(info.param("application_name"), Some(""));
    assert_eq!(info.param("is_superuser"), Some("off"));
    assert_eq!(info.param("scram_iterations"), Some("4096"));
    assert_eq!(info.param("session_authorization"), Some(USER));
    assert_eq!(info.secret.len(), 4);
    assert!(info.negotiated.is_none());

    client.query("SELECT 1").await.expect("query");
    assert_eq!(expect_row_description(&mut client).await, 1);
    assert_eq!(expect_value(&mut client).await, "1");
    assert_eq!(expect_command(&mut client).await, "SELECT 1");
    assert_eq!(expect_ready(&mut client).await, b'I');

    client.send(&FeMessage::Terminate).await.expect("terminate");
  };
  hio::join(server, client).await;
}

#[hio::test]
async fn option_and_compound_role_select_the_org() {
  let config = cfg(false);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let server = Server::new(config.clone(), MockAuth::new(), None, NoHook).expect("server");
  let server = async move { serve_one(&listener, server, None).await };
  let client = async move {
    let mut client = Client::dial(addr).await.expect("dial");
    let info = client
      .login_with(
        &[
          ("user", USER),
          ("database", "appdb"),
          ("options", "-c org=acme"),
        ],
        PASSWORD,
        0x0003_0000,
      )
      .await
      .expect("option login");
    assert_eq!(info.param("server_version"), Some("19.0"));
    client.send(&FeMessage::Terminate).await.expect("terminate");
  };
  hio::join(server, client).await;

  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let server = Server::new(config.clone(), MockAuth::new(), None, NoHook).expect("server");
  let server = async move { serve_one(&listener, server, None).await };
  let client = async move {
    let mut client = Client::dial(addr).await.expect("dial");
    let info = client
      .login("alice@acme", PASSWORD, 0x0003_0000)
      .await
      .expect("compound login");
    assert_eq!(info.param("server_version"), Some("19.0"));
    client.send(&FeMessage::Terminate).await.expect("terminate");
  };
  hio::join(server, client).await;
}

#[hio::test]
async fn sni_selects_the_org() {
  let config = cfg(false);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let server = Server::new(config.clone(), MockAuth::new(), None, NoHook).expect("server");
  let server = async move { serve_one(&listener, server, Some("acme.example.com")).await };
  let client = async move {
    let mut client = Client::dial(addr).await.expect("dial");
    let info = client
      .login(USER, PASSWORD, 0x0003_0000)
      .await
      .expect("sni login");
    assert_eq!(info.param("server_version"), Some("19.0"));
    client.send(&FeMessage::Terminate).await.expect("terminate");
  };
  hio::join(server, client).await;
}

#[hio::test]
async fn require_mode_rejects_plaintext_with_28000() {
  let mut config = cfg(false);
  config.tls_mode = TlsMode::Require;
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let server = Server::new(config.clone(), MockAuth::new(), None, NoHook).expect("server");
  let server = async move { serve_one(&listener, server, None).await };
  let client = async move {
    let mut client = Client::dial(addr).await.expect("dial");
    client
      .startup(&[("user", USER), ("database", "appdb")], 0x0003_0000)
      .await
      .expect("startup");
    let frame = client.frame().await.expect("error");
    let error = error_response(&frame);
    assert_eq!(error.sqlstate.as_str(), "28000");
    assert_eq!(error.severity.as_str(), "ERROR");
  };
  hio::join(server, client).await;
}

#[hio::test]
async fn org_tls_requirement_rejects_plaintext() {
  let config = cfg(false);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let auth = MockAuth::new().with_require_tls(true);
  let server = Server::new(config.clone(), auth, None, NoHook).expect("server");
  let server = async move { serve_one(&listener, server, None).await };
  let client = async move {
    let mut client = Client::dial(addr).await.expect("dial");
    client
      .startup(&[("user", USER), ("database", "appdb")], 0x0003_0000)
      .await
      .expect("startup");
    let frame = client.frame().await.expect("error");
    assert_eq!(error_response(&frame).sqlstate.as_str(), "28000");
  };
  hio::join(server, client).await;
}

#[hio::test]
async fn password_failure_is_28p01() {
  let config = cfg(false);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let server = Server::new(config.clone(), MockAuth::new(), None, NoHook).expect("server");
  let server = async move { serve_one(&listener, server, None).await };
  let client = async move {
    let mut client = Client::dial(addr).await.expect("dial");
    client
      .startup(&[("user", USER), ("database", "appdb")], 0x0003_0000)
      .await
      .expect("startup");
    let mut exchange = None;
    loop {
      let frame = client.frame().await.expect("auth frame");
      match frame.tag() {
        b'R' => {
          let code = i32::from_be_bytes([
            frame.body()[0],
            frame.body()[1],
            frame.body()[2],
            frame.body()[3],
          ]);
          if code == 10 {
            let scram = ClientExchange::new(USER, "wrong").expect("scram client");
            let first = scram.first();
            client
              .send(&FeMessage::SaslInitialResponse(SaslInitialResponse {
                mechanism: "SCRAM-SHA-256",
                data: Some(first.as_bytes()),
              }))
              .await
              .expect("sasl initial");
            exchange = Some(scram);
          } else if code == 11 {
            let text = from_utf8(&frame.body()[4..]).expect("server-first");
            let final_msg = exchange
              .as_mut()
              .expect("exchange")
              .final_message(text)
              .expect("client final");
            client
              .send(&FeMessage::SaslResponse(SaslResponse {
                data: final_msg.as_bytes(),
              }))
              .await
              .expect("sasl response");
          }
        }
        b'E' => {
          assert_eq!(error_response(&frame).sqlstate.as_str(), "28P01");
          return;
        }
        other => panic!("unexpected tag {other:#04x}"),
      }
    }
  };
  hio::join(server, client).await;
}

#[hio::test]
async fn unknown_org_is_rejected() {
  let config = cfg(false);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let server = Server::new(config.clone(), MockAuth::new(), None, NoHook).expect("server");
  let server = async move { serve_one(&listener, server, None).await };
  let client = async move {
    let mut client = Client::dial(addr).await.expect("dial");
    client
      .startup(&[("user", "alice@other"), ("database", ORG)], 0x0003_0000)
      .await
      .expect("startup");
    let frame = client.frame().await.expect("error");
    assert_eq!(error_response(&frame).sqlstate.as_str(), "28000");
  };
  hio::join(server, client).await;
}

#[hio::test]
async fn options_forward_session_replication_role() {
  let config = cfg(false);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let server = Server::new(config.clone(), MockAuth::new(), None, NoHook).expect("server");
  let server = async move { serve_one(&listener, server, None).await };
  let client = async move {
    let mut client = Client::dial(addr).await.expect("dial");
    client
      .login_with(
        &[
          ("user", USER),
          ("database", "appdb"),
          ("options", "-c session_replication_role=replica"),
        ],
        PASSWORD,
        0x0003_0000,
      )
      .await
      .expect("login");
    client
      .query("SHOW session_replication_role")
      .await
      .expect("show");
    assert_eq!(expect_tag(&mut client, b'T').await.tag(), b'T');
    assert_eq!(expect_value(&mut client).await, "replica");
    assert_eq!(expect_command(&mut client).await, "SHOW");
    assert_eq!(expect_ready(&mut client).await, b'I');
    client.send(&FeMessage::Terminate).await.expect("terminate");
  };
  hio::join(server, client).await;
}

#[hio::test]
async fn missing_user_is_rejected_before_lookup_or_admission() {
  let config = cfg(false);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let probe = Rc::new(RefCell::new(AuthProbe::default()));
  let auth = MockAuth::new().with_probe(Rc::clone(&probe));
  let stop = Shutdown::new();
  let server_stop = stop.clone();
  let server = Server::new(config, auth, None, NoHook).expect("server");
  let server_task = async move {
    let open = MockOpen;
    server
      .run(listener, server_stop, open)
      .await
      .expect("server run");
  };
  let client_stop = stop.clone();
  let client = async move {
    let mut client = Client::dial(addr).await.expect("dial");
    // No `user` parameter: the startup request itself is invalid.
    client
      .startup(&[("database", "appdb")], 0x0003_0000)
      .await
      .expect("startup");
    let frame = client.frame().await.expect("error");
    assert_eq!(error_response(&frame).sqlstate.as_str(), "28000");
    client_stop.trigger();
  };
  hio::join(server_task, client).await;
  let probe = probe.borrow();
  assert_eq!(probe.lookup_cnt, 0, "catalog lookup must not run");
  assert_eq!(probe.acquire_cnt, 0, "admission must not run");
}

#[hio::test]
async fn closed_session_releases_its_admission_slot() {
  let config = cfg(false);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let probe = Rc::new(RefCell::new(AuthProbe::default()));
  let auth = MockAuth::new().with_probe(Rc::clone(&probe));
  let stop = Shutdown::new();
  let server_stop = stop.clone();
  let server = Server::new(config, auth, None, NoHook).expect("server");
  let server_task = async move {
    let open = MockOpen;
    server
      .run(listener, server_stop, open)
      .await
      .expect("server run");
  };
  let client_stop = stop.clone();
  let client = async move {
    let mut client = Client::dial(addr).await.expect("dial");
    client
      .login(USER, PASSWORD, 0x0003_0000)
      .await
      .expect("login");
    client.query("SELECT 1").await.expect("select");
    assert_eq!(expect_tag(&mut client, b'T').await.tag(), b'T');
    assert_eq!(expect_value(&mut client).await, "1");
    assert_eq!(expect_command(&mut client).await, "SELECT 1");
    assert_eq!(expect_ready(&mut client).await, b'I');

    // A normal close must hand the admission slot back to the router.
    client.send(&FeMessage::Terminate).await.expect("terminate");
    sleep(Duration::from_millis(100)).await;
    client_stop.trigger();
  };
  hio::join(server_task, client).await;
  let probe = probe.borrow();
  assert_eq!(probe.acquire_cnt, 1, "one slot acquired");
  assert_eq!(probe.release_cnt, 1, "the slot must be released on close");
}

#[hio::test]
async fn newer_minor_negotiates_down_and_reports_pq_options() {
  let config = cfg(false);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let server = Server::new(config.clone(), MockAuth::new(), None, NoHook).expect("server");
  let server = async move { serve_one(&listener, server, None).await };
  let client = async move {
    let mut client = Client::dial(addr).await.expect("dial");
    let info = client
      .login_with(
        &[("user", USER), ("database", "appdb"), ("_pq_.future", "on")],
        PASSWORD,
        0x0003_0009,
      )
      .await
      .expect("negotiated login");
    let (version, option_li) = info.negotiated.as_ref().expect("NegotiateProtocolVersion");
    assert_eq!(*version, 0x0003_0002);
    assert_eq!(option_li, &vec!["_pq_.future".to_owned()]);
    assert_eq!(info.param("server_version"), Some("19.0"));

    client.send(&FeMessage::Terminate).await.expect("terminate");
  };
  hio::join(server, client).await;
}

#[hio::test]
async fn expired_valid_until_is_rejected() {
  let config = cfg(false);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let mut auth = MockAuth::new();
  auth.role.valid_until_us = Some(0);
  let server = Server::new(config.clone(), auth, None, NoHook).expect("server");
  let server = async move { serve_one(&listener, server, None).await };
  let client = async move {
    let mut client = Client::dial(addr).await.expect("dial");
    client
      .startup(&[("user", USER), ("database", "appdb")], 0x0003_0000)
      .await
      .expect("startup");
    let error = expect_tag(&mut client, b'E').await;
    assert_eq!(error_response(&error).sqlstate.as_str(), "28000");
  };
  hio::join(server, client).await;
}

#[hio::test]
async fn expired_valid_until_is_rejected_despite_wall_clock_rollback() {
  const HOUR_MS: u64 = 3_600_000;
  let config = cfg(false);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let mut auth = MockAuth::new();
  let tso_us = 4 * HOUR_MS * 1_000;
  auth.now_us.set(tso_us);
  auth.role.valid_until_us = Some(3 * HOUR_MS * 1_000);
  // Roll the host wall clock back behind the role expiry; the unified TSO
  // clock must still reject the login.
  try_set_wall_clock_us(2 * HOUR_MS * 1_000).expect("wall clock");
  let server = Server::new(config.clone(), auth, None, NoHook).expect("server");
  let server = async move { serve_one(&listener, server, None).await };
  let client = async move {
    let mut client = Client::dial(addr).await.expect("dial");
    client
      .startup(&[("user", USER), ("database", "appdb")], 0x0003_0000)
      .await
      .expect("startup");
    let error = expect_tag(&mut client, b'E').await;
    assert_eq!(error_response(&error).sqlstate.as_str(), "28000");
  };
  hio::join(server, client).await;
  try_set_wall_clock_us(tso_us).expect("wall clock");
}

#[hio::test]
async fn slow_scram_handshake_does_not_stall_another_login() {
  let config = cfg(false);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let stop = Shutdown::new();
  let server_stop = stop.clone();
  let server = Server::new(config, MockAuth::new(), None, NoHook).expect("server");
  let server_task = async move {
    server
      .run(listener, server_stop, MockOpen)
      .await
      .expect("server run");
  };
  let client_stop = stop.clone();
  let client_task = async move {
    // Park the first login after the SASL challenge.
    let mut slow = Client::dial(addr).await.expect("dial slow");
    slow
      .startup(&[("user", USER)], 0x0003_0000)
      .await
      .expect("slow startup");
    let challenge = slow.frame().await.expect("sasl challenge");
    assert_eq!(challenge.tag(), b'R');
    assert_eq!(&challenge.body()[..4], 10_i32.to_be_bytes());

    // The slow client owns no shared catalog or executor slot, so the second
    // login must finish long before the ten-second startup deadline.
    let mut fast = Client::dial(addr).await.expect("dial fast");
    timeout(
      Duration::from_secs(2),
      fast.login(USER, PASSWORD, 0x0003_0000),
    )
    .await
    .expect("second login must not wait for the slow handshake")
    .expect("second login");
    fast.query("SELECT 1").await.expect("query");
    assert_eq!(expect_tag(&mut fast, b'T').await.tag(), b'T');
    assert_eq!(expect_value(&mut fast).await, "1");
    assert_eq!(expect_command(&mut fast).await, "SELECT 1");
    assert_eq!(expect_ready(&mut fast).await, b'I');
    client_stop.trigger();
  };
  timeout(Duration::from_secs(20), join(server_task, client_task))
    .await
    .expect("server and clients finish");
}

#[hio::test]
async fn startup_option_syncs_the_server_owned_guc() {
  let config = cfg(false);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let server = Server::new(config.clone(), MockAuth::new(), None, NoHook).expect("server");
  let server = async move { serve_one(&listener, server, None).await };
  let client = async move {
    let mut client = Client::dial(addr).await.expect("dial");
    client
      .login_with(
        &[
          ("user", USER),
          ("database", "appdb"),
          ("options", "-c anydb.on_conflict_defer_autoid=false"),
        ],
        PASSWORD,
        0x0003_0000,
      )
      .await
      .expect("login with -c option");

    client
      .query("SHOW anydb.on_conflict_defer_autoid")
      .await
      .expect("show");
    assert_eq!(expect_tag(&mut client, b'T').await.tag(), b'T');
    assert_eq!(expect_value(&mut client).await, "off");
    assert_eq!(expect_command(&mut client).await, "SHOW");
    assert_eq!(expect_ready(&mut client).await, b'I');
    client.send(&FeMessage::Terminate).await.expect("terminate");
  };
  hio::join(server, client).await;
}

#[hio::test]
async fn parameter_status_reports_live_session_values() {
  let config = cfg(false);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let server = Server::new(config.clone(), MockAuth::new(), None, NoHook).expect("server");
  let server = async move { serve_one(&listener, server, None).await };
  let client = async move {
    let mut client = Client::dial(addr).await.expect("dial");
    let info = client
      .login_with(
        &[
          ("user", USER),
          ("database", "appdb"),
          ("TimeZone", "Asia/Shanghai"),
          ("DateStyle", "ISO, DMY"),
          ("IntervalStyle", "sql_standard"),
          ("application_name", "live-client"),
        ],
        PASSWORD,
        0x0003_0000,
      )
      .await
      .expect("live login");
    assert_eq!(info.param("TimeZone"), Some("Asia/Shanghai"));
    assert_eq!(info.param("DateStyle"), Some("ISO, DMY"));
    assert_eq!(info.param("IntervalStyle"), Some("sql_standard"));
    assert_eq!(info.param("application_name"), Some("live-client"));

    client
      .query("SET TimeZone = 'Europe/Paris'")
      .await
      .expect("set timezone");
    let frames = client.until_ready().await.expect("set frames");
    let param_li: Vec<(String, String)> = frames
      .iter()
      .filter_map(|frame| match frame.be() {
        BeMessage::ParameterStatus { name, value } => Some((name.to_string(), value.to_string())),
        _ => None,
      })
      .collect();
    assert!(
      param_li
        .iter()
        .any(|(name, value)| name == "TimeZone" && value == "Europe/Paris"),
      "SET must emit a live ParameterStatus: {param_li:?}"
    );

    client
      .query("RESET TimeZone")
      .await
      .expect("reset timezone");
    let frames = client.until_ready().await.expect("reset frames");
    assert!(
      frames.iter().any(|frame| matches!(
        frame.be(),
        BeMessage::ParameterStatus {
          name: "TimeZone",
          value: "UTC"
        }
      )),
      "RESET must restore the default ParameterStatus"
    );
    client.send(&FeMessage::Terminate).await.expect("terminate");
  };
  hio::join(server, client).await;
}

#[hio::test]
async fn server_tracks_hot_tenants_across_live_queries() {
  let config = cfg(false);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let auth = MockAuth::new();
  let org_tenant_id = auth.org.tenant_id.get();
  let server = Server::new(config.clone(), auth, None, NoHook).expect("server");
  let tracker = server.hot_tracker();
  let initial_bytes = server.hot_tracker_memory_bytes();
  assert!(initial_bytes > 0);
  let server = async move { serve_one(&listener, server, None).await };
  let client = async move {
    let mut client = Client::dial(addr).await.expect("dial");
    client
      .login(USER, PASSWORD, 0x0003_0000)
      .await
      .expect("login");
    for _ in 0..5 {
      client.query("SELECT 1").await.expect("query");
      let _ = client.until_ready().await.expect("ready");
    }
    client.send(&FeMessage::Terminate).await.expect("terminate");
  };
  hio::join(server, client).await;

  assert_eq!(tracker.memory_bytes(), initial_bytes);
  let top = tracker.top_tenants();
  assert_eq!(top.len(), 1);
  assert_eq!(top[0].0, ORG);
  assert_eq!(top[0].1, 5);
  assert_eq!(tracker.estimate_tenant(org_tenant_id), 5);
}
