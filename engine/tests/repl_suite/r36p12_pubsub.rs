use std::{cell::RefCell, io, net::Ipv4Addr};

use anydb_base::OrgId;
use anydb_pg_engine::engine::{SubTablePhase, SubscriptionSyncState, subscription_state_key};
use anydb_pg_server::{Incoming, Listener};

use super::*;
use crate::support;

type FrameMsg = (u8, Vec<u8>);

fn data_row(field_li: &[Option<&[u8]>]) -> Vec<u8> {
  let mut out = Vec::new();
  out.extend_from_slice(&(field_li.len() as i16).to_be_bytes());
  for field in field_li {
    match field {
      Some(bytes) => {
        out.extend_from_slice(&(bytes.len() as i32).to_be_bytes());
        out.extend_from_slice(bytes);
      }
      None => out.extend_from_slice(&(-1_i32).to_be_bytes()),
    }
  }
  out
}

fn build_reply(log: &RefCell<Vec<String>>, query: &str) -> Vec<FrameMsg> {
  log.borrow_mut().push(query.to_owned());
  let trimmed = query.trim_start();
  if trimmed.starts_with("SELECT DISTINCT schemaname, tablename") {
    return vec![
      (b'D', data_row(&[Some(b"public"), Some(b"r36p12_t1"), None])),
      (b'D', data_row(&[Some(b"public"), Some(b"r36p12_t2"), None])),
      (b'Z', b"I".to_vec()),
    ];
  }
  vec![
    (
      b'E',
      b"SERROR\0C0A000\0Munexpected refresh query\0\0".to_vec(),
    ),
    (b'Z', b"I".to_vec()),
  ]
}

async fn serve(listener: Listener, log: Rc<RefCell<Vec<String>>>) -> io::Result<()> {
  let mut conn = match listener
    .accept()
    .await
    .map_err(|err| io::Error::other(err.to_string()))?
  {
    Incoming::Conn(conn) => conn,
    _ => return Err(io::Error::other("expected a replication session")),
  };
  conn.read_startup().await?;
  conn.write_frame(b'R', &[0, 0, 0, 0]).await?;
  conn.write_frame(b'Z', b"I").await?;
  conn.flush().await?;
  loop {
    let Some(frame) = conn.read_frame().await? else {
      break;
    };
    if frame.tag != b'Q' {
      continue;
    }
    let query = String::from_utf8_lossy(frame.body)
      .trim_end_matches('\0')
      .to_owned();
    for (tag, body) in build_reply(&log, &query) {
      conn.write_frame(tag, &body).await?;
    }
    conn.flush().await?;
  }
  Ok(())
}

fn copy_cursor_key(sync_key: &[u8], schema: &str, table: &str) -> Vec<u8> {
  let mut key = Vec::new();
  key.extend_from_slice(sync_key);
  key.extend_from_slice(b"copy");
  key.extend_from_slice(
    &u32::try_from(schema.len())
      .unwrap_or(u32::MAX)
      .to_be_bytes(),
  );
  key.extend_from_slice(schema.as_bytes());
  key.extend_from_slice(&u32::try_from(table.len()).unwrap_or(u32::MAX).to_be_bytes());
  key.extend_from_slice(table.as_bytes());
  key
}

#[hio::test]
async fn r36p12_refresh_publication_reconciles_relations_and_cursors() -> io::Result<()> {
  let body: TestResult = async {
    let listener = Listener::bind_tcp(
      hio::current_net_core(),
      (Ipv4Addr::LOCALHOST, 0),
      Default::default(),
    )
    .map_err(|err| io::Error::other(err.to_string()))?;
    let port = listener
      .tcp_addr()
      .map_err(|err| io::Error::other(err.to_string()))?
      .port();
    let log = Rc::new(RefCell::new(Vec::<String>::new()));
    let task_log = Rc::clone(&log);
    hio::spawn_local(async move {
      let _ = serve(listener, task_log).await;
    });

    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, database, role) = engine
      .seed("r36p12", "r36p12_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org.clone(), database.clone(), role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity
      .clone();
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
    run_sql(
      &mut session,
      "CREATE TABLE r36p12_t1 (id int8 PRIMARY KEY, v int8)",
    )
    .await?;
    run_sql(
      &mut session,
      "CREATE TABLE r36p12_t2 (id int8 PRIMARY KEY, v int8)",
    )
    .await?;
    let conninfo = format!(
      "host=127.0.0.1 port={port} user=replicator dbname=app password=s3cret sslmode=disable"
    );
    run_sql(
      &mut session,
      &format!(
        "CREATE SUBSCRIPTION r36p12_sub CONNECTION '{conninfo}' PUBLICATION pub_r36p12 \
         WITH (enabled = false, create_slot = false, copy_data = true)"
      ),
    )
    .await?;
    let pg_oid = {
      let dir = engine.probe().dir.borrow();
      dir
        .subscription_li(OrgId::new(org.tenant_id), database.db_id)
        .find(|entry| entry.name == "r36p12_sub")
        .map(|entry| entry.pg_oid)
        .ok_or("missing refresh subscription entry")?
    };
    let sync_key = subscription_state_key(OrgId::new(org.tenant_id), database.db_id, pg_oid);
    let mut state = SubscriptionSyncState {
      applied_lsn: 77,
      table_li: Vec::new(),
    };
    state.set_table_phase("public", "r36p12_t1", SubTablePhase::Ready);
    state.set_table_phase("public", "r36p12_t3", SubTablePhase::Ready);
    engine
      .probe()
      .kv
      .put_raw(&sync_key, &state.encode(), TimeoutBudget::empty())
      .await
      .map_err(|err| io::Error::other(err.to_string()))?;
    let stale_cursor = copy_cursor_key(&sync_key, "public", "r36p12_t3");
    engine
      .probe()
      .kv
      .put_raw(&stale_cursor, &5_u64.to_be_bytes(), TimeoutBudget::empty())
      .await
      .map_err(|err| io::Error::other(err.to_string()))?;

    run_sql(
      &mut session,
      "ALTER SUBSCRIPTION r36p12_sub REFRESH PUBLICATION",
    )
    .await?;

    let raw = engine
      .probe()
      .kv
      .get_raw(&sync_key, TimeoutBudget::empty())
      .await
      .map_err(|err| io::Error::other(err.to_string()))?
      .ok_or("missing reconciled sync row")?;
    let loaded =
      SubscriptionSyncState::decode(&raw).map_err(|err| io::Error::other(err.to_string()))?;
    assert_eq!(loaded.applied_lsn, 77);
    assert_eq!(
      loaded.table_phase("public", "r36p12_t1"),
      Some(SubTablePhase::Ready)
    );
    assert_eq!(
      loaded.table_phase("public", "r36p12_t2"),
      Some(SubTablePhase::Init)
    );
    assert_eq!(loaded.table_phase("public", "r36p12_t3"), None);
    let fresh_cursor = engine
      .probe()
      .kv
      .get_raw(
        &copy_cursor_key(&sync_key, "public", "r36p12_t2"),
        TimeoutBudget::empty(),
      )
      .await
      .map_err(|err| io::Error::other(err.to_string()))?;
    assert_eq!(fresh_cursor.as_deref(), Some([0_u8; 8].as_slice()));
    let stale_row = engine
      .probe()
      .kv
      .get_raw(&stale_cursor, TimeoutBudget::empty())
      .await
      .map_err(|err| io::Error::other(err.to_string()))?;
    assert!(
      stale_row.is_none(),
      "removed relation cursor must be deleted"
    );
    assert!(
      log
        .borrow()
        .iter()
        .any(|query| query.contains("pg_publication_tables")),
      "refresh must query the publisher relation list"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }
  .await;
  body.map_err(|err| io::Error::other(err.to_string()))
}
