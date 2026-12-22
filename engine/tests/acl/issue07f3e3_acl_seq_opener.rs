//! Regression coverage for Issue 07f3e3:
//! - Startup `ALTER ROLE ... SET role` permissions, per-DB scope, role escalation revocation, and org-level reload
//! - Owner checks (`42501`) for `DROP`, `ALTER TABLE/SEQUENCE`, and `ANALYZE`, plus inherited `TRUNCATE`
//! - Sequence `setval(v, false)` watermark with `INCREMENT BY != 1`, `TRUNCATE RESTART IDENTITY`, and `TEMPLATE` `!called` cloning
//! - Cleanup of `SYS_META_EXT` `acl:t:*` entries on `DROP TABLE` and multi-target `GRANT` `search_path` resolution
//! - Synchronous local `pg_cancel_backend` skipping unnecessary `SYS_CANCEL_SIGNAL` KV writes

use core::time::Duration;
use std::{cell::Cell, rc::Rc};

use anydb_base::{DatabaseId, OrgId, SchemaId, TimeoutBudget, TimeoutCeiling, Tso};
use anydb_catalog::MetaKind;
use anydb_cdc::InvalidationKey;
use anydb_kv_mock::spi::ScopedMemKvStore;
use anydb_net::pid_node_id;
use anydb_pg_engine::{
  EmbedSqlSession, EngineCtx, PgOrgAuth, RuntimeInvalidation,
  cluster::{IdleDbAction, PeerDbHook, PeerDbReq},
};
use anydb_pg_proto::SqlSessionSpi;
use anydb_pg_sysview::{Error, SetvalRequest};
use anydb_runtime::AnyDbConfig;
use auth::login;
use hio::{MockRuntime, join, spawn_local};
use hio_chan::mpmc;
use hio_exec::sleep;
use pl_sql::{cell_str, exec_all, exec_err};
use support::SimEngine;

use crate::{auth, pl_sql, support};
#[path = "../issue07f3e3_acl_seq_opener_test/peer_drop.rs"]
mod peer_drop;

type TestResult = Result<(), String>;

struct Fixture {
  engine: Rc<EngineCtx<ScopedMemKvStore>>,
  auth: PgOrgAuth<ScopedMemKvStore>,
  admin: EmbedSqlSession<ScopedMemKvStore>,
  db_id: DatabaseId,
  org_id: OrgId,
}

async fn build(org_name: &str) -> Result<Fixture, String> {
  let cfg = AnyDbConfig::default();
  let engine = Rc::new(support::mock_engine(&cfg).map_err(|e| e.to_string())?);
  let (org, db, ..) = engine
    .seed(org_name, "main_db", "admin", TimeoutCeiling::default())
    .await
    .map_err(|e| e.to_string())?;
  let auth = PgOrgAuth::new(Rc::clone(&engine), 0, Some(org_name)).map_err(|e| e.to_string())?;
  let admin_id = login(&auth, org_name, "admin", "main_db").await?;
  Ok(Fixture {
    engine: Rc::clone(&engine),
    auth,
    admin: EmbedSqlSession::new(engine, admin_id),
    db_id: db.db_id,
    org_id: org.org_id,
  })
}

#[test]
fn role_default_guc_enforces_switch_rules_db_scope_and_revocation() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut f = build("rev07f3e3_role").await?;
    exec_all(
      &mut f.admin,
      r#"
      CREATE DATABASE db_a;
      CREATE DATABASE db_b;
      CREATE ROLE grp NOLOGIN BYPASSRLS;
      CREATE ROLE grp_main NOLOGIN;
      CREATE ROLE grp_a NOLOGIN;
      CREATE ROLE grp_b NOLOGIN;
      CREATE ROLE self_u LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
      GRANT CONNECT ON DATABASE main_db TO grp_main;
      GRANT CONNECT ON DATABASE db_a TO grp_a;
      GRANT CONNECT ON DATABASE db_b TO grp_b;
      GRANT grp_main, grp_a, grp_b, grp TO self_u;
      ALTER ROLE self_u IN DATABASE db_a SET role = grp;
      "#,
    )
    .await?;

    // Self-escalation via `ALTER ROLE self_u SET role TO admin` must fail.
    let self_main = login(&f.auth, "rev07f3e3_role", "self_u", "main_db").await?;
    let mut sess_main = EmbedSqlSession::new(Rc::clone(&f.engine), self_main);
    assert_eq!(
      exec_err(&mut sess_main, "ALTER ROLE self_u SET role TO admin").await?,
      "42501"
    );
    drop(sess_main);

    // `db_a` switches to `grp` at startup and inherits `bypass_rls`, whereas `db_b` stays `self_u`.
    let id_a = login(&f.auth, "rev07f3e3_role", "self_u", "db_a").await?;
    let mut sess_a = EmbedSqlSession::new(Rc::clone(&f.engine), id_a.clone());
    assert_eq!(
      cell_str(&mut sess_a, "SELECT current_user")
        .await?
        .as_deref(),
      Some("grp")
    );
    let id_b = login(&f.auth, "rev07f3e3_role", "self_u", "db_b").await?;
    let mut sess_b = EmbedSqlSession::new(Rc::clone(&f.engine), id_b);
    assert_eq!(
      cell_str(&mut sess_b, "SELECT current_user")
        .await?
        .as_deref(),
      Some("self_u")
    );

    // Revoking `grp` membership invalidates the stored startup role: opening a
    // session and resolving a fresh login are both refused instead of falling
    // back to the login role.
    exec_all(&mut f.admin, "REVOKE grp FROM self_u").await?;
    let reject = f
      .engine
      .validate_session_access(&id_a, false, TimeoutBudget::empty())
      .await
      .err()
      .ok_or("stale startup role must reject session open")?;
    assert_eq!(reject.sqlstate, "42501");
    assert!(
      login(&f.auth, "rev07f3e3_role", "self_u", "db_a")
        .await
        .is_err(),
      "a login with a revoked startup role must be refused"
    );

    // Re-grant org-wide default, drop minimum-db_id `main_db`, and verify reload on peer node.
    exec_all(
      &mut f.admin,
      r#"
      GRANT grp TO self_u;
      ALTER ROLE self_u SET role = grp;
      "#,
    )
    .await?;
    drop(f.admin);
    let id_b_drop = login(&f.auth, "rev07f3e3_role", "admin", "db_b").await?;
    let mut admin_b = EmbedSqlSession::new(Rc::clone(&f.engine), id_b_drop);
    exec_all(&mut admin_b, "DROP DATABASE main_db").await?;

    let peer_cfg = AnyDbConfig::default();
    let peer = Rc::new(f.engine.clone_core(&peer_cfg).map_err(|e| e.to_string())?);
    let db_b_id = f
      .engine
      .probe()
      .dir
      .borrow()
      .database(f.org_id, "db_b")
      .ok_or("db_b missing")?;
    peer.mark_db_stale(f.org_id, db_b_id, 0, None);
    peer
      .ensure_db_loaded(f.org_id, db_b_id, TimeoutBudget::empty())
      .await
      .map_err(|e| e.to_string())?;
    let peer_auth =
      PgOrgAuth::new(Rc::clone(&peer), 0, Some("rev07f3e3_role")).map_err(|e| e.to_string())?;
    let id_peer = login(&peer_auth, "rev07f3e3_role", "self_u", "db_b").await?;
    let mut sess_peer = EmbedSqlSession::new(Rc::clone(&peer), id_peer);
    assert_eq!(
      cell_str(&mut sess_peer, "SELECT current_user")
        .await?
        .as_deref(),
      Some("grp")
    );
    Ok::<(), String>(())
  })
}

#[test]
fn ddl_and_analyze_enforce_ownership_and_inherited_truncate() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut f = build("rev07f3e3_own").await?;
    exec_all(
      &mut f.admin,
      r#"
      CREATE ROLE owner_u LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
      CREATE ROLE other_u LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
      CREATE ROLE trunc_grp NOLOGIN;
      GRANT CONNECT, CREATE ON DATABASE main_db TO owner_u, other_u;
      GRANT USAGE, CREATE ON SCHEMA public TO owner_u, other_u;
      "#,
    )
    .await?;

    let owner_id = login(&f.auth, "rev07f3e3_own", "owner_u", "main_db").await?;
    let mut owner_sess = EmbedSqlSession::new(Rc::clone(&f.engine), owner_id);
    exec_all(
      &mut owner_sess,
      r#"
      CREATE TABLE own_t (id int8 PRIMARY KEY, val text);
      INSERT INTO own_t VALUES (1, 'a');
      CREATE INDEX own_idx ON own_t (val);
      CREATE VIEW own_v AS SELECT id FROM own_t;
      CREATE SEQUENCE own_seq START 1;
      GRANT SELECT ON own_t TO other_u;
      "#,
    )
    .await?;

    let other_id = login(&f.auth, "rev07f3e3_own", "other_u", "main_db").await?;
    let mut other_sess = EmbedSqlSession::new(Rc::clone(&f.engine), other_id);
    for stmt in [
      "DROP TABLE own_t",
      "DROP INDEX own_idx",
      "DROP VIEW own_v",
      "DROP SEQUENCE own_seq",
      "ALTER TABLE own_t ADD COLUMN extra int8",
      "ALTER SEQUENCE own_seq INCREMENT BY 2",
      "ANALYZE own_t",
      "TRUNCATE own_t",
    ] {
      assert_eq!(exec_err(&mut other_sess, stmt).await?, "42501", "{stmt}");
    }

    // Bare `ANALYZE` succeeds for non-superusers and only analyzes owned tables.
    exec_all(&mut other_sess, "ANALYZE").await?;

    // Inherited `TRUNCATE` via group role must be honored.
    exec_all(
      &mut f.admin,
      r#"
      GRANT TRUNCATE ON own_t TO trunc_grp;
      GRANT trunc_grp TO other_u;
      "#,
    )
    .await?;
    exec_all(&mut other_sess, "TRUNCATE own_t").await?;
    assert_eq!(
      cell_str(&mut owner_sess, "SELECT count(*) FROM own_t")
        .await?
        .as_deref(),
      Some("0")
    );
    Ok::<(), String>(())
  })
}

#[test]
fn sequence_setval_truncate_restart_and_template_clone() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut f = build("rev07f3e3_seq").await?;
    exec_all(
      &mut f.admin,
      r#"
      CREATE SEQUENCE step_seq INCREMENT BY 5;
      CREATE TABLE ser_t (id serial PRIMARY KEY, v text);
      INSERT INTO ser_t (v) VALUES ('a'), ('b');
      CREATE SEQUENCE tpl_seq START 10 INCREMENT BY 3;
      "#,
    )
    .await?;

    assert_eq!(
      cell_str(&mut f.admin, "SELECT setval('step_seq', 100, false)")
        .await?
        .as_deref(),
      Some("100")
    );
    assert_eq!(
      cell_str(&mut f.admin, "SELECT nextval('step_seq')")
        .await?
        .as_deref(),
      Some("100")
    );
    let second: i64 = cell_str(&mut f.admin, "SELECT nextval('step_seq')")
      .await?
      .ok_or("missing second step_seq nextval")?
      .parse()
      .map_err(|e| format!("bad step_seq int: {e}"))?;
    assert!(
      second >= 105,
      "expected monotonic step >= 105, got {second}"
    );
    assert_eq!(
      cell_str(&mut f.admin, "SELECT setval('step_seq', 200, true)")
        .await?
        .as_deref(),
      Some("200")
    );
    assert_eq!(
      cell_str(&mut f.admin, "SELECT nextval('step_seq')")
        .await?
        .as_deref(),
      Some("205")
    );

    exec_all(&mut f.admin, "TRUNCATE ser_t RESTART IDENTITY").await?;
    exec_all(&mut f.admin, "INSERT INTO ser_t (v) VALUES ('c')").await?;
    assert_eq!(
      cell_str(&mut f.admin, "SELECT id FROM ser_t WHERE v = 'c'")
        .await?
        .as_deref(),
      Some("1")
    );

    // Rewritten `!called` sequence cursor must be preserved across `TEMPLATE` clone.
    assert_eq!(
      cell_str(&mut f.admin, "SELECT setval('tpl_seq', 42, false)")
        .await?
        .as_deref(),
      Some("42")
    );
    exec_all(&mut f.admin, "CREATE DATABASE cloned_db TEMPLATE main_db").await?;
    let clone_id = login(&f.auth, "rev07f3e3_seq", "admin", "cloned_db").await?;
    let mut clone_sess = EmbedSqlSession::new(Rc::clone(&f.engine), clone_id);
    assert_eq!(
      cell_str(&mut clone_sess, "SELECT nextval('tpl_seq')")
        .await?
        .as_deref(),
      Some("42")
    );
    let tpl_second: i64 = cell_str(&mut clone_sess, "SELECT nextval('tpl_seq')")
      .await?
      .ok_or("missing second tpl_seq nextval")?
      .parse()
      .map_err(|e| format!("bad tpl_seq int: {e}"))?;
    assert!(
      tpl_second >= 45,
      "expected monotonic step >= 45, got {tpl_second}"
    );

    // The persisted owner makes `DROP TABLE` drop the `SERIAL` sequence too.
    exec_all(&mut f.admin, "DROP TABLE ser_t").await?;
    assert!(
      f.engine
        .probe()
        .dir
        .borrow()
        .sequence_in(f.org_id, f.db_id, SchemaId::new(1), "ser_t_id_seq")
        .is_none(),
      "DROP TABLE must drop the sequence owned by its identity column"
    );
    Ok::<(), String>(())
  })
}

#[test]
fn drop_table_cleans_acl_ext_and_grant_resolves_multi_target_and_search_path() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut f = build("rev07f3e3_acl").await?;
    exec_all(
      &mut f.admin,
      r#"
      CREATE ROLE reader LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
      CREATE ROLE reader2 LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
      GRANT CONNECT ON DATABASE main_db TO reader, reader2;
      GRANT USAGE ON SCHEMA public TO reader, reader2;
      CREATE SCHEMA s;
      CREATE SCHEMA alt;
      GRANT USAGE ON SCHEMA alt TO reader;
      CREATE TABLE s (id int8 PRIMARY KEY);
      CREATE TABLE t (id int8 PRIMARY KEY);
      CREATE TABLE alt.only_alt (id int8 PRIMARY KEY);
      INSERT INTO s VALUES (7);
      INSERT INTO t VALUES (8);
      INSERT INTO alt.only_alt VALUES (9);
      GRANT SELECT ON s, t TO reader;
      GRANT SELECT ON t TO reader2;
      SET search_path TO alt, public;
      GRANT SELECT ON only_alt TO reader;
      SET search_path TO public;
      "#,
    )
    .await?;

    let table_t_id = f
      .engine
      .probe()
      .dir
      .borrow()
      .table(f.org_id, f.db_id, "t")
      .ok_or("table t missing")?
      .meta
      .table_id
      .get();
    let acl_name = format!("acl:t:{table_t_id}");
    let before_li = f
      .engine
      .probe()
      .kv
      .list_meta_object_db_li(
        MetaKind::Extension,
        f.org_id,
        f.db_id,
        TimeoutBudget::empty(),
      )
      .await
      .map_err(|e| e.to_string())?;
    assert!(
      before_li.iter().any(|obj| obj.name.as_str() == acl_name),
      "expected the persisted table ACL record before DROP TABLE"
    );

    let reader_id = login(&f.auth, "rev07f3e3_acl", "reader", "main_db").await?;
    let mut reader_sess = EmbedSqlSession::new(Rc::clone(&f.engine), reader_id);
    assert_eq!(
      cell_str(&mut reader_sess, "SELECT id FROM s")
        .await?
        .as_deref(),
      Some("7")
    );
    assert_eq!(
      cell_str(&mut reader_sess, "SELECT id FROM t")
        .await?
        .as_deref(),
      Some("8")
    );
    assert_eq!(
      cell_str(&mut reader_sess, "SELECT id FROM alt.only_alt")
        .await?
        .as_deref(),
      Some("9")
    );

    // Both grantees share the table's single ACL record, and a cold reload
    // rebuilds every grant from that record.
    let reader2_id = login(&f.auth, "rev07f3e3_acl", "reader2", "main_db").await?;
    let mut reader2_sess = EmbedSqlSession::new(Rc::clone(&f.engine), reader2_id);
    f.engine.mark_db_stale(f.org_id, f.db_id, 0, None);
    f.engine
      .ensure_db_loaded(f.org_id, f.db_id, TimeoutBudget::empty())
      .await
      .map_err(|e| e.to_string())?;
    for sess in [&mut reader_sess, &mut reader2_sess] {
      assert_eq!(
        cell_str(sess, "SELECT id FROM t").await?.as_deref(),
        Some("8")
      );
    }

    exec_all(&mut f.admin, "DROP TABLE t").await?;
    let after_li = f
      .engine
      .probe()
      .kv
      .list_meta_object_db_li(
        MetaKind::Extension,
        f.org_id,
        f.db_id,
        TimeoutBudget::empty(),
      )
      .await
      .map_err(|e| e.to_string())?;
    assert!(
      !after_li.iter().any(|obj| obj.name.as_str() == acl_name),
      "the table ACL record must be deleted on DROP TABLE"
    );
    Ok::<(), String>(())
  })
}

#[test]
fn local_sync_cancel_skips_kv_write() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut f = build("rev07f3e3_can").await?;
    let id_b = login(&f.auth, "rev07f3e3_can", "admin", "main_db").await?;
    let mut sess_b = EmbedSqlSession::new(Rc::clone(&f.engine), id_b);
    let pid_str = cell_str(&mut sess_b, "SELECT pg_backend_pid()")
      .await?
      .ok_or("missing pid")?;
    let pid: u32 = pid_str.parse().map_err(|e| format!("bad pid: {e}"))?;
    let owner_node = u64::from(pid_node_id(pid));

    assert_eq!(
      cell_str(
        &mut f.admin,
        &format!("SELECT pg_cancel_backend({pid}::int)")
      )
      .await?
      .as_deref(),
      Some("t")
    );
    let kv_li = f
      .engine
      .probe()
      .kv
      .list_cancel_signal_li(owner_node, TimeoutBudget::empty())
      .await
      .map_err(|e| e.to_string())?;
    assert!(
      kv_li.is_empty(),
      "local synchronous cancel must not persist a SYS_CANCEL_SIGNAL KV row"
    );
    assert_eq!(exec_err(&mut sess_b, "SELECT 1").await?, "57014");
    Ok::<(), String>(())
  })
}

#[test]
fn add_column_if_not_exists_re_adds_dropped_column() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut f = build("rev07f3e3_col").await?;
    exec_all(
      &mut f.admin,
      r#"
      CREATE TABLE uid_t (id int8 PRIMARY KEY, name text);
      ALTER TABLE uid_t ADD COLUMN IF NOT EXISTS bio text NOT NULL DEFAULT '';
      ALTER TABLE uid_t DROP COLUMN IF EXISTS bio;
      ALTER TABLE uid_t ADD COLUMN IF NOT EXISTS bio text NOT NULL DEFAULT '';
      INSERT INTO uid_t (id, name, bio) VALUES (1, 'g', 'v2');
      "#,
    )
    .await?;
    assert_eq!(
      cell_str(&mut f.admin, "SELECT bio FROM uid_t WHERE id = 1")
        .await?
        .as_deref(),
      Some("v2")
    );
    Ok::<(), String>(())
  })
}

/// Asserts that a non-drop invalidation left the resident view readable.
fn assert_dir_resident(
  engine: &EngineCtx<ScopedMemKvStore>,
  org_id: OrgId,
  db_id: DatabaseId,
  schema_id: SchemaId,
  label: &str,
) {
  let dir = engine.probe().dir.borrow();
  assert!(
    dir.sequence_in(org_id, db_id, schema_id, "s1").is_some(),
    "{label} invalidation must keep the resident sequence cache"
  );
  assert!(
    dir
      .sequence_in(org_id, db_id, schema_id, "t1_id_seq")
      .is_some(),
    "{label} invalidation must keep the resident owned sequence cache"
  );
  assert!(
    dir.database_meta(org_id, db_id).is_some(),
    "{label} invalidation must keep the resident database descriptor"
  );
}

#[test]
fn sequence_refill_survives_concurrent_dir_invalidation() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut f = build("rev07f3e3_seq_stale").await?;
    exec_all(
      &mut f.admin,
      r#"
      CREATE SEQUENCE s1;
      CREATE TABLE t1 (id SERIAL PRIMARY KEY, v TEXT);
      "#,
    )
    .await?;
    assert_eq!(
      cell_str(&mut f.admin, "SELECT nextval('s1')")
        .await?
        .as_deref(),
      Some("1")
    );
    assert_eq!(
      cell_str(&mut f.admin, "INSERT INTO t1 (v) VALUES ('a') RETURNING id")
        .await?
        .as_deref(),
      Some("1")
    );

    let org_id = f.org_id;
    let db_id = f.db_id;
    let schema_id = SchemaId::new(1);
    let mut inv_gen = f.engine.db_inv_gen(org_id, db_id);
    for (label, key) in [
      ("database", InvalidationKey::Database { org_id, db_id }),
      ("org", InvalidationKey::Org { org_id }),
      ("all", InvalidationKey::All),
      (
        "schema",
        InvalidationKey::Schema {
          org_id,
          db_id,
          schema_id,
        },
      ),
    ] {
      f.engine
        .apply_invalidation(RuntimeInvalidation::from_key(key, Tso::ZERO));
      assert!(
        !f.engine.db_loaded(org_id, db_id),
        "{label} invalidation must mark the database stale"
      );
      let next = f.engine.db_inv_gen(org_id, db_id);
      assert!(
        next > inv_gen,
        "{label} invalidation must advance the invalidation generation"
      );
      inv_gen = next;
      assert_dir_resident(&f.engine, org_id, db_id, schema_id, label);
    }

    // The next entry point reloads in place; the resident sequence state is
    // replaced atomically and never becomes empty for a concurrent reader.
    f.engine
      .reset_sequence(
        &SetvalRequest {
          org_id,
          db_id,
          schema_id,
          name: String::from("s1"),
          value: 42,
          is_called: false,
        },
        TimeoutBudget::empty(),
      )
      .await
      .map_err(|err| err.to_string())?;
    assert!(f.engine.db_loaded(org_id, db_id));
    assert_dir_resident(&f.engine, org_id, db_id, schema_id, "reload");
    assert_eq!(
      f.engine
        .probe()
        .dir
        .borrow()
        .sequence_in(org_id, db_id, schema_id, "s1")
        .map(|entry| entry.current_val),
      Some(42)
    );
    assert!(
      matches!(
        f.engine
          .probe()
          .sequence
          .borrow_mut()
          .nextval(org_id, db_id, schema_id, "s1"),
        Err(Error::SequenceRefill)
      ),
      "unbuffered nextval must stage a refill request"
    );
    f.engine
      .refill_sequence_pending(TimeoutBudget::empty())
      .await
      .map_err(|err| err.to_string())?;
    assert_eq!(
      f.engine
        .probe()
        .sequence
        .borrow_mut()
        .nextval(org_id, db_id, schema_id, "s1")
        .map_err(|err| err.to_string())?,
      42
    );

    // Same stale-window path for an owned SERIAL sequence (`t1_id_seq`).
    f.engine.apply_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::Schema {
        org_id,
        db_id,
        schema_id,
      },
      Tso::ZERO,
    ));
    assert!(!f.engine.db_loaded(org_id, db_id));
    assert_dir_resident(&f.engine, org_id, db_id, schema_id, "schema");
    f.engine
      .reset_sequence(
        &SetvalRequest {
          org_id,
          db_id,
          schema_id,
          name: String::from("t1_id_seq"),
          value: 10,
          is_called: false,
        },
        TimeoutBudget::empty(),
      )
      .await
      .map_err(|err| err.to_string())?;
    assert!(f.engine.db_loaded(org_id, db_id));

    assert_eq!(
      cell_str(&mut f.admin, "SELECT nextval('s1')")
        .await?
        .as_deref(),
      Some("43")
    );
    assert_eq!(
      cell_str(&mut f.admin, "INSERT INTO t1 (v) VALUES ('b') RETURNING id")
        .await?
        .as_deref(),
      Some("10")
    );
    Ok::<(), String>(())
  })
}

#[test]
fn concurrent_advisory_waiter_never_replays_sibling_session_sequence_values() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(async {
    let f = build("seq_conc_t").await?;
    let mut holder = f.admin;
    holder.set_backend_pid(101);
    let admin_id = login(&f.auth, "seq_conc_t", "admin", "main_db").await?;
    let mut waiter = EmbedSqlSession::new(Rc::clone(&f.engine), admin_id.clone());
    waiter.set_backend_pid(102);
    let mut writer = EmbedSqlSession::new(Rc::clone(&f.engine), admin_id);
    writer.set_backend_pid(103);

    exec_all(
      &mut holder,
      "CREATE TABLE tag_item (id SERIAL PRIMARY KEY, tag TEXT NOT NULL);\
       CREATE FUNCTION ins_tag(t TEXT) RETURNS INT LANGUAGE sql AS $$\
         SELECT pg_advisory_xact_lock(777);\
         INSERT INTO tag_item(tag) VALUES ($1) RETURNING id;\
       $$;",
    )
    .await?;

    exec_all(&mut holder, "SELECT pg_advisory_lock(4242)").await?;

    let wait_fut =
      async { cell_str(&mut waiter, "SELECT 1::bigint FROM pg_advisory_lock(4242)").await };
    let write_and_unlock_fut = async {
      sleep(Duration::from_millis(20)).await;
      let first = cell_str(&mut writer, "SELECT ins_tag('a')").await?;
      let second = cell_str(&mut writer, "SELECT ins_tag('b')").await?;
      assert_eq!(first.as_deref(), Some("1"));
      assert_eq!(second.as_deref(), Some("2"));
      let unlocked = cell_str(&mut holder, "SELECT pg_advisory_unlock(4242)").await?;
      assert_eq!(unlocked.as_deref(), Some("t"));
      Ok::<(), String>(())
    };
    let (wait_res, write_res) = join(wait_fut, write_and_unlock_fut).await;
    write_res?;
    assert_eq!(wait_res?.as_deref(), Some("1"));
    Ok::<(), String>(())
  })
}
