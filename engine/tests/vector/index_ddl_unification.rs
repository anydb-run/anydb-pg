//! Unified index DDL regression coverage: binary expressions and partial
//! predicates in the DML arbiter, durable GIN backfill, non-registrable
//! `jsonb` GIN, partitioned GIN fan-out, online HNSW and `DROP INDEX` eviction.

use std::error;

use anydb_base::{DatabaseId, OrgId, TimeoutBudget};
use anydb_catalog::{IndexKind, IndexMeta};
use anydb_index::is_binary_expr;
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{EmbedSqlSession, EngineCtx};
use ddl::new_session;
use ddl_error::run_err;
use ddl_query::{cell, run};
use hio::MockRuntime;

use crate::{ddl, ddl_error, ddl_query};

type TestResult = Result<(), Box<dyn error::Error>>;

#[derive(Debug, icode::Encode, icode::Decode, PartialEq, Eq)]
enum IndexKindWire {
  Registered(u8),
  NonRegistrable,
}

fn index_of(
  engine: &EngineCtx<ScopedMemKvStore>,
  org: OrgId,
  db: DatabaseId,
  table: &str,
  index: &str,
) -> Result<IndexMeta, Box<dyn error::Error>> {
  engine
    .probe()
    .dir
    .borrow()
    .table(org, db, table)
    .and_then(|embed| {
      embed
        .meta
        .index_li
        .iter()
        .find(|i| i.name.as_str() == index)
        .cloned()
    })
    .ok_or_else(|| format!("index {index} is missing").into())
}

fn index_in(
  engine: &EngineCtx<ScopedMemKvStore>,
  org: OrgId,
  db: DatabaseId,
  schema: &str,
  table: &str,
  index: &str,
) -> Result<IndexMeta, Box<dyn error::Error>> {
  let dir = engine.probe().dir.borrow();
  let schema_meta = dir
    .schema(org, db, schema)
    .ok_or_else(|| format!("schema {schema} is missing"))?;
  dir
    .table_in(org, db, schema_meta.schema_id, table)
    .and_then(|embed| {
      embed
        .meta
        .index_li
        .iter()
        .find(|item| item.name.as_str() == index)
        .cloned()
    })
    .ok_or_else(|| format!("index {schema}.{table}.{index} is missing").into())
}

fn assert_missing_index(
  engine: &EngineCtx<ScopedMemKvStore>,
  org: OrgId,
  db: DatabaseId,
  table: &str,
  index: &str,
) {
  let err = index_of(engine, org, db, table, index).expect_err("expected missing index descriptor");
  assert_eq!(err.to_string(), format!("index {index} is missing"));
}

fn assert_missing_index_in(
  engine: &EngineCtx<ScopedMemKvStore>,
  org: OrgId,
  db: DatabaseId,
  schema: &str,
  table: &str,
  index: &str,
) {
  let err = index_in(engine, org, db, schema, table, index)
    .expect_err("expected missing schema-qualified index descriptor");
  assert_eq!(
    err.to_string(),
    format!("index {schema}.{table}.{index} is missing")
  );
}

fn table_id(
  engine: &EngineCtx<ScopedMemKvStore>,
  org: OrgId,
  db: DatabaseId,
  name: &str,
) -> Result<u64, String> {
  engine
    .probe()
    .dir
    .borrow()
    .table(org, db, name)
    .map(|embed| embed.meta.table_id.get())
    .ok_or_else(|| format!("table {name} is missing"))
}

fn is_binary(raw: &[u8]) -> bool {
  is_binary_expr(raw)
}

async fn nearest_phnsw(
  session: &mut EmbedSqlSession<ScopedMemKvStore>,
  probe: &str,
) -> Result<String, Box<dyn error::Error>> {
  let sql =
    format!("SELECT id FROM phnsw ORDER BY vec_l2_distance(emb, '{probe}'::vector) LIMIT 1");
  run(session, &sql).await.map(|out| cell(&out, 0, 0))
}

#[test]
fn expression_unique_partial_and_nulls_distinct() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (engine, mut session, org_id, db_id) = new_session().await?;
    run(&mut session, "CREATE TABLE users (id int8 PRIMARY KEY, email text, active bool)").await?;
    run(&mut session, "INSERT INTO users VALUES (1, 'A@x.com', true), (2, 'b@x.com', true)").await?;
    run(&mut session, "CREATE UNIQUE INDEX users_lower_email ON users ((lower(email)))").await?;
    let index = index_of(&engine, org_id, db_id, "users", "users_lower_email")?;
    assert!(index.expr_raw.as_deref().is_some_and(is_binary));
    // A different-case duplicate hits the expression key.
    let dupe = run_err(&mut session, "INSERT INTO users VALUES (3, 'a@X.com', true)").await?;
    assert_eq!(dupe.sqlstate, "23505");
    run(&mut session, "INSERT INTO users VALUES (3, 'a@X.com', true) ON CONFLICT DO NOTHING").await?;
    run(
      &mut session,
      "INSERT INTO users VALUES (4, 'a@x.com', false) \
       ON CONFLICT (lower(email)) DO UPDATE SET active = true",
    )
    .await?;
    let rows = run(&mut session, "SELECT id, active FROM users WHERE lower(email) = 'a@x.com'").await?;
    assert_eq!(rows.row_li.len(), 1, "{:?}", rows.row_li);
    assert_eq!((cell(&rows, 0, 0).as_str(), cell(&rows, 0, 1).as_str()), ("1", "t"));
    let def = run(
      &mut session,
      "SELECT pg_get_indexdef(i.indexrelid) FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid \
       WHERE c.relname = 'users_lower_email'",
    )
    .await?;
    assert!(cell(&def, 0, 0).contains("lower"), "{}", cell(&def, 0, 0));
    // NULLS DISTINCT keeps every NULL outside the uniqueness assertion.
    run(&mut session, "CREATE UNIQUE INDEX users_email ON users (email)").await?;
    run(&mut session, "INSERT INTO users VALUES (10, NULL, true), (11, NULL, true)").await?;
    assert_eq!(run_err(&mut session, "INSERT INTO users VALUES (12, 'b@x.com', true)").await?.sqlstate, "23505");

    // A binary partial predicate is arbitrated without the host row scan.
    run(&mut session, "CREATE TABLE events (id int8 PRIMARY KEY, code text, active bool)").await?;
    run(&mut session, "CREATE UNIQUE INDEX events_active_code ON events (code) WHERE active = true").await?;
    let partial = index_of(&engine, org_id, db_id, "events", "events_active_code")?;
    assert!(partial.pred_raw.as_deref().is_some_and(is_binary));
    run(&mut session, "INSERT INTO events VALUES (1, 'x', true), (2, 'x', false)").await?;
    assert_eq!(run_err(&mut session, "INSERT INTO events VALUES (3, 'x', true)").await?.sqlstate, "23505");
    run(&mut session, "INSERT INTO events VALUES (3, 'x', true) ON CONFLICT DO NOTHING").await?;
    run(
      &mut session,
      "INSERT INTO events VALUES (4, 'x', true) \
       ON CONFLICT (code) WHERE active = true DO UPDATE SET active = false",
    )
    .await?;
    let active = run(&mut session, "SELECT count(*) FROM events WHERE active = true").await?;
    assert_eq!(cell(&active, 0, 0), "0");

    // Duplicate rows already present reject the unique backfill itself.
    run(&mut session, "CREATE TABLE dup_users (id int8, email text)").await?;
    run(&mut session, "INSERT INTO dup_users VALUES (1, 'Mixed@x.com'), (2, 'mixed@X.COM')").await?;
    let backfill = run_err(&mut session, "CREATE UNIQUE INDEX dup_lower ON dup_users ((lower(email)))").await?;
    assert_eq!(backfill.sqlstate, "23505");
    Ok(())
  })
}

#[test]
fn durable_gin_backfill_survives_reload_and_drop() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (engine, mut session, org_id, db_id) = new_session().await?;
    run(
      &mut session,
      "CREATE TABLE gdocs (id int8 PRIMARY KEY, body text)",
    )
    .await?;
    run(
      &mut session,
      "INSERT INTO gdocs VALUES (1, 'alpha beta'), (2, 'gamma delta')",
    )
    .await?;
    run(
      &mut session,
      "CREATE INDEX gdocs_gin ON gdocs USING gin (to_tsvector('simple', body))",
    )
    .await?;
    let tid = table_id(&engine, org_id, db_id, "gdocs")?;
    assert!(engine.tier2.has_gin(tid));
    let query = "SELECT id FROM gdocs \
                 WHERE to_tsvector('simple', body) @@ to_tsquery('simple', 'alpha')";
    assert_eq!(cell(&run(&mut session, query).await?, 0, 0), "1");
    engine.mark_db_stale(org_id, db_id, 0, None);
    engine
      .ensure_db_loaded(org_id, db_id, TimeoutBudget::empty())
      .await?;
    assert!(engine.tier2.has_gin(tid), "GIN restored from index kind");
    assert_eq!(cell(&run(&mut session, query).await?, 0, 0), "1");
    run(&mut session, "DROP INDEX gdocs_gin").await?;
    assert!(!engine.tier2.has_gin(tid), "DROP INDEX evicts Tier-2 GIN");
    assert_missing_index(&engine, org_id, db_id, "gdocs", "gdocs_gin");
    Ok(())
  })
}

#[test]
fn jsonb_gin_is_non_registrable_and_reload_safe() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (engine, mut session, org_id, db_id) = new_session().await?;
    run(
      &mut session,
      "CREATE TABLE jdocs (id int8 PRIMARY KEY, payload jsonb)",
    )
    .await?;
    run(
      &mut session,
      "INSERT INTO jdocs VALUES (1, '{\"k\": 1}'), (2, '{\"k\": 2}')",
    )
    .await?;
    run(
      &mut session,
      "CREATE INDEX jdocs_gin ON jdocs USING gin (payload)",
    )
    .await?;
    let tid = table_id(&engine, org_id, db_id, "jdocs")?;
    let index = index_of(&engine, org_id, db_id, "jdocs", "jdocs_gin")?;
    let expected_raw = icode::encode(&IndexKindWire::NonRegistrable);
    assert!(matches!(
      &index.kind,
      IndexKind::Gin { raw }
        if raw == &expected_raw
          && matches!(icode::decode::<IndexKindWire>(raw), Ok(IndexKindWire::NonRegistrable))
    ));
    assert!(!engine.tier2.has_gin(tid));
    engine.mark_db_stale(org_id, db_id, 0, None);
    engine
      .ensure_db_loaded(org_id, db_id, TimeoutBudget::empty())
      .await?;
    assert!(!engine.tier2.has_gin(tid));
    let rows = run(
      &mut session,
      "SELECT id FROM jdocs WHERE payload->>'k' = '2'",
    )
    .await?;
    assert_eq!(cell(&rows, 0, 0), "2");
    Ok(())
  })
}

#[test]
fn partitioned_gin_searches_every_leaf_and_survives_reload() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (engine, mut session, org_id, db_id) = new_session().await?;
    run(
      &mut session,
      "CREATE TABLE pgin (id int8, body text) PARTITION BY RANGE (id)",
    )
    .await?;
    run(
      &mut session,
      "CREATE TABLE pgin_p1 PARTITION OF pgin FOR VALUES FROM (0) TO (100)",
    )
    .await?;
    run(
      &mut session,
      "CREATE TABLE pgin_p2 PARTITION OF pgin FOR VALUES FROM (100) TO (200)",
    )
    .await?;
    run(
      &mut session,
      "INSERT INTO pgin VALUES (1, 'alpha beta'), (101, 'gamma alpha')",
    )
    .await?;
    run(
      &mut session,
      "CREATE INDEX pgin_gin ON pgin USING gin (to_tsvector('simple', body))",
    )
    .await?;
    let tid = table_id(&engine, org_id, db_id, "pgin")?;
    assert!(engine.tier2.has_gin(tid));
    let query = "SELECT id FROM pgin \
                 WHERE to_tsvector('simple', body) @@ to_tsquery('simple', 'alpha') ORDER BY id";
    assert_eq!(run(&mut session, query).await?.row_li.len(), 2);
    engine.mark_db_stale(org_id, db_id, 0, None);
    engine
      .ensure_db_loaded(org_id, db_id, TimeoutBudget::empty())
      .await?;
    assert!(engine.tier2.has_gin(tid));
    let after = run(&mut session, query).await?;
    assert_eq!(
      (cell(&after, 0, 0).as_str(), cell(&after, 1, 0).as_str()),
      ("1", "101")
    );
    run(&mut session, "DROP INDEX pgin_gin").await?;
    assert!(!engine.tier2.has_gin(tid));
    Ok(())
  })
}

#[test]
fn conflict_arbiter_matches_only_the_targeted_index() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (engine, mut session, org_id, db_id) = new_session().await?;
    run(
      &mut session,
      "CREATE TABLE contacts (id int8 PRIMARY KEY, email text, code text)",
    )
    .await?;
    run(
      &mut session,
      "INSERT INTO contacts VALUES (1, 'A@x.com', 'Alpha')",
    )
    .await?;
    run(
      &mut session,
      "CREATE UNIQUE INDEX contacts_lower_email ON contacts ((lower(email)))",
    )
    .await?;
    run(
      &mut session,
      "CREATE UNIQUE INDEX contacts_lower_code ON contacts ((lower(code)))",
    )
    .await?;

    // A primary-key arbiter must not absorb a different unique expression key.
    let pk_dupe = run_err(
      &mut session,
      "INSERT INTO contacts VALUES (2, 'a@X.com', 'Beta') ON CONFLICT (id) DO NOTHING",
    )
    .await?;
    assert_eq!(pk_dupe.sqlstate, "23505");

    // An expression arbiter over `lower(email)` absorbs exactly that key.
    run(
      &mut session,
      "INSERT INTO contacts VALUES (3, 'a@x.com', 'Gamma') \
       ON CONFLICT ((lower(email))) DO NOTHING",
    )
    .await?;
    let count = run(&mut session, "SELECT count(*) FROM contacts").await?;
    assert_eq!(cell(&count, 0, 0), "1");

    // The same arbiter must not absorb a collision on `lower(code)`.
    let code_dupe = run_err(
      &mut session,
      "INSERT INTO contacts VALUES (4, 'z@x.com', 'alpha') \
       ON CONFLICT ((lower(email))) DO NOTHING",
    )
    .await?;
    assert_eq!(code_dupe.sqlstate, "23505");

    // Targeting the other expression index absorbs the code collision.
    run(
      &mut session,
      "INSERT INTO contacts VALUES (5, 'z@x.com', 'alpha') \
       ON CONFLICT ((lower(code))) DO NOTHING",
    )
    .await?;
    assert_eq!(
      cell(
        &run(&mut session, "SELECT count(*) FROM contacts").await?,
        0,
        0
      ),
      "1"
    );
    let expr_idx = index_of(&engine, org_id, db_id, "contacts", "contacts_lower_email")?;
    assert_eq!(expr_idx.kind, IndexKind::BTree);
    assert!(expr_idx.expr_raw.is_some());

    // A predicate the expression kernel cannot compile is rejected at CREATE
    // INDEX instead of publishing a constraint the arbiter cannot enforce.
    run(
      &mut session,
      "CREATE TABLE pcontacts (id int8 PRIMARY KEY, email text, code text)",
    )
    .await?;
    run(
      &mut session,
      "INSERT INTO pcontacts VALUES (1, 'A@x.com', 'Alpha')",
    )
    .await?;
    run(
      &mut session,
      "CREATE UNIQUE INDEX pcontacts_lower_email ON pcontacts ((lower(email)))",
    )
    .await?;
    assert_eq!(
      run_err(
        &mut session,
        "CREATE UNIQUE INDEX pcontacts_code ON pcontacts (code) WHERE now() > '2020-01-01'",
      )
      .await?
      .sqlstate,
      "0A000"
    );
    Ok(())
  })
}

#[test]
fn unsupported_index_keys_are_rejected() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (engine, mut session, org_id, db_id) = new_session().await?;
    run(
      &mut session,
      "CREATE TABLE mixed_t (id int8 PRIMARY KEY, a int8, b int8)",
    )
    .await?;
    // Mixing an expression with a key column and a multi-expression key both
    // lack a single binary root, so neither can reach storage maintenance.
    for sql in [
      "CREATE INDEX mixed_expr ON mixed_t ((a + 1), b)",
      "CREATE INDEX mixed_expr2 ON mixed_t ((a + 1), (b + 1))",
      "CREATE UNIQUE INDEX mixed_uniq ON mixed_t ((a + 1), b)",
      "CREATE UNIQUE INDEX mixed_uniq2 ON mixed_t ((a + 1), (b + 1))",
    ] {
      assert_eq!(run_err(&mut session, sql).await?.sqlstate, "0A000", "{sql}");
    }
    assert_missing_index(&engine, org_id, db_id, "mixed_t", "mixed_expr");
    run(
      &mut session,
      "INSERT INTO mixed_t VALUES (1, 1, 10), (2, 2, 20), (3, 3, 30)",
    )
    .await?;
    let rows = run(&mut session, "SELECT id, a, b FROM mixed_t ORDER BY id").await?;
    assert_eq!(rows.row_li.len(), 3);
    assert_eq!(cell(&rows, 2, 1), "3");
    assert_eq!(cell(&rows, 2, 2), "30");
    Ok(())
  })
}

#[test]
fn hnsw_online_build_reload_drop_and_explicit_txn_rejection() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (engine, mut session, org_id, db_id) = new_session().await?;
    run(&mut session, "CREATE EXTENSION vector").await?;
    run(
      &mut session,
      "CREATE TABLE vdocs (id int4 PRIMARY KEY, emb vector(3))",
    )
    .await?;
    run(
      &mut session,
      "INSERT INTO vdocs VALUES (1, '[1,0,0]'), (2, '[0,1,0]')",
    )
    .await?;
    run(
      &mut session,
      "CREATE INDEX vdocs_hnsw ON vdocs USING hnsw (emb vector_l2_ops)",
    )
    .await?;
    let tid = table_id(&engine, org_id, db_id, "vdocs")?;
    assert!(engine.tier2.has_hnsw(tid));
    let nearest = run(
      &mut session,
      "SELECT id FROM vdocs ORDER BY vec_l2_distance(emb, '[0.9,0.1,0]'::vector) LIMIT 1",
    )
    .await?;
    assert_eq!(cell(&nearest, 0, 0), "1");
    engine.mark_db_stale(org_id, db_id, 0, None);
    engine
      .ensure_db_loaded(org_id, db_id, TimeoutBudget::empty())
      .await?;
    assert!(engine.tier2.has_hnsw(tid), "HNSW restored from index kind");

    // `IF NOT EXISTS` on the already-present index stays a no-op inside a
    // transaction and only a real build is rejected.
    run(&mut session, "BEGIN").await?;
    run(
      &mut session,
      "CREATE INDEX IF NOT EXISTS vdocs_hnsw ON vdocs USING hnsw (emb vector_l2_ops)",
    )
    .await?;
    run(&mut session, "COMMIT").await?;

    // HNSW graph writes bypass the caller transaction, so an explicit block
    // must be rejected before any metadata or graph node is published.
    run(&mut session, "BEGIN").await?;
    let txn_err = run_err(
      &mut session,
      "CREATE INDEX vdocs_hnsw_txn ON vdocs USING hnsw (emb vector_l2_ops)",
    )
    .await?;
    assert_eq!(txn_err.sqlstate, "25001");
    run(&mut session, "ROLLBACK").await?;
    assert_missing_index(&engine, org_id, db_id, "vdocs", "vdocs_hnsw_txn");
    // Dropping the surviving index must leave no HNSW registration behind; an
    // orphan from the rejected build would keep `has_hnsw` true here.
    run(&mut session, "DROP INDEX vdocs_hnsw").await?;
    assert!(
      !engine.tier2.has_hnsw(tid),
      "rejected HNSW build must not leave an orphan graph"
    );
    engine.mark_db_stale(org_id, db_id, 0, None);
    engine
      .ensure_db_loaded(org_id, db_id, TimeoutBudget::empty())
      .await?;
    assert!(!engine.tier2.has_hnsw(tid), "dropped HNSW stays dropped");
    Ok(())
  })
}

#[test]
fn partitioned_hnsw_shares_the_parent_graph_across_dml_and_reload() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (engine, mut session, org_id, db_id) = new_session().await?;
    run(&mut session, "CREATE EXTENSION vector").await?;
    run(
      &mut session,
      "CREATE TABLE phnsw (id int4 PRIMARY KEY, emb vector(3)) PARTITION BY RANGE (id)",
    )
    .await?;
    for (name, from, to) in [
      ("phnsw_neg", -100, 0),
      ("phnsw_p1", 0, 100),
      ("phnsw_p2", 100, 200),
    ] {
      run(
        &mut session,
        &format!("CREATE TABLE {name} PARTITION OF phnsw FOR VALUES FROM ({from}) TO ({to})"),
      )
      .await?;
    }
    run(
      &mut session,
      "INSERT INTO phnsw VALUES (1, '[1,0,0]'), (101, '[0,1,0]'), (-5, '[0,0,1]')",
    )
    .await?;
    run(
      &mut session,
      "CREATE INDEX phnsw_hnsw ON phnsw USING hnsw (emb vector_l2_ops)",
    )
    .await?;
    let tid = table_id(&engine, org_id, db_id, "phnsw")?;
    assert!(engine.tier2.has_hnsw(tid));
    // The backfilled historical rows live in the parent physical graph.
    assert_eq!(nearest_phnsw(&mut session, "[0.9,0.1,0]").await?, "1");

    run(
      &mut session,
      "INSERT INTO phnsw VALUES (102, '[0.95,0.05,0]')",
    )
    .await?;
    assert_eq!(nearest_phnsw(&mut session, "[0.95,0.05,0]").await?, "102");

    run(&mut session, "DELETE FROM phnsw WHERE id = 1").await?;
    // A negative primary key is encoded exactly like the backfill node id.
    run(
      &mut session,
      "UPDATE phnsw SET emb = '[1,0,0]' WHERE id = -5",
    )
    .await?;
    assert_eq!(nearest_phnsw(&mut session, "[1,0,0]").await?, "-5");
    run(&mut session, "DELETE FROM phnsw WHERE id = -5").await?;
    assert_eq!(nearest_phnsw(&mut session, "[1,0,0]").await?, "102");

    engine.mark_db_stale(org_id, db_id, 0, None);
    engine
      .ensure_db_loaded(org_id, db_id, TimeoutBudget::empty())
      .await?;
    assert!(engine.tier2.has_hnsw(tid), "partitioned HNSW restored");
    assert_eq!(nearest_phnsw(&mut session, "[1,0,0]").await?, "102");

    run(&mut session, "DROP INDEX phnsw_hnsw").await?;
    assert!(
      !engine.tier2.has_hnsw(tid),
      "DROP INDEX evicts the parent graph"
    );
    assert_missing_index(&engine, org_id, db_id, "phnsw", "phnsw_hnsw");
    Ok(())
  })
}

#[test]
fn hnsw_rejects_non_vector_expression_unique_and_multi_column() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session, _org_id, _db_id) = new_session().await?;
    run(&mut session, "CREATE EXTENSION vector").await?;
    run(
      &mut session,
      "CREATE TABLE hbad (id int4 PRIMARY KEY, emb vector(3), other vector(3), body text)",
    )
    .await?;
    for sql in [
      "CREATE UNIQUE INDEX hbad_u ON hbad USING hnsw (emb vector_l2_ops)",
      "CREATE INDEX hbad_e ON hbad USING hnsw ((id + 1))",
      "CREATE INDEX hbad_p ON hbad USING hnsw (emb vector_l2_ops) WHERE id > 0",
      "CREATE INDEX hbad_m ON hbad USING hnsw (emb vector_l2_ops, other vector_l2_ops)",
      "CREATE INDEX hbad_t ON hbad USING hnsw (body text_ops)",
    ] {
      assert_eq!(run_err(&mut session, sql).await?.sqlstate, "0A000", "{sql}");
    }
    Ok(())
  })
}

#[test]
fn explicit_txn_expression_indexes_and_gin_mixed_expression() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (engine, mut session, org_id, db_id) = new_session().await?;
    run(
      &mut session,
      "CREATE TABLE txn_expr (id int8 PRIMARY KEY, email text, body text)",
    )
    .await?;
    run(
      &mut session,
      "INSERT INTO txn_expr VALUES (1, 'A@x.com', 'alpha'), (2, 'a@x.com', 'beta')",
    )
    .await?;
    // A duplicate expression key must be detected before the descriptor is
    // published, even inside an explicit transaction block.
    run(&mut session, "BEGIN").await?;
    let dupe = run_err(
      &mut session,
      "CREATE UNIQUE INDEX txn_expr_lower ON txn_expr ((lower(email)))",
    )
    .await?;
    assert_eq!(dupe.sqlstate, "23505");
    run(&mut session, "ROLLBACK").await?;
    assert_missing_index(&engine, org_id, db_id, "txn_expr", "txn_expr_lower");

    run(&mut session, "BEGIN").await?;
    run(
      &mut session,
      "CREATE INDEX txn_expr_lower ON txn_expr ((lower(email)))",
    )
    .await?;
    run(&mut session, "COMMIT").await?;
    let rows = run(
      &mut session,
      "SELECT id FROM txn_expr WHERE lower(email) = 'a@x.com' ORDER BY id",
    )
    .await?;
    assert_eq!(rows.row_li.len(), 2);

    // A GIN key list may not silently drop a non-text expression column.
    let mixed = run_err(
      &mut session,
      "CREATE INDEX txn_expr_gin ON txn_expr USING gin (to_tsvector('simple', body), lower(body))",
    )
    .await?;
    assert_eq!(mixed.sqlstate, "0A000");
    assert_missing_index(&engine, org_id, db_id, "txn_expr", "txn_expr_gin");
    Ok(())
  })
}

#[test]
fn drop_index_resolves_the_qualified_schema_without_shadowing() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (engine, mut session, org_id, db_id) = new_session().await?;
    run(&mut session, "CREATE SCHEMA s2").await?;
    run(&mut session, "CREATE TABLE public.t (id int8 PRIMARY KEY)").await?;
    run(&mut session, "CREATE TABLE s2.t (id int8 PRIMARY KEY)").await?;
    run(&mut session, "CREATE INDEX idx ON public.t (id)").await?;
    run(&mut session, "CREATE INDEX idx ON s2.t (id)").await?;

    // An unqualified name follows the declared search_path order instead of
    // the directory's hash iteration order.
    run(&mut session, "SET search_path = s2, public").await?;
    run(&mut session, "DROP INDEX idx").await?;
    assert_missing_index_in(&engine, org_id, db_id, "s2", "t", "idx");
    let surviving = index_in(&engine, org_id, db_id, "public", "t", "idx")?;
    assert_eq!(surviving.name.as_str(), "idx");
    assert_eq!(surviving.kind, IndexKind::BTree);

    run(&mut session, "SET search_path = public").await?;
    run(&mut session, "CREATE INDEX idx ON s2.t (id)").await?;
    run(&mut session, "DROP INDEX s2.idx").await?;
    assert_missing_index_in(&engine, org_id, db_id, "s2", "t", "idx");
    let surviving = index_in(&engine, org_id, db_id, "public", "t", "idx")?;
    assert_eq!(surviving.name.as_str(), "idx");
    assert_eq!(surviving.kind, IndexKind::BTree);

    // A missing target in a multi-target list rejects the whole statement
    // instead of silently dropping the targets that do exist.
    let missing = run_err(&mut session, "DROP INDEX public.idx, s2.missing_idx").await?;
    assert_eq!(missing.sqlstate, "42P01");
    let surviving = index_in(&engine, org_id, db_id, "public", "t", "idx")?;
    assert_eq!(surviving.name.as_str(), "idx");
    assert_eq!(surviving.kind, IndexKind::BTree);

    run(&mut session, "DROP INDEX public.idx").await?;
    assert_missing_index_in(&engine, org_id, db_id, "public", "t", "idx");
    Ok(())
  })
}
