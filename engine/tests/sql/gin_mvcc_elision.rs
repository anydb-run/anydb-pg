//! Regression tests for expression-GIN residual elision safety: rollback and
//! snapshot visibility, raw-text tokenization, non-text casts and RLS guards.

use std::{error, rc::Rc};

use anydb_base::{DatabaseId, OrgId, RoleId, TimeoutCeiling};
use anydb_catalog::DatabaseMeta;
use anydb_expr::ExprNode;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_pg_binder::{SchemaSnapshotExt, bind_sql};
use anydb_pg_engine::{
  AnyDbConfig, CreateRoleSpec, EmbedSqlSession, EngineCtx, PgRoleRecord, QueryOutcome,
  auth::try_auth_lookup,
};
use anydb_pg_proto::SqlSessionSpi;
use anydb_plan::{BindContext, OFFLINE_DB_NAME, PlanId, PlanNode, RoleContext, SchemaSnapshot};
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::CapMask;
use anydb_tenant::TenantMeta;
use hio::{MockRuntime, join};
use probe_store::ProbeStore;
use simple::exec;
use stack::on_test_stack;

use crate::{probe_store, simple, stack, support};

type TestResult = Result<(), Box<dyn error::Error>>;

async fn new_engine() -> Result<
  (
    Rc<EngineCtx<ScopedMemKvStore>>,
    TenantMeta,
    DatabaseMeta,
    PgRoleRecord,
  ),
  Box<dyn error::Error>,
> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
  let (org, db, role) = engine
    .seed("gin_org", "gin_db", "gin_user", TimeoutCeiling::default())
    .await?;
  Ok((engine, org, db, role))
}

async fn new_pair() -> Result<
  (
    Rc<EngineCtx<ScopedMemKvStore>>,
    TenantMeta,
    DatabaseMeta,
    EmbedSqlSession<ScopedMemKvStore>,
    EmbedSqlSession<ScopedMemKvStore>,
  ),
  Box<dyn error::Error>,
> {
  let (engine, org, db, role) = new_engine().await?;
  let auth = try_auth_lookup(org.clone(), db.clone(), role)
    .expect("auth lookup requires non-zero tenant and role ids")
    .identity
    .clone();
  let s1 = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
  let s2 = EmbedSqlSession::new(Rc::clone(&engine), auth);
  Ok((engine, org, db, s1, s2))
}

fn cell(res: &QueryOutcome, row: usize, col: usize) -> String {
  res.row_li[row][col].as_ref().map_or_else(
    || String::from("NULL"),
    |raw| String::from_utf8_lossy(raw).into_owned(),
  )
}

fn id_li(res: &QueryOutcome) -> Vec<String> {
  (0..res.row_li.len()).map(|row| cell(res, row, 0)).collect()
}

/// Creates the shared FTS document table and its expression index.
async fn setup_docs<B: KvStore + Clone + 'static>(
  session: &mut EmbedSqlSession<B>,
) -> Result<(), Box<dyn error::Error>> {
  exec(
    session,
    "CREATE TABLE docs (id int8 PRIMARY KEY, body text)",
  )
  .await?;
  exec(
    session,
    "CREATE INDEX idx_docs_simple ON docs USING gin (to_tsvector('simple', body))",
  )
  .await?;
  exec(
    session,
    "INSERT INTO docs VALUES (1, 'alpha beta'), (2, 'gamma delta')",
  )
  .await?;
  Ok(())
}

/// Selects ids whose `simple` expression matches `term`.
async fn match_ids<B: KvStore + Clone + 'static>(
  session: &mut EmbedSqlSession<B>,
  term: &str,
) -> Result<Vec<String>, Box<dyn error::Error>> {
  let sql = format!(
    "SELECT id FROM docs WHERE to_tsvector('simple', body) @@ to_tsquery('simple', '{term}') ORDER BY id"
  );
  let res = exec(session, &sql).await?;
  Ok(id_li(&res))
}

#[test]
fn rolled_back_update_and_savepoint_keep_gin_elision_consistent() -> TestResult {
  on_test_stack(|| {
    (|| -> TestResult {
      let rt = MockRuntime::new()?;
      rt.block_on(Box::pin(async {
        let (_, _, _, mut session, _) = new_pair().await?;
        setup_docs(&mut session).await?;

        exec(&mut session, "BEGIN").await?;
        exec(
          &mut session,
          "UPDATE docs SET body = 'omega token' WHERE id = 1",
        )
        .await?;
        exec(&mut session, "ROLLBACK").await?;
        assert!(match_ids(&mut session, "omega").await?.is_empty());
        assert_eq!(match_ids(&mut session, "alpha").await?, vec!["1"]);

        exec(&mut session, "BEGIN").await?;
        exec(
          &mut session,
          "UPDATE docs SET body = 'omega token' WHERE id = 1",
        )
        .await?;
        exec(&mut session, "SAVEPOINT sp").await?;
        exec(
          &mut session,
          "UPDATE docs SET body = 'sigma token' WHERE id = 1",
        )
        .await?;
        exec(&mut session, "ROLLBACK TO SAVEPOINT sp").await?;
        exec(&mut session, "COMMIT").await?;

        assert!(match_ids(&mut session, "sigma").await?.is_empty());
        assert_eq!(match_ids(&mut session, "omega").await?, vec!["1"]);
        assert!(match_ids(&mut session, "alpha").await?.is_empty());
        Ok::<(), Box<dyn error::Error>>(())
      }))?;
      Ok(())
    })()
    .map_err(|err| err.to_string())
  })
}

#[test]
fn uncommitted_update_is_invisible_to_autocommit_gin_reads() -> TestResult {
  on_test_stack(|| {
    (|| -> TestResult {
      let rt = MockRuntime::new()?;
      rt.block_on(Box::pin(async {
        let (_, _, _, mut reader, mut writer) = new_pair().await?;
        setup_docs(&mut reader).await?;

        exec(&mut writer, "BEGIN").await?;
        exec(
          &mut writer,
          "UPDATE docs SET body = 'omega token' WHERE id = 1",
        )
        .await?;

        assert!(match_ids(&mut reader, "omega").await?.is_empty());
        assert_eq!(match_ids(&mut reader, "alpha").await?, vec!["1"]);

        exec(&mut writer, "ROLLBACK").await?;
        assert_eq!(match_ids(&mut reader, "alpha").await?, vec!["1"]);
        Ok::<(), Box<dyn error::Error>>(())
      }))?;
      Ok(())
    })()
    .map_err(|err| err.to_string())
  })
}

#[test]
fn committed_update_publishes_gin_entries_only_after_commit() -> TestResult {
  on_test_stack(|| {
    (|| -> TestResult {
      let rt = MockRuntime::new()?;
      rt.block_on(Box::pin(async {
        let (_, _, _, mut reader, mut writer) = new_pair().await?;
        setup_docs(&mut reader).await?;

        exec(&mut writer, "BEGIN").await?;
        exec(
          &mut writer,
          "UPDATE docs SET body = 'omega token' WHERE id = 1",
        )
        .await?;
        exec(&mut writer, "COMMIT").await?;

        assert_eq!(match_ids(&mut reader, "omega").await?, vec!["1"]);
        assert!(match_ids(&mut reader, "alpha").await?.is_empty());
        Ok::<(), Box<dyn error::Error>>(())
      }))?;
      Ok(())
    })()
    .map_err(|err| err.to_string())
  })
}

#[test]
fn raw_text_with_leading_quote_is_tokenized_as_text() -> TestResult {
  on_test_stack(|| {
    (|| -> TestResult {
      let rt = MockRuntime::new()?;
      rt.block_on(Box::pin(async {
        let (_, _, _, mut session, _) = new_pair().await?;
        exec(&mut session, "CREATE TABLE raw_docs (id int8 PRIMARY KEY, body text)").await?;
        exec(
          &mut session,
          "CREATE INDEX idx_raw_simple ON raw_docs USING gin (to_tsvector('simple', body))",
        )
        .await?;
        exec(
          &mut session,
          "INSERT INTO raw_docs VALUES (1, '''alpha'':1A')",
        )
        .await?;

        // `1a` only exists when the raw string is tokenized as text; parsing
        // `'alpha':1A` as a serialized tsvector would drop it.
        let one_a = exec(
          &mut session,
          "SELECT id FROM raw_docs WHERE to_tsvector('simple', body) @@ to_tsquery('simple', '1a')",
        )
        .await?;
        assert_eq!(id_li(&one_a), vec!["1"]);

        let alpha = exec(
          &mut session,
          "SELECT id FROM raw_docs WHERE to_tsvector('simple', body) @@ to_tsquery('simple', 'alpha')",
        )
        .await?;
        assert_eq!(id_li(&alpha), vec!["1"]);
        Ok::<(), Box<dyn error::Error>>(())
      }))?;
      Ok(())
    })()
    .map_err(|err| err.to_string())
  })
}

#[test]
fn jsonb_gin_index_is_not_registered_as_expression_gin() -> TestResult {
  on_test_stack(|| {
    (|| -> TestResult {
      let rt = MockRuntime::new()?;
      rt.block_on(Box::pin(async {
        let (engine, org, db, mut session, _) = new_pair().await?;
        exec(
          &mut session,
          "CREATE TABLE payload_docs (id int8 PRIMARY KEY, payload jsonb)",
        )
        .await?;
        exec(
          &mut session,
          "CREATE INDEX idx_payload_gin ON payload_docs USING gin (payload)",
        )
        .await?;
        exec(
          &mut session,
          "INSERT INTO payload_docs VALUES (1, '{\"body\":\"alpha beta\"}')",
        )
        .await?;

        let table_id = {
          let dir = engine.probe().dir.borrow();
          dir
            .table(OrgId::new(org.tenant_id), db.db_id, "payload_docs")
            .ok_or("missing payload_docs")?
            .meta
            .table_id
            .get()
        };
        assert!(!engine.tier2.has_gin(table_id));

        // A cast from a non-text column must not be treated as an indexed
        // text-search vector, so the predicate stays as a residual.
        let res = exec(
          &mut session,
          "SELECT id FROM payload_docs WHERE to_tsvector('simple', payload::text) @@ to_tsquery('simple', 'alpha')",
        )
        .await?;
        assert_eq!(id_li(&res), vec!["1"]);

        // Native text casts still reuse the expression index.
        exec(
          &mut session,
          "CREATE TABLE text_docs (id int8 PRIMARY KEY, body text)",
        )
        .await?;
        exec(
          &mut session,
          "CREATE INDEX idx_text_simple ON text_docs USING gin (to_tsvector('simple', body))",
        )
        .await?;
        exec(
          &mut session,
          "INSERT INTO text_docs VALUES (1, 'alpha beta')",
        )
        .await?;
        let cast_res = exec(
          &mut session,
          "SELECT id FROM text_docs WHERE to_tsvector('simple', body::text) @@ to_tsquery('simple', 'alpha')",
        )
        .await?;
        assert_eq!(id_li(&cast_res), vec!["1"]);
        Ok::<(), Box<dyn error::Error>>(())
      }))?;
      Ok(())
    })()
    .map_err(|err| err.to_string())
  })
}

#[test]
fn rls_filter_over_scan_keeps_gin_elision_guard() -> TestResult {
  on_test_stack(|| {
    (|| -> TestResult {
      let rt = MockRuntime::new()?;
      rt.block_on(Box::pin(async {
        let (engine, org, db, mut owner, _) = new_pair().await?;
        for stmt in [
          "CREATE TABLE rls_docs (id int8 PRIMARY KEY, owner text, body text)",
          "INSERT INTO rls_docs VALUES (1, 'alice', 'alpha'), (2, 'bob', 'alpha'), (3, 'bob', 'beta')",
          "CREATE INDEX idx_rls_simple ON rls_docs USING gin (to_tsvector('simple', body))",
          "ALTER TABLE rls_docs ENABLE ROW LEVEL SECURITY",
          "CREATE POLICY p_sel ON rls_docs FOR SELECT USING (owner = 'bob')",
        ] {
          exec(&mut owner, stmt).await?;
        }

        let bob_role = engine
          .create_role(CreateRoleSpec::login(
            OrgId::new(org.tenant_id),
            db.db_id,
            "bob",
            false,
            CapMask::from_raw(0),
            None,
          ))
          .await?;
        exec(&mut owner, "GRANT USAGE ON SCHEMA public TO bob").await?;
        exec(&mut owner, "GRANT SELECT ON rls_docs TO bob").await?;
        let mut bob = EmbedSqlSession::new(
          Rc::clone(&engine),
          try_auth_lookup(org, db, bob_role).expect("auth lookup requires non-zero tenant and role ids").identity.clone(),
        );

        // The WHERE predicate becomes a `Filter` above the RLS `Scan`; the
        // elision guard must still see the row-security scan.
        let res = exec(
          &mut bob,
          "SELECT id FROM rls_docs \
           WHERE to_tsvector('simple', body) @@ to_tsquery('simple', 'alpha') AND id > 0 \
           ORDER BY id",
        )
        .await?;
        assert_eq!(id_li(&res), vec!["2"]);
        Ok::<(), Box<dyn error::Error>>(())
      }))?;
      Ok(())
    })()
    .map_err(|err| err.to_string())
  })
}

#[test]
fn rls_guard_checks_scan_id_not_outer_filter_owner() -> TestResult {
  on_test_stack(|| {
    (|| -> TestResult {
      let schema = SchemaSnapshot::from_ddl(
        "CREATE TABLE sec_docs (id int8 NOT NULL, owner text, body text);\
     CREATE POLICY p_bob ON sec_docs USING (owner = 'bob');\
     ALTER TABLE sec_docs ENABLE ROW LEVEL SECURITY;",
      )?;
      let ctx = BindContext::new(OrgId::new(1), DatabaseId::new(1), OFFLINE_DB_NAME, "bob");
      let plan = bind_sql(
        &schema,
        ctx,
        RoleContext::role(RoleId::new(2)),
        "SELECT id FROM sec_docs \
     WHERE to_tsvector('simple', body) @@ to_tsquery('simple', 'alpha')",
      )?;
      let scan_id = *plan
        .as_ref()
        .rls_scan_li
        .first()
        .ok_or("row-security scan missing")?;
      let filter_id = plan
        .node_li
        .iter()
        .enumerate()
        .find_map(|(idx, node)| match node {
          PlanNode::Filter { input, .. } if *input == scan_id => {
            Some(PlanId(u32::try_from(idx).unwrap_or(u32::MAX)))
          }
          _ => None,
        })
        .ok_or("outer filter over row-security scan missing")?;
      let plan_ref = plan.as_ref();
      assert!(plan_ref.is_rls_scan(scan_id));
      // The conjunct lives on the outer `Filter`, which is not itself an RLS node:
      // an owner-based guard would allow elision here.
      assert!(!plan_ref.is_rls_scan(filter_id));
      assert!(!plan_ref.gin_elision_allowed(scan_id));

      // Both the row-security predicate and the user predicate stay in the plan.
      let (scan_filter, where_pred) = match (plan.node(scan_id), plan.node(filter_id)) {
        (Some(PlanNode::Scan(scan)), Some(PlanNode::Filter { pred, .. })) => (scan.filter, *pred),
        _ => return Err("unexpected plan shape".into()),
      };
      assert!(scan_filter.is_some());
      assert!(!matches!(
        plan_ref.expr.node(where_pred),
        Some(ExprNode::Bool(true))
      ));

      // Without RLS the same shape permits elision, so the guard is discriminating.
      let plain =
        SchemaSnapshot::from_ddl("CREATE TABLE plain_docs (id int8 NOT NULL, body text);")?;
      let plain_plan = bind_sql(
        &plain,
        BindContext::new(OrgId::new(1), DatabaseId::new(1), OFFLINE_DB_NAME, "bob"),
        RoleContext::role(RoleId::new(2)),
        "SELECT id FROM plain_docs \
     WHERE to_tsvector('simple', body) @@ to_tsquery('simple', 'alpha')",
      )?;
      let plain_scan = plain_plan
        .node_li
        .iter()
        .position(|node| matches!(node, PlanNode::Scan(_)))
        .ok_or("plain scan missing")?;
      let plain_scan = PlanId(u32::try_from(plain_scan).unwrap_or(u32::MAX));
      assert!(plain_plan.as_ref().gin_elision_allowed(plain_scan));
      Ok(())
    })()
    .map_err(|err| err.to_string())
  })
}

#[test]
fn abort_and_rollback_discards_pending_gin_ops() -> TestResult {
  on_test_stack(|| {
    (|| -> TestResult {
      let rt = MockRuntime::new()?;
      rt.block_on(Box::pin(async {
        let (_, _, _, mut session, _) = new_pair().await?;
        setup_docs(&mut session).await?;

        exec(&mut session, "BEGIN").await?;
        exec(
          &mut session,
          "UPDATE docs SET body = 'omega token' WHERE id = 1",
        )
        .await?;
        session
          .abort_and_rollback()
          .await
          .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;

        // The next autocommit statement must not publish the rolled-back
        // mutation: the index keeps the original document.
        assert!(match_ids(&mut session, "omega").await?.is_empty());
        assert_eq!(match_ids(&mut session, "alpha").await?, vec!["1"]);
        Ok::<(), Box<dyn error::Error>>(())
      }))?;
      Ok(())
    })()
    .map_err(|err| err.to_string())
  })
}

#[test]
fn explicit_commit_publishes_gin_and_row_together() -> TestResult {
  on_test_stack(|| {
    (|| -> TestResult {
      let rt = MockRuntime::new()?;
      rt.block_on(Box::pin(async {
        let (engine, _, _, mut writer, mut reader) = new_pair().await?;
        setup_docs(&mut writer).await?;

        exec(&mut writer, "BEGIN").await?;
        exec(
          &mut writer,
          "UPDATE docs SET body = 'omega token' WHERE id = 1",
        )
        .await?;

        // The posting lists join the user transaction, so a reader racing the
        // commit observes either the old row and old index or the new row and
        // new index, never a committed row that the index cannot see.
        let probe_engine = Rc::clone(&engine);
        let probe = async move {
          // A fresh snapshot can always trust the index.
          probe_engine.tier2.gin_snapshot_ready(u64::MAX)
        };
        let ((commit_res, probe_ready), raced_li) = join(
          join(exec(&mut writer, "COMMIT"), probe),
          match_ids(&mut reader, "omega"),
        )
        .await;
        commit_res?;
        assert!(probe_ready, "atomic index commits need no in-flight guard");
        let raced = raced_li?;
        assert!(raced.is_empty() || raced == ["1"]);

        // Once the guard resolves, the index catches up and elision resumes.
        assert!(engine.tier2.gin_snapshot_ready(u64::MAX));
        assert_eq!(match_ids(&mut reader, "omega").await?, vec!["1"]);
        assert!(match_ids(&mut reader, "alpha").await?.is_empty());
        Ok::<(), Box<dyn error::Error>>(())
      }))?;
      Ok(())
    })()
    .map_err(|err| err.to_string())
  })
}

#[test]
fn autocommit_publishes_gin_and_row_together() -> TestResult {
  on_test_stack(|| {
    (|| -> TestResult {
      let rt = MockRuntime::new()?;
      rt.block_on(Box::pin(async {
        let (engine, _, _, mut writer, mut reader) = new_pair().await?;
        setup_docs(&mut writer).await?;

        // The implicit commit of a single statement gives the same atomic
        // visibility as an explicit `COMMIT`.
        let probe_engine = Rc::clone(&engine);
        let probe = async move { probe_engine.tier2.gin_snapshot_ready(u64::MAX) };
        let ((update_res, probe_ready), raced_li) = join(
          join(
            exec(
              &mut writer,
              "UPDATE docs SET body = 'omega token' WHERE id = 1",
            ),
            probe,
          ),
          match_ids(&mut reader, "omega"),
        )
        .await;
        update_res?;
        assert!(probe_ready, "atomic index commits need no in-flight guard");
        let raced = raced_li?;
        assert!(raced.is_empty() || raced == ["1"]);

        assert!(engine.tier2.gin_snapshot_ready(u64::MAX));
        assert_eq!(match_ids(&mut reader, "omega").await?, vec!["1"]);
        assert!(match_ids(&mut reader, "alpha").await?.is_empty());
        Ok::<(), Box<dyn error::Error>>(())
      }))?;
      Ok(())
    })()
    .map_err(|err| err.to_string())
  })
}

#[test]
fn gin_write_joins_the_base_table_commit() -> TestResult {
  on_test_stack(|| {
    (|| -> TestResult {
      let rt = MockRuntime::new()?;
      rt.block_on(Box::pin(async {
        let cfg = AnyDbConfig::default();
        let cluster = MockKvCluster::new();
        let codec = support::resolve_keyspace(&cluster, &cfg)?;
        let (store, metric) = ProbeStore::new(cluster.scoped(codec.clone()));
        let engine = Rc::new(EngineCtx::from_backend_with_keyspace(store, codec, &cfg)?);
        let (org, db, role) = engine
          .seed("gin_org", "gin_db", "gin_user", TimeoutCeiling::default())
          .await?;
        let auth = try_auth_lookup(org, db, role).expect("auth lookup requires non-zero tenant and role ids").identity.clone();
        let mut writer = EmbedSqlSession::new(engine, auth);
        setup_docs(&mut writer).await?;
        let commit_before = metric.write_commit_cnt.get();
        exec(&mut writer, "INSERT INTO docs VALUES (3, 'delta token')").await?;
        let commit_after = metric.write_commit_cnt.get();
        assert_eq!(
          commit_after - commit_before,
          3,
          "one durable table-lock acquire, one shared data commit for the base row and posting lists, and one lock release"
        );
        Ok::<(), Box<dyn error::Error>>(())
      }))?;
      Ok(())
    })()
    .map_err(|err| err.to_string())
  })
}

#[test]
fn deleted_row_leaves_no_gin_posting_and_reinsert_stays_visible() -> TestResult {
  on_test_stack(|| {
    (|| -> TestResult {
      let rt = MockRuntime::new()?;
      rt.block_on(Box::pin(async {
        let (_, _, _, mut session, _) = new_pair().await?;
        setup_docs(&mut session).await?;

        exec(&mut session, "DELETE FROM docs WHERE id = 1").await?;
        assert!(match_ids(&mut session, "alpha").await?.is_empty());
        assert!(match_ids(&mut session, "beta").await?.is_empty());
        assert_eq!(match_ids(&mut session, "gamma").await?, vec!["2"]);

        exec(&mut session, "INSERT INTO docs VALUES (1, 'alpha beta')").await?;
        assert_eq!(match_ids(&mut session, "alpha").await?, vec!["1"]);
        assert_eq!(match_ids(&mut session, "beta").await?, vec!["1"]);
        Ok::<(), Box<dyn error::Error>>(())
      }))?;
      Ok(())
    })()
    .map_err(|err| err.to_string())
  })
}
