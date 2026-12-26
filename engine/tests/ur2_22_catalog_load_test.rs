//! `UR2_22` regression tests: scoped per-`MetaKind` prefix scans during cold database loading.

mod support;

use core::{cell::RefCell, future::Future, mem::take};
use std::{error, rc::Rc};

use anydb_base::{DatabaseId, OrgId, TimeoutBudget, TimeoutCeiling};
use anydb_catalog::{
  Error as CatalogError, MetaKind, SYS_META_ENUM, SYS_META_EXT, SYS_META_POLICY, SYS_META_PUB,
  SYS_META_SEQ, SYS_META_SUB, SYS_META_TRIGGER, SYS_META_VIEW, meta_object_db_prefix,
  meta_object_key, meta_object_schema_prefix, table_id_of,
};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{
  AnyDbConfig, EmbedSqlSession, EngineCtx, Error as EngineError, auth::try_auth_lookup,
  engine::DEFAULT_SCHEMA_ID,
};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_spi_kv::{
  KeyRange, KvBatch, KvPair, KvResult, KvStore, ScanStatus, ShardFence, VersionedVal, WriteItem,
};
use anydb_spi_type::{DeadlineMs, Epoch};
use hio::MockRuntime;
use hio_sync::AbortSource;
use hlc_clock::HlcTs;
use ordkey::prefix_end;

type TestError = Box<dyn error::Error>;
type TestResult = Result<(), TestError>;

const ALL_META_KINDS: [MetaKind; 8] = [
  MetaKind::View,
  MetaKind::Sequence,
  MetaKind::Enum,
  MetaKind::Policy,
  MetaKind::Trigger,
  MetaKind::Publication,
  MetaKind::Subscription,
  MetaKind::Extension,
];

#[derive(Clone, Debug)]
struct RecordedScan {
  start: Vec<u8>,
  end: Vec<u8>,
  returned: usize,
}

type InjectedRow = Option<(i64, Vec<u8>)>;

#[derive(Clone)]
struct ProbeStore {
  inner: ScopedMemKvStore,
  scans: Rc<RefCell<Vec<RecordedScan>>>,
  inject_on_table: Rc<RefCell<InjectedRow>>,
}

impl ProbeStore {
  fn new(inner: ScopedMemKvStore) -> Self {
    Self {
      inner,
      scans: Rc::new(RefCell::new(Vec::new())),
      inject_on_table: Rc::new(RefCell::new(None)),
    }
  }

  fn with_injected_key(inner: ScopedMemKvStore, target_table_id: i64, forged_key: Vec<u8>) -> Self {
    Self {
      inner,
      scans: Rc::new(RefCell::new(Vec::new())),
      inject_on_table: Rc::new(RefCell::new(Some((target_table_id, forged_key)))),
    }
  }

  fn take_scans(&self) -> Vec<RecordedScan> {
    take(&mut *self.scans.borrow_mut())
  }
}

impl KvStore for ProbeStore {
  type Txn = <ScopedMemKvStore as KvStore>::Txn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, read_ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    self.inner.get_versioned(key, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, read_ts, deadline).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    let mut pair_li = self.inner.scan(range, read_ts, deadline).await?;
    if let Some((target_table_id, forged_key)) = self.inject_on_table.borrow().as_ref()
      && table_id_of(&range.start) == Some(*target_table_id)
    {
      pair_li.push(KvPair {
        key: forged_key.clone(),
        val: Vec::new(),
      });
    }
    self.scans.borrow_mut().push(RecordedScan {
      start: range.start.clone(),
      end: range.end.clone(),
      returned: pair_li.len(),
    });
    Ok(pair_li)
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    let status = self.inner.scan_into(range, read_ts, out, deadline).await?;
    self.scans.borrow_mut().push(RecordedScan {
      start: range.start.clone(),
      end: range.end.clone(),
      returned: out.len(),
    });
    Ok(status)
  }

  async fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.inner.write_batch(fence_li, item_li, deadline).await
  }

  async fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self
      .inner
      .delete_range(fence_li, start, end, deadline)
      .await
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    self.inner.begin(deadline).await
  }
}

fn run_test<F, Fut>(make: F) -> TestResult
where
  F: FnOnce() -> Fut + Send + 'static,
  Fut: Future<Output = TestResult>,
{
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(make())
}

async fn exec_ok<B: KvStore + Clone + 'static>(
  session: &mut EmbedSqlSession<B>,
  sql: &str,
) -> TestResult {
  session
    .execute_simple(sql, TimeoutBudget::empty(), &AbortSource::new().token())
    .await
    .map_err(|diag| format!("{sql}: {} ({})", diag.message, diag.sqlstate))?;
  Ok(())
}

async fn query_scalar<B: KvStore + Clone + 'static>(
  session: &mut EmbedSqlSession<B>,
  sql: &str,
) -> Result<String, TestError> {
  let out = session
    .execute_simple(sql, TimeoutBudget::empty(), &AbortSource::new().token())
    .await
    .map_err(|diag| format!("{sql}: {} ({})", diag.message, diag.sqlstate))?;
  let [ExecOutput::RowSet(batch)] = out.as_slice() else {
    return Err(format!("{sql}: row set expected").into());
  };
  let cell = batch
    .row_li
    .first()
    .and_then(|row| row.first())
    .and_then(|cell| cell.as_ref())
    .ok_or_else(|| format!("{sql}: scalar cell missing"))?;
  Ok(String::from_utf8_lossy(cell).into_owned())
}

fn is_meta_table_id(table_id: i64) -> bool {
  matches!(
    table_id,
    SYS_META_VIEW
      | SYS_META_SEQ
      | SYS_META_ENUM
      | SYS_META_POLICY
      | SYS_META_TRIGGER
      | SYS_META_PUB
      | SYS_META_SUB
      | SYS_META_EXT
  )
}

fn assert_meta_scans_locked_to_db(
  scans: &[RecordedScan],
  org_id: OrgId,
  db_id: DatabaseId,
  expect_empty: bool,
) -> TestResult {
  // No scan recorded during database loading may span across two distinct table ids.
  for scan in scans {
    let start_table = table_id_of(&scan.start);
    let end_table = table_id_of(&scan.end);
    assert!(
      !scan.end.is_empty(),
      "unbounded scan upper bound detected starting at {:?}",
      start_table
    );
    assert_eq!(
      start_table, end_table,
      "cross-table scan detected: start={start_table:?} end={end_table:?}"
    );
  }

  let org_acl_start = meta_object_schema_prefix(SYS_META_EXT, org_id.get(), 0, 0);
  let org_acl_end = prefix_end(&org_acl_start)
    .ok_or_else(|| "prefix_end overflow for org_acl_start".to_string())?;
  let org_acl_scans: Vec<&RecordedScan> = scans
    .iter()
    .filter(|scan| scan.start == org_acl_start)
    .collect();
  assert_eq!(
    org_acl_scans.len(),
    1,
    "expected exactly one org-level ACL scan on SYS_META_EXT, got {}",
    org_acl_scans.len()
  );
  assert_eq!(
    org_acl_scans[0].end, org_acl_end,
    "org-level ACL scan escaped org ACL prefix"
  );

  let mut matched_kinds = 0usize;
  for kind in ALL_META_KINDS {
    let expected_start = meta_object_db_prefix(kind.table_id(), org_id.get(), db_id.get());
    let expected_end =
      prefix_end(&expected_start).ok_or_else(|| format!("prefix_end overflow for {kind:?}"))?;
    let matching: Vec<&RecordedScan> = scans
      .iter()
      .filter(|scan| {
        table_id_of(&scan.start) == Some(kind.table_id()) && scan.start != org_acl_start
      })
      .collect();
    assert_eq!(
      matching.len(),
      1,
      "expected exactly one scoped scan for {kind:?}, got {}",
      matching.len()
    );
    let scan = matching[0];
    assert_eq!(
      scan.start, expected_start,
      "{kind:?} scan start must lock to (table_id, org_id, db_id)"
    );
    assert_eq!(
      scan.end, expected_end,
      "{kind:?} scan end must equal prefix_end(start)"
    );
    if expect_empty {
      // Every newly created database seeds the default `plpgsql` extension.
      let expected_rows = usize::from(kind == MetaKind::Extension);
      assert_eq!(
        scan.returned, expected_rows,
        "{kind:?} scan on empty db must return {expected_rows} KV pairs"
      );
    }
    matched_kinds = matched_kinds.saturating_add(1);
  }
  assert_eq!(matched_kinds, ALL_META_KINDS.len());

  let total_meta_scans = scans
    .iter()
    .filter(|scan| table_id_of(&scan.start).is_some_and(is_meta_table_id))
    .count();
  assert_eq!(
    total_meta_scans,
    ALL_META_KINDS.len() + 1,
    "unexpected extra metadata-table scans: {total_meta_scans}"
  );
  Ok(())
}

#[test]
fn cold_load_empty_db_scans_zero_pairs_and_locks_single_table_db_prefix() -> TestResult {
  run_test(|| async {
    let cfg = AnyDbConfig::default();
    let (seed_engine, cluster) = support::engine_parts(&cfg)?;
    let seed_engine = Rc::new(seed_engine);

    let (tenant_a, db_a, role_a) = seed_engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let org_a = OrgId::new(tenant_a.tenant_id);
    let empty_db = seed_engine
      .create_database(org_a, "empty_db", role_a.role_id)
      .await?;

    let (tenant_b, db_b, role_b) = seed_engine
      .seed("beta", "beta_db", "bob", TimeoutCeiling::default())
      .await?;
    let org_b = OrgId::new(tenant_b.tenant_id);

    // Populate metadata objects in tenant A (`acme_db`) and tenant B (`beta_db`),
    // leaving `empty_db` completely empty across all 8 `MetaKind` tables.
    {
      let auth_a = try_auth_lookup(tenant_a.clone(), db_a.clone(), role_a.clone())?
        .identity
        .clone();
      let mut sess_a = EmbedSqlSession::new(Rc::clone(&seed_engine), auth_a);
      exec_ok(
        &mut sess_a,
        "CREATE TABLE t_a (id int primary key, label text)",
      )
      .await?;
      exec_ok(&mut sess_a, "INSERT INTO t_a VALUES (1, 'alpha')").await?;
      exec_ok(&mut sess_a, "CREATE VIEW v_a AS SELECT id, label FROM t_a").await?;
      exec_ok(&mut sess_a, "CREATE SEQUENCE seq_a START 42").await?;
      exec_ok(&mut sess_a, "CREATE TYPE mood_a AS ENUM ('ok', 'busy')").await?;
      exec_ok(
        &mut sess_a,
        "CREATE POLICY pol_a ON t_a FOR ALL USING (id > 0)",
      )
      .await?;
      exec_ok(&mut sess_a, "CREATE PUBLICATION pub_a FOR TABLE t_a").await?;
    }
    {
      let auth_b = try_auth_lookup(tenant_b, db_b.clone(), role_b)?
        .identity
        .clone();
      let mut sess_b = EmbedSqlSession::new(Rc::clone(&seed_engine), auth_b);
      exec_ok(
        &mut sess_b,
        "CREATE TABLE t_b (id int primary key, label text)",
      )
      .await?;
      exec_ok(&mut sess_b, "CREATE VIEW v_b AS SELECT id, label FROM t_b").await?;
      exec_ok(&mut sess_b, "CREATE SEQUENCE seq_b START 99").await?;
      exec_ok(&mut sess_b, "CREATE TYPE mood_b AS ENUM ('beta_only')").await?;
      exec_ok(
        &mut sess_b,
        "CREATE POLICY pol_b ON t_b FOR ALL USING (id > 0)",
      )
      .await?;
      exec_ok(&mut sess_b, "CREATE PUBLICATION pub_b FOR TABLE t_b").await?;
    }

    let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
    let probe = ProbeStore::new(cluster.scoped(keyspace.clone()));
    let cold_engine = Rc::new(EngineCtx::from_backend_with_keyspace(
      probe.clone(),
      keyspace.clone(),
      &cfg,
    )?);

    // 1. Cold-load empty database: 0 pairs read across all 8 `MetaKind` tables,
    // every scan strictly locked to `(kind.table_id(), org_a, empty_db.db_id)`.
    let _ = probe.take_scans();
    assert!(
      cold_engine
        .ensure_db_loaded(org_a, empty_db.db_id, TimeoutBudget::empty())
        .await?
    );
    let empty_scans = probe.take_scans();
    assert_meta_scans_locked_to_db(&empty_scans, org_a, empty_db.db_id, true)?;

    // 2. Cold-load populated database in tenant A: scans stay strictly scoped to
    // `(org_a, db_a.db_id)` and load tenant A objects without tenant B leakage.
    assert!(
      cold_engine
        .ensure_db_loaded(org_a, db_a.db_id, TimeoutBudget::empty())
        .await?
    );
    let db_a_scans = probe.take_scans();
    assert_meta_scans_locked_to_db(&db_a_scans, org_a, db_a.db_id, false)?;

    let cold_auth_a = try_auth_lookup(tenant_a, db_a, role_a)?.identity.clone();
    let mut cold_sess_a = EmbedSqlSession::new(Rc::clone(&cold_engine), cold_auth_a);
    assert_eq!(
      query_scalar(&mut cold_sess_a, "SELECT label FROM v_a WHERE id = 1").await?,
      "alpha"
    );
    assert_eq!(
      query_scalar(&mut cold_sess_a, "SELECT nextval('seq_a')").await?,
      "42"
    );
    let diag = match cold_sess_a
      .execute_simple(
        "SELECT * FROM v_b",
        TimeoutBudget::empty(),
        &AbortSource::new().token(),
      )
      .await
    {
      Err(diag) => diag,
      Ok(_) => return Err("tenant B view must never leak into tenant A".into()),
    };
    assert_eq!(
      diag.sqlstate, "42P01",
      "tenant B view must resolve as an undefined relation in tenant A"
    );

    // 3. Fail closed with `CorruptKey` if a scan yields an out-of-table or cross-tenant key.
    for forged_key in [
      meta_object_key(
        MetaKind::Sequence.table_id(),
        org_a.get(),
        empty_db.db_id.get(),
        DEFAULT_SCHEMA_ID.get(),
        901,
      ),
      meta_object_key(
        MetaKind::View.table_id(),
        org_b.get(),
        db_b.db_id.get(),
        DEFAULT_SCHEMA_ID.get(),
        902,
      ),
    ] {
      let bad_probe = ProbeStore::with_injected_key(
        cluster.scoped(keyspace.clone()),
        MetaKind::View.table_id(),
        forged_key,
      );
      let bad_engine = EngineCtx::from_backend_with_keyspace(bad_probe, keyspace.clone(), &cfg)?;
      let err = bad_engine
        .ensure_db_loaded(org_a, empty_db.db_id, TimeoutBudget::empty())
        .await;
      match err {
        Err(EngineError::Catalog(inner)) => {
          assert!(
            matches!(inner.as_ref(), CatalogError::CorruptKey),
            "expected CorruptKey, got {inner:?}"
          );
        }
        other => {
          return Err(format!("expected CatalogError::CorruptKey, got {other:?}").into());
        }
      }
    }

    Ok(())
  })
}
