//! Regression tests for `PRED_CACHE` keying
//! (`(org_id, db_id, table_id, table_version, index_id, is_expr)`).

use anydb_base::{DatabaseId, OrgId, SQLSTATE_UNDEFINED_COLUMN};
use anydb_catalog::TableMeta;
use anydb_pg_binder::{SchemaSnapshotExt, bind_sql};
use anydb_plan::{BindContext, Error, OFFLINE_DB_NAME, SchemaSnapshot, TableSnapshot};
use anydb_sql_dialect::PgDialect;

use crate::support::{role, table_of};

fn snapshot_with_col(
  org_id: OrgId,
  db_id: DatabaseId,
  col_name: &str,
  template: &TableMeta,
  ver: u64,
) -> Result<SchemaSnapshot, Error> {
  let ddl = format!(
    "CREATE TABLE pc_t (id int8 PRIMARY KEY, {col_name} int8, v text);\
     CREATE UNIQUE INDEX pc_expr_idx ON pc_t (({col_name} + 1));\
     CREATE UNIQUE INDEX pc_pred_idx ON pc_t (id) WHERE {col_name} > 0;"
  );
  let mut snap = SchemaSnapshot::from_ddl_full(&ddl, org_id, db_id, OFFLINE_DB_NAME)?;
  let mut tmeta = table_of(&snap, "pc_t").meta.clone();
  tmeta.org_id = org_id;
  tmeta.db_id = db_id;
  tmeta.table_id = template.table_id;
  tmeta.table_version = ver;
  for (dst, src) in tmeta.index_li.iter_mut().zip(&template.index_li) {
    dst.index_id = src.index_id;
  }
  snap.with_table(TableSnapshot::from_meta(tmeta));
  Ok(snap)
}

#[test]
fn pred_cache_isolates_orgs_databases_and_table_versions() -> Result<(), Error> {
  let base_expr = SchemaSnapshot::from_ddl(
    "CREATE TABLE pc_t (id int8 PRIMARY KEY, flag int8, v text);\
     CREATE UNIQUE INDEX pc_expr_idx ON pc_t ((flag + 1));\
     CREATE UNIQUE INDEX pc_pred_idx ON pc_t (id) WHERE flag > 0;",
  )?;
  let template = table_of(&base_expr, "pc_t").meta.clone();

  // Two distinct `(org_id, db_id)` pairs share identical `TableId`, `IndexId`,
  // and `table_version`, while db2 uses column `other` in its expression/predicate.
  let org1 = OrgId::new(101);
  let db1 = DatabaseId::new(11);
  let org2 = OrgId::new(202);
  let db2 = DatabaseId::new(22);

  let snap1 = snapshot_with_col(org1, db1, "flag", &template, 1)?;
  let snap2 = snapshot_with_col(org2, db2, "other", &template, 1)?;
  let ctx1 = BindContext::<PgDialect>::new(org1, db1, OFFLINE_DB_NAME, "alice");
  let ctx2 = BindContext::<PgDialect>::new(org2, db2, OFFLINE_DB_NAME, "alice");

  bind_sql(
    &snap1,
    ctx1.clone(),
    role(),
    "INSERT INTO pc_t VALUES (1, 1, 'a') \
     ON CONFLICT ((flag + 1)) DO UPDATE SET v = excluded.v",
  )?;
  bind_sql(
    &snap1,
    ctx1.clone(),
    role(),
    "INSERT INTO pc_t VALUES (1, 1, 'a') \
     ON CONFLICT (id) WHERE flag > 0 DO UPDATE SET v = excluded.v",
  )?;

  // In db2, cached entries from org1/db1 must not leak: `other` must succeed
  // while `flag` must fail.
  bind_sql(
    &snap2,
    ctx2.clone(),
    role(),
    "INSERT INTO pc_t VALUES (1, 1, 'a') \
     ON CONFLICT ((other + 1)) DO UPDATE SET v = excluded.v",
  )?;
  bind_sql(
    &snap2,
    ctx2.clone(),
    role(),
    "INSERT INTO pc_t VALUES (1, 1, 'a') \
     ON CONFLICT (id) WHERE other > 0 DO UPDATE SET v = excluded.v",
  )?;
  assert!(
    bind_sql(
      &snap2,
      ctx2.clone(),
      role(),
      "INSERT INTO pc_t VALUES (1, 1, 'a') \
       ON CONFLICT ((flag + 1)) DO UPDATE SET v = excluded.v",
    )
    .is_err(),
    "stale expression from another org/db must fail"
  );
  let err_cross_pred = bind_sql(
    &snap2,
    ctx2,
    role(),
    "INSERT INTO pc_t VALUES (1, 1, 'a') \
     ON CONFLICT (id) WHERE flag > 0 DO UPDATE SET v = excluded.v",
  )
  .expect_err("stale predicate column from another org/db must fail");
  assert_eq!(err_cross_pred.sqlstate(), SQLSTATE_UNDEFINED_COLUMN);

  // Within the same `(org, db)`, bumping `table_version` invalidates the
  // cached expression/predicate so the old column name is rejected and the
  // renamed column binds cleanly.
  let snap_v2 = snapshot_with_col(org1, db1, "active", &template, 2)?;
  assert!(
    bind_sql(
      &snap_v2,
      ctx1.clone(),
      role(),
      "INSERT INTO pc_t VALUES (1, 1, 'a') \
       ON CONFLICT ((flag + 1)) DO UPDATE SET v = excluded.v",
    )
    .is_err(),
    "old column expression after table_version bump must fail"
  );
  let err_old_pred = bind_sql(
    &snap_v2,
    ctx1.clone(),
    role(),
    "INSERT INTO pc_t VALUES (1, 1, 'a') \
     ON CONFLICT (id) WHERE flag > 0 DO UPDATE SET v = excluded.v",
  )
  .expect_err("old column predicate after table_version bump must fail");
  assert_eq!(err_old_pred.sqlstate(), SQLSTATE_UNDEFINED_COLUMN);

  bind_sql(
    &snap_v2,
    ctx1.clone(),
    role(),
    "INSERT INTO pc_t VALUES (1, 1, 'a') \
     ON CONFLICT ((active + 1)) DO UPDATE SET v = excluded.v",
  )?;
  bind_sql(
    &snap_v2,
    ctx1,
    role(),
    "INSERT INTO pc_t VALUES (1, 1, 'a') \
     ON CONFLICT (id) WHERE active > 0 DO UPDATE SET v = excluded.v",
  )?;
  Ok(())
}

#[test]
fn corrupt_index_expr_or_pred_returns_typed_error_instead_of_no_match() -> Result<(), Error> {
  let org = OrgId::new(1);
  let db = DatabaseId::new(1);
  let ddl = "CREATE TABLE bad_idx_t (id int8 PRIMARY KEY, flag int8, v text);\
             CREATE UNIQUE INDEX bad_expr_idx ON bad_idx_t ((flag + 1));\
             CREATE UNIQUE INDEX bad_pred_idx ON bad_idx_t (id) WHERE flag > 0;";
  let mut snap = SchemaSnapshot::from_ddl_full(ddl, org, db, OFFLINE_DB_NAME)?;
  let mut meta = table_of(&snap, "bad_idx_t").meta.clone();
  for idx in &mut meta.index_li {
    if idx.name.as_str() == "bad_expr_idx" {
      idx.expr_raw = Some(vec![0xff, 0xfe, 0xfd]);
    }
    if idx.name.as_str() == "bad_pred_idx" {
      idx.pred_raw = Some(vec![0xff, 0xfe, 0xfd]);
    }
  }
  snap.with_table(TableSnapshot::from_meta(meta));
  let ctx = BindContext::<PgDialect>::new(org, db, OFFLINE_DB_NAME, "alice");

  let expr_err = bind_sql(
    &snap,
    ctx.clone(),
    role(),
    "INSERT INTO bad_idx_t VALUES (1, 1, 'a') \
     ON CONFLICT ((flag + 1)) DO UPDATE SET v = excluded.v",
  )
  .expect_err("corrupt index expression must not fall back to constraint mismatch");
  assert_eq!(expr_err.sqlstate(), "XX000");
  assert!(
    matches!(expr_err, Error::CorruptIndexMeta(ref info) if info.index.as_ref() == "bad_expr_idx"),
    "expected CorruptIndexMeta for bad_expr_idx, got {expr_err:?}"
  );

  let pred_err = bind_sql(
    &snap,
    ctx,
    role(),
    "INSERT INTO bad_idx_t VALUES (1, 1, 'a') \
     ON CONFLICT (id) WHERE flag > 0 DO UPDATE SET v = excluded.v",
  )
  .expect_err("corrupt partial predicate must not fall back to constraint mismatch");
  assert_eq!(pred_err.sqlstate(), "XX000");
  assert!(
    matches!(pred_err, Error::CorruptIndexMeta(ref info) if info.index.as_ref() == "bad_pred_idx"),
    "expected CorruptIndexMeta for bad_pred_idx, got {pred_err:?}"
  );
  Ok(())
}

#[test]
fn pred_cache_sieve_evicts_past_limit_and_skips_oversize_entries() -> Result<(), Error> {
  let org = OrgId::new(9);
  let db = DatabaseId::new(9);
  let ddl = "CREATE TABLE pc_t (id int8 PRIMARY KEY, flag int8, v text);\
             CREATE UNIQUE INDEX pc_evict_expr ON pc_t ((flag + 1));\
             CREATE UNIQUE INDEX pc_evict_pred ON pc_t (v) WHERE flag > 0;";
  let base = SchemaSnapshot::from_ddl_full(ddl, org, db, OFFLINE_DB_NAME)?;
  let template = table_of(&base, "pc_t").meta.clone();
  let ctx = BindContext::<PgDialect>::new(org, db, OFFLINE_DB_NAME, "alice");

  // Exceed `PRED_CACHE_LIMIT` (256) distinct table versions while keeping version 1 hot.
  for ver in 1..=280_u64 {
    let mut snap_meta = template.clone();
    snap_meta.table_version = ver;
    let mut snap = SchemaSnapshot::from_ddl_full("", org, db, OFFLINE_DB_NAME)?;
    snap.with_table(TableSnapshot::from_meta(snap_meta));
    bind_sql(
      &snap,
      ctx.clone(),
      role(),
      "INSERT INTO pc_t VALUES (1, 1, 'a') \
       ON CONFLICT ((flag + 1)) DO UPDATE SET v = excluded.v",
    )?;
    bind_sql(
      &snap,
      ctx.clone(),
      role(),
      "INSERT INTO pc_t VALUES (1, 1, 'a') \
       ON CONFLICT (v) WHERE flag > 0 DO UPDATE SET flag = excluded.flag",
    )?;
    if ver == 140 {
      let mut hot_meta = template.clone();
      hot_meta.table_version = 1;
      let mut hot = SchemaSnapshot::from_ddl_full("", org, db, OFFLINE_DB_NAME)?;
      hot.with_table(TableSnapshot::from_meta(hot_meta));
      bind_sql(
        &hot,
        ctx.clone(),
        role(),
        "INSERT INTO pc_t VALUES (1, 1, 'a') \
         ON CONFLICT (v) WHERE flag > 0 DO UPDATE SET flag = excluded.flag",
      )?;
    }
  }

  // Re-binding version 1 remains sound after SIEVE evictions.
  bind_sql(
    &base,
    ctx.clone(),
    role(),
    "INSERT INTO pc_t VALUES (1, 1, 'a') \
     ON CONFLICT ((flag + 1)) DO UPDATE SET v = excluded.v",
  )?;

  // An entry larger than the 1 MiB byte budget bypasses caching cleanly without failing.
  let mut big_meta = template.clone();
  big_meta.table_version = 999;
  let big_lit = "x".repeat(1_100_000);
  for idx in &mut big_meta.index_li {
    if idx.name.as_str() == "pc_evict_pred" {
      idx.pred_raw = Some(format!("flag > 0 AND v <> '{big_lit}'").into_bytes());
    }
  }
  let mut big_snap = base;
  big_snap.with_table(TableSnapshot::from_meta(big_meta));
  bind_sql(
    &big_snap,
    ctx.clone(),
    role(),
    &format!(
      "INSERT INTO pc_t VALUES (1, 1, 'a') \
       ON CONFLICT (v) WHERE flag > 0 AND v <> '{big_lit}' DO UPDATE SET flag = excluded.flag"
    ),
  )?;
  // A non-matching query still rejects cleanly instead of hitting stale cache.
  let mismatch = bind_sql(
    &big_snap,
    ctx,
    role(),
    "INSERT INTO pc_t VALUES (1, 1, 'a') \
     ON CONFLICT (v) WHERE flag > 0 DO UPDATE SET flag = excluded.flag",
  );
  assert!(matches!(
    mismatch,
    Err(Error::OnConflictNoMatchingConstraint)
  ));
  Ok(())
}
