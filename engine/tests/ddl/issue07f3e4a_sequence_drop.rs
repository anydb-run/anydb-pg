//! Dropping a table, column or sequence removes its durable `SYS_AUTOID` row.

use std::rc::Rc;

use anydb_base::{DatabaseId, OrgId, SchemaId, TimeoutCeiling};
use anydb_catalog::{
  AUTOID_KIND_COLUMN, CatalogNameKind, MetaKind, autoid_org_end, autoid_org_prefix, meta_name_key,
  meta_object_key, parse_autoid_key, table_scoped_name,
};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, auth::try_auth_lookup};
use anydb_spi_kv::{KeyRange, KvStore};
use hio::MockRuntime;
use pl_sql::exec_all;

use crate::{execute as pl_sql, support};

type TestResult = Result<(), String>;

/// Every user-column `(table_id, col_id)` pair of one org's durable rows.
async fn autoid_col_li(
  engine: &EngineCtx<ScopedMemKvStore>,
  org_id: OrgId,
) -> Result<Vec<(u64, u64)>, String> {
  let kv = engine.kv_backend();
  let pair_li = kv
    .scan(
      &KeyRange::forward(
        autoid_org_prefix(org_id.get()),
        autoid_org_end(org_id.get()),
        4_096,
      ),
      None,
      None,
    )
    .await
    .map_err(|e| e.to_string())?;
  Ok(
    pair_li
      .into_iter()
      .filter_map(|pair| parse_autoid_key(&pair.key))
      .filter(|row| row.kind == AUTOID_KIND_COLUMN)
      .map(|row| (row.object_id, row.sub_id))
      .collect(),
  )
}

/// Logical table id of one table, plus the independent sequence oid.
fn table_sequence_id(
  engine: &EngineCtx<ScopedMemKvStore>,
  org_id: OrgId,
  db_id: DatabaseId,
  table: &str,
  sequence: &str,
) -> Result<(u64, u64), String> {
  let dir = engine.probe().dir.borrow();
  let entry = dir
    .sequence_in(org_id, db_id, SchemaId::new(1), sequence)
    .cloned()
    .ok_or_else(|| format!("sequence {sequence} is not resident"))?;
  let (table_id, _col_id) = entry
    .owned_by
    .ok_or_else(|| format!("sequence {sequence} has no owner"))?;
  let _table_entry = dir
    .table_in(org_id, db_id, SchemaId::new(1), table)
    .cloned()
    .ok_or_else(|| format!("table {table} is not resident"))?;
  Ok((table_id.get(), u64::from(entry.meta.pg_oid.get())))
}

#[test]
fn drop_table_purges_column_and_owned_sequence_row() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg).map_err(|e| e.to_string())?);
    let (org, db, role) = engine
      .seed(
        "rev07f3e4a_drop_t",
        "main_db",
        "admin",
        TimeoutCeiling::default(),
      )
      .await
      .map_err(|e| e.to_string())?;
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org.clone(), db.clone(), role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    exec_all(
      &mut sess,
      "CREATE TABLE drop_t (id serial PRIMARY KEY, v int4);\
       INSERT INTO drop_t (v) VALUES (1), (2);\
       CREATE SEQUENCE own_seq;\
       ALTER SEQUENCE own_seq OWNED BY drop_t.id;\
       SELECT nextval('own_seq');",
    )
    .await?;
    let (table_key, own_oid) = table_sequence_id(
      &engine,
      OrgId::new(org.tenant_id),
      db.db_id,
      "drop_t",
      "own_seq",
    )?;
    assert!(
      !autoid_col_li(&engine, OrgId::new(org.tenant_id))
        .await?
        .is_empty()
    );

    exec_all(&mut sess, "DROP TABLE drop_t").await?;
    let col_li = autoid_col_li(&engine, OrgId::new(org.tenant_id)).await?;
    assert!(
      !col_li.iter().any(|(obj_id, _)| *obj_id == table_key),
      "the dropped table kept its column watermark rows: {col_li:?}"
    );
    assert!(
      !col_li.contains(&(0, own_oid)),
      "the dropped OWNED BY sequence kept its durable row: {col_li:?}"
    );
    Ok(())
  })
}

#[test]
fn drop_column_purges_the_owned_column_row() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg).map_err(|e| e.to_string())?);
    let (org, db, role) = engine
      .seed(
        "rev07f3e4a_drop_c",
        "main_db",
        "admin",
        TimeoutCeiling::default(),
      )
      .await
      .map_err(|e| e.to_string())?;
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org.clone(), db.clone(), role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    exec_all(
      &mut sess,
      "CREATE TABLE drop_c (id serial PRIMARY KEY, v int4);\
       INSERT INTO drop_c (v) VALUES (1), (2);",
    )
    .await?;
    let (table_key, _) = table_sequence_id(
      &engine,
      OrgId::new(org.tenant_id),
      db.db_id,
      "drop_c",
      "drop_c_id_seq",
    )?;

    exec_all(&mut sess, "ALTER TABLE drop_c DROP COLUMN id").await?;
    let col_li = autoid_col_li(&engine, OrgId::new(org.tenant_id)).await?;
    assert!(
      !col_li.iter().any(|(obj_id, _)| *obj_id == table_key),
      "the dropped column kept its durable row: {col_li:?}"
    );
    Ok(())
  })
}

#[test]
fn drop_sequence_cascade_purges_the_independent_row() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg).map_err(|e| e.to_string())?);
    let (org, db, role) = engine
      .seed(
        "rev07f3e4a_drop_s",
        "main_db",
        "admin",
        TimeoutCeiling::default(),
      )
      .await
      .map_err(|e| e.to_string())?;
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org.clone(), db.clone(), role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    exec_all(
      &mut sess,
      "CREATE TABLE drop_s (id int4 PRIMARY KEY);\
       CREATE SEQUENCE ind_seq;\
       ALTER SEQUENCE ind_seq OWNED BY drop_s.id;\
       SELECT nextval('ind_seq');",
    )
    .await?;
    let (_, ind_oid) = table_sequence_id(
      &engine,
      OrgId::new(org.tenant_id),
      db.db_id,
      "drop_s",
      "ind_seq",
    )?;
    assert!(
      autoid_col_li(&engine, OrgId::new(org.tenant_id))
        .await?
        .contains(&(0, ind_oid))
    );

    exec_all(&mut sess, "DROP SEQUENCE ind_seq CASCADE").await?;
    let col_li = autoid_col_li(&engine, OrgId::new(org.tenant_id)).await?;
    assert!(
      !col_li.contains(&(0, ind_oid)),
      "DROP SEQUENCE CASCADE kept the durable row: {col_li:?}"
    );
    Ok(())
  })
}

#[test]
fn drop_table_atomically_removes_policies_triggers_acl_and_sequences() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg).map_err(|e| e.to_string())?);
    let (org, db, role) = engine
      .seed(
        "pg3_04_drop_all",
        "main_db",
        "admin",
        TimeoutCeiling::default(),
      )
      .await
      .map_err(|e| e.to_string())?;
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org.clone(), db.clone(), role).expect("auth lookup requires non-zero tenant and role ids").identity,
    );
    exec_all(
      &mut sess,
      "CREATE TABLE t_drop_all (id serial PRIMARY KEY, v int4);\
       ALTER TABLE t_drop_all ENABLE ROW LEVEL SECURITY;\
       CREATE POLICY p_sel ON t_drop_all FOR SELECT USING (v > 0);\
       CREATE FUNCTION fn_tr_nop() RETURNS trigger AS $$ BEGIN RETURN NEW; END; $$ LANGUAGE plpgsql;\
       CREATE TRIGGER tr_ins BEFORE INSERT ON t_drop_all FOR EACH ROW EXECUTE FUNCTION fn_tr_nop();\
       GRANT SELECT ON t_drop_all TO PUBLIC;\
       INSERT INTO t_drop_all (v) VALUES (1);",
    )
    .await?;

    let org_id = OrgId::new(org.tenant_id);
    let db_id = db.db_id;
    let schema_id = SchemaId::new(1);
    let (table_id, seq_oid) = table_sequence_id(
      &engine,
      org_id,
      db_id,
      "t_drop_all",
      "t_drop_all_id_seq",
    )?;
    let kv = engine.kv_backend();
    let decode_id = |raw: Option<Vec<u8>>, label: &str| -> Result<u64, String> {
      let bytes = raw.ok_or_else(|| format!("missing {label}"))?;
      let arr: [u8; 8] = bytes
        .try_into()
        .map_err(|_| format!("invalid {label} byte length"))?;
      Ok(u64::from_be_bytes(arr))
    };

    let tbl_name_key = meta_name_key(
      org_id.get(),
      db_id.get(),
      schema_id.get(),
      CatalogNameKind::Table,
      "t_drop_all",
    );
    assert_eq!(
      decode_id(
        kv.get(&tbl_name_key, None, None)
          .await
          .map_err(|e| e.to_string())?,
        "table name key",
      )?,
      table_id
    );
    let pol_name_key = meta_name_key(
      org_id.get(),
      db_id.get(),
      schema_id.get(),
      CatalogNameKind::Policy,
      &table_scoped_name(table_id, "p_sel"),
    );
    let pol_id = decode_id(
      kv.get(&pol_name_key, None, None)
        .await
        .map_err(|e| e.to_string())?,
      "policy name key",
    )?;
    let pol_obj_key = meta_object_key(
      MetaKind::Policy.table_id(),
      org_id.get(),
      db_id.get(),
      schema_id.get(),
      pol_id,
    );
    assert!(
      kv.get(&pol_obj_key, None, None)
        .await
        .map_err(|e| e.to_string())?
        .is_some()
    );

    let trig_name_key = meta_name_key(
      org_id.get(),
      db_id.get(),
      schema_id.get(),
      CatalogNameKind::Trigger,
      &table_scoped_name(table_id, "tr_ins"),
    );
    let trig_id = decode_id(
      kv.get(&trig_name_key, None, None)
        .await
        .map_err(|e| e.to_string())?,
      "trigger name key",
    )?;
    let trig_obj_key = meta_object_key(
      MetaKind::Trigger.table_id(),
      org_id.get(),
      db_id.get(),
      schema_id.get(),
      trig_id,
    );
    assert!(
      kv.get(&trig_obj_key, None, None)
        .await
        .map_err(|e| e.to_string())?
        .is_some()
    );

    let acl_obj_key = meta_object_key(
      MetaKind::Extension.table_id(),
      org_id.get(),
      db_id.get(),
      0,
      table_id,
    );
    assert!(
      kv.get(&acl_obj_key, None, None)
        .await
        .map_err(|e| e.to_string())?
        .is_some()
    );
    let seq_obj_key = meta_object_key(
      MetaKind::Sequence.table_id(),
      org_id.get(),
      db_id.get(),
      schema_id.get(),
      seq_oid,
    );
    assert!(
      kv.get(&seq_obj_key, None, None)
        .await
        .map_err(|e| e.to_string())?
        .is_some()
    );
    assert!(
      autoid_col_li(&engine, org_id)
        .await?
        .iter()
        .any(|(obj_id, _)| *obj_id == table_id)
    );

    exec_all(&mut sess, "DROP TABLE t_drop_all").await?;

    for (label, key) in [
      ("table name", tbl_name_key),
      ("policy name", pol_name_key),
      ("policy row", pol_obj_key),
      ("trigger name", trig_name_key),
      ("trigger row", trig_obj_key),
      ("table acl", acl_obj_key),
      ("owned sequence", seq_obj_key),
    ] {
      assert!(
        kv.get(&key, None, None)
          .await
          .map_err(|e| e.to_string())?
          .is_none(),
        "DROP TABLE left orphan {label} row behind"
      );
    }
    let remaining = autoid_col_li(&engine, org_id).await?;
    assert!(
      !remaining.iter().any(|(obj_id, _)| *obj_id == table_id),
      "DROP TABLE kept SYS_AUTOID rows: {remaining:?}"
    );
    Ok(())
  })
}
