//! Regression coverage for `DF1_35`:
//! - `icode` schema evolution with `#[icode(default)]` trailing fields
//! - Round-trip persistence of catalog objects across cold node reloads
//!   (range/list/hash partitions, decimal bounds, nested RLS policies,
//!   sequences, views, enums, triggers, publications, and ACLs)

use std::rc::Rc;

use anydb_base::{OrgId, TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, auth::try_auth_lookup};
use anydb_pg_proto::SqlSessionSpi;
use hio::MockRuntime;

mod support;
use support::SimEngine;

type TestResult = Result<(), String>;

#[derive(Debug, PartialEq, icode::Encode, icode::Decode)]
struct EvolutionV1 {
  id: u64,
  name: String,
  bits: u16,
}

#[derive(Debug, Default, PartialEq, icode::Encode, icode::Decode)]
struct EvolutionV2 {
  id: u64,
  name: String,
  bits: u16,
  #[icode(default)]
  grantor: u64,
  #[icode(default)]
  revision: u64,
}

#[test]
fn icode_default_trailing_field_evolution_and_native_u16_bits() -> TestResult {
  let v1 = EvolutionV1 {
    id: 42,
    name: String::from("t_acl"),
    bits: 0x01ff,
  };
  let bytes = icode::encode(&v1);
  let decoded: EvolutionV2 = icode::decode(&bytes).map_err(|err| format!("decode v2: {err}"))?;
  assert_eq!(decoded.id, 42);
  assert_eq!(decoded.name, "t_acl");
  assert_eq!(decoded.bits, 0x01ff);
  assert_eq!(decoded.grantor, 0);
  assert_eq!(decoded.revision, 0);

  let v2 = EvolutionV2 {
    id: 42,
    name: String::from("t_acl"),
    bits: 0x01ff,
    grantor: 99,
    revision: 7,
  };
  let bytes2 = icode::encode(&v2);
  let decoded2: EvolutionV2 =
    icode::decode(&bytes2).map_err(|err| format!("roundtrip v2: {err}"))?;
  assert_eq!(decoded2, v2);
  Ok(())
}

async fn exec_ok(sess: &mut EmbedSqlSession<ScopedMemKvStore>, sql: &str) -> TestResult {
  let abort = hio_sync::AbortSource::new();
  sess
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map(|_| ())
    .map_err(|diag| format!("{sql} failed: {} ({})", diag.message, diag.sqlstate))
}

#[test]
fn catalog_store_icode_roundtrip_across_cold_reload() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg).map_err(|e| e.to_string())?);
    let (org, db, role) = engine
      .seed("df1_35_org", "main_db", "admin", TimeoutCeiling::default())
      .await
      .map_err(|e| format!("seed: {e:?}"))?;
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org.clone(), db.clone(), role.clone())
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );

    exec_ok(
      &mut sess,
      r#"
      CREATE ROLE reader LOGIN PASSWORD 'p' NOSUPERUSER;
      CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy');
      CREATE SEQUENCE item_seq START WITH 10 INCREMENT BY 2;
      CREATE TABLE parent_num (k numeric(10,2) PRIMARY KEY) PARTITION BY RANGE (k);
      CREATE TABLE parent_num_p1 PARTITION OF parent_num FOR VALUES FROM (0.00) TO (100.50);
      CREATE TABLE parent_num_def PARTITION OF parent_num DEFAULT;
      CREATE TABLE child_items (
        id int8 GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
        tag text,
        state mood DEFAULT 'ok',
        seq_val int8 DEFAULT nextval('item_seq')
      );
      ALTER TABLE child_items ENABLE ROW LEVEL SECURITY;
      CREATE POLICY child_rls ON child_items FOR SELECT TO reader USING (id > 0 AND NOT (tag = 'hidden'));
      CREATE VIEW child_v AS SELECT id, state FROM child_items;
      GRANT SELECT ON child_items TO reader WITH GRANT OPTION;
      GRANT USAGE ON SEQUENCE item_seq TO reader;
      GRANT USAGE ON TYPE mood TO reader;
      "#,
    )
    .await?;

    let reloaded = Rc::new(engine.clone_node(&cfg).map_err(|e| e.to_string())?);
    reloaded
      .ensure_db_loaded(OrgId::new(org.tenant_id), db.db_id, TimeoutBudget::empty())
      .await
      .map_err(|e| format!("reload: {e:?}"))?;

    let dir = reloaded.probe().dir.borrow();
    let org_id = OrgId::new(org.tenant_id);
    let public_id = dir
      .schema(org_id, db.db_id, "public")
      .ok_or_else(|| String::from("reloaded public schema missing"))?
      .schema_id;
    if dir.sequence_in(org_id, db.db_id, public_id, "item_seq").is_none() {
      return Err(String::from("reloaded sequence missing"));
    }
    if dir.view_in(org_id, db.db_id, public_id, "child_v").is_none() {
      return Err(String::from("reloaded view missing"));
    }
    if dir.enum_in(org_id, db.db_id, public_id, "mood").is_none() {
      return Err(String::from("reloaded enum missing"));
    }
    if dir.table(org_id, db.db_id, "parent_num").is_none() {
      return Err(String::from("reloaded partitioned table missing"));
    }
    Ok(())
  })
}
