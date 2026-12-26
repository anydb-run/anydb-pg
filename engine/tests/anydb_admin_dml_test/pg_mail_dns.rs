use anydb_spi_rel::{StaticTable, TableSchema};
use rel_derive::RelTable;

use super::*;

#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 4001,
  name = "ext_route_rule",
  shard_by = "tenant_id",
  pk = "rule_id",
  cdc = "row",
  write_policy = "controlled_direct"
)]
struct ExtRouteRuleRow {
  pub rule_id: u64,
  pub tenant_id: u64,
  pub domain_norm: String,
  pub enabled: bool,
}

static EXT_ROUTE_SCHEMA: &[&TableSchema] = &[&ExtRouteRuleRow::SCHEMA];

#[test]
fn module_registered_static_tables_stream_and_mutate_transactional() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let (engine, _pg_client) = admin_provision_engine(&cluster)?;
    engine.register_static_schemas(EXT_ROUTE_SCHEMA);

    let (plat_org, plat_db, plat_root) = engine
      .seed(
        "ext_mod_org",
        "sys_db",
        "plat_root",
        TimeoutCeiling::default(),
      )
      .await?;
    let plat_auth = try_auth_lookup(plat_org, plat_db, plat_root)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    let org_id = plat_auth.tenant_id.get();
    let mut sess = EmbedSqlSession::new(Rc::clone(&engine), plat_auth);

    let ins = exec_ok(
      &mut sess,
      &format!(
        "INSERT INTO anydb.ext_route_rule (rule_id, tenant_id, domain_norm, enabled) \
         VALUES (1, {org_id}, 'example.test', true) RETURNING rule_id, domain_norm"
      ),
    )
    .await?;
    assert_eq!(ins[0][0].as_deref(), Some("1"));
    assert_eq!(ins[0][1].as_deref(), Some("example.test"));

    let upd = exec_ok(
      &mut sess,
      "UPDATE anydb.ext_route_rule SET enabled = false WHERE rule_id = 1 RETURNING enabled",
    )
    .await?;
    assert_eq!(upd, vec![vec![Some(String::from("f"))]]);

    let rows = exec_ok(
      &mut sess,
      "SELECT rule_id, domain_norm, enabled FROM anydb.ext_route_rule ORDER BY rule_id",
    )
    .await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][2].as_deref(), Some("f"));

    exec_ok(
      &mut sess,
      "DELETE FROM anydb.ext_route_rule WHERE rule_id = 1",
    )
    .await?;
    assert!(
      exec_ok(&mut sess, "SELECT rule_id FROM anydb.ext_route_rule")
        .await?
        .is_empty()
    );
    Ok(())
  })
}
