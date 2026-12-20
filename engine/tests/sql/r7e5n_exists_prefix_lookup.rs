//! r7e5n: correlated `EXISTS` over a composite primary-key prefix.

use std::rc::Rc;

use anydb_base::TimeoutCeiling;
use anydb_kv_mock::MockTiKvClient;
use anydb_pg_engine::{EmbedSqlSession, PgOrgAuth};
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use pl_sql::{cell_str, exec_all};

use crate::{auth, pl_sql, support, support::SimEngine};

type TestResult = Result<(), String>;

async fn build() -> Result<(EmbedSqlSession<MockTiKvClient>, anydb_kv_mock::MockCluster), String> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default()).map_err(|e| e.to_string())?);
  let cluster = engine.sim_cluster().ok_or("simulator cluster missing")?;
  engine
    .seed(
      "exists_prefix_org",
      "main_db",
      "admin",
      TimeoutCeiling::default(),
    )
    .await
    .map_err(|e| e.to_string())?;
  let auth =
    PgOrgAuth::new(Rc::clone(&engine), 0, Some("exists_prefix_org")).map_err(|e| e.to_string())?;
  let admin = auth::login(&auth, "exists_prefix_org", "admin", "main_db").await?;
  Ok((EmbedSqlSession::new(engine, admin), cluster))
}

#[test]
fn correlated_exists_probes_inner_pk_prefix_and_keeps_residual_semantics() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let (mut session, cluster) = build().await?;
    exec_all(
      &mut session,
      "CREATE TABLE e4_order (o_orderkey int8 PRIMARY KEY, o_orderdate int8);",
    )
    .await?;
    exec_all(
      &mut session,
      "INSERT INTO e4_order VALUES (1, 15), (2, 15), (3, 25), (4, 15);",
    )
    .await?;
    exec_all(
      &mut session,
      "CREATE TABLE e4_line (l_orderkey int8, l_linenumber int4, l_quantity int8, PRIMARY KEY (l_orderkey, l_linenumber));",
    )
    .await?;
    exec_all(
      &mut session,
      "INSERT INTO e4_line VALUES \
         (1, 1, 4), (1, 2, 9), (2, 1, 20), (2, 2, 3), (3, 1, 30), (5, 1, 50);",
    )
    .await?;
    let before = cluster.user_scan_call_cnt();
    assert_eq!(
      cell_str(
        &mut session,
        "SELECT string_agg(o_orderkey::text, ',' ORDER BY o_orderkey) \
         FROM e4_order o \
         WHERE o.o_orderdate >= 10 AND o.o_orderdate < 20 \
           AND EXISTS (SELECT * FROM e4_line l \
             WHERE l.l_orderkey = o.o_orderkey AND l.l_quantity > 5)"
      )
      .await?
      .as_deref(),
      Some("1,2")
    );
    // r25p1 lowers the semi-join to a composite-PK prefix lookup over the
    // filtered outer keys (1 outer scan + 3 key probes via default scan_multi
    // loop on MockTiKvClient), skipping row 3 and unmatched inner row 5.
    assert_eq!(cluster.user_scan_call_cnt() - before, 4);
    assert_eq!(
      cell_str(
        &mut session,
        "SELECT string_agg(o_orderkey::text, ',' ORDER BY o_orderkey) \
         FROM e4_order o \
         WHERE o.o_orderdate >= 10 AND o.o_orderdate < 20 \
           AND NOT EXISTS (SELECT * FROM e4_line l \
             WHERE l.l_orderkey = o.o_orderkey AND l.l_quantity > 5)"
      )
      .await?
      .as_deref(),
      Some("4")
    );

    assert_eq!(
      cell_str(
        &mut session,
        "SELECT string_agg(l.l_orderkey::text || ':' || l.l_linenumber::text, ',' ORDER BY l.l_orderkey, l.l_linenumber) \
         FROM e4_line l \
         WHERE EXISTS (SELECT * FROM e4_line i \
           WHERE i.l_orderkey = l.l_orderkey AND i.l_quantity > 5 \
             AND i.l_linenumber <> l.l_linenumber)"
      )
      .await?
      .as_deref(),
      Some("1:1,2:2")
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}
