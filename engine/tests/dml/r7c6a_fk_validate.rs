//! Regression coverage for `r7c6a`:
//! - incoming FK validation maps `incoming.fk.col_li` onto child columns
//! - cross-schema `ref_schema` resolves the referenced table unambiguously
//! - self-referencing FK incoming checks reject orphaning deletes/updates
//! - `MATCH FULL`, `MATCH SIMPLE` and `MATCH PARTIAL` semantics

use std::{error, rc::Rc};

use anydb_base::TimeoutCeiling;
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, auth::try_auth_lookup};
use hio::MockRuntime;
use simple::{exec, try_exec};

use crate::{simple, support};

type TestResult = Result<(), Box<dyn error::Error>>;

async fn setup_session() -> Result<EmbedSqlSession<ScopedMemKvStore>, Box<dyn error::Error>> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
  let (org, db, role) = engine
    .seed("fk_org", "fk_db", "fk_user", TimeoutCeiling::default())
    .await?;
  let auth = try_auth_lookup(org, db, role)
    .expect("auth lookup requires non-zero tenant and role ids")
    .identity
    .clone();
  Ok(EmbedSqlSession::new(engine, auth))
}

#[test]
fn incoming_fk_maps_differently_named_and_partitioned_child_columns() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut sess = setup_session().await?;
    exec(
      &mut sess,
      "CREATE TABLE parent (id int8 PRIMARY KEY, label text);
       CREATE TABLE child (id int8 PRIMARY KEY, parent_id int8 REFERENCES parent(id));
       INSERT INTO parent VALUES (1, 'one'), (2, 'two');
       INSERT INTO child VALUES (1, 2);",
    )
    .await?;

    // Deleting unreferenced `parent.id = 1` must succeed even though `child.id = 1`.
    exec(&mut sess, "DELETE FROM parent WHERE id = 1;").await?;

    // Deleting or re-keying `parent.id = 2` must fail because `child.parent_id = 2`.
    let del_err = try_exec(&mut sess, "DELETE FROM parent WHERE id = 2;")
      .await
      .expect_err("referenced parent delete must fail with 23503");
    assert_eq!(del_err.sqlstate, "23503");

    let upd_err = try_exec(&mut sess, "UPDATE parent SET id = 20 WHERE id = 2;")
      .await
      .expect_err("referenced parent key update must fail with 23503");
    assert_eq!(upd_err.sqlstate, "23503");

    // Updating a non-key column keeps the referenced key intact.
    exec(
      &mut sess,
      "UPDATE parent SET label = 'two_v2' WHERE id = 2;",
    )
    .await?;
    let rows = exec(&mut sess, "SELECT id, label FROM parent ORDER BY id;").await?;
    assert_eq!(rows.row_li.len(), 1);
    assert_eq!(rows.row_li[0][0].as_deref(), Some(b"2".as_slice()));
    assert_eq!(rows.row_li[0][1].as_deref(), Some(b"two_v2".as_slice()));

    exec(&mut sess, "DELETE FROM child WHERE id = 1;").await?;
    exec(&mut sess, "DELETE FROM parent WHERE id = 2;").await?;

    // Composite reordered FK over a partitioned child table.
    exec(
      &mut sess,
      "CREATE TABLE p_comp (a int4, b int4, PRIMARY KEY (a, b));
       CREATE TABLE c_part (
         id int4 PRIMARY KEY,
         y int4,
         x int4,
         FOREIGN KEY (x, y) REFERENCES p_comp(a, b)
       ) PARTITION BY HASH (id);
       CREATE TABLE c_part_0 PARTITION OF c_part FOR VALUES WITH (MODULUS 4, REMAINDER 0);
       CREATE TABLE c_part_1 PARTITION OF c_part FOR VALUES WITH (MODULUS 4, REMAINDER 1);
       CREATE TABLE c_part_2 PARTITION OF c_part FOR VALUES WITH (MODULUS 4, REMAINDER 2);
       CREATE TABLE c_part_3 PARTITION OF c_part FOR VALUES WITH (MODULUS 4, REMAINDER 3);
       INSERT INTO p_comp VALUES (10, 20), (30, 40);
       INSERT INTO c_part VALUES (1, 20, 10);",
    )
    .await?;
    exec(&mut sess, "DELETE FROM p_comp WHERE a = 30 AND b = 40;").await?;
    let part_err = try_exec(&mut sess, "DELETE FROM p_comp WHERE a = 10 AND b = 20;")
      .await
      .expect_err("partitioned child row must block parent delete");
    assert_eq!(part_err.sqlstate, "23503");
    exec(&mut sess, "DELETE FROM c_part WHERE id = 1;").await?;
    exec(&mut sess, "DELETE FROM p_comp WHERE a = 10 AND b = 20;").await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn cross_schema_ref_schema_and_batch_insert_resolve_accurately() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut sess = setup_session().await?;
    exec(
      &mut sess,
      "CREATE SCHEMA s1;
       CREATE SCHEMA s2;
       CREATE TABLE s1.parent (id int8 PRIMARY KEY);
       CREATE TABLE s2.parent (id int8 PRIMARY KEY);
       INSERT INTO s1.parent VALUES (1);
       INSERT INTO s2.parent VALUES (2);
       CREATE TABLE s1.child (id int8 PRIMARY KEY, pid int8 REFERENCES s2.parent(id));",
    )
    .await?;

    // `1` only exists in `s1.parent`, never in `s2.parent`.
    let err_s1 = try_exec(&mut sess, "INSERT INTO s1.child VALUES (10, 1);")
      .await
      .expect_err("cross-schema FK must not match s1.parent when s2.parent is referenced");
    assert_eq!(err_s1.sqlstate, "23503");

    // Batch insert validates every row against `s2.parent`.
    let err_batch = try_exec(&mut sess, "INSERT INTO s1.child VALUES (10, 2), (11, 999);")
      .await
      .expect_err("batch insert with missing parent key must fail with 23503");
    assert_eq!(err_batch.sqlstate, "23503");

    exec(&mut sess, "INSERT INTO s1.child VALUES (10, 2);").await?;

    // Deleting `s1.parent` succeeds; deleting `s2.parent` fails with `23503`.
    exec(&mut sess, "DELETE FROM s1.parent WHERE id = 1;").await?;
    let err_del = try_exec(&mut sess, "DELETE FROM s2.parent WHERE id = 2;")
      .await
      .expect_err("referenced s2.parent row must reject delete");
    assert_eq!(err_del.sqlstate, "23503");

    exec(&mut sess, "DELETE FROM s1.child WHERE id = 10;").await?;
    exec(&mut sess, "DELETE FROM s2.parent WHERE id = 2;").await?;

    // Unqualified column list `REFERENCES tbl` resolves to `tbl`'s primary key.
    exec(
      &mut sess,
      "CREATE TABLE p_pk (id int8 PRIMARY KEY);
       INSERT INTO p_pk VALUES (1), (2);
       CREATE TABLE c_default_pk (id int8 PRIMARY KEY, pid int8 REFERENCES p_pk);
       INSERT INTO c_default_pk VALUES (1, 1), (2, 2);",
    )
    .await?;
    let err_pk = try_exec(&mut sess, "INSERT INTO c_default_pk VALUES (3, 9);")
      .await
      .expect_err("implicit PK target must reject missing parent");
    assert_eq!(err_pk.sqlstate, "23503");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn self_referencing_fk_enforces_delete_and_update() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut sess = setup_session().await?;
    exec(
      &mut sess,
      "CREATE TABLE emp (id int8 PRIMARY KEY, name text, mgr_id int8 REFERENCES emp(id));
       INSERT INTO emp VALUES (1, 'ceo', NULL), (2, 'vp', 1), (3, 'ic', 2);",
    )
    .await?;

    let del_root = try_exec(&mut sess, "DELETE FROM emp WHERE id = 1;")
      .await
      .expect_err("referenced manager cannot be deleted");
    assert_eq!(del_root.sqlstate, "23503");

    let upd_root = try_exec(&mut sess, "UPDATE emp SET id = 10 WHERE id = 1;")
      .await
      .expect_err("referenced manager key cannot be changed");
    assert_eq!(upd_root.sqlstate, "23503");

    // Non-key update on a referenced row is valid.
    exec(&mut sess, "UPDATE emp SET name = 'CEO' WHERE id = 1;").await?;

    // Leaf-to-root deletion succeeds.
    exec(&mut sess, "DELETE FROM emp WHERE id = 3;").await?;
    exec(&mut sess, "DELETE FROM emp WHERE id = 2;").await?;

    // A row referencing only itself can be deleted once no other row points to it.
    exec(&mut sess, "UPDATE emp SET mgr_id = 1 WHERE id = 1;").await?;
    exec(&mut sess, "DELETE FROM emp WHERE id = 1;").await?;

    // Re-seed self-ref + child: deleting `1` must still fail because `2` references `1`.
    exec(
      &mut sess,
      "INSERT INTO emp VALUES (1, 'ceo', NULL), (2, 'vp', 1);
       UPDATE emp SET mgr_id = 1 WHERE id = 1;",
    )
    .await?;
    let del_both = try_exec(&mut sess, "DELETE FROM emp WHERE id = 1;")
      .await
      .expect_err("sibling child referencing 1 must still block delete");
    assert_eq!(del_both.sqlstate, "23503");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn match_full_simple_and_partial_semantics() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut sess = setup_session().await?;
    exec(
      &mut sess,
      "CREATE TABLE p_comp (a int4, b int4, PRIMARY KEY (a, b));
       INSERT INTO p_comp VALUES (1, 2);
       CREATE TABLE c_full (
         id int4 PRIMARY KEY,
         a int4,
         b int4,
         FOREIGN KEY (a, b) REFERENCES p_comp(a, b) MATCH FULL
       );
       CREATE TABLE c_simple (
         id int4 PRIMARY KEY,
         a int4,
         b int4,
         FOREIGN KEY (a, b) REFERENCES p_comp(a, b) MATCH SIMPLE
       );",
    )
    .await?;

    // MATCH FULL allows all-NULL and all-non-NULL matching rows, rejects mixed NULL.
    exec(
      &mut sess,
      "INSERT INTO c_full VALUES (1, NULL, NULL), (2, 1, 2);",
    )
    .await?;
    for bad in [
      "INSERT INTO c_full VALUES (3, 1, NULL);",
      "INSERT INTO c_full VALUES (4, NULL, 2);",
      "INSERT INTO c_full VALUES (5, 1, 9);",
    ] {
      let err = try_exec(&mut sess, bad)
        .await
        .expect_err("MATCH FULL violation must return 23503");
      assert_eq!(err.sqlstate, "23503");
    }

    // MATCH SIMPLE allows mixed NULLs, rejects unmatched all-non-NULL.
    exec(
      &mut sess,
      "INSERT INTO c_simple VALUES (1, NULL, NULL), (2, 1, NULL), (3, NULL, 2), (4, 1, 2);",
    )
    .await?;
    let err_simple = try_exec(&mut sess, "INSERT INTO c_simple VALUES (5, 1, 9);")
      .await
      .expect_err("unmatched non-null MATCH SIMPLE must return 23503");
    assert_eq!(err_simple.sqlstate, "23503");

    // MATCH PARTIAL must fail loudly at DDL time with 0A000.
    for partial_ddl in [
      "CREATE TABLE p_single (a int4 PRIMARY KEY);",
      "CREATE TABLE c_partial_col (id int4 PRIMARY KEY, a int4 REFERENCES p_single(a) MATCH PARTIAL);",
      "CREATE TABLE c_partial_tbl (id int4 PRIMARY KEY, a int4, b int4, FOREIGN KEY (a, b) REFERENCES p_comp(a, b) MATCH PARTIAL);",
    ] {
      if partial_ddl.starts_with("CREATE TABLE p_single") {
        exec(&mut sess, partial_ddl).await?;
      } else {
        let err = try_exec(&mut sess, partial_ddl)
          .await
          .expect_err("MATCH PARTIAL must fail with 0A000");
        assert_eq!(err.sqlstate, "0A000");
      }
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
