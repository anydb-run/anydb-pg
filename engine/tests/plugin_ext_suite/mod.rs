//! Native C-ABI extension fixture cases.

#![cfg(feature = "pg_abi")]

use anydb_base::SqlType;

use super::*;
use crate::support;

#[cfg(feature = "pg_abi")]
struct TempExtDir {
  path: PathBuf,
}

#[cfg(feature = "pg_abi")]
impl TempExtDir {
  fn create() -> Self {
    let nanos = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map_or(0, |d| d.as_nanos());
    let path = temp_dir().join(format!("anydb_ext_fixture_{}_{}", process_id(), nanos));
    create_dir_all(&path).expect("create temp extension dir");
    Self { path }
  }
}

#[cfg(feature = "pg_abi")]
impl Drop for TempExtDir {
  fn drop(&mut self) {
    let _ = remove_dir_all(&self.path);
  }
}

#[cfg(feature = "pg_abi")]
#[test]
fn native_c_abi_extension_e2e() -> TestResult {
  let Some(so_path) = PgAbiHost::fixture_so_path() else {
    return Err("the C ABI fixture was not compiled by plugin/pg_abi/build.rs".into());
  };
  let so_path = so_path.to_str().ok_or("fixture path is not valid UTF-8")?;
  let ext_dir = TempExtDir::create();
  write(
    ext_dir.path.join("c_demo.control"),
    format!(
      "comment = 'Native C ABI fixture'\ndefault_version = '1.0'\nmodule_pathname = '{so_path}'\nrelocatable = true\n"
    ),
  )?;
  write(
    ext_dir.path.join("c_demo--1.0.sql"),
    "
CREATE FUNCTION add_mul(int4, int4) RETURNS int4 AS 'MODULE_PATHNAME', 'add_mul' LANGUAGE C STRICT;
CREATE FUNCTION fmt_greeting(text) RETURNS text AS 'MODULE_PATHNAME', 'fmt_greeting' LANGUAGE C STRICT;
CREATE FUNCTION sum_int4_array(int4[]) RETURNS int4 AS 'MODULE_PATHNAME', 'sum_int4_array' LANGUAGE C STRICT;
CREATE FUNCTION make_int4_array(int4) RETURNS int4[] AS 'MODULE_PATHNAME', 'make_int4_array' LANGUAGE C STRICT;
CREATE FUNCTION fail_with_code(text) RETURNS int4 AS 'MODULE_PATHNAME', 'fail_with_code' LANGUAGE C STRICT;
CREATE FUNCTION gen_squares(int4) RETURNS SETOF int4 AS 'MODULE_PATHNAME', 'gen_squares' LANGUAGE C STRICT;
CREATE FUNCTION spi_eval_int(text) RETURNS int4 AS 'MODULE_PATHNAME', 'spi_eval_int' LANGUAGE C STRICT;
",
  )?;

  let upstream = if UPSTREAM_EXT_BUILD {
    Some(
      PgAbiHost::upstream_ext_dir()
        .expect("upstream contrib build advertised but no artifact directory was found"),
    )
  } else {
    None
  };
  let fixture_dir = Path::new(so_path)
    .parent()
    .ok_or("fixture path has no parent directory")?;
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut builder = AnyDbBuilder::new(AnyDbConfig::default())
      .with_native_dir(&ext_dir.path)
      .with_native_dir(fixture_dir);
    if let Some(dir) = &upstream {
      builder = builder.with_native_dir(dir).with_native_dir(dir.join("share"));
    }
    let instance = support::BuildMock::build_mock(builder).await?;
    let mut session = instance.session()?;

    // Direct CREATE FUNCTION ... LANGUAGE C
    sql(
      session
        .execute(&format!(
          "CREATE FUNCTION direct_add_mul(int4, int4) RETURNS int4 AS '{so_path}', 'add_mul' LANGUAGE C STRICT"
        ))
        .await,
    )?;
    let direct = sql(session.execute("SELECT direct_add_mul(3, 4)").await)?;
    assert_eq!(cell_text(&direct, 0, 0), "70");

    // Full .control + --1.0.sql extension install
    sql(session.execute("CREATE EXTENSION c_demo").await)?;
    let exts = sql(
      session
        .execute("SELECT extname, extversion FROM pg_extension WHERE extname = 'c_demo'")
        .await,
    )?;
    assert_eq!(exts.row_li.len(), 1);
    assert_eq!(cell_text(&exts, 0, 1), "1.0");

    assert_eq!(
      cell_text(&sql(session.execute("SELECT add_mul(5, 6)").await)?, 0, 0),
      "110"
    );

    sql(
      session
        .execute("SET c_ext_fixture.multiplier = '3'")
        .await,
    )?;
    assert_eq!(
      cell_text(
        &sql(session.execute("SHOW c_ext_fixture.multiplier").await)?,
        0,
        0
      ),
      "3"
    );
    assert_eq!(
      cell_text(&sql(session.execute("SELECT add_mul(5, 6)").await)?, 0, 0),
      "33"
    );

    assert_eq!(
      cell_text(
        &sql(session.execute("SELECT fmt_greeting('TiKV')").await)?,
        0,
        0
      ),
      "hello, TiKV (mult=3)!"
    );

    assert_eq!(
      cell_text(
        &sql(session.execute("SELECT sum_int4_array(ARRAY[1, 2, 3, 4])").await)?,
        0,
        0
      ),
      "10"
    );
    assert_eq!(
      cell_text(&sql(session.execute("SELECT make_int4_array(3)").await)?, 0, 0),
      "{10,20,30}"
    );

    let err = session
      .execute("SELECT fail_with_code('boom')")
      .await
      .expect_err("expected ereport error");
    assert_eq!(err.sqlstate, "22023");
    assert!(err.message.contains("bad fixture input: boom"));

    let srf = sql(session.execute("SELECT * FROM gen_squares(4)").await)?;
    let sq: Vec<String> = (0..srf.row_li.len())
      .map(|i| cell_text(&srf, i, 0))
      .collect();
    assert_eq!(sq, vec!["1", "4", "9", "16"]);

    sql(
      session
        .execute("CREATE TABLE items (id int4 PRIMARY KEY, name text)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO items VALUES (1, 'a'), (2, 'b'), (3, 'c')")
        .await,
    )?;
    let spi = sql(
      session
        .execute("SELECT spi_eval_int('SELECT count(*) FROM items')")
        .await,
    )?;
    assert_eq!(cell_text(&spi, 0, 0), "3");

    // Real CREATE EXTENSION for the compiled upstream PostgreSQL 19 modules. The embedded
    // DDL executor does not model `ALTER TYPE ... SET (...)` yet, so ltree installs its
    // base 1.1 script; the C module, type registration and function loading are identical.
    if upstream.is_some() {
      for stmt in [
        "CREATE EXTENSION ltree VERSION '1.1'",
        "CREATE EXTENSION isn",
        "CREATE EXTENSION citext",
        "CREATE EXTENSION \"uuid-ossp\"",
      ] {
        sql(session.execute(stmt).await)?;
      }
      let exts = sql(
        session
          .execute(
            "SELECT extname, extversion FROM pg_extension WHERE extname IN ('ltree', 'isn', 'citext', 'uuid-ossp') ORDER BY extname",
          )
          .await,
      )?;
      assert_eq!(exts.row_li.len(), 4);
      assert_eq!(cell_text(&exts, 0, 0), "citext");
      assert_eq!(cell_text(&exts, 1, 0), "isn");
      assert_eq!(cell_text(&exts, 2, 0), "ltree");
      assert_eq!(cell_text(&exts, 2, 1), "1.1");
      assert_eq!(cell_text(&exts, 3, 0), "uuid-ossp");

      // `ddl.rs` registers script-declared extension types; verify both the varlena
      // (ltree) and int8-like (ean13) mappings survived the install.
      {
        let reg = instance.engine().plugin_reg().borrow();
        assert_eq!(
          reg.resolve_type("ltree").map(|ty| ty.base_ty),
          Some(SqlType::Text)
        );
        assert_eq!(
          reg.resolve_type("ean13").map(|ty| ty.base_ty),
          Some(SqlType::Int8)
        );
      }
    }

    Ok(())
  })
}
