//! Unit tests for `SessionHandle::execute_params` column names and type OIDs.

use core::fmt::Debug;
use std::{error::Error, rc::Rc};

use anydb_base::{OidMap, SqlType, TimeoutCeiling};
use anydb_pg_engine::{AnyDbConfig, BindParam, SessionHandle, auth::try_auth_lookup};
use hio::MockRuntime;

#[path = "support/mod.rs"]
mod support;

type TestResult = Result<(), Box<dyn Error>>;

fn to_err<E: Debug>(err: E) -> Box<dyn Error> {
  format!("{err:?}").into()
}

#[test]
fn execute_params_preserves_projection_names_and_oids() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg)?);
    let (org, db, role) = engine
      .seed("param_org", "param_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org, db, role).map_err(to_err)?.identity;
    let mut sess = SessionHandle::new(engine, auth, false);

    sess
      .execute("CREATE TABLE typed_vals (id int8, label text, ratio float8)")
      .await
      .map_err(to_err)?;

    let ins = sess
      .execute_params(
        "INSERT INTO typed_vals (id, label, ratio) VALUES ($1, $2, $3)",
        &[
          BindParam {
            oid: OidMap::oid(SqlType::Int8),
            binary: false,
            val: Some(b"42"),
          },
          BindParam {
            oid: OidMap::oid(SqlType::Text),
            binary: false,
            val: Some(b"42"),
          },
          BindParam {
            oid: OidMap::oid(SqlType::Float8),
            binary: false,
            val: Some(b"1.5"),
          },
        ],
      )
      .await
      .map_err(to_err)?;
    assert!(ins.col_li.is_empty());
    assert!(ins.col_oid_li.is_empty());

    let selected = sess
      .execute_params(
        "SELECT id, label, ratio, '1.5'::text AS literal_ratio FROM typed_vals WHERE id = $1",
        &[BindParam {
          oid: OidMap::oid(SqlType::Int8),
          binary: false,
          val: Some(b"42"),
        }],
      )
      .await
      .map_err(to_err)?;
    assert_eq!(
      selected.col_li,
      vec!["id", "label", "ratio", "literal_ratio"]
    );
    assert_eq!(
      selected.col_oid_li,
      vec![
        OidMap::oid(SqlType::Int8),
        OidMap::oid(SqlType::Text),
        OidMap::oid(SqlType::Float8),
        OidMap::oid(SqlType::Text),
      ]
    );
    assert_eq!(
      selected.row_li,
      vec![vec![
        Some(b"42".to_vec()),
        Some(b"42".to_vec()),
        Some(b"1.5".to_vec()),
        Some(b"1.5".to_vec()),
      ]]
    );

    let empty = sess
      .execute_params(
        "SELECT id, label FROM typed_vals WHERE id = $1",
        &[BindParam {
          oid: OidMap::oid(SqlType::Int8),
          binary: false,
          val: Some(b"999"),
        }],
      )
      .await
      .map_err(to_err)?;
    assert_eq!(empty.col_li, vec!["id", "label"]);
    assert_eq!(
      empty.col_oid_li,
      vec![OidMap::oid(SqlType::Int8), OidMap::oid(SqlType::Text)]
    );
    assert!(empty.row_li.is_empty());
    Ok::<(), Box<dyn Error>>(())
  }))
}
