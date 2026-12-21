//! Catalog wire roundtrip and trailing-byte rejection migrated from inline module.

use anydb_pg_engine::catalog_wire_for_test::{
  PAYLOAD_VER, Reader, expect_ver, put_bool, put_len, put_opt_str, put_str, put_u32, put_u64,
};

#[test]
fn catalog_wire_roundtrips_and_rejects_trailing_bytes() {
  let mut buf = Vec::new();
  put_bool(&mut buf, true);
  put_u32(&mut buf, 7);
  put_u64(&mut buf, 9);
  put_len(&mut buf, 2);
  put_str(&mut buf, "abc");
  put_opt_str(&mut buf, Some("x"));
  put_opt_str(&mut buf, None);

  let mut payload = vec![PAYLOAD_VER];
  payload.extend_from_slice(&buf);
  let mut r = Reader::new(&payload);
  expect_ver(&mut r).expect("version");
  assert!(r.bool().expect("bool"));
  assert_eq!(r.u32().expect("u32"), 7);
  assert_eq!(r.u64().expect("u64"), 9);
  assert_eq!(r.bounded_len(1).expect("len"), 2);
  assert_eq!(r.string().expect("string"), "abc");
  assert_eq!(r.opt_hip().expect("opt hip").as_deref(), Some("x"));
  assert!(r.opt_hip().expect("opt hip").is_none());
  r.finish().expect("finish");

  let trailing = [PAYLOAD_VER, 0];
  let mut r = Reader::new(&trailing);
  expect_ver(&mut r).expect("version");
  assert!(r.finish().is_err());
}
