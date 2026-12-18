//! Fixed big-endian startup and cancel-request wire bytes.

use anydb_pg_proto::{CANCEL_REQUEST_CODE, FeStartupPacket};

#[test]
fn cancel_request_matches_the_big_endian_wire_layout() {
  let secret = (-7_i32).to_be_bytes();
  let packet = FeStartupPacket::CancelRequest {
    process_id: 99,
    secret: &secret,
  };
  let want = [
    &16_u32.to_be_bytes()[..],
    &CANCEL_REQUEST_CODE.to_be_bytes(),
    &99_i32.to_be_bytes(),
    &secret,
  ]
  .concat();
  let mut out = Vec::new();
  packet.encode(&mut out).expect("cancel encodes");
  assert_eq!(out, want);
  assert_eq!(
    FeStartupPacket::parse_one(&want).expect("cancel parses"),
    packet
  );
}
