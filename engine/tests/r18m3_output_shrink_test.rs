use core::mem::size_of;

use anydb_pg_engine::sql::{
  OUTPUT_HIGH_WATER_BYTES, shrink_flat_buf, shrink_flat_span_li, shrink_out_row_li,
};

#[test]
fn output_flat_buf_shrinks_above_high_water_mark() {
  assert_eq!(OUTPUT_HIGH_WATER_BYTES, 64 * 1024);

  let mut buf = Vec::with_capacity(512 * 1024);
  buf.resize(256 * 1024, b'x');
  assert!(buf.capacity() > OUTPUT_HIGH_WATER_BYTES);

  shrink_flat_buf(&mut buf);
  assert!(buf.is_empty());
  assert!(
    buf.capacity() <= OUTPUT_HIGH_WATER_BYTES,
    "expected capacity <= 64 KiB, got {}",
    buf.capacity()
  );

  // Buffers below the threshold retain their capacity without reallocating.
  let mut small = Vec::with_capacity(16 * 1024);
  small.resize(1_024, b'y');
  let cap_before = small.capacity();
  shrink_flat_buf(&mut small);
  assert!(small.is_empty());
  assert_eq!(small.capacity(), cap_before);
}

#[test]
fn output_span_and_legacy_row_buffers_shrink_above_high_water_mark() {
  let max_span_cap = OUTPUT_HIGH_WATER_BYTES / size_of::<(u32, u32)>();
  let mut span_li = Vec::with_capacity(max_span_cap * 8);
  span_li.resize(max_span_cap * 4, (0u32, 1u32));
  shrink_flat_span_li(&mut span_li);
  assert!(span_li.is_empty());
  assert!(span_li.capacity() <= max_span_cap);

  let mut row_li: Vec<Vec<Option<Vec<u8>>>> = Vec::with_capacity(2_048);
  row_li.resize_with(1_024, Vec::new);
  shrink_out_row_li(&mut row_li);
  assert!(row_li.is_empty());
  assert!(row_li.capacity() <= 256);
}
