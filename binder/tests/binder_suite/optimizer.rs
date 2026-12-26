//! Range normalization optimization.

use anydb_base::KeyRange;
use anydb_plan::opt::normalize;

#[test]
fn range_normalization_merges_overlapping_intervals() {
  let range_li = normalize(vec![
    KeyRange::new(b"a", b"c"),
    KeyRange::new(b"b", b"d"),
    KeyRange::new(b"x", b"z"),
  ]);
  assert_eq!(range_li.len(), 2);
}
