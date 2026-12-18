//! Single-column primary-key bound derivation.

use super::{
  prelude::*,
  range::{CompositeBound, prefix_next},
  *,
};

pub(super) fn extract_single_pk_bound(
  meta: &TableMeta,
  pk_col: ColId,
  pred_ctx: &ScanPredContext,
) -> CompositeBound {
  let Some(pk_meta) = meta.column(pk_col) else {
    return CompositeBound {
      eq_prefix_len: 0,
      has_range: false,
      every_bound_exact: false,
      upper_only_nullable: false,
      start: None,
      stop: None,
      range_li: Vec::new(),
    };
  };
  let is_int_pk = matches!(
    pk_meta.pg_type,
    SqlType::Int2 | SqlType::Int4 | SqlType::Int8
  );
  let is_text_pk = matches!(
    pk_meta.pg_type,
    SqlType::Text | SqlType::Varchar | SqlType::Char
  );
  let mut start: Option<Vec<u8>> = None;
  let mut stop: Option<Vec<u8>> = None;
  let mut every_bound_exact = true;
  let mut has_range = false;
  let mut eq_prefix_len = 0usize;

  if let Some((_, val)) = pred_ctx.eq_li.iter().find(|(c, _)| *c == pk_col) {
    match anydb_exec::pk_handle_of_value(val, pk_meta.pg_type) {
      Ok(handle) => {
        let h = handle.encode_handle();
        let mut s = h.clone();
        s.push(0);
        eq_prefix_len = 1;
        start = Some(h);
        stop = Some(s);
      }
      // A constant that cannot become a lossless handle must not narrow the
      // scan; the residual Filter evaluates it and reports any type error.
      Err(_) => every_bound_exact = false,
    }
  }
  for (cid, op, val) in &pred_ctx.range_li {
    if *cid != pk_col {
      continue;
    }
    if is_int_pk && let Some(num) = datum_to_i64(val) {
      // Only an actually emitted bound counts as a range: an overflowing
      // `>` / `<=` produces nothing, so it must not block the `IN` list or the
      // secondary-index choice.
      match op {
        BinaryOp::Ge => {
          let bound = Handle::Int(num).encode_handle();
          if start.as_ref().is_none_or(|prev| bound > *prev) {
            start = Some(bound);
          }
          has_range = true;
        }
        BinaryOp::Gt => {
          if let Some(next) = num.checked_add(1) {
            let bound = Handle::Int(next).encode_handle();
            if start.as_ref().is_none_or(|prev| bound > *prev) {
              start = Some(bound);
            }
            has_range = true;
          } else {
            every_bound_exact = false;
          }
        }
        BinaryOp::Lt => {
          let bound = Handle::Int(num).encode_handle();
          if stop.as_ref().is_none_or(|prev| bound < *prev) {
            stop = Some(bound);
          }
          has_range = true;
        }
        BinaryOp::Le => {
          if let Some(next) = num.checked_add(1) {
            let bound = Handle::Int(next).encode_handle();
            if stop.as_ref().is_none_or(|prev| bound < *prev) {
              stop = Some(bound);
            }
            has_range = true;
          } else {
            every_bound_exact = false;
          }
        }
        _ => every_bound_exact = false,
      }
      continue;
    }
    if is_text_pk {
      // Text primary keys are memcomparable CommonHandle keys, so inclusive
      // bounds use the encoded handle directly and strict bounds advance to
      // the next key in key order. A value that cannot be encoded or advanced
      // leaves the scan open and keeps the residual Filter authoritative.
      let Ok(handle) = anydb_exec::pk_handle_of_value(val, pk_meta.pg_type) else {
        every_bound_exact = false;
        continue;
      };
      let bound = handle.encode_handle();
      let (is_start, bound) = match op {
        BinaryOp::Ge => (true, bound),
        BinaryOp::Gt => match prefix_next(&bound) {
          Some(next) => (true, next),
          None => {
            every_bound_exact = false;
            continue;
          }
        },
        BinaryOp::Lt => (false, bound),
        BinaryOp::Le => match prefix_next(&bound) {
          Some(next) => (false, next),
          None => {
            every_bound_exact = false;
            continue;
          }
        },
        _ => {
          every_bound_exact = false;
          continue;
        }
      };
      if is_start {
        if start.as_ref().is_none_or(|prev| bound > *prev) {
          start = Some(bound);
        }
      } else if stop.as_ref().is_none_or(|prev| bound < *prev) {
        stop = Some(bound);
      }
      has_range = true;
      continue;
    }
    every_bound_exact = false;
  }
  let mut range_li: TableRangeLi = Vec::new();
  if eq_prefix_len == 0
    && !has_range
    && let Some((_, val_li)) = pred_ctx.in_eq_li.iter().find(|(c, _)| *c == pk_col)
  {
    for val in val_li {
      let Ok(handle) = anydb_exec::pk_handle_of_value(val, pk_meta.pg_type) else {
        // One unencodable IN value invalidates the whole equality list, so the
        // scan stays unbounded and the residual Filter keeps the semantics.
        range_li.clear();
        every_bound_exact = false;
        break;
      };
      let h = handle.encode_handle();
      let mut s = h.clone();
      s.push(0);
      range_li.push((Some(h), Some(s)));
    }
    range_li.sort();
    range_li.dedup();
    has_range = !range_li.is_empty();
  }
  CompositeBound {
    eq_prefix_len,
    has_range,
    every_bound_exact,
    upper_only_nullable: false,
    start,
    stop,
    range_li,
  }
}
