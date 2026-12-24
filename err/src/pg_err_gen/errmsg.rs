//! Reverse message-template catalogue and its lookup.
//!
//! The tables are split into `include!` shards so every source file stays
//! below 800 lines. The shards are searched through one virtual index, so the
//! original ordering and bucket ranges remain valid.

/// One message template with precomputed literal metadata.
#[cfg(feature = "errmsg-lookup")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PgErrmsgRule {
  template: &'static str,
  prefix: &'static str,
  suffix: &'static str,
  literal_len: u16,
  placeholder_cnt: u8,
  sqlstate: &'static str,
  pg19: bool,
}

#[cfg(feature = "errmsg-lookup")]
include!("errmsg_exact_a.rs");
#[cfg(feature = "errmsg-lookup")]
include!("errmsg_exact_b.rs");
#[cfg(feature = "errmsg-lookup")]
include!("errmsg_exact_c.rs");
#[cfg(feature = "errmsg-lookup")]
include!("errmsg_tpl_a.rs");
#[cfg(feature = "errmsg-lookup")]
include!("errmsg_tpl_b.rs");
#[cfg(feature = "errmsg-lookup")]
include!("errmsg_tpl_c.rs");

/// Exact messages (no placeholder), split into sorted shards.
#[cfg(feature = "errmsg-lookup")]
const PG_ERRMSG_EXACT_SHARD_LI: &[&[(&str, &str)]] = &[EXACT_A, EXACT_B, EXACT_C];

/// Placeholder rules grouped by the first byte of their prefix.
#[cfg(feature = "errmsg-lookup")]
const PG_ERRMSG_TPL_SHARD_LI: &[&[PgErrmsgRule]] = &[TPL_A, TPL_B, TPL_C];

// Placeholder rule bucket ranges as virtual indices into the shard sequence.
#[cfg(feature = "errmsg-lookup")]
include!("errmsg_bucket.rs");

/// Total template entries across the shards.
#[cfg(feature = "errmsg-lookup")]
const TPL_ENTRY_CNT: usize = TPL_A.len() + TPL_B.len() + TPL_C.len();

/// The bucket index must cover every first byte.
#[cfg(feature = "errmsg-lookup")]
const _: [(); 256] = [(); PG_ERRMSG_BUCKET_RANGE_LI.len()];

/// The unscoped bucket range must end at the last template entry.
#[cfg(feature = "errmsg-lookup")]
const _: [(); 1] = [(); (PG_ERRMSG_ANY_RANGE.1 == TPL_ENTRY_CNT) as usize];

/// Resolves a primary error message to its SQLSTATE.
///
/// Exact messages use a binary search; placeholder templates are bucketed by
/// prefix and scanned longest-literal first.
#[must_use]
pub fn lookup_errmsg_sqlstate(msg: &str) -> Option<&'static str> {
  #[cfg(feature = "errmsg-lookup")]
  {
    if let Some(sqlstate) = exact_lookup(msg) {
      return Some(sqlstate);
    }
    let first = usize::from(msg.as_bytes().first().copied().unwrap_or(0));
    let (start, end) = PG_ERRMSG_BUCKET_RANGE_LI[first];
    let mut best = None;
    scan_rule_range(start, end, msg, &mut best);
    let (any_start, any_end) = PG_ERRMSG_ANY_RANGE;
    scan_rule_range(any_start, any_end, msg, &mut best);
    best.map(|(sqlstate, ..)| sqlstate)
  }
  #[cfg(not(feature = "errmsg-lookup"))]
  {
    let _ = msg;
    None
  }
}

/// Searches every exact-message shard.
#[cfg(feature = "errmsg-lookup")]
fn exact_lookup(msg: &str) -> Option<&'static str> {
  PG_ERRMSG_EXACT_SHARD_LI.iter().find_map(|shard| {
    shard
      .binary_search_by(|(template, _)| (*template).cmp(msg))
      .ok()
      .map(|index| shard[index].1)
  })
}

/// Scans one virtual `[start, end)` range across the template shards.
#[cfg(feature = "errmsg-lookup")]
fn scan_rule_range(
  start: usize,
  end: usize,
  msg: &str,
  best: &mut Option<(&'static str, u16, bool)>,
) {
  let mut base = 0;
  for shard in PG_ERRMSG_TPL_SHARD_LI {
    if end <= base {
      break;
    }
    let lo = start.saturating_sub(base);
    let hi = (end - base).min(shard.len());
    if lo < hi {
      scan_rule_li(&shard[lo..hi], msg, best);
    }
    base += shard.len();
  }
}

#[cfg(feature = "errmsg-lookup")]
fn scan_rule_li(rule_li: &[PgErrmsgRule], msg: &str, best: &mut Option<(&'static str, u16, bool)>) {
  for rule in rule_li {
    if (*best).is_some_and(|(_, best_len, _)| rule.literal_len < best_len) {
      break;
    }
    if usize::from(rule.literal_len) > msg.len() {
      continue;
    }
    if !msg.starts_with(rule.prefix) || !msg.ends_with(rule.suffix) {
      continue;
    }
    if !template_match(rule.template, msg) {
      continue;
    }
    let key = (rule.literal_len, rule.pg19);
    match *best {
      Some((_, best_len, best_pg)) if (best_len, best_pg) >= key => {}
      _ => *best = Some((rule.sqlstate, rule.literal_len, rule.pg19)),
    }
  }
}

/// Matches an error message against literal segments separated by `{}`.
#[cfg(feature = "errmsg-lookup")]
#[must_use]
fn template_match(template: &str, msg: &str) -> bool {
  let mut segment_li = template.split("{}").peekable();
  let Some(first) = segment_li.next() else {
    return false;
  };
  if segment_li.peek().is_none() {
    return msg == first;
  }
  if !msg.starts_with(first) {
    return false;
  }
  let mut body = &msg[first.len()..];
  while let Some(segment) = segment_li.next() {
    if segment_li.peek().is_none() {
      return body.ends_with(segment);
    }
    let Some(at) = body.find(segment) else {
      return false;
    };
    body = &body[at + segment.len()..];
  }
  false
}
