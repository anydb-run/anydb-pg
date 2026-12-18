//! Small engine helpers shared by the construction and lookup modules.

use super::*;

pub(crate) fn overload_match_score(actual_li: &[SqlType], target_li: &[SqlType]) -> Option<u32> {
  let mut score = 0_u32;
  for (&actual, &target) in actual_li.iter().zip(target_li) {
    if actual == target {
      continue;
    }
    if actual == SqlType::Unknown {
      score = score.saturating_add(2);
    } else if matches!(
      target,
      SqlType::Any | SqlType::AnyArray | SqlType::AnyElement | SqlType::AnyNonArray
    ) {
      score = score.saturating_add(4);
    } else if can_cast(actual, target, CastContext::Implicit) {
      let step = if actual.is_integer() && target.is_integer() {
        6
      } else if actual.is_numeric() && target.is_numeric() {
        8
      } else {
        12
      };
      score = score.saturating_add(step);
    } else {
      return None;
    }
  }
  Some(score)
}

/// Maximum byte length of one PostgreSQL identifier (`NAMEDATALEN - 1`).
pub const PG_MAX_IDENT_LEN: usize = 63;

/// Normalizes one PostgreSQL database name to its canonical storage slice.
///
/// Unquoted SQL identifiers are already lowercased by `anydb_pg_parser`, while
/// quoted identifiers keep their declared case. Engine-level normalization
/// therefore preserves case and truncates to `NAMEDATALEN - 1` bytes on a
/// valid UTF-8 boundary.
#[inline]
#[must_use]
pub fn normalize_db_name(name: &str) -> &str {
  let raw = name.as_bytes();
  if raw.len() <= PG_MAX_IDENT_LEN {
    return name;
  }
  let mut end = PG_MAX_IDENT_LEN;
  while end > 0 && !name.is_char_boundary(end) {
    end -= 1;
  }
  &name[..end]
}

/// Derives a stable non-zero identifier from a namespace and a name.
#[inline]
pub fn seed_id(namespace: &str, name: &str) -> u64 {
  let mut raw = Vec::with_capacity(namespace.len() + name.len() + 1);
  raw.extend_from_slice(namespace.as_bytes());
  raw.push(b'@');
  raw.extend_from_slice(name.as_bytes());
  // Keep seeded IDs within positive signed 64-bit bounds so index/table encoding never overflows.
  (hash64(&raw) & 0x7fff_ffff_ffff_ffff).max(1)
}

/// Derives a stable user OID from a name.
#[inline]
pub(crate) fn seed_oid(name: &str) -> u32 {
  FIRST_USER_OID.saturating_add((hash64(name.as_bytes()) & 0x3fff_ffff) as u32)
}
