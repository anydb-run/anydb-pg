//! `pg_catalog` object identifier projection of tier-2 routines.
//!
//! Resolution parses one PL function body once per core and memoizes the
//! resulting return type OID, so a `pg_proc` snapshot never re-parses routine
//! sources on every query.

use core::mem::size_of;

use ihash::hash64;
use wsieve::WSieve;

use super::*;

/// Cache entry cap of the return-type memo.
const RET_OID_CAP: usize = 1_024;
/// Byte budget of the return-type memo (512 KiB).
const RET_OID_BYTE_CAP: usize = 512 * 1024;

/// One memoized `prorettype` resolution of a PL function body.
pub(crate) struct RetOidEntry {
  /// Body text that produced the OID (collision guard for the digest).
  pub(crate) src: String,
  /// Resolved `pg_proc.prorettype`.
  pub(crate) oid: u32,
}

/// Tag of one return shape; part of the memo key.
const fn ret_tag(ret: RetKind) -> u8 {
  match ret {
    RetKind::Void => 0,
    RetKind::Trigger => 1,
    RetKind::Record => 2,
    RetKind::Table => 3,
    RetKind::Scalar => 4,
    RetKind::SetOfScalar => 5,
  }
}

/// `pg_proc.prorettype` of one PL function body, memoized on the core.
pub(crate) fn pl_ret_oid_cached<B: KvStore + Clone + 'static>(
  tier2: &Tier2State<B>,
  src: &str,
  ret: RetKind,
) -> u32 {
  let key = (hash64(src.as_bytes()), ret_tag(ret));
  {
    let mut map = tier2.ret_oid_map.borrow_mut();
    if let Some(cache) = map.as_mut()
      && let Some(entry) = cache.get(&key)
      && entry.src == src
    {
      return entry.oid;
    }
  }
  let oid = pl_return_oid(src, ret);
  let weight = size_of::<(u64, u8)>()
    .saturating_add(size_of::<RetOidEntry>())
    .saturating_add(src.len());
  let mut map = tier2.ret_oid_map.borrow_mut();
  let cache = match map.as_mut() {
    Some(cache) => cache,
    None => {
      let Ok(created) = WSieve::try_new(RET_OID_CAP, RET_OID_BYTE_CAP) else {
        return oid;
      };
      map.insert(created)
    }
  };
  if weight > cache.max_weight() {
    cache.remove(&key);
    return oid;
  }
  let _ = cache.insert_on_evict(
    key,
    RetOidEntry {
      src: String::from(src),
      oid,
    },
    weight,
    |_, _, _| {},
  );
  oid
}

/// `pg_proc.prorettype` of one PL function return shape.
///
/// Catalog types (enums, domains) are absent from the static map but backed by
/// text, matching the `tier2/sql_routine` signature rule.
pub(crate) fn pl_return_oid(src: &str, ret: RetKind) -> u32 {
  match ret {
    RetKind::Void => OidMap::oid(SqlType::Void).0,
    RetKind::Trigger => 2_279,
    RetKind::Record | RetKind::Table => 2_249,
    RetKind::Scalar | RetKind::SetOfScalar => {
      if let Ok(parsed) = parse_pg(src)
        && let Some(&stmt_id) = parsed.stmt_li.first()
        && let Stmt::Create(create) = parsed.stmt(stmt_id)
        && let CreateObject::Function(def) = &create.object
        && let Some(ret_id) = def.return_type
        && let Node::Type(tn) = parsed.arena.node(ret_id)
      {
        let base = tn.builtin.unwrap_or_else(|| {
          resolve_exact_type_and_elem(tn.span.slice(src)).map_or(SqlType::Text, |(ty, _)| ty)
        });
        let elem = (tn.array_dim > 0).then_some(base);
        let ty = if tn.array_dim > 0 {
          SqlType::AnyArray
        } else {
          base
        };
        return type_pg_oid(ty, elem);
      }
      OidMap::oid(SqlType::Text).0
    }
  }
}
