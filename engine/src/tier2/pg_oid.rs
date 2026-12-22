//! `pg_catalog` object identifier projection of tier-2 routines.
//!
//! Resolution parses one PL function body once per core and memoizes the
//! resulting return type OID, so a `pg_proc` snapshot never re-parses routine
//! sources on every query.

use ihash::hash64;

use super::*;

/// Cache entry cap of the return-type memo.
const RET_OID_CAP: usize = 1_024;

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
    let map = tier2.ret_oid_map.borrow();
    if let Some(entry) = map.get(&key)
      && entry.src == src
    {
      return entry.oid;
    }
  }
  let oid = pl_return_oid(src, ret);
  let mut map = tier2.ret_oid_map.borrow_mut();
  if map.len() >= RET_OID_CAP {
    map.clear();
  }
  map.insert(
    key,
    RetOidEntry {
      src: String::from(src),
      oid,
    },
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
