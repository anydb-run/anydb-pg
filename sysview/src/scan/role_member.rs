//! `pg_auth_members` row synthesis.

use super::*;
use crate::source::PgRoleMeta;

/// Builds a role-name -> OID index for `O(R + M)` membership resolution.
pub(super) fn role_oid_map(role_li: &[PgRoleMeta]) -> HashMap<String, u32> {
  role_li
    .iter()
    .map(|role| (role.name.as_str().to_owned(), role.pg_oid))
    .collect()
}

/// Builds one `pg_auth_members` row using a prebuilt role-OID index.
pub(super) fn auth_member_row(
  oid_by_name: &HashMap<String, u32>,
  grant: &str,
  member: &str,
  want_oid: Option<u32>,
) -> Option<Row> {
  let &grant_oid = oid_by_name.get(grant)?;
  let &member_oid = oid_by_name.get(member)?;
  let oid = grant_oid.wrapping_mul(31).wrapping_add(member_oid);
  if want_oid.is_some_and(|want| want != oid) {
    return None;
  }
  Some(vec![
    datum::oid(oid),
    datum::oid(grant_oid),
    datum::oid(member_oid),
    datum::oid(10),
    datum::boolean(false),
    datum::boolean(true),
    datum::boolean(true),
  ])
}

/// Synthesizes `pg_auth_members` rows from the org membership graph.
pub(super) fn auth_member_row_li<S: MetaSource>(
  source: &S,
  ctx: &SysContext,
  scope_li: &[Scope],
  lookup: &Lookup,
) -> Vec<Row> {
  let mut row_li = Vec::new();
  for org in role_org_li(ctx, source, scope_li) {
    let pair_li = source.role_member_li(org);
    if pair_li.is_empty() {
      continue;
    }
    // Resolve every role name once so the membership graph stays O(R + M).
    let oid_by_name = role_oid_map(source.role_li(org));
    for (grant, member) in pair_li {
      if let Some(row) = auth_member_row(&oid_by_name, grant.as_str(), member.as_str(), lookup.oid)
      {
        row_li.push(row);
      }
    }
  }
  row_li
}
