//! `pg_auth_members` row synthesis.

use super::*;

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
    let role_li = source.role_li(org);
    let oid_by_name: HashMap<&str, u32> = role_li
      .iter()
      .map(|role| (role.name.as_str(), role.pg_oid))
      .collect();
    for (grant, member) in pair_li {
      let Some(&grant_oid) = oid_by_name.get(grant.as_str()) else {
        continue;
      };
      let Some(&member_oid) = oid_by_name.get(member.as_str()) else {
        continue;
      };
      let oid = grant_oid.wrapping_mul(31).wrapping_add(member_oid);
      if lookup.oid.is_some_and(|want| want != oid) {
        continue;
      }
      row_li.push(vec![
        datum::oid(oid),
        datum::oid(grant_oid),
        datum::oid(member_oid),
        datum::oid(10),
        datum::boolean(false),
        datum::boolean(true),
        datum::boolean(true),
      ]);
    }
  }
  row_li
}
