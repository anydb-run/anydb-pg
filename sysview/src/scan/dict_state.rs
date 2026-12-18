//! Dictionary relations that synthesize extra rows beyond the static table.

use super::{
  DictKind, DictRowList, Lookup, MetaSource, Row, Scope, State, SysContext, enum_type_row,
  enum_type_row_li, proc_row, routine_row, static_type_row_li, type_row,
};
use crate::dict::{PROC_LI, dict_row_li};

/// Builds the row state of `pg_type` and `pg_proc`, which append derived rows
/// to their static dictionaries.
///
/// A point lookup locates every matching entry by its OID before any row is
/// built, so a single-OID probe never materializes the full relation.
pub(super) fn dict_state<S: MetaSource>(
  source: &S,
  ctx: &SysContext,
  scope_li: &[Scope],
  lookup: &Lookup,
  kind: DictKind,
) -> Option<State> {
  let target = lookup.oid;
  let row_li: Vec<Row> = match kind {
    DictKind::Type => {
      let mut row_li = static_type_row_li_matching(target);
      row_li.extend(enum_type_row_li_matching(source, scope_li, target));
      row_li.extend(super::composite_row::composite_type_row_li(
        source, ctx, scope_li, target,
      ));
      row_li
    }
    DictKind::Proc => {
      let mut row_li: Vec<Row> = PROC_LI
        .iter()
        .filter(|row| target.is_none_or(|oid| oid == row.oid))
        .map(proc_row)
        .collect();
      for scope in scope_li {
        row_li.extend(
          source
            .routine_li(scope.org, scope.db)
            .iter()
            .filter(|routine| target.is_none_or(|oid| oid == routine.oid))
            .map(routine_row),
        );
      }
      row_li
    }
    _ => return None,
  };
  Some(State::Buffer { row_li, next: 0 })
}

/// Static `pg_type` rows whose OID matches `target`, or every row when
/// `target` is `None`.
fn static_type_row_li_matching(target: Option<u32>) -> Vec<Row> {
  if target.is_none() {
    return static_type_row_li();
  }
  let DictRowList::Type(type_li) = dict_row_li(DictKind::Type) else {
    return Vec::new();
  };
  type_li
    .iter()
    .filter(|row| target.is_some_and(|oid| oid == row.oid))
    .map(type_row)
    .collect()
}

/// User-defined enum `pg_type` rows whose OID matches `target`.
fn enum_type_row_li_matching<S: MetaSource>(
  source: &S,
  scope_li: &[Scope],
  target: Option<u32>,
) -> Vec<Row> {
  if target.is_none() {
    return enum_type_row_li(source, scope_li);
  }
  let mut row_li = Vec::new();
  for scope in scope_li {
    let mut index = 0;
    while let Some(item) = source.enum_at(scope.org, scope.db, index) {
      if target.is_some_and(|oid| oid == item.pg_oid) {
        row_li.push(enum_type_row(&item, false));
      }
      if target.is_some_and(|oid| oid == item.array_oid) {
        row_li.push(enum_type_row(&item, true));
      }
      index += 1;
    }
  }
  row_li
}
