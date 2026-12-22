//! Overload candidate lookup shared by PL/pgSQL and `LANGUAGE sql` dispatch.

use super::*;

impl<B: KvStore + Clone + 'static> Tier2State<B> {
  /// Whether any PL/pgSQL overload of `name` is registered in the database.
  pub(crate) fn pl_name_exists(&self, org_id: OrgId, db_id: DatabaseId, name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    let catalog = self.func_map.borrow();
    catalog
      .candidate_li(org_id, db_id, &lower)
      .iter()
      .any(|sig| {
        catalog
          .entry(org_id, db_id, sig)
          .is_some_and(|entry| entry.pl().is_some())
      })
  }

  /// Lists every PL/pgSQL overload of `name` whose arity admits `arity` calls.
  ///
  /// Only the first schema along `search_path` that defines a candidate is
  /// returned, mirroring routine resolution and preventing a later schema from
  /// shadowing an earlier one.
  pub(crate) fn pl_call_candidate_li(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    name: &str,
    search_path: &[String],
    arity: usize,
  ) -> Vec<(FuncSigKey, CompiledFunction)> {
    let lower = name.to_ascii_lowercase();
    let (qual, routine) = match lower.rsplit_once('.') {
      Some((s, r)) => (Some(s), r),
      None => (None, lower.as_str()),
    };
    let catalog = self.func_map.borrow();
    let sig_li = catalog.candidate_li(org_id, db_id, routine);
    let collect = |schema: &str| -> Vec<(FuncSigKey, CompiledFunction)> {
      sig_li
        .iter()
        .filter(|key| key.schema == schema)
        .filter_map(|key| {
          catalog
            .entry(org_id, db_id, key)
            .and_then(RoutineEntry::pl)
            .filter(|func| func.required_cnt() <= arity && arity <= func.input_cnt())
            .map(|func| (key.clone(), func.clone()))
        })
        .collect()
    };
    if let Some(schema) = qual {
      return collect(schema);
    }
    // An empty `search_path` resolves no schema at all, so an unqualified
    // call cannot fall back to `public` or scan unrelated schemas.
    for schema in search_path {
      let cand_li = collect(&schema.to_ascii_lowercase());
      if !cand_li.is_empty() {
        return cand_li;
      }
    }
    Vec::new()
  }

  /// Lists every `LANGUAGE sql` overload of `name` admitting `arity` arguments.
  pub(crate) fn sql_call_candidate_li(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    name: &str,
    search_path: &[String],
    arity: usize,
  ) -> Vec<SqlRoutine> {
    let lower = name.to_ascii_lowercase();
    let (qual, routine) = match lower.rsplit_once('.') {
      Some((s, r)) => (Some(s), r),
      None => (None, lower.as_str()),
    };
    let catalog = self.func_map.borrow();
    let sig_li = catalog.candidate_li(org_id, db_id, routine);
    let collect = |schema: &str| -> Vec<SqlRoutine> {
      sig_li
        .iter()
        .filter(|key| key.schema == schema)
        .filter_map(|key| {
          catalog
            .entry(org_id, db_id, key)
            .and_then(RoutineEntry::sql)
        })
        .filter(|candidate| !candidate.returns_set && candidate.arg_ty_li.len() == arity)
        .cloned()
        .collect()
    };
    if let Some(schema) = qual {
      return collect(schema);
    }
    // A qualified target already resolved by name; an unqualified call with an
    // empty `search_path` has no candidate schema.
    for schema in search_path {
      let cand_li = collect(&schema.to_ascii_lowercase());
      if !cand_li.is_empty() {
        return cand_li;
      }
    }
    Vec::new()
  }
}
