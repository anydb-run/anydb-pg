//! Inline-eligibility analyzer and per-core LRU cache tests.

use std::{rc::Rc, slice};

use anydb_pg_plpgsql::{
  CallGraph, FnCache, FnProfile, InlineBlocker, InlineEligibility, Volatility, key_for_oid,
  key_for_source,
};

use crate::support::compile;

#[test]
fn simple_stable_function_is_inline_eligible() {
  let profile = FnProfile::simple(7);
  let graph = CallGraph::from_profile_li(slice::from_ref(&profile));
  assert_eq!(InlineEligibility::check(&profile, &graph), Ok(()));
}

#[test]
fn volatile_multi_eval_is_rejected_but_single_eval_is_allowed() {
  let mut profile = FnProfile::simple(1);
  profile.volatility = Volatility::Volatile;
  profile.single_eval = false;
  let graph = CallGraph::default();
  assert_eq!(
    InlineEligibility::check(&profile, &graph),
    Err(InlineBlocker::VolatileMultiEval)
  );
  profile.single_eval = true;
  assert!(InlineEligibility::is_eligible(&profile, &graph));
}

#[test]
fn strict_body_mismatch_security_and_guc_are_rejected() {
  let graph = CallGraph::default();
  let mut profile = FnProfile::simple(2);
  profile.strict = true;
  profile.strict_aligned = false;
  assert_eq!(
    InlineEligibility::check(&profile, &graph),
    Err(InlineBlocker::StrictBodyMismatch)
  );

  let mut profile = FnProfile::simple(3);
  profile.security_definer = true;
  assert_eq!(
    InlineEligibility::check(&profile, &graph),
    Err(InlineBlocker::SecurityDefiner)
  );

  let mut profile = FnProfile::simple(4);
  profile.set_guc = true;
  assert_eq!(
    InlineEligibility::check(&profile, &graph),
    Err(InlineBlocker::SetGuc)
  );

  let mut profile = FnProfile::simple(5);
  profile.body_empty = true;
  assert_eq!(
    InlineEligibility::check(&profile, &graph),
    Err(InlineBlocker::EmptyBody)
  );
}

#[test]
fn recursive_call_graph_is_rejected() {
  let mut a = FnProfile::simple(10);
  let b = FnProfile::simple(11);
  a.callee_li = vec![11];
  let mut graph = CallGraph::from_profile_li(&[a.clone(), b.clone()]);
  assert!(InlineEligibility::is_eligible(&a, &graph));
  graph.add_edge(11, 10);
  assert_eq!(
    InlineEligibility::check(&a, &graph),
    Err(InlineBlocker::Recursive)
  );

  graph.add_edge(10, 10);
  assert!(graph.is_recursive(10));
}

#[test]
fn eligible_li_skips_blocked_fn() {
  let ok = FnProfile::simple(20);
  let mut blocked = FnProfile::simple(21);
  blocked.set_guc = true;
  let eligible = InlineEligibility::eligible_li(&[ok, blocked]);
  assert_eq!(eligible, vec![20]);
}

#[test]
fn lru_cache_evicts_least_recently_used() {
  let mut cache = FnCache::new(2);
  assert!(cache.is_empty());
  let one = Rc::new(compile(
    "CREATE FUNCTION f1() RETURNS int LANGUAGE plpgsql AS $$ BEGIN RETURN 1; END; $$;",
  ));
  let two = Rc::new(compile(
    "CREATE FUNCTION f2() RETURNS int LANGUAGE plpgsql AS $$ BEGIN RETURN 2; END; $$;",
  ));
  let three = Rc::new(compile(
    "CREATE FUNCTION f3() RETURNS int LANGUAGE plpgsql AS $$ BEGIN RETURN 3; END; $$;",
  ));
  cache.insert(key_for_oid(1, 1, 1, 1), Rc::clone(&one));
  cache.insert(key_for_oid(1, 1, 2, 1), Rc::clone(&two));
  let hit = cache.get(key_for_oid(1, 1, 1, 1)).expect("cached");
  assert!(Rc::ptr_eq(&hit, &one));
  assert_eq!(cache.hit_cnt(), 1);

  cache.insert(key_for_oid(1, 1, 3, 1), Rc::clone(&three));
  assert_eq!(cache.len(), 2);
  assert!(cache.get(key_for_oid(1, 1, 2, 1)).is_none());
  assert!(cache.get(key_for_oid(1, 1, 1, 1)).is_some());
  assert!(cache.get(key_for_oid(1, 1, 3, 1)).is_some());
  assert_eq!(cache.miss_cnt(), 1);

  assert!(cache.remove(key_for_oid(1, 1, 1, 1)).is_some());
  assert_eq!(cache.len(), 1);
  cache.clear();
  assert!(cache.is_empty());
}

#[test]
fn cache_compiles_once_per_key() {
  let mut cache = FnCache::new(4);
  let mut compile_cnt = 0;
  let key = key_for_source(1, 1, "DO $$ BEGIN NULL; END $$");
  let first = cache
    .get_or_compile(key, || {
      compile_cnt += 1;
      Ok(compile(
        "CREATE FUNCTION c1() RETURNS int LANGUAGE plpgsql AS $$ BEGIN RETURN 1; END; $$;",
      ))
    })
    .expect("compiles");
  let second = cache
    .get_or_compile(key, || {
      compile_cnt += 1;
      Ok(compile(
        "CREATE FUNCTION c1() RETURNS int LANGUAGE plpgsql AS $$ BEGIN RETURN 1; END; $$;",
      ))
    })
    .expect("cached");
  assert!(Rc::ptr_eq(&first, &second));
  assert_eq!(compile_cnt, 1);
  assert_ne!(key_for_source(1, 1, "a"), key_for_source(1, 1, "b"));
  assert_ne!(key_for_oid(1, 1, 1, 1), key_for_oid(1, 1, 2, 1));
}
