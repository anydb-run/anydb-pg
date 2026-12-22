//! Trigger descriptors and trigger firing entry points.

use core::cell::RefCell;
use std::rc::Rc;

use anydb_pg_parser::{Node, Stmt, parse as parse_pg};
use anydb_trigger::{Action, AfterRowInput, ReplRole};
use ihash::HashMap;

use super::*;

mod after;
mod fire;
mod registry;

pub(crate) use after::{AfterQueryFrame, AfterTriggerState, ConstraintScopeKey, DeferredScope};

fn trigger_meta_err(err: EngineError) -> String {
  err.to_string()
}

pub(crate) fn trigger_event_set(event_li: &[Event]) -> EventSet {
  let mut set = EventSet::EMPTY;
  for event in event_li {
    set = set.union(EventSet::single(*event));
  }
  set
}

pub(crate) fn trigger_transition_name(
  old: Option<LocalHipStr<'static>>,
  new: Option<LocalHipStr<'static>>,
) -> TransitionName {
  TransitionName { old, new }
}

pub(crate) fn update_trigger_enable(
  trig_li: &mut [TriggerMeta],
  target_name: Option<&str>,
  new_enable: Enable,
) -> Option<Vec<usize>> {
  let mut changed_li = Vec::new();
  if let Some(name) = target_name {
    let idx = trig_li
      .iter()
      .position(|item| item.name.as_str().eq_ignore_ascii_case(name))?;
    if trig_li[idx].enable != new_enable {
      trig_li[idx].enable = new_enable;
      changed_li.push(idx);
    }
    return Some(changed_li);
  }
  for (idx, item) in trig_li.iter_mut().enumerate() {
    if item.enable != new_enable {
      item.enable = new_enable;
      changed_li.push(idx);
    }
  }
  Some(changed_li)
}

thread_local! {
  /// Recursion guards shared by every trigger invocation of one session.
  ///
  /// A nested statement that fires a trigger again reuses the same depth
  /// counter, so `54001` protects the reactor stack across the whole call tree.
  static SESSION_STACK: RefCell<HashMap<u64, Rc<StackGuard>>> = RefCell::new(HashMap::default());
}

/// Returns the shared recursion guard of one session.
pub(super) fn session_stack(tier2_id: u64) -> Rc<StackGuard> {
  SESSION_STACK.with(|map| {
    Rc::clone(
      map
        .borrow_mut()
        .entry(tier2_id)
        .or_insert_with(|| Rc::new(StackGuard::new(DEFAULT_MAX_STACK_DEPTH))),
    )
  })
}

/// Reads the session replication role carried by the routine host GUC map.
pub(super) fn host_repl_role<B: KvStore + Clone + 'static>(host: &EmbedRoutineHost<B>) -> ReplRole {
  host
    .guc
    .borrow()
    .get("session_replication_role")
    .and_then(|raw| ReplRole::parse(raw))
    .unwrap_or_default()
}

/// Releases the recursion guard of one closed session.
///
/// The stack map is keyed by a monotonically allocated session id, so an entry
/// left behind would only leak one guard per connection and could never be
/// reclaimed by a later session.
pub(super) fn forget_session(tier2_id: u64) {
  SESSION_STACK.with(|map| {
    map.borrow_mut().remove(&tier2_id);
  });
}
/// Parsed clauses of a `SET CONSTRAINTS` statement.
pub(crate) struct ParsedSetConstraints {
  pub(crate) all: bool,
  pub(crate) name_li: Vec<String>,
  pub(crate) deferred: bool,
}

/// Request parameters for firing `INSTEAD OF` row triggers on a view.
pub(crate) struct InsteadOfRowReq<'a, B: KvStore + Clone + 'static> {
  pub(crate) set: &'a TriggerSet,
  pub(crate) meta: &'a TableMeta,
  pub(crate) event: Event,
  pub(crate) old: Option<&'a RowImage>,
  pub(crate) new: Option<RowImage>,
  pub(crate) host: &'a mut EmbedRoutineHost<B>,
  pub(crate) engine: &'a EngineCtx<B>,
  pub(crate) budget: TimeoutBudget,
  pub(crate) abort: &'a AbortToken,
}

/// Request parameters for firing pending deferred constraint triggers.
pub(crate) struct DeferredFireReq<'a, B: KvStore + Clone + 'static> {
  pub(crate) after_trigger: &'a Rc<RefCell<AfterTriggerState>>,
  pub(crate) filter_key_li: Option<&'a [(SchemaId, String)]>,
  pub(crate) host: &'a mut EmbedRoutineHost<B>,
  pub(crate) budget: TimeoutBudget,
  pub(crate) abort: &'a AbortToken,
}

/// Request parameters for applying `SET CONSTRAINTS`.
pub(crate) struct SetConstraintsReq<'a, B: KvStore + Clone + 'static> {
  pub(crate) org_id: OrgId,
  pub(crate) db_id: DatabaseId,
  pub(crate) after_trigger: &'a Rc<RefCell<AfterTriggerState>>,
  pub(crate) host: &'a mut EmbedRoutineHost<B>,
  pub(crate) sql: &'a str,
  pub(crate) budget: TimeoutBudget,
  pub(crate) abort: &'a AbortToken,
}

/// Validates and parses `SET CONSTRAINTS { ALL | name [, ...] } { DEFERRED | IMMEDIATE }`.
pub(crate) fn parse_set_constraints_sql(
  sql: &str,
) -> Result<ParsedSetConstraints, (&'static str, String)> {
  let parsed = parse_pg(sql).map_err(|err| ("42601", err.to_string()))?;
  let Some(&stmt_id) = parsed.stmt_li.first() else {
    return Err(("42601", String::from("invalid SET CONSTRAINTS statement")));
  };
  let Stmt::SetConstraints(sc) = parsed.stmt(stmt_id) else {
    return Err(("42601", String::from("expected SET CONSTRAINTS statement")));
  };
  let mut name_li = Vec::new();
  if !sc.all {
    for &node_id in parsed.arena.list_slice(sc.name_li) {
      let Node::Name { part_li, .. } = parsed.arena.node(node_id) else {
        continue;
      };
      let part_li: Vec<String> = parsed
        .arena
        .list_slice(*part_li)
        .iter()
        .filter_map(|&id| match parsed.arena.node(id) {
          Node::Ident(ident) => Some(ident.as_str().to_owned()),
          _ => None,
        })
        .collect();
      if let Some(last) = part_li.last() {
        name_li.push(if part_li.len() > 1 {
          part_li.join(".")
        } else {
          last.clone()
        });
      }
    }
  }
  Ok(ParsedSetConstraints {
    all: sc.all,
    name_li,
    deferred: sc.deferred,
  })
}

type TriggerFnRes = Result<String, (&'static str, String)>;
/// Synthetic `u64` relation key under which a view's triggers are persisted and cached.
///
/// Bit 63 is set so it is strictly disjoint from all cluster-global `TableId` values
/// (which lie in `1..=i64::MAX`), and the lower 63 bits hash `(org_id, db_id, view_id)`
/// because `view_id` is allocated per `(org_id, db_id)`.
pub(crate) fn view_trigger_rel_id(org_id: OrgId, db_id: DatabaseId, view_id: u32) -> u64 {
  let mut raw = [0_u8; 20];
  raw[..8].copy_from_slice(&org_id.get().to_le_bytes());
  raw[8..16].copy_from_slice(&db_id.get().to_le_bytes());
  raw[16..20].copy_from_slice(&view_id.to_le_bytes());
  (1_u64 << 63) | (ihash::hash64(&raw) & ((1_u64 << 63) - 1))
}

/// Type alias kept for call sites that map a trigger failure to a string.
pub type TriggerResult<T> = Result<T, TriggerError<Tier2Error>>;
