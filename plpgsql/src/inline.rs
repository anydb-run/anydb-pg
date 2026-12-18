//! `LANGUAGE sql` safe-inlining analyzer.
//!
//! A SQL function is a candidate for inlining into a TiKV pushdown plan only
//! when the rewrite cannot change evaluation count, privilege context, GUCs or
//! termination. The catalog supplies [`FnProfile`] values; this module supplies
//! the deterministic verdict.

use core::result::Result as CoreResult;

use ihash::{HashMap, HashMapExt};
use thiserror::Error;

use crate::ast::Volatility;

/// One reason an inline rewrite is unsafe.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum InlineBlocker {
  /// A `VOLATILE` function with an argument that may be evaluated more than
  /// once after inlining.
  #[error("function is VOLATILE and an argument is multiply evaluated")]
  VolatileMultiEval,
  /// `STRICT` semantics disagree with the body (for example a body that is
  /// empty or otherwise expects null inputs).
  #[error("STRICT flag does not align with the function body")]
  StrictBodyMismatch,
  /// `SECURITY DEFINER` changes the privilege context.
  #[error("function is SECURITY DEFINER")]
  SecurityDefiner,
  /// A function-level `SET` changes GUCs that the caller does not see.
  #[error("function overrides a GUC with SET")]
  SetGuc,
  /// The body is empty, so the declared return cannot be reproduced reliably.
  #[error("function body is empty")]
  EmptyBody,
  /// Inlining would create a recursive DAG.
  #[error("inlining would create a recursive call cycle")]
  Recursive,
}

/// Catalog metadata needed to decide inlining.
#[derive(Debug, Clone)]
pub struct FnProfile {
  /// Function OID.
  pub oid: u32,
  /// Declared volatility.
  pub volatility: Volatility,
  /// `STRICT` (or `RETURNS NULL ON NULL INPUT`).
  pub strict: bool,
  /// Whether `STRICT` matches the body: a non-empty body that does not rely on
  /// seeing null inputs.
  pub strict_aligned: bool,
  /// `SECURITY DEFINER`.
  pub security_definer: bool,
  /// Function-level `SET` clause.
  pub set_guc: bool,
  /// Whether every parameter occurs at most once in the body, so duplicating
  /// the body during inlining cannot multiply side effects.
  pub single_eval: bool,
  /// Whether the body is empty.
  pub body_empty: bool,
  /// Direct callees, for the recursion check.
  pub callee_li: Vec<u32>,
}

impl FnProfile {
  /// Creates metadata for a simple non-volatile SQL function.
  pub fn simple(oid: u32) -> Self {
    Self {
      oid,
      volatility: Volatility::Stable,
      strict: false,
      strict_aligned: true,
      security_definer: false,
      set_guc: false,
      single_eval: true,
      body_empty: false,
      callee_li: Vec::new(),
    }
  }
}

/// Directed call graph over function OIDs.
#[derive(Debug, Clone, Default)]
pub struct CallGraph {
  edge_li: HashMap<u32, Vec<u32>>,
}

impl CallGraph {
  /// Builds a graph from profiles.
  pub fn from_profile_li(profile_li: &[FnProfile]) -> Self {
    let mut edge_li = HashMap::with_capacity(profile_li.len());
    for profile in profile_li {
      edge_li.insert(profile.oid, profile.callee_li.clone());
    }
    Self { edge_li }
  }

  /// Registers one edge.
  pub fn add_edge(&mut self, from: u32, to: u32) {
    self.edge_li.entry(from).or_default().push(to);
  }

  /// Returns whether `root` can reach itself.
  pub fn is_recursive(&self, root: u32) -> bool {
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Mark {
      Gray,
      Black,
    }
    let mut mark: HashMap<u32, Mark> = HashMap::new();
    let mut stack: Vec<(u32, usize)> = vec![(root, 0)];
    mark.insert(root, Mark::Gray);
    while let Some((node, child_idx)) = stack.last_mut() {
      let child_li = self.edge_li.get(node).map_or(&[][..], Vec::as_slice);
      if let Some(&child) = child_li.get(*child_idx) {
        *child_idx += 1;
        match mark.get(&child) {
          Some(Mark::Gray) => return true,
          Some(Mark::Black) => {}
          None => {
            mark.insert(child, Mark::Gray);
            stack.push((child, 0));
          }
        }
      } else {
        mark.insert(*node, Mark::Black);
        stack.pop();
      }
    }
    false
  }
}

/// Stateless analyzer.
pub struct InlineEligibility;

impl InlineEligibility {
  /// Checks every precondition and returns the first blocker.
  pub fn check(profile: &FnProfile, graph: &CallGraph) -> CoreResult<(), InlineBlocker> {
    if profile.security_definer {
      return Err(InlineBlocker::SecurityDefiner);
    }
    if profile.set_guc {
      return Err(InlineBlocker::SetGuc);
    }
    if profile.body_empty {
      return Err(InlineBlocker::EmptyBody);
    }
    if profile.volatility == Volatility::Volatile && !profile.single_eval {
      return Err(InlineBlocker::VolatileMultiEval);
    }
    if profile.strict && !profile.strict_aligned {
      return Err(InlineBlocker::StrictBodyMismatch);
    }
    if graph.is_recursive(profile.oid) {
      return Err(InlineBlocker::Recursive);
    }
    Ok(())
  }

  /// Convenience predicate.
  pub fn is_eligible(profile: &FnProfile, graph: &CallGraph) -> bool {
    Self::check(profile, graph).is_ok()
  }

  /// Checks a whole catalog snapshot, returning the eligible OID list.
  pub fn eligible_li(profile_li: &[FnProfile]) -> Vec<u32> {
    let graph = CallGraph::from_profile_li(profile_li);
    profile_li
      .iter()
      .filter(|profile| Self::is_eligible(profile, &graph))
      .map(|profile| profile.oid)
      .collect()
  }
}
