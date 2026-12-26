//! Session and transaction-local GUC overlays.
//!
//! `set_config(name, value, is_local)` must survive every following
//! `current_setting` call in the same statement or transaction. The overlay is
//! therefore shared by the session context instead of being rebuilt per call.
//! Transaction-local values and `SET LOCAL ... DEFAULT` resets live in a
//! separate overlay that is discarded when the host ends the transaction.
//!
//! Only live settings are kept: overwritten and reset keys are removed from the
//! owning map, so memory and `visible_li()` work stay proportional to the
//! settings that currently exist rather than to every key the session has ever
//! touched.

use ihash::{HashMap, HashSet};

/// Mutable GUC overlay of one session.
#[derive(Debug, Clone, Default)]
pub struct GucState {
  session_map: HashMap<String, String>,
  default_map: HashMap<String, String>,
  local_map: HashMap<String, String>,
  /// Transaction-local `SET LOCAL ... DEFAULT` resets.
  local_reset: HashSet<String>,
  seeded: bool,
}

impl GucState {
  /// Seeds the overlay from the context once, preserving later mutations.
  pub fn seed(&mut self, setting_li: &[(String, String)]) {
    if self.seeded {
      return;
    }
    self.merge_li(setting_li);
    self.seeded = true;
  }

  fn merge_li(&mut self, setting_li: &[(String, String)]) {
    for (name, value) in setting_li {
      let key = name.to_ascii_lowercase();
      self
        .default_map
        .entry(key.clone())
        .or_insert_with(|| value.clone());
      self.session_map.insert(key, value.clone());
    }
  }

  /// Current value of one setting, transaction-local overlay first.
  pub fn get(&self, name: &str) -> Option<&str> {
    let key = name.to_ascii_lowercase();
    if let Some(value) = self.local_map.get(&key) {
      return Some(value.as_str());
    }
    if self.local_reset.contains(&key) {
      // `SET LOCAL ... TO DEFAULT` removes a custom setting that has no
      // built-in default; falling back to the session overlay would resurrect
      // the value the transaction just reset.
      return self.default_map.get(&key).map(String::as_str);
    }
    self.session_map.get(&key).map(String::as_str)
  }

  /// Applies `set_config`. A `None` value resets the setting to its default.
  ///
  /// Returns the value PostgreSQL's `set_config` reports: the new value, or
  /// `None` when the setting was reset.
  pub fn set(&mut self, name: &str, value: Option<&str>, is_local: bool) -> Option<String> {
    let key = name.to_ascii_lowercase();
    match value {
      Some(value) => {
        if is_local {
          self.local_reset.remove(&key);
          self.local_map.insert(key, value.to_owned());
        } else {
          // A session-level SET overrides the transaction-local overlay: the
          // local key is dropped instead of lingering as an unreachable entry.
          self.local_map.remove(&key);
          self.local_reset.remove(&key);
          self.session_map.insert(key, value.to_owned());
        }
        Some(value.to_owned())
      }
      None if is_local => {
        // A transaction-local reset is itself transaction-local: the session
        // value must come back when the transaction ends.
        self.local_map.remove(&key);
        self.local_reset.insert(key);
        None
      }
      None => {
        self.local_map.remove(&key);
        self.local_reset.remove(&key);
        match self.default_map.get(&key) {
          Some(default) => {
            self.session_map.insert(key, default.clone());
          }
          None => {
            // A custom setting without a built-in default leaves the session
            // overlay entirely instead of keeping a dead key behind.
            self.session_map.remove(&key);
          }
        }
        None
      }
    }
  }

  /// Ends a transaction and discards its `SET LOCAL` overlay.
  ///
  /// PostgreSQL scopes a `SET LOCAL` change to the current transaction: the
  /// value is visible until `COMMIT` or `ROLLBACK`, then the previous session
  /// value is restored. Merging it into the session overlay would leak the
  /// transaction-local value into every later statement of the connection.
  pub fn commit_local(&mut self) {
    self.discard_local();
  }

  /// Drops transaction-local values.
  pub fn rollback_local(&mut self) {
    self.discard_local();
  }

  fn discard_local(&mut self) {
    if self.local_map.is_empty() && self.local_reset.is_empty() {
      return;
    }
    self.local_map.clear();
    self.local_reset.clear();
  }

  /// Every visible setting, with the transaction-local overlay applied.
  ///
  /// The result is built from the live maps only, so its length is bounded by
  /// the surviving session and transaction-local keys and never scales with the
  /// number of keys the session has set and reset earlier. No output order is
  /// guaranteed; callers that need one sort the returned slice by name.
  pub fn visible_li(&self) -> Vec<(String, String)> {
    let cap = self.session_map.len().saturating_add(self.local_map.len());
    let mut out: Vec<(String, String)> = Vec::with_capacity(cap);
    for (name, value) in &self.session_map {
      if self.local_map.contains_key(name) {
        // The transaction-local value replaces the session value below.
        continue;
      }
      if self.local_reset.contains(name) {
        // `SET LOCAL ... DEFAULT` reports the built-in default; a custom
        // setting without one disappears from the listing.
        if let Some(default) = self.default_map.get(name) {
          out.push((name.clone(), default.clone()));
        }
        continue;
      }
      out.push((name.clone(), value.clone()));
    }
    for (name, value) in &self.local_map {
      out.push((name.clone(), value.clone()));
    }
    out
  }

  /// Renders every visible setting as `name=value` lines, sorted by name.
  pub fn render(&self) -> String {
    let mut entry_li = self.visible_li();
    entry_li.sort_by(|left, right| left.0.cmp(&right.0));
    let mut out = String::new();
    for (name, value) in entry_li {
      out.push_str(&name);
      out.push('=');
      out.push_str(&value);
      out.push('\n');
    }
    out
  }
}
