//! Session and transaction-local GUC overlays.
//!
//! `set_config(name, value, is_local)` must survive every following
//! `current_setting` call in the same statement or transaction. The overlay is
//! therefore shared by the session context instead of being rebuilt per call.
//! Transaction-local values and `SET LOCAL ... DEFAULT` resets live in a
//! separate overlay that is discarded when the host ends the transaction.

use ihash::{HashMap, HashSet};

/// Mutable GUC overlay of one session.
#[derive(Debug, Clone, Default)]
pub struct GucState {
  session_map: HashMap<String, String>,
  default_map: HashMap<String, String>,
  session_order: Vec<String>,
  local_map: HashMap<String, String>,
  /// Transaction-local `SET LOCAL ... DEFAULT` resets.
  local_reset: HashSet<String>,
  local_order: Vec<String>,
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
      if !self.session_map.contains_key(&key) {
        self.session_order.push(key.clone());
      }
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
          // A reset already registered the key; pushing again would duplicate
          // it in the ordered overlay used by `pg_settings`.
          if !self.local_order.contains(&key) {
            self.local_order.push(key.clone());
          }
          self.local_reset.remove(&key);
          self.local_map.insert(key, value.to_owned());
        } else {
          self.local_map.remove(&key);
          self.local_reset.remove(&key);
          self.local_order.retain(|item| item != &key);
          if !self.session_map.contains_key(&key) {
            self.session_order.push(key.clone());
          }
          self.session_map.insert(key, value.to_owned());
        }
        Some(value.to_owned())
      }
      None if is_local => {
        // A transaction-local reset is itself transaction-local: the session
        // value must come back when the transaction ends.
        self.local_map.remove(&key);
        if !self.local_order.contains(&key) {
          self.local_order.push(key.clone());
        }
        self.local_reset.insert(key);
        None
      }
      None => {
        self.local_map.remove(&key);
        self.local_reset.remove(&key);
        self.local_order.retain(|item| item != &key);
        match self.default_map.get(&key) {
          Some(default) => {
            if !self.session_map.contains_key(&key) {
              self.session_order.push(key.clone());
            }
            self.session_map.insert(key, default.clone());
          }
          None => {
            self.session_map.remove(&key);
            self.session_order.retain(|item| item != &key);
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
    if self.local_order.is_empty() {
      return;
    }
    self.local_map.clear();
    self.local_reset.clear();
    self.local_order.clear();
  }

  /// Every visible setting, with the transaction-local overlay applied.
  pub fn visible_li(&self) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = self
      .session_order
      .iter()
      .filter_map(|name| self.get(name).map(|value| (name.clone(), value.to_owned())))
      .collect();
    for name in &self.local_order {
      if let Some(value) = self.get(name) {
        match out.iter_mut().find(|(key, _)| key == name) {
          Some(entry) => entry.1 = value.to_owned(),
          None => out.push((name.clone(), value.to_owned())),
        }
      }
    }
    out
  }

  /// Renders every visible setting as `name=value` lines.
  pub fn render(&self) -> String {
    let mut out = String::new();
    for (name, value) in self.visible_li() {
      out.push_str(&name);
      out.push('=');
      out.push_str(&value);
      out.push('\n');
    }
    out
  }
}
