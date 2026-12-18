//! Trigger descriptor registration and lookup on `Tier2State`.

use super::*;

impl<B: KvClient> Tier2State<B> {
  /// Registers one trigger, replacing a same-named descriptor and rebuilding
  /// the cached [`TriggerSet`] for `table_id`.
  ///
  /// # Errors
  ///
  /// Returns the descriptor validation failure.
  pub fn register_trigger(&self, table_id: u64, meta: TriggerMeta) -> Result<(), String> {
    meta.validate().map_err(trigger_meta_err)?;
    let mut map = self.trigger_map.borrow_mut();
    let mut trig_li = map
      .get(&table_id)
      .map(|set| set.trigger_li().to_vec())
      .unwrap_or_default();
    trig_li.retain(|item| !item.name.as_str().eq_ignore_ascii_case(meta.name.as_str()));
    trig_li.push(meta);
    let set = TriggerSet::new(trig_li).map_err(trigger_meta_err)?;
    map.insert(table_id, Rc::new(set));
    Ok(())
  }

  /// Atomically replaces the cached [`TriggerSet`] for `table_id`.
  ///
  /// # Errors
  ///
  /// Returns the descriptor validation failure.
  pub(crate) fn replace_trigger_set(
    &self,
    table_id: u64,
    trig_li: Vec<TriggerMeta>,
  ) -> Result<(), String> {
    if trig_li.is_empty() {
      self.trigger_map.borrow_mut().remove(&table_id);
      return Ok(());
    }
    let set = TriggerSet::new(trig_li).map_err(trigger_meta_err)?;
    self.trigger_map.borrow_mut().insert(table_id, Rc::new(set));
    Ok(())
  }

  /// Resolves a zero-argument trigger function and verifies that it returns `trigger`.
  ///
  /// Returns the canonical `schema.name` of the resolved routine.
  pub(crate) fn resolve_trigger_function(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    schema_opt: Option<&str>,
    name: &str,
    search_li: &[String],
  ) -> TriggerFnRes {
    let lower_name = name.to_ascii_lowercase();
    let sig_li = self.func_sig_candidate_li(org_id, db_id, &lower_name);
    let func_map = self.func_map.borrow();
    let sql_map = self.sql_func_map.borrow();
    let check_schema = |schema: &str| -> Option<TriggerFnRes> {
      let key = sig_li
        .iter()
        .find(|k| k.schema == schema && k.arg_ty_li.is_empty())?;
      if let Some(func) = func_map.get(&(org_id, db_id, key.clone())) {
        if func.ret == RetKind::Trigger {
          return Some(Ok(format!("{}.{}", key.schema, key.name)));
        }
        return Some(Err((
          "42P17",
          format!("function {name}() must return type trigger"),
        )));
      }
      if sql_map.contains_key(&(org_id, db_id, key.clone())) {
        return Some(Err((
          "42P17",
          format!("function {name}() must return type trigger"),
        )));
      }
      None
    };

    if let Some(schema) = schema_opt {
      let lower_schema = schema.to_ascii_lowercase();
      if let Some(res) = check_schema(&lower_schema) {
        return res;
      }
      return Err((
        "42883",
        format!("function {schema}.{name}() does not exist"),
      ));
    }

    for schema in search_li {
      let lower_schema = schema.to_ascii_lowercase();
      if let Some(res) = check_schema(&lower_schema) {
        return res;
      }
    }
    Err(("42883", format!("function {name}() does not exist")))
  }

  /// Removes one trigger definition and updates the cached [`TriggerSet`].
  pub fn drop_trigger(&self, table_id: u64, name: &str) -> bool {
    let mut map = self.trigger_map.borrow_mut();
    let Some(existing) = map.get(&table_id) else {
      return false;
    };
    let mut trig_li: Vec<TriggerMeta> = existing.trigger_li().to_vec();
    let before = trig_li.len();
    trig_li.retain(|item| !item.name.as_str().eq_ignore_ascii_case(name));
    if trig_li.len() == before {
      return false;
    }
    if trig_li.is_empty() {
      map.remove(&table_id);
    } else if let Ok(set) = TriggerSet::new(trig_li) {
      map.insert(table_id, Rc::new(set));
    }
    true
  }

  /// Drops every in-memory trigger definition owned by `table_id`.
  pub fn drop_table_trigger(&self, table_id: u64) {
    self.trigger_map.borrow_mut().remove(&table_id);
  }

  /// Whether one table has any trigger.
  pub fn has_trigger(&self, table_id: u64) -> bool {
    self
      .trigger_map
      .borrow()
      .get(&table_id)
      .is_some_and(|set| !set.trigger_li().is_empty())
  }

  /// Returns the cached [`TriggerSet`] of `table_id`, if any triggers exist.
  pub fn trigger_set(&self, table_id: u64) -> Option<Rc<TriggerSet>> {
    self.trigger_map.borrow().get(&table_id).map(Rc::clone)
  }

  /// Number of triggers registered on one table.
  pub fn trigger_cnt(&self, table_id: u64) -> usize {
    self
      .trigger_map
      .borrow()
      .get(&table_id)
      .map_or(0, |set| set.trigger_li().len())
  }

  /// Every registered trigger paired with its logical table id, in stable order.
  pub fn trigger_snapshot_li(&self) -> Vec<(u64, TriggerMeta)> {
    let mut out_li = Vec::new();
    for (table_id, set) in self.trigger_map.borrow().iter() {
      for trigger in set.trigger_li() {
        out_li.push((*table_id, trigger.clone()));
      }
    }
    out_li.sort_by(|left, right| {
      left
        .0
        .cmp(&right.0)
        .then_with(|| left.1.name.as_str().cmp(right.1.name.as_str()))
    });
    out_li
  }
}
