//! Deferred and statement-level `AFTER` trigger queue state.

use core::{cell::RefCell, mem::replace};
use std::rc::Rc;

use super::*;

/// One open DML statement frame on [`AfterTriggerState::query_stack`].
pub(crate) struct AfterQueryFrame {
  pub(crate) queue: AfterQueue,
  pub(crate) spill: HioSpill,
  pub(crate) target_col_set_li: Vec<Vec<ColId>>,
}

/// Shared metadata of one deferred constraint trigger target.
#[derive(Clone)]
pub(crate) struct DeferredScope {
  pub(crate) table_id: u64,
  pub(crate) table_meta: Rc<TableMeta>,
  pub(crate) trigger_set: Rc<TriggerSet>,
  pub(crate) trigger: TriggerMeta,
}

/// Schema-scoped lowercase constraint name key for `SET CONSTRAINTS`.
pub(crate) type ConstraintScopeKey = (SchemaId, String);

/// Savepoint watermark over the deferred queue, fired flags and `SET CONSTRAINTS` modes.
#[derive(Clone)]
pub(crate) struct AfterSavepointMark {
  pub(crate) name: String,
  pub(crate) deferred_len: usize,
  pub(crate) scope_len: usize,
  pub(crate) fired_undo_len: usize,
  pub(crate) all_override: Option<bool>,
  pub(crate) name_override: HashMap<ConstraintScopeKey, bool>,
}

/// Session/transaction `AFTER` trigger queues following YugabyteDB's dual
/// statement-level (`query_stack`) and transaction-level (`deferred_queue`)
/// lifecycle with savepoint watermarks.
pub(crate) struct AfterTriggerState {
  pub(crate) work_mem: usize,
  pub(crate) query_stack: Vec<AfterQueryFrame>,
  pub(crate) deferred_queue: AfterQueue,
  pub(crate) deferred_spill: HioSpill,
  pub(crate) deferred_scope_li: Vec<DeferredScope>,
  pub(crate) scope_index_map: HashMap<(u64, u64, String), u32>,
  pub(crate) deferred_fired: Vec<bool>,
  pub(crate) fired_undo_li: Vec<usize>,
  pub(crate) all_override: Option<bool>,
  pub(crate) name_override: HashMap<ConstraintScopeKey, bool>,
  pub(crate) savepoint_li: Vec<AfterSavepointMark>,
}

impl AfterTriggerState {
  /// Creates empty statement and deferred trigger queues bounded by `work_mem`.
  pub(crate) fn new(work_mem: usize) -> Self {
    Self {
      work_mem,
      query_stack: Vec::new(),
      deferred_queue: AfterQueue::new(work_mem),
      deferred_spill: HioSpill::default(),
      deferred_scope_li: Vec::new(),
      scope_index_map: HashMap::default(),
      deferred_fired: Vec::new(),
      fired_undo_li: Vec::new(),
      all_override: None,
      name_override: HashMap::default(),
      savepoint_li: Vec::new(),
    }
  }

  /// Pushes a nested DML statement frame onto `query_stack`.
  pub(crate) fn push_query(&mut self) -> usize {
    let idx = self.query_stack.len();
    self.query_stack.push(AfterQueryFrame {
      queue: AfterQueue::new(self.work_mem),
      spill: HioSpill::default(),
      target_col_set_li: vec![Vec::new()],
    });
    idx
  }

  /// Interns a statement's target column list inside frame `frame_idx`.
  pub(crate) fn intern_target_col_li(&mut self, frame_idx: usize, col_li: &[ColId]) -> u32 {
    if col_li.is_empty() {
      return 0;
    }
    let Some(frame) = self.query_stack.get_mut(frame_idx) else {
      return 0;
    };
    if let Some(pos) = frame
      .target_col_set_li
      .iter()
      .position(|existing| existing.as_slice() == col_li)
    {
      return u32::try_from(pos).unwrap_or(0);
    }
    let idx = frame.target_col_set_li.len();
    frame.target_col_set_li.push(col_li.to_vec());
    u32::try_from(idx).unwrap_or(0)
  }

  /// Pops the query frame created at `frame_idx`, if still present.
  pub(crate) fn pop_query(&mut self, frame_idx: usize) -> Option<AfterQueryFrame> {
    if frame_idx >= self.query_stack.len() {
      return None;
    }
    self.query_stack.truncate(frame_idx + 1);
    self.query_stack.pop()
  }

  /// Discards any orphaned statement frames when a statement aborts.
  pub(crate) fn clear_query_stack_sync(&mut self) {
    self.query_stack.clear();
  }

  /// Appends one row event to the active statement frame without holding a
  /// `RefCell` borrow across `.await`.
  pub(crate) async fn push_query_row(
    state: &Rc<RefCell<Self>>,
    frame_idx: usize,
    event: Event,
    target_col_li_idx: u32,
    old: Option<RowImage>,
    new: Option<RowImage>,
  ) -> Result<(), Tier2Error> {
    let (mut queue, mut spill) = {
      let mut guard = state.borrow_mut();
      let Some(frame) = guard.query_stack.get_mut(frame_idx) else {
        return Err(Tier2Error::message("after-trigger query frame is missing"));
      };
      (
        replace(&mut frame.queue, AfterQueue::new(0)),
        take(&mut frame.spill),
      )
    };
    let res = queue
      .push(
        &mut spill,
        AfterEvent {
          queue_scope: 0,
          event,
          target_col_li_idx,
          old,
          new,
        },
      )
      .await;
    {
      let mut guard = state.borrow_mut();
      if let Some(frame) = guard.query_stack.get_mut(frame_idx) {
        frame.queue = queue;
        frame.spill = spill;
      }
    }
    res.map_err(trigger_host_error)
  }

  /// Whether `trigger` on `schema_id` is currently deferred under transaction `SET CONSTRAINTS` modes.
  pub(crate) fn is_deferred(&self, schema_id: SchemaId, trigger: &TriggerMeta) -> bool {
    if !trigger.is_constraint || !trigger.deferrable {
      return false;
    }
    let key = (schema_id, trigger.name.as_str().to_ascii_lowercase());
    if let Some(&mode) = self.name_override.get(&key) {
      return mode;
    }
    if let Some(all) = self.all_override {
      return all;
    }
    trigger.initially_deferred
  }

  /// Whether all statement frames, deferred queues, and mode overrides are empty.
  #[inline]
  pub(crate) fn is_clean(&self) -> bool {
    self.query_stack.is_empty()
      && self.deferred_queue.is_empty()
      && self.deferred_scope_li.is_empty()
      && self.scope_index_map.is_empty()
      && self.deferred_fired.is_empty()
      && self.fired_undo_li.is_empty()
      && self.all_override.is_none()
      && self.name_override.is_empty()
      && self.savepoint_li.is_empty()
  }

  /// Whether any unfired deferred trigger events remain in this transaction.
  pub(crate) fn has_pending_deferred(&self) -> bool {
    self.deferred_fired.iter().any(|&fired| !fired)
  }

  /// Records a savepoint watermark over the deferred queue and constraint modes.
  pub(crate) fn savepoint(&mut self, name: &str) {
    self.savepoint_li.push(AfterSavepointMark {
      name: name.to_owned(),
      deferred_len: self.deferred_queue.len(),
      scope_len: self.deferred_scope_li.len(),
      fired_undo_len: self.fired_undo_li.len(),
      all_override: self.all_override,
      name_override: self.name_override.clone(),
    });
  }

  /// Releases `name` and any nested savepoints established after it.
  pub(crate) fn release_savepoint(&mut self, name: &str) {
    if let Some(pos) = self.savepoint_li.iter().rposition(|mark| mark.name == name) {
      self.savepoint_li.truncate(pos);
    }
  }

  /// Updates `SET CONSTRAINTS` overrides for `ALL` or explicit schema-qualified trigger names.
  pub(crate) fn set_constraints_mode(
    &mut self,
    all: bool,
    key_li: &[(SchemaId, String)],
    deferred: bool,
  ) {
    if all {
      self.all_override = Some(deferred);
      self.name_override.clear();
    } else {
      for (schema_id, name) in key_li {
        self
          .name_override
          .insert((*schema_id, name.to_ascii_lowercase()), deferred);
      }
    }
  }

  pub(crate) fn intern_deferred_scope(
    &mut self,
    table_id: u64,
    table_meta: &Rc<TableMeta>,
    trigger_set: &Rc<TriggerSet>,
    trigger: &TriggerMeta,
  ) -> u32 {
    let key = (
      table_id,
      trigger.oid,
      trigger.name.as_str().to_ascii_lowercase(),
    );
    if let Some(&queue_scope) = self.scope_index_map.get(&key) {
      return queue_scope;
    }
    let queue_scope = u32::try_from(self.deferred_scope_li.len()).unwrap_or(u32::MAX);
    self.deferred_scope_li.push(DeferredScope {
      table_id,
      table_meta: Rc::clone(table_meta),
      trigger_set: Rc::clone(trigger_set),
      trigger: trigger.clone(),
    });
    self.scope_index_map.insert(key, queue_scope);
    queue_scope
  }

  /// Enqueues one deferred constraint trigger event without holding a `RefCell`
  /// borrow across `.await`.
  pub(crate) async fn push_deferred(
    state: &Rc<RefCell<Self>>,
    scope: DeferredScope,
    event: Event,
    old: Option<RowImage>,
    new: Option<RowImage>,
  ) -> Result<(), Tier2Error> {
    let (queue_scope, mut queue, mut spill) = {
      let mut guard = state.borrow_mut();
      let queue_scope = guard.intern_deferred_scope(
        scope.table_id,
        &scope.table_meta,
        &scope.trigger_set,
        &scope.trigger,
      );
      (
        queue_scope,
        replace(&mut guard.deferred_queue, AfterQueue::new(0)),
        take(&mut guard.deferred_spill),
      )
    };
    let res = queue
      .push(
        &mut spill,
        AfterEvent {
          queue_scope,
          event,
          target_col_li_idx: 0,
          old,
          new,
        },
      )
      .await;
    {
      let mut guard = state.borrow_mut();
      guard.deferred_queue = queue;
      guard.deferred_spill = spill;
      if res.is_ok() {
        guard.deferred_fired.push(false);
      }
    }
    res.map_err(trigger_host_error)
  }

  /// Truncates deferred events and restores `SET CONSTRAINTS` modes back to
  /// savepoint `name`.
  pub(crate) async fn rollback_to(state: &Rc<RefCell<Self>>, name: &str) -> Result<(), Tier2Error> {
    let (target_len, mut queue, mut spill) = {
      let mut guard = state.borrow_mut();
      let Some(pos) = guard
        .savepoint_li
        .iter()
        .rposition(|mark| mark.name == name)
      else {
        return Ok(());
      };
      let mark = guard.savepoint_li[pos].clone();
      guard.savepoint_li.truncate(pos + 1);
      while guard.fired_undo_li.len() > mark.fired_undo_len {
        if let Some(ev_idx) = guard.fired_undo_li.pop()
          && let Some(slot) = guard.deferred_fired.get_mut(ev_idx)
        {
          *slot = false;
        }
      }
      guard.deferred_fired.truncate(mark.deferred_len);
      guard.deferred_scope_li.truncate(mark.scope_len);
      let scope_len_u32 = u32::try_from(mark.scope_len).unwrap_or(u32::MAX);
      guard
        .scope_index_map
        .retain(|_, &mut sid| sid < scope_len_u32);
      guard.all_override = mark.all_override;
      guard.name_override = mark.name_override;
      (
        mark.deferred_len,
        replace(&mut guard.deferred_queue, AfterQueue::new(0)),
        take(&mut guard.deferred_spill),
      )
    };
    let res = queue.truncate(target_len, &mut spill).await;
    {
      let mut guard = state.borrow_mut();
      guard.deferred_queue = queue;
      guard.deferred_spill = spill;
    }
    res.map_err(trigger_host_error)
  }

  /// Clears all statement frames, deferred events, spill segments and modes on
  /// transaction commit or rollback.
  pub(crate) async fn clear_all(state: &Rc<RefCell<Self>>) {
    let (frame_li, mut def_queue, mut def_spill) = {
      let mut guard = state.borrow_mut();
      let work_mem = guard.work_mem;
      let frame_li = take(&mut guard.query_stack);
      let def_queue = replace(&mut guard.deferred_queue, AfterQueue::new(work_mem));
      let def_spill = take(&mut guard.deferred_spill);
      guard.deferred_scope_li.clear();
      guard.scope_index_map.clear();
      guard.deferred_fired.clear();
      guard.fired_undo_li.clear();
      guard.all_override = None;
      guard.name_override.clear();
      guard.savepoint_li.clear();
      (frame_li, def_queue, def_spill)
    };
    for mut frame in frame_li {
      if let Err(err) = frame.queue.clear(&mut frame.spill).await {
        log::warn!("after-trigger query frame cleanup failed: {err}");
      }
    }
    if let Err(err) = def_queue.clear(&mut def_spill).await {
      log::warn!("after-trigger deferred queue cleanup failed: {err}");
    }
  }

  pub(crate) fn next_pending_idx(
    &self,
    filter_key_li: Option<&[(SchemaId, String)]>,
  ) -> Option<usize> {
    if !self.has_pending_deferred() {
      return None;
    }
    match filter_key_li {
      None => self.deferred_fired.iter().position(|&fired| !fired),
      Some(key_li) => {
        if key_li.is_empty() {
          return None;
        }
        self.deferred_fired.iter().position(|&fired| !fired)
      }
    }
  }

  pub(crate) fn is_event_pending(
    &self,
    ev_idx: usize,
    filter_key_li: Option<&[(SchemaId, String)]>,
    queue_scope: u32,
  ) -> bool {
    if self.deferred_fired.get(ev_idx).copied() != Some(false) {
      return false;
    }
    let Some(key_li) = filter_key_li else {
      return true;
    };
    let Some(scope) = self.deferred_scope_li.get(queue_scope as usize) else {
      return false;
    };
    key_li.iter().any(|(schema_id, name)| {
      scope.table_meta.schema_id == *schema_id
        && scope.trigger.name.as_str().eq_ignore_ascii_case(name)
    })
  }

  pub(crate) fn mark_event_fired(&mut self, ev_idx: usize) {
    if let Some(slot) = self.deferred_fired.get_mut(ev_idx)
      && !*slot
    {
      *slot = true;
      self.fired_undo_li.push(ev_idx);
    }
  }

  pub(crate) fn unmark_fired_since(&mut self, undo_mark: usize) {
    while self.fired_undo_li.len() > undo_mark {
      if let Some(ev_idx) = self.fired_undo_li.pop()
        && let Some(slot) = self.deferred_fired.get_mut(ev_idx)
      {
        *slot = false;
      }
    }
  }

  pub(crate) async fn read_deferred_batch(
    state: &Rc<RefCell<Self>>,
    cursor: &mut AfterQueueCursor,
  ) -> Result<Option<(usize, Vec<AfterEvent>)>, Tier2Error> {
    let (queue, spill) = {
      let mut guard = state.borrow_mut();
      (
        replace(&mut guard.deferred_queue, AfterQueue::new(0)),
        take(&mut guard.deferred_spill),
      )
    };
    let res = cursor.next_batch(&queue, &spill).await;
    {
      let mut guard = state.borrow_mut();
      guard.deferred_queue = queue;
      guard.deferred_spill = spill;
    }
    res.map_err(trigger_host_error)
  }

  pub(crate) async fn reclaim_if_all_fired(state: &Rc<RefCell<Self>>) {
    let should_reclaim = {
      let guard = state.borrow();
      guard.savepoint_li.is_empty()
        && !guard.deferred_queue.is_empty()
        && !guard.has_pending_deferred()
    };
    if !should_reclaim {
      return;
    }
    let (mut queue, mut spill) = {
      let mut guard = state.borrow_mut();
      let work_mem = guard.work_mem;
      guard.deferred_scope_li.clear();
      guard.scope_index_map.clear();
      guard.deferred_fired.clear();
      guard.fired_undo_li.clear();
      (
        replace(&mut guard.deferred_queue, AfterQueue::new(work_mem)),
        take(&mut guard.deferred_spill),
      )
    };
    if let Err(err) = queue.clear(&mut spill).await {
      log::warn!("deferred queue reclaim failed: {err}");
    }
  }
}
