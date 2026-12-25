//! Thin `DmlHostSpi` adapter over the embedded engine's session services.

use core::{
  cell::{Cell, RefCell},
  mem::{replace, take},
};

use anydb_base::DatabaseId;
use anydb_exec::{
  BeforeOutcome, DmlHostSpi, Error as ExecError, PartitionTarget, Result as ExecResult,
  defer_default_for,
};
use anydb_plan::CatalogView;
use anydb_spi_kv::KvStore;
use anydb_trigger::{Enable, Level, ReplRole, TriggerMask, TriggerSet};

use super::{cascade::CascadeState, *};
use crate::{
  engine::{IncomingFk, OrgId},
  tier2::GinSpec,
};

/// Layout of one row handed to a host hook: `(store, projection)`.
type RowView<'a> = (&'a TableStore, &'a [ColId]);

/// Whether the table maintains a unique index guarded by any predicate.
///
/// Compiled predicates are enforced by the index probe, but a negative probe
/// still asserts the absence of a predicate match and needs the table epoch in
/// the serializable read set to prevent a phantom write.
pub(super) fn has_predicated_unique(table: &TableMeta) -> bool {
  table
    .index_li
    .iter()
    .any(|index| index.unique && index.state.maintains_write() && index.pred_raw.is_some())
}

/// Which shared operator owns this host instance.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum HostKind {
  /// `InsertExec`.
  Insert,
  /// `UpdateExec`.
  Update,
  /// `DeleteExec`.
  Delete,
  /// `MergeExec`.
  Merge,
}

/// Construction inputs of one embedded host.
pub(super) struct HostCfg {
  pub(super) table: TableMeta,
  pub(super) store: TableStore,
  pub(super) kind: HostKind,
  pub(super) target_col_li: Vec<ColId>,
  pub(super) conflict_update_col_li: Vec<ColId>,
  pub(super) row_id_li: Vec<i64>,
  pub(super) defer_autoid: bool,
}

/// Embedded host wired into one shared data-modifying operator.
pub(super) struct EmbedDmlHost<'a, B: KvStore + Clone + 'static> {
  pub(super) bridge: &'a BridgeCtx<'a, B>,
  pub(super) table: TableMeta,
  pub(super) full_proj: Vec<ColId>,
  pub(super) kind: HostKind,
  target_col_li: Vec<ColId>,
  conflict_update_col_li: Vec<ColId>,
  row_id_li: Vec<i64>,
  row_id_pos: Cell<usize>,
  defer_autoid: bool,
  repl_role: ReplRole,
  affected_cnt: usize,
  trigger_set: Option<Rc<TriggerSet>>,
  trigger_mask: TriggerMask,
  has_gin: bool,
  pub(super) has_hnsw: bool,
  has_generated: bool,
  has_check: bool,
  /// Positions in `full_proj` of `numeric` columns still marked finite.
  finite_numeric_pos_li: Vec<(usize, ColId)>,
  fk_li: Vec<ForeignKey>,
  fk_cache: Vec<Option<constraint::ResolvedFk>>,
  /// Foreign keys of other tables that reference this one.
  incoming_fk_li: Vec<IncomingFk>,
  incoming_cache: Vec<Option<constraint::ResolvedIncomingFk>>,
  /// Shared per-statement cascade recursion and mutated-table tracker.
  cascade_state: Rc<RefCell<CascadeState>>,
  /// Lazily built routine host leased out by [`HostLease`] while a hook awaits.
  pl_host: Option<RefCell<Option<EmbedRoutineHost<B>>>>,
  capture: TransitionCapture,
  spill: HioSpill,
  /// Per-event mask of row-level `AFTER` triggers.
  row_after_mask: u8,
  /// Whether transition capture needs the old row image.
  need_capture_old: bool,
  /// Whether transition capture needs the new row image.
  need_capture_new: bool,
  /// Active frame index pushed onto `bridge.after_trigger.query_stack`.
  query_frame: Option<usize>,
}

/// Resolves the partitioned root metadata owning one child table.
///
/// Shared GIN and HNSW indexes are registered on the root physical table, so
/// child DML must resolve the same descriptor before deciding whether index
/// maintenance applies.
fn partition_root_meta<B: KvStore + Clone + 'static>(
  bridge: &BridgeCtx<'_, B>,
  table: &TableMeta,
) -> TableMeta {
  let tier2 = &bridge.engine.tier2;
  let (org_id, db_id) = (
    OrgId::new(bridge.auth.tenant_id.get()),
    DatabaseId::new(bridge.auth.db_id.get()),
  );
  let mut root = table.clone();
  for _ in 0..64 {
    let Some(parent_id) = tier2.parent_of_child(org_id, db_id, root.table_id) else {
      break;
    };
    let parent = bridge
      .catalog
      .as_deref()
      .and_then(|cat| cat.table_by_id(parent_id))
      .map(|snap| snap.meta.clone())
      .or_else(|| {
        bridge
          .engine
          .catalog
          .dir
          .borrow()
          .table_by_id(org_id, db_id, parent_id)
          .map(|embed| embed.meta.clone())
      });
    let Some(parent) = parent else {
      break;
    };
    root = parent;
  }
  root
}

/// Registers child-keyed aliases pointing at the shared parent GIN prefixes.
///
/// The child descriptor only carries a non-registrable copy of the parent
/// index, so direct DML on a partition would otherwise skip every GIN write.
/// Each alias keeps the parent physical prefix and index id but maps the
/// indexed column to the child column id, keeping shared postings complete.
fn ensure_partition_gin_alias<B: KvStore + Clone + 'static>(
  bridge: &BridgeCtx<'_, B>,
  child: &TableMeta,
  root: &TableMeta,
) {
  let specs: Vec<GinSpec> = {
    let map = bridge.engine.tier2.gin_map.borrow();
    map
      .iter()
      .filter(|((table_id, _), _)| *table_id == root.table_id.get())
      .filter_map(|((_, index_id), entry)| {
        let parent_col = root.column(entry.col_id)?;
        let child_col = child.column_li.iter().find(|column| {
          !column.dropped
            && column
              .name
              .as_str()
              .eq_ignore_ascii_case(parent_col.name.as_str())
        })?;
        Some(GinSpec {
          table_id: child.table_id.get(),
          index_id: *index_id,
          phys_table_id: entry.phys_table_id,
          col_id: child_col.col_id,
          tokenizer: entry.tokenizer,
          expression: entry.expression,
          index_name: entry.index_name.clone(),
        })
      })
      .collect()
  };
  if bridge
    .gin_pending
    .borrow()
    .has_staged_gin(root.table_id.get())
  {
    bridge
      .gin_pending
      .borrow_mut()
      .stage_partition_aliases(child, root);
  }
  for spec in specs {
    if let Err(err) = bridge.engine.tier2.register_gin_named(spec) {
      log::warn!(
        "partition GIN alias for table {} could not be registered: {err}",
        child.table_id.get()
      );
    }
  }
}

impl<B: KvStore + Clone + 'static> Drop for EmbedDmlHost<'_, B> {
  fn drop(&mut self) {
    if let Some(idx) = self.query_frame.take() {
      self.bridge.after_trigger.borrow_mut().pop_query(idx);
    }
  }
}

impl<'a, B: KvStore + Clone + 'static> EmbedDmlHost<'a, B> {
  /// Root descriptor owning the shared GIN/HNSW indexes of this table.
  pub(super) fn root_index_meta(&self) -> TableMeta {
    partition_root_meta(self.bridge, &self.table)
  }

  pub(super) fn new(bridge: &'a BridgeCtx<'a, B>, cfg: HostCfg) -> Self {
    Self::new_with_cascade(bridge, cfg, Rc::new(RefCell::new(CascadeState::default())))
  }

  pub(super) fn new_with_cascade(
    bridge: &'a BridgeCtx<'a, B>,
    cfg: HostCfg,
    cascade_state: Rc<RefCell<CascadeState>>,
  ) -> Self {
    let HostCfg {
      table,
      store,
      kind,
      target_col_li,
      conflict_update_col_li,
      row_id_li,
      defer_autoid,
    } = cfg;
    let full_proj = store.full_projection();
    let trigger_set = bridge.engine.tier2.trigger_set(table.table_id.get());
    let trigger_mask = trigger_set
      .as_ref()
      .map_or(TriggerMask::EMPTY, |set| set.mask());
    let has_active_trigger = !trigger_mask.is_empty();
    let mut row_after_mask = 0_u8;
    let mut need_capture_old = false;
    let mut need_capture_new = false;
    for item in trigger_set.as_ref().map_or(&[][..], |set| set.trigger_li()) {
      if item.enable == Enable::Disabled || item.timing != Timing::After {
        continue;
      }
      let watched = match kind {
        // An `INSERT ... ON CONFLICT DO UPDATE` runs through the insert host
        // and emits an `Update` row event, so both event kinds belong to it.
        HostKind::Insert => item.event_set.has(Event::Insert) || item.event_set.has(Event::Update),
        HostKind::Update => item.event_set.has(Event::Update),
        HostKind::Delete => item.event_set.has(Event::Delete),
        HostKind::Merge => {
          item.event_set.has(Event::Insert)
            || item.event_set.has(Event::Update)
            || item.event_set.has(Event::Delete)
        }
      };
      if !watched {
        continue;
      }
      if item.level == Level::Row {
        for trigger_event in item.event_set.iter() {
          let bit = event_bit(trigger_event);
          if bit == 0 {
            continue;
          }
          row_after_mask |= bit;
        }
      }
      if item.transition.has_any() {
        need_capture_old |= item.transition.old.is_some();
        need_capture_new |= item.transition.new.is_some();
      }
    }
    let root_table = partition_root_meta(bridge, &table);
    if root_table.table_id != table.table_id {
      ensure_partition_gin_alias(bridge, &table, &root_table);
    }
    let has_gin = bridge.engine.tier2.has_gin(table.table_id.get())
      || bridge
        .gin_pending
        .borrow()
        .has_staged_gin(table.table_id.get());
    let has_hnsw = root_table
      .index_li
      .iter()
      .any(|index| matches!(index.kind, IndexKind::Hnsw { .. }) && index.state.maintains_write());
    let finite_numeric_pos_li: Vec<(usize, ColId)> = full_proj
      .iter()
      .enumerate()
      .filter_map(|(pos, &col_id)| {
        let col = table.column(col_id)?;
        (col.pg_type == SqlType::Numeric && !col.has_non_finite_numeric).then_some((pos, col_id))
      })
      .collect();
    let has_generated = table
      .column_li
      .iter()
      .any(|column| !column.dropped && column.attgenerated != GeneratedKind::None);
    let has_check = table
      .constraint_li
      .iter()
      .any(|constraint| constraint.kind == ConstraintKind::Check && constraint.conenforced);
    let fk_li = util_bridge::table_fk_li(bridge.engine, bridge.auth, table.table_id);
    let incoming_fk_li = if kind == HostKind::Insert && conflict_update_col_li.is_empty() {
      Vec::new()
    } else {
      util_bridge::referencing_fk_li(bridge.engine, bridge.auth, &table)
    };
    let fk_cache = (0..fk_li.len()).map(|_| None).collect();
    let incoming_cache = (0..incoming_fk_li.len()).map(|_| None).collect();
    // `UPDATE` and `DELETE` never consume a catalog default, so only an insert
    // shaped statement pays for the routine host those defaults need.
    let has_default = matches!(kind, HostKind::Insert | HostKind::Merge)
      && table.column_li.iter().any(|column| {
        !column.dropped
          && column.attgenerated == GeneratedKind::None
          && matches!(column.default_val, Some(OwnedDatum::Text(_)))
      });
    let need_pl = has_active_trigger || has_check || has_generated || has_default;
    let pl_host = need_pl
      .then(|| bridge.routine_host())
      .flatten()
      .map(|host| RefCell::new(Some(host)));
    let work_mem = bridge.engine.runtime.work_mem;
    let capture = TransitionCapture::new(need_capture_old, need_capture_new, work_mem);
    Self {
      bridge,
      full_proj,
      table,
      kind,
      target_col_li,
      conflict_update_col_li,
      row_id_li,
      row_id_pos: Cell::new(0),
      defer_autoid,
      repl_role: bridge
        .guc
        .get("session_replication_role")
        .and_then(|raw| ReplRole::parse(raw))
        .unwrap_or_default(),
      affected_cnt: 0,
      trigger_set,
      trigger_mask,
      has_gin,
      has_hnsw,
      has_generated,
      has_check,
      finite_numeric_pos_li,
      fk_li,
      fk_cache,
      incoming_fk_li,
      incoming_cache,
      cascade_state,
      pl_host,
      capture,
      spill: HioSpill::default(),
      row_after_mask,
      need_capture_old,
      need_capture_new,
      query_frame: None,
    }
  }

  /// Installs the row handles reserved for a primary-key-less write.
  pub(super) fn set_row_id_li(&mut self, row_id_li: Vec<i64>) {
    self.row_id_li = row_id_li;
    self.row_id_pos.set(0);
  }

  /// Number of rows the shared operator reported as modified.
  pub(super) const fn affected_cnt(&self) -> usize {
    self.affected_cnt
  }

  /// Fires the statement `BEFORE` trigger chain once, before the target scan.
  pub(super) async fn fire_before_stmt(&mut self, event: DmlEvent) -> PgResult<()> {
    let trig_event = event_of(event);
    if !self
      .trigger_mask
      .has(Timing::Before, Level::Statement, trig_event)
    {
      return Ok(());
    }
    let Some(mut lease) = self.pl_host.as_ref().and_then(HostLease::acquire) else {
      return Ok(());
    };
    let Some(host) = lease.host_mut() else {
      return Ok(());
    };
    let result = self
      .bridge
      .engine
      .tier2
      .fire_statement_with_host(StmtTriggerReq {
        table_id: self.table.table_id.get(),
        meta: &self.table,
        event: trig_event,
        timing: Timing::Before,
        host,
        capture: None,
        spill: &mut self.spill,
        engine: self.bridge.engine,
        budget: self.bridge.budget,
        abort: self.bridge.abort,
      })
      .await
      .map_err(tier2_diag);
    result?;
    Ok(())
  }

  fn next_row_id(&self) -> ExecResult<Handle> {
    let pos = self.row_id_pos.get();
    let Some(value) = self.row_id_li.get(pos) else {
      return Err(ExecError::Invalid("synthetic row id reserve is exhausted"));
    };
    self.row_id_pos.set(pos.saturating_add(1));
    Ok(Handle::Int(*value))
  }

  /// Columns a row trigger must report as modified.
  fn trigger_target_col_li(&self, event: DmlEvent) -> &[ColId] {
    match event {
      DmlEvent::Update => match self.kind {
        HostKind::Insert => &self.conflict_update_col_li,
        HostKind::Update => &self.target_col_li,
        HostKind::Delete | HostKind::Merge => &self.target_col_li,
      },
      DmlEvent::Insert | DmlEvent::Delete => &[],
    }
  }

  /// Builds one catalog-order image from a row in `view`'s layout.
  fn image_for(&self, view: RowView<'_>, row: &[OwnedDatum]) -> RowImage {
    let (store, projection) = view;
    image::image_of(&self.table, store.meta(), projection, row)
  }

  /// Resolves the physical leaf a row must be written to.
  fn route_target(
    &self,
    view: RowView<'_>,
    row: &[OwnedDatum],
  ) -> PgResult<Option<PartitionTarget>> {
    if !self.is_partitioned() {
      return Ok(None);
    }
    let (store, projection) = view;
    let pair_li = image::parent_pairs(&self.table, store.meta(), projection, row);
    let (child_meta, child_store) =
      partition::resolve_target_partition(self.bridge, &self.table, &pair_li)?;
    let projection = image::child_projection(&self.table, &child_meta, &self.full_proj);
    Ok(Some(PartitionTarget {
      store: child_store,
      projection,
      fence: SchemaFence::from_meta(&child_meta),
    }))
  }

  fn is_partitioned(&self) -> bool {
    self.bridge.engine.tier2.is_partitioned(
      self.table.org_id,
      self.table.db_id,
      self.table.table_id,
    )
  }
}

mod spi;

/// Exclusive lease of the lazily built routine host.
///
/// The host is moved out of its cell only for the lifetime of this guard and is
/// put back by [`Drop`], so cancelling a hook future at an await point restores
/// the host state instead of losing it.
struct HostLease<'a, B: KvStore + Clone + 'static> {
  cell: &'a RefCell<Option<EmbedRoutineHost<B>>>,
  host: Option<EmbedRoutineHost<B>>,
}

impl<'a, B: KvStore + Clone + 'static> HostLease<'a, B> {
  fn acquire(cell: &'a RefCell<Option<EmbedRoutineHost<B>>>) -> Option<Self> {
    let host = cell.borrow_mut().take()?;
    Some(Self {
      cell,
      host: Some(host),
    })
  }

  /// Host held by this lease.
  ///
  /// `acquire` only yields a lease when it could take the host out of its
  /// cell, so the empty arm is a defensive guard, never a live state.
  fn host_mut(&mut self) -> Option<&mut EmbedRoutineHost<B>> {
    self.host.as_mut()
  }
}

impl<B: KvStore + Clone + 'static> Drop for HostLease<'_, B> {
  fn drop(&mut self) {
    if let Some(host) = self.host.take() {
      *self.cell.borrow_mut() = Some(host);
    }
  }
}

/// Bit of one trigger event in the row-after masks.
const fn event_bit(event: Event) -> u8 {
  match event {
    Event::Insert => 1,
    Event::Update => 2,
    Event::Delete => 4,
    Event::Truncate => 0,
  }
}

/// Bit of one DML event in the row-after masks.
const fn dml_event_bit(event: DmlEvent) -> u8 {
  match event {
    DmlEvent::Insert => 1,
    DmlEvent::Update => 2,
    DmlEvent::Delete => 4,
  }
}

/// Maps one host event onto the trigger event enum.
const fn event_of(event: DmlEvent) -> Event {
  match event {
    DmlEvent::Insert => Event::Insert,
    DmlEvent::Update => Event::Update,
    DmlEvent::Delete => Event::Delete,
  }
}
