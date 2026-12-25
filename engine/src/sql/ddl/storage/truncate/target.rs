//! Target resolution, partition expansion and incoming foreign-key checks for `TRUNCATE`.

use anydb_base::DatabaseId;
use anydb_spi_kv::KvStore;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use super::super::super::{
  context::{DdlCtx, node_id_part_li, resolve_object_schema},
  prelude::*,
};
use crate::{
  engine::{OrgId, PRIV_TRUNCATE},
  sql::exec_bridge::check_one_table_priv,
};

/// One logical relation participating in a `TRUNCATE` target set.
pub(super) struct TruncateTarget {
  pub(super) meta: TableMeta,
  pub(super) schema_name: String,
}

/// One incoming foreign key from a table outside the target set.
struct IncomingFkRef {
  parent_name: String,
  child: TableMeta,
  child_schema_name: String,
}

/// Deduplicated `TRUNCATE` target, physical-execution and explicit-table sets.
struct TargetCollector {
  target_li: Vec<TruncateTarget>,
  target_ids: HashSet<TableId>,
  exec_li: Vec<TableMeta>,
  exec_ids: HashSet<TableId>,
  explicit_li: Vec<TableMeta>,
  explicit_ids: HashSet<TableId>,
}

impl TargetCollector {
  fn new() -> Self {
    Self {
      target_li: Vec::new(),
      target_ids: HashSet::new(),
      exec_li: Vec::new(),
      exec_ids: HashSet::new(),
      explicit_li: Vec::new(),
      explicit_ids: HashSet::new(),
    }
  }

  fn push_explicit(&mut self, meta: TableMeta) {
    if self.explicit_ids.insert(meta.table_id) {
      self.explicit_li.push(meta);
    }
  }

  fn push_target(&mut self, meta: TableMeta, schema_name: String) {
    if self.target_ids.insert(meta.table_id) {
      self.target_li.push(TruncateTarget { meta, schema_name });
    }
  }

  fn push_exec(&mut self, meta: TableMeta) {
    if self.exec_ids.insert(meta.table_id) {
      self.exec_li.push(meta);
    }
  }
}

fn schema_name_of<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  schema_id: SchemaId,
) -> String {
  engine
    .catalog
    .dir
    .borrow()
    .schema_by_id(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      schema_id,
    )
    .map_or_else(String::new, |schema| schema.name.to_string())
}

/// Adds one relation and its partition descendants to the logical target set.
///
/// A partitioned parent has no rows of its own, so only its extension
/// snapshots (if any) and its leaf children join the physical swap list. `ONLY`
/// on a partitioned table is rejected like PostgreSQL instead of silently
/// expanding to the children.
fn add_truncate_tree<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  root: TableMeta,
  only: bool,
  targets: &mut TargetCollector,
) -> PgResult<()> {
  let mut work_li = vec![(root, only)];
  let mut visited = HashSet::new();
  while let Some((meta, only)) = work_li.pop() {
    let partitioned = engine.tier2.is_partitioned(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      meta.table_id,
    );
    if partitioned && only {
      return Err(Box::new(
        PgDiag::new(
          SQLSTATE_WRONG_OBJECT_TYPE,
          "cannot truncate only a partitioned table",
        )
        .with_hint(
          "Do not specify the ONLY keyword, or use TRUNCATE ONLY on the partitions directly.",
        ),
      ));
    }
    if !visited.insert(meta.table_id) {
      continue;
    }
    let schema_name = schema_name_of(engine, auth, meta.schema_id);
    targets.push_target(meta.clone(), schema_name);
    if !partitioned {
      targets.push_exec(meta);
      continue;
    }
    let parent_has_ext = !engine
      .tier2
      .gin_snapshot_li_for_table(meta.table_id.get())
      .is_empty()
      || !engine
        .tier2
        .hnsw_snapshot_li_for_table(meta.table_id.get())
        .is_empty();
    if parent_has_ext {
      targets.push_exec(meta.clone());
    }
    let route_li = engine.tier2.partition_child_li(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      meta.table_id,
    );
    let child_li = {
      let dir = engine.catalog.dir.borrow();
      route_li
        .iter()
        .filter_map(|route| {
          dir
            .table_by_id(
              OrgId::new(auth.tenant_id.get()),
              DatabaseId::new(auth.db_id.get()),
              TableId::new(route.table_id),
            )
            .map(|child| child.meta.clone())
        })
        .collect::<Vec<_>>()
    };
    for child in child_li.into_iter().rev() {
      work_li.push((child, false));
    }
  }
  Ok(())
}

/// Collects one deterministic incoming reference per referencing table outside
/// the current target set, ordered by parent then child name.
fn incoming_fk_ref_li<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  target_li: &[TruncateTarget],
  target_ids: &HashSet<TableId>,
) -> Vec<IncomingFkRef> {
  let mut by_schema_table: HashMap<(String, String), usize> =
    HashMap::with_capacity(target_li.len());
  let mut by_table: HashMap<String, Vec<usize>> = HashMap::with_capacity(target_li.len());
  for (idx, target) in target_li.iter().enumerate() {
    let table_key = target.meta.name.as_str().to_ascii_lowercase();
    let schema_key = target.schema_name.to_ascii_lowercase();
    by_schema_table
      .entry((schema_key, table_key.clone()))
      .or_insert(idx);
    by_table.entry(table_key).or_default().push(idx);
  }

  let dir = engine.catalog.dir.borrow();
  let mut out = Vec::new();
  let mut seen_child = HashSet::new();
  for (_, child) in dir.table_li(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
  ) {
    if child.fk_li.is_empty() || target_ids.contains(&child.meta.table_id) {
      continue;
    }
    let matched_target = child.fk_li.iter().find_map(|fk| {
      let table_key = fk.ref_table.as_str().to_ascii_lowercase();
      if let Some(schema) = &fk.ref_schema {
        let schema_key = schema.as_str().to_ascii_lowercase();
        by_schema_table
          .get(&(schema_key, table_key))
          .map(|&idx| &target_li[idx])
      } else {
        by_table
          .get(&table_key)
          .and_then(|idx_li| idx_li.first().map(|&idx| &target_li[idx]))
      }
    });
    let Some(target) = matched_target else {
      continue;
    };
    if !seen_child.insert(child.meta.table_id) {
      continue;
    }
    let child_schema_name = dir
      .schema_by_id(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        child.meta.schema_id,
      )
      .map_or_else(String::new, |schema| schema.name.to_string());
    out.push(IncomingFkRef {
      parent_name: target.meta.name.to_string(),
      child: child.meta.clone(),
      child_schema_name,
    });
  }
  out.sort_by(|left, right| {
    left
      .parent_name
      .cmp(&right.parent_name)
      .then_with(|| left.child_schema_name.cmp(&right.child_schema_name))
      .then_with(|| left.child.name.as_str().cmp(right.child.name.as_str()))
  });
  out
}

fn truncate_fk_ref_error(parent_name: &str, child_name: &str) -> Box<PgDiag> {
  Box::new(
    PgDiag::new(
      SQLSTATE_FEATURE_NOT_SUPPORTED,
      "cannot truncate a table referenced in a foreign key constraint",
    )
    .with_detail(format!(
      "Table \"{child_name}\" references \"{parent_name}\"."
    ))
    .with_hint(format!(
      "Truncate table \"{child_name}\" at the same time, or use TRUNCATE ... CASCADE."
    )),
  )
}

type TruncateTargetOut = (Vec<TruncateTarget>, Vec<TableMeta>);

/// Resolves all explicit, partition-expanded and cascaded `TRUNCATE` targets
/// and validates privileges and incoming foreign keys before any write occurs.
pub(super) fn resolve_truncate_targets<B: KvStore + Clone + 'static>(
  ctx: &DdlCtx<'_, '_, B>,
  trunc: &TruncateStmt,
  cat: &EmbedCatalog,
  backend_pid: i32,
) -> PgResult<TruncateTargetOut> {
  let DdlCtx {
    engine,
    auth,
    arena,
    search_li,
    ..
  } = *ctx;
  let mut targets = TargetCollector::new();
  let only_li = arena.list_slice(trunc.only_li);
  for id in arena.list_slice(trunc.table_li) {
    let only = only_li.contains(id);
    let part_li = node_id_part_li(arena, *id);
    let Some(tname) = part_li.last().cloned() else {
      continue;
    };
    let resolved = resolve_object_schema(engine, auth, &part_li, search_li, |schema_id, name| {
      let dir = engine.catalog.dir.borrow();
      dir
        .table_in(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          schema_id,
          name,
        )
        .is_some()
        || dir
          .view_in(
            OrgId::new(auth.tenant_id.get()),
            DatabaseId::new(auth.db_id.get()),
            schema_id,
            name,
          )
          .is_some()
    });
    let Some((schema_id, name)) = resolved else {
      return Err(Box::new(PgDiag::new(
        SQLSTATE_UNDEFINED_TABLE,
        format!("relation \"{tname}\" does not exist"),
      )));
    };
    let meta = {
      let dir = engine.catalog.dir.borrow();
      dir
        .table_in(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          schema_id,
          &name,
        )
        .map(|entry| entry.meta.clone())
    };
    let Some(meta) = meta else {
      return Err(pg_error(
        SQLSTATE_WRONG_OBJECT_TYPE,
        format!("\"{name}\" is not a table"),
      ));
    };
    targets.push_explicit(meta.clone());
    add_truncate_tree(engine, auth, meta, only, &mut targets)?;
  }
  for meta in &targets.explicit_li {
    check_one_table_priv(engine, auth, Some(cat), meta, PRIV_TRUNCATE, backend_pid)?;
  }

  // Resolve incoming foreign keys to a fixpoint so every cascaded relation and
  // partition is validated before any physical truncation begins.
  loop {
    let incoming_li = incoming_fk_ref_li(engine, auth, &targets.target_li, &targets.target_ids);
    let Some(first) = incoming_li.first() else {
      break;
    };
    if !trunc.cascade {
      return Err(truncate_fk_ref_error(
        &first.parent_name,
        first.child.name.as_str(),
      ));
    }
    for incoming in incoming_li {
      if targets.target_ids.contains(&incoming.child.table_id) {
        continue;
      }
      check_one_table_priv(
        engine,
        auth,
        Some(cat),
        &incoming.child,
        PRIV_TRUNCATE,
        backend_pid,
      )?;
      add_truncate_tree(engine, auth, incoming.child, false, &mut targets)?;
    }
  }

  Ok((targets.target_li, targets.exec_li))
}
