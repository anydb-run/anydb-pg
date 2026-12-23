//! Partition scheme registration and partition child creation.

use core::slice;

use anydb_base::DatabaseId;
use anydb_partition::{Error as PartError, PartitionHost};
use anydb_pg_err::SQLSTATE_CHECK_VIOLATION;
use anydb_spi_kv::KvStore;

use super::{
  super::{
    context::resolve_object_schema,
    partition_spec::{part_bound_from_ast, partition_by_spec},
    prelude::*,
  },
  acl::apply_default_table_acl,
};
use crate::engine::{OrgId, RoleId};

pub(super) struct RegisterPartitionReq<'a, B: KvStore + Clone + 'static> {
  pub(super) engine: &'a EngineCtx<B>,
  pub(super) auth: &'a SessionIdentity,
  pub(super) table_name: &'a str,
  pub(super) meta: &'a TableMeta,
  pub(super) strategy_name: &'a str,
  pub(super) key_name_li: &'a [String],
  pub(super) modulus: Option<u32>,
  pub(super) budget: TimeoutBudget,
}

pub(super) async fn register_partition_scheme<B: KvStore + Clone + 'static>(
  args: RegisterPartitionReq<'_, B>,
) -> PgResult<()> {
  let RegisterPartitionReq {
    engine,
    auth,
    table_name,
    meta,
    strategy_name,
    key_name_li,
    modulus,
    budget,
  } = args;
  let key_col_li: Vec<ColId> = key_name_li
    .iter()
    .filter_map(|name| {
      meta
        .column_li
        .iter()
        .find(|c| c.name.as_str().eq_ignore_ascii_case(name))
        .map(|c| c.col_id)
    })
    .collect();
  if key_col_li.len() != key_name_li.len() {
    let missing = key_name_li
      .iter()
      .find(|name| {
        !meta
          .column_li
          .iter()
          .any(|c| !c.dropped && c.name.as_str().eq_ignore_ascii_case(name))
      })
      .map(String::as_str)
      .unwrap_or_default();
    return Err(pg_error(
      SQLSTATE_UNDEFINED_COLUMN,
      format!("column \"{missing}\" named in partition key does not exist"),
    ));
  }
  if strategy_name.eq_ignore_ascii_case("HASH") && modulus.is_some() {
    let part_cnt = modulus.unwrap_or(4);
    engine
      .tier2
      .create_partition_scheme(
        PartitionRoot {
          org_id: OrgId::new(auth.tenant_id.get()),
          db_id: DatabaseId::new(auth.db_id.get()),
          table: table_name,
          root_table_id: meta.table_id.get(),
          root_phys_table_id: meta.phys_table_id,
        },
        key_col_li.clone(),
        key_kind_li_for(meta, &key_col_li)
          .map_err(|err| pg_error(SQLSTATE_INVALID_OBJECT_DEFINITION, err))?,
        PartitionStrategy::Hash { modulus: part_cnt },
      )
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err))?;
    for rem in 0..part_cnt {
      let child_name = format!("{table_name}_p{rem}");
      let child_meta =
        create_table_from_parent(engine, auth, meta.schema_id, &child_name, meta, budget).await?;
      engine
        .tier2
        .attach_partition(
          PartitionRoot {
            org_id: OrgId::new(auth.tenant_id.get()),
            db_id: DatabaseId::new(auth.db_id.get()),
            table: table_name,
            root_table_id: meta.table_id.get(),
            root_phys_table_id: meta.phys_table_id,
          },
          PartitionChild {
            name: child_name,
            table_id: child_meta.table_id.get(),
            phys_table_id: child_meta.phys_table_id,
            bound: PartBound::Hash {
              modulus: part_cnt,
              remainder: rem,
            },
          },
        )
        .map_err(|err| pg_error(SQLSTATE_INVALID_OBJECT_DEFINITION, err))?;
    }
  } else {
    let strategy = if strategy_name.eq_ignore_ascii_case("RANGE") {
      PartitionStrategy::Range
    } else if strategy_name.eq_ignore_ascii_case("LIST") {
      PartitionStrategy::List
    } else {
      PartitionStrategy::Hash {
        modulus: modulus.unwrap_or(4),
      }
    };
    engine
      .tier2
      .create_partition_scheme(
        PartitionRoot {
          org_id: OrgId::new(auth.tenant_id.get()),
          db_id: DatabaseId::new(auth.db_id.get()),
          table: table_name,
          root_table_id: meta.table_id.get(),
          root_phys_table_id: meta.phys_table_id,
        },
        key_col_li.clone(),
        key_kind_li_for(meta, &key_col_li)
          .map_err(|err| pg_error(SQLSTATE_INVALID_OBJECT_DEFINITION, err))?,
        strategy,
      )
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err))?;
  }
  engine
    .persist_table(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      meta.schema_id,
      table_name,
      budget,
    )
    .await
    .map_err(store_diag)?;
  Ok(())
}

pub(super) async fn create_table_from_parent<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  schema_id: SchemaId,
  name: &str,
  parent: &TableMeta,
  budget: TimeoutBudget,
) -> PgResult<TableMeta> {
  // A partition child owns its own `pg_constraint` rows, so every inherited
  // constraint needs a fresh OID instead of sharing the parent's.
  let mut constraint_li = Vec::with_capacity(parent.constraint_li.len());
  for constraint in &parent.constraint_li {
    let pg_oid = engine
      .alloc_nonzero_oid(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        budget,
      )
      .await
      .map_err(store_diag)?;
    let mut copy = constraint.clone();
    copy.pg_oid = pg_oid;
    constraint_li.push(copy);
  }
  let meta = engine
    .create_table_with_ext(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      CreateTableSpec {
        schema_id,
        name: name.to_owned(),
        column_li: parent.column_li.clone(),
        constraint_li,
        index_li: parent.index_li.clone(),
        owner: RoleId::new(auth.principal_id.get()),
        temporary: false,
        unlogged: false,
      },
      TableExt {
        identity_col: None,
        fk_li: &[],
        temp_owner: None,
      },
      budget,
    )
    .await
    .map_err(store_diag)?;
  engine.catalog.dir.borrow_mut().insert_table(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    name.to_owned(),
    EmbedTable {
      meta: meta.clone(),
      identity_col: None,
      temp_owner: None,
      policy_li: Vec::new(),
      fk_li: Vec::new(),
    },
  );
  Ok(meta)
}

pub(super) struct PartitionChildReq<'a, B: KvStore + Clone + 'static> {
  pub(super) engine: &'a EngineCtx<B>,
  pub(super) auth: &'a SessionIdentity,
  pub(super) search_li: &'a [String],
  pub(super) child_schema_id: SchemaId,
  pub(super) child_name: &'a str,
  pub(super) parent_parts: &'a [String],
  pub(super) bound: &'a PartitionBound,
  pub(super) subpartition: Option<&'a PartitionBy>,
  pub(super) budget: TimeoutBudget,
}

pub(super) async fn create_partition_child<B: KvStore + Clone + 'static>(
  arena: &AstArena<'_>,
  req: PartitionChildReq<'_, B>,
) -> PgResult<()> {
  let PartitionChildReq {
    engine,
    auth,
    search_li,
    child_schema_id,
    child_name,
    parent_parts,
    bound,
    subpartition,
    budget,
  } = req;
  let parent_meta =
    resolve_object_schema(engine, auth, parent_parts, search_li, |schema_id, name| {
      engine
        .catalog
        .dir
        .borrow()
        .table_in(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          schema_id,
          name,
        )
        .is_some()
    })
    .and_then(|(schema_id, name)| {
      engine
        .catalog
        .dir
        .borrow()
        .table_in(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          schema_id,
          &name,
        )
        .map(|e| e.meta.clone())
    })
    .ok_or_else(|| {
      PgDiag::new(
        SQLSTATE_UNDEFINED_TABLE,
        format!(
          "relation \"{}\" does not exist",
          parent_parts.last().map(String::as_str).unwrap_or_default()
        ),
      )
    })?;
  let exists_in_dir = engine
    .catalog
    .dir
    .borrow()
    .table_in(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      child_schema_id,
      child_name,
    )
    .is_some();
  let live_exists = !exists_in_dir
    && engine
      .catalog
      .kv
      .table_exists_by_name(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        child_schema_id,
        child_name,
        budget,
      )
      .await
      .map_err(store_diag)?;
  if exists_in_dir || live_exists {
    return Err(pg_error(
      SQLSTATE_DUPLICATE_TABLE,
      format!("relation \"{child_name}\" already exists"),
    ));
  }
  let sub_part = subpartition
    .map(|part_by| partition_by_spec(arena, part_by))
    .transpose()?;
  let part_dir = engine
    .tier2
    .partition_directory(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      parent_meta.table_id,
    )
    .ok_or_else(|| {
      pg_error(
        SQLSTATE_INVALID_OBJECT_DEFINITION,
        format!("table \"{}\" is not partitioned", parent_meta.name),
      )
    })?;
  let key_kind_li = engine
    .tier2
    .part_snapshot_for_table(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      parent_meta.table_id.get(),
    )
    .map(|snap| snap.key_kind_li)
    .unwrap_or_default();
  let bound = part_bound_from_ast(arena, bound, &key_kind_li)?;
  let candidate = Partition::new(
    PartitionMeta::new(child_name.to_owned(), 0, 0).with_tier_policy(TierPolicy::HOT_ONLY),
    bound.clone(),
  );
  part_dir
    .validate_attach(&[], &candidate)
    .map_err(partition_diag)?;
  if !bound.is_default()
    && let Some(default_part) = part_dir.root().default_part()
  {
    let host = EmbedPartitionHost::new(
      engine,
      auth.tenant_id.get(),
      auth.db_id.get(),
      parent_meta.table_id.get(),
    );
    if host
      .scan_matching_any(
        default_part.meta.phys_table_id,
        slice::from_ref(&bound),
        budget,
      )
      .await
      .map_err(partition_diag)?
      != 0
    {
      let err = PartError::PartitionOverlap {
        existing: default_part.meta.name.clone(),
        incoming: LocalHipStr::from(child_name),
      };
      return Err(partition_diag(err));
    }
  }
  let child_meta = create_table_from_parent(
    engine,
    auth,
    child_schema_id,
    child_name,
    &parent_meta,
    budget,
  )
  .await?;
  engine
    .tier2
    .attach_partition(
      PartitionRoot {
        org_id: OrgId::new(auth.tenant_id.get()),
        db_id: DatabaseId::new(auth.db_id.get()),
        table: parent_meta.name.as_str(),
        root_table_id: parent_meta.table_id.get(),
        root_phys_table_id: parent_meta.phys_table_id,
      },
      PartitionChild {
        name: child_name.to_owned(),
        table_id: child_meta.table_id.get(),
        phys_table_id: child_meta.phys_table_id,
        bound,
      },
    )
    .map_err(|err| pg_error(SQLSTATE_INVALID_OBJECT_DEFINITION, err))?;
  engine
    .persist_table(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      parent_meta.schema_id,
      parent_meta.name.as_str(),
      budget,
    )
    .await
    .map_err(store_diag)?;
  if let Some(sub_part) = sub_part {
    register_partition_scheme(RegisterPartitionReq {
      engine,
      auth,
      table_name: child_name,
      meta: &child_meta,
      strategy_name: &sub_part.strategy,
      key_name_li: &sub_part.key_name_li,
      modulus: sub_part.modulus,
      budget,
    })
    .await?;
  }
  apply_default_table_acl(engine, auth, &child_meta, budget).await?;
  Ok(())
}

/// Translates one partition failure into its PostgreSQL diagnostic.
fn partition_diag(err: PartError) -> Box<PgDiag> {
  match err {
    err @ (PartError::PartitionOverlap { .. } | PartError::DuplicateDefault(_)) => {
      pg_error(SQLSTATE_CHECK_VIOLATION, err.to_string())
    }
    other => pg_error(other.sqlstate(), other.to_string()),
  }
}
