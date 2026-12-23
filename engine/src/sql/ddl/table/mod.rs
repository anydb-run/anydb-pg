//! Table creation and partition-scheme registration.

use core::slice::from_ref;

use anydb_base::DatabaseId;
use anydb_pg_err::SQLSTATE_PROGRAM_LIMIT_EXCEEDED;
use anydb_spi_kv::KvStore;

use super::{
  acl_object::{require_schema_create_acl, require_type_usage_acl},
  acl_owner_to::persist_non_table_owner,
  context::{DdlCtx, enum_oid_of, node_list_part_li, resolve_create_schema, resolve_object_schema},
  parse_table::{ParsedConstraint, like_source_name, parse_table_def, replace_ident},
  partition_spec::partition_by_spec,
  prelude::*,
};
use crate::engine::{
  ObjAclKind, ObjAclTarget, OrgId, RoleId, TableAclGrant, TableAclUpdate, temp_schema_id,
  temp_schema_name,
};

mod acl;
mod ctas;
mod partition;

use acl::apply_default_table_acl;
use ctas::{CtasParseReq, ctas_parsed_table};
use partition::{
  PartitionChildReq, RegisterPartitionReq, create_partition_child, register_partition_scheme,
};

pub(super) async fn exec_create_table<B: KvStore + Clone + 'static>(
  ctx: &DdlCtx<'_, '_, B>,
  def: &TableDef,
) -> PgResult<()> {
  let DdlCtx {
    engine,
    auth,
    arena,
    sql,
    search_li,
    budget,
    temp_owner,
  } = *ctx;
  let raw_slice = def.span.slice(sql);
  // Check if this is a partition child declaration: `CREATE TABLE child PARTITION OF parent ...`.
  if let Some(TablePartition::Of(of)) = &def.partition {
    let child_part_li = node_list_part_li(arena, def.name);
    let (child_schema_id, child_name) =
      resolve_create_schema(engine, auth, &child_part_li, search_li)?;
    let parent_parts = node_list_part_li(arena, of.parent);
    require_schema_create_acl(engine, auth, child_schema_id, budget).await?;
    return create_partition_child(
      arena,
      PartitionChildReq {
        engine,
        auth,
        search_li,
        child_schema_id,
        child_name: &child_name,
        parent_parts: &parent_parts,
        bound: &of.bound,
        subpartition: of.subpartition.as_ref(),
        budget,
      },
    )
    .await;
  }

  let part_li = node_list_part_li(arena, def.name);
  let temp_owner = if def.temporary { temp_owner } else { None };
  let (schema_id, table_name) = if let Some(pid) = temp_owner {
    let schema_id = temp_schema_id(pid);
    let schema_name = temp_schema_name(pid);
    let exists = engine
      .catalog
      .kv
      .get_schema(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        schema_id,
        budget,
      )
      .await
      .map_err(store_diag)?
      .is_some();
    if !exists {
      let schema = SchemaMeta {
        schema_id,
        db_id: DatabaseId::new(auth.db_id.get()),
        name: LocalHipStr::from(schema_name),
        owner_role_id: RoleId::new(auth.principal_id.get()),
      };
      catalog_store::persist_schema_row(
        &engine.catalog.kv,
        OrgId::new(auth.tenant_id.get()),
        &schema,
        budget,
      )
      .await
      .map_err(store_diag)?;
      engine
        .catalog
        .dir
        .borrow_mut()
        .insert_schema(OrgId::new(auth.tenant_id.get()), schema);
    }
    let name = part_li
      .last()
      .cloned()
      .ok_or_else(|| pg_error(SQLSTATE_SYNTAX_ERROR, "missing table name"))?;
    (schema_id, name)
  } else {
    let resolved = resolve_create_schema(engine, auth, &part_li, search_li)?;
    require_schema_create_acl(engine, auth, resolved.0, budget).await?;
    resolved
  };
  let part_clause = match &def.partition {
    Some(TablePartition::By(part_by)) => Some(partition_by_spec(arena, part_by)?),
    _ => None,
  };
  let mut parsed = if def.query.is_some() {
    ctas_parsed_table(CtasParseReq {
      engine,
      auth,
      arena,
      def,
      sql,
      search_li,
      temp_owner,
    })?
  } else {
    let plugin_reg = engine.plugin.reg.borrow();
    parse_table_def(arena, def, sql, &plugin_reg, |part_li| {
      enum_oid_of(engine, auth, part_li, search_li)
    })?
  };
  for col in &parsed.column_li {
    if let Some(enum_oid) = col.enum_type_oid {
      require_type_usage_acl(engine, auth, enum_oid, budget).await?;
    }
  }
  // `CREATE TABLE child (LIKE parent)` is parsed as an empty element list, so
  // materialize the parent columns and NOT NULL constraints here. Like
  // PostgreSQL's default, indexes and unique constraints are not copied.
  if parsed.column_li.is_empty()
    && let Some(source_name) = like_source_name(raw_slice)
  {
    let source = engine
      .catalog
      .dir
      .borrow()
      .table(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        &source_name,
      )
      .map(|entry| entry.meta.clone())
      .ok_or_else(|| {
        PgDiag::new(
          SQLSTATE_UNDEFINED_TABLE,
          format!("relation \"{source_name}\" does not exist"),
        )
      })?;
    parsed.column_li = source
      .column_li
      .iter()
      .filter(|col| !col.dropped)
      .cloned()
      .map(|mut col| {
        if col.attgenerated != GeneratedKind::None
          && let Some(OwnedDatum::Text(expr)) = col.default_val.as_mut()
        {
          let rewritten = replace_ident(expr.as_str(), source.name.as_str(), &table_name);
          *expr = LocalHipStr::from(rewritten.as_str());
        }
        col
      })
      .collect();
    parsed.constraint_li = source
      .constraint_li
      .iter()
      .filter(|item| item.kind == ConstraintKind::NotNull)
      .map(|item| {
        let mut copy = ParsedConstraint::copy_of(item);
        if copy.kind == ConstraintKind::Check
          && let Some(raw) = copy.expr_raw.as_deref()
          && let Ok(expr) = from_utf8(raw)
        {
          copy.expr_raw = Some(replace_ident(expr, source.name.as_str(), &table_name).into_bytes());
        }
        copy
      })
      .collect();
    parsed.index_li = Vec::new();
  }
  parsed.name = table_name;
  // Resolve unqualified `REFERENCES` targets via the statement's `search_path`
  // at DDL time so cross-schema tables sharing a name stay unambiguous.
  let table_schema_name = engine
    .catalog
    .dir
    .borrow()
    .schema_by_id(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      schema_id,
    )
    .map(|schema| schema.name.clone());
  for fk in &mut parsed.fk_li {
    if fk.ref_schema.is_some() {
      continue;
    }
    if fk.ref_table.as_str().eq_ignore_ascii_case(&parsed.name) {
      fk.ref_schema = table_schema_name.clone();
      continue;
    }
    let name_str = fk.ref_table.to_string();
    if let Some((ref_sid, _)) =
      resolve_object_schema(engine, auth, from_ref(&name_str), search_li, |sid, name| {
        engine
          .catalog
          .dir
          .borrow()
          .table_in(
            OrgId::new(auth.tenant_id.get()),
            DatabaseId::new(auth.db_id.get()),
            sid,
            name,
          )
          .is_some()
      })
    {
      fk.ref_schema = engine
        .catalog
        .dir
        .borrow()
        .schema_by_id(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          ref_sid,
        )
        .map(|schema| schema.name.clone());
    }
  }
  let exists_in_dir = engine
    .catalog
    .dir
    .borrow()
    .table_in(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      schema_id,
      &parsed.name,
    )
    .is_some();
  let live_exists = !exists_in_dir
    && engine
      .catalog
      .kv
      .table_exists_by_name(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        schema_id,
        &parsed.name,
        budget,
      )
      .await
      .map_err(store_diag)?;
  if exists_in_dir || live_exists {
    if def.if_not_exists {
      if def.query.is_some() {
        // CTAS uses the duplicate signal to tell dispatch that the relation
        // already existed and its row fill must be skipped.
        return Err(pg_error(
          SQLSTATE_DUPLICATE_TABLE,
          format!("relation \"{}\" already exists", parsed.name),
        ));
      }
      return Ok(());
    }
    return Err(pg_error(
      SQLSTATE_DUPLICATE_TABLE,
      format!("relation \"{}\" already exists", parsed.name),
    ));
  }

  // A serial / identity column owns the sequence PostgreSQL names after it.
  let identity_seq = parsed.identity_col.and_then(|col_id| {
    parsed
      .column_li
      .iter()
      .find(|col| col.col_id == col_id)
      .map(|col| (format!("{}_{}_seq", parsed.name, col.name.as_str()), col_id))
  });
  for idx in &mut parsed.index_li {
    let oid = engine
      .alloc_oid(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        budget,
      )
      .await
      .map_err(store_diag)?;
    idx.pg_oid = oid;
    idx.index_id = IndexId::new(u64::from(oid));
  }
  let mut constraint_li = Vec::with_capacity(parsed.constraint_li.len());
  for constraint in parsed.constraint_li {
    let pg_oid = engine
      .alloc_nonzero_oid(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        budget,
      )
      .await
      .map_err(store_diag)?;
    constraint_li.push(constraint.into_meta(pg_oid));
  }
  let create_res = engine
    .create_table_with_ext(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      CreateTableSpec {
        schema_id,
        name: parsed.name.clone(),
        column_li: parsed.column_li,
        constraint_li,
        index_li: parsed.index_li,
        owner: RoleId::new(auth.principal_id.get()),
        temporary: def.temporary,
        unlogged: def.unlogged,
      },
      TableExt {
        identity_col: parsed.identity_col,
        fk_li: &parsed.fk_li,
        temp_owner,
      },
      budget,
    )
    .await;
  let meta = match create_res {
    Ok(meta) => meta,
    Err(err) => {
      let in_dir = engine
        .catalog
        .dir
        .borrow()
        .table_in(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          schema_id,
          &parsed.name,
        )
        .is_some();
      let exists_now = in_dir
        || engine
          .catalog
          .kv
          .table_exists_by_name(
            OrgId::new(auth.tenant_id.get()),
            DatabaseId::new(auth.db_id.get()),
            schema_id,
            &parsed.name,
            budget,
          )
          .await
          .map_err(catalog_diag)?;
      if def.if_not_exists && exists_now {
        if def.query.is_some() {
          return Err(pg_error(
            SQLSTATE_DUPLICATE_TABLE,
            format!("relation \"{}\" already exists", parsed.name),
          ));
        }
        return Ok(());
      }
      return Err(engine_diag(err));
    }
  };
  engine.catalog.dir.borrow_mut().insert_table(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    parsed.name.clone(),
    EmbedTable {
      meta: meta.clone(),
      identity_col: parsed.identity_col,
      temp_owner,
      policy_li: Vec::new(),
      fk_li: parsed.fk_li,
    },
  );
  if let Some((base_name, col_id)) = identity_seq {
    // PostgreSQL never reuses an existing relation name for the backing
    // sequence: a same-named independent sequence forces a numeric suffix.
    let seq_name = unique_sequence_name(engine, auth, schema_id, &base_name)?;
    let pg_oid = engine
      .alloc_nonzero_oid(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        budget,
      )
      .await
      .map_err(engine_diag)?;
    let entry = SequenceEntry {
      meta: SequenceMeta {
        pg_oid,
        schema_id,
        name: LocalHipStr::from(seq_name.as_str()),
        start: 1,
        increment: 1,
        min_value: 1,
        max_value: i64::MAX,
        cycle: false,
      },
      owned_by: Some((meta.table_id, col_id)),
      binds_column_auto_id: true,
      current_val: 0,
      called: false,
      revision: 0,
    };
    catalog_store::persist_sequence_row(
      &engine.catalog.kv,
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      &entry,
      budget,
    )
    .await
    .map_err(engine_diag)?;
    persist_non_table_owner(
      engine,
      auth,
      ObjAclKind::Sequence,
      u64::from(pg_oid.get()),
      RoleId::new(auth.principal_id.get()),
      budget,
    )
    .await?;
    let def_seq_li = engine.catalog.acl.borrow().matching_default_grantee_li(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      RoleId::new(auth.principal_id.get()),
      schema_id,
      1,
    );
    if !def_seq_li.is_empty() {
      let grant_li: Vec<TableAclGrant> = def_seq_li
        .into_iter()
        .map(|(role_id, bits)| TableAclGrant {
          role_id,
          bits,
          grant_option_bits: 0,
          grantor: RoleId::new(auth.principal_id.get()),
        })
        .collect();
      let target = ObjAclTarget {
        org_id: OrgId::new(auth.tenant_id.get()),
        db_id: DatabaseId::new(auth.db_id.get()),
        kind: ObjAclKind::Sequence,
        obj_id: u64::from(pg_oid.get()),
      };
      let merged_li = catalog_store::persist_obj_acl(
        &engine.catalog.kv,
        target,
        TableAclUpdate::Full(grant_li),
        false,
        budget,
      )
      .await
      .map_err(engine_diag)?;
      engine
        .catalog
        .acl
        .borrow_mut()
        .set_obj_acl(target, &merged_li, !merged_li.is_empty());
    }
    engine.catalog.dir.borrow_mut().insert_sequence(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      entry,
    );
  }

  if let Some(part_clause) = part_clause {
    register_partition_scheme(RegisterPartitionReq {
      engine,
      auth,
      table_name: &parsed.name,
      meta: &meta,
      strategy_name: &part_clause.strategy,
      key_name_li: &part_clause.key_name_li,
      modulus: part_clause.modulus,
      budget,
    })
    .await?;
  }
  apply_default_table_acl(engine, auth, &meta, budget).await?;
  Ok(())
}

/// Finds a free relation name in one schema, appending an increasing suffix.
///
/// The identity sequence must own its name exclusively, so an existing
/// same-named sequence, table or view forces a numeric suffix instead of
/// sharing a name that PostgreSQL would reject.
fn unique_sequence_name<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  schema_id: SchemaId,
  base: &str,
) -> PgResult<String> {
  let dir = engine.catalog.dir.borrow();
  let is_free = |name: &str| {
    dir
      .sequence_in(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        schema_id,
        name,
      )
      .is_none()
      && dir
        .table_in(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          schema_id,
          name,
        )
        .is_none()
      && dir
        .view_in(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          schema_id,
          name,
        )
        .is_none()
  };
  if is_free(base) {
    return Ok(base.to_owned());
  }
  for suffix in 1_u32..=u32::MAX {
    let candidate = format!("{base}{suffix}");
    if is_free(&candidate) {
      return Ok(candidate);
    }
  }
  Err(pg_error(
    SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
    format!("no free sequence name for \"{base}\""),
  ))
}
