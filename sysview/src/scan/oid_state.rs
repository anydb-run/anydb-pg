use super::*;

/// Point lookup of one column default by its own derived OID.
pub(super) fn attrdef_oid_state<S: MetaSource>(
  source: &S,
  ctx: &SysContext,
  scope_li: &[Scope],
  oid: u32,
) -> State {
  if oid < crate::OID_START {
    return State::Done;
  }
  for scope in scope_li {
    let oid_map = cached_db_oid_map(ctx, source, scope.org, scope.db);
    let Some((_, _, table_oid, col_id)) = oid_map.find_attr(oid) else {
      continue;
    };
    let Some(table) = source.table_by_oid(scope.org, scope.db, table_oid) else {
      continue;
    };
    if let Some(slot) = table
      .meta
      .column_li
      .iter()
      .position(|col| !col.dropped && col.default_val.is_some() && col.col_id.get() == col_id)
      && let Some((row, _)) = attrdef_row(&table, slot, &oid_map)
    {
      return State::Buffer {
        row_li: vec![row],
        next: 0,
      };
    }
  }
  State::Done
}

/// Point lookup of one row-security policy by its own derived OID.
pub(super) fn policy_oid_state<S: MetaSource>(
  source: &S,
  ctx: &SysContext,
  scope_li: &[Scope],
  oid: u32,
) -> State {
  if oid < crate::OID_START {
    return State::Done;
  }
  for scope in scope_li {
    let oid_map = cached_db_oid_map(ctx, source, scope.org, scope.db);
    let Some((_, _, table_oid, slot)) = oid_map.find_policy(oid) else {
      continue;
    };
    let Some(table) = source.table_by_oid(scope.org, scope.db, table_oid) else {
      continue;
    };
    if let Some((row, _)) = policy_row(source, &table, slot as usize, scope, &oid_map) {
      return State::Buffer {
        row_li: vec![row],
        next: 0,
      };
    }
  }
  State::Done
}

/// Point lookup of one user or foreign-key trigger by its own OID.
pub(super) fn trigger_oid_state<S: MetaSource>(
  source: &S,
  ctx: &SysContext,
  scope_li: &[Scope],
  oid: u32,
) -> State {
  for scope in scope_li {
    if let Some(trigger) = source
      .trigger_li(scope.org, scope.db)
      .into_iter()
      .find(|trigger| trigger.oid == oid)
    {
      return State::Buffer {
        row_li: vec![user_trigger_row(&trigger)],
        next: 0,
      };
    }
    if oid < crate::OID_START {
      continue;
    }
    let oid_map = cached_db_oid_map(ctx, source, scope.org, scope.db);
    let Some((_, _, table_oid, slot)) = oid_map.find_trigger(oid) else {
      continue;
    };
    let Some(table) = source.table_by_oid(scope.org, scope.db, table_oid) else {
      continue;
    };
    let row_ctx = TableRowCtx {
      kind: CatalogKind::Trigger,
      source,
      scope: *scope,
      oid_map: &oid_map,
    };
    if let Some((row, _)) = trigger_row(&row_ctx, &table, slot as usize) {
      return State::Buffer {
        row_li: vec![row],
        next: 0,
      };
    }
  }
  State::Done
}

fn table_needs_derived_oid(kind: CatalogKind, table: &TableSnapshot) -> bool {
  match kind {
    CatalogKind::AttrDef => table
      .meta
      .column_li
      .iter()
      .any(|col| !col.dropped && col.default_val.is_some()),
    CatalogKind::Policy => !table.policy_li.is_empty(),
    CatalogKind::Trigger => !table.fk_li.is_empty(),
    CatalogKind::Index
    | CatalogKind::IndexView
    | CatalogKind::StatAllIndex
    | CatalogKind::StatioAllIndex
    | CatalogKind::Constraint => missing_pk_constraint(table).is_some(),
    _ => false,
  }
}

pub(super) fn point_table_state<S: MetaSource>(
  kind: CatalogKind,
  table: TableSnapshot,
  source: &S,
  ctx: &SysContext,
) -> State {
  let scope = Scope {
    org: table.meta.org_id,
    db: table.meta.db_id,
  };
  let schema = source
    .schema_by_id(scope.org, scope.db, table.meta.schema_id)
    .map_or_else(|| String::from("public"), |schema| schema.name.to_string());
  let oid_map = if table_needs_derived_oid(kind, &table) {
    cached_db_oid_map(ctx, source, scope.org, scope.db)
  } else {
    Rc::new(DerivedOidMap::default())
  };
  let row_ctx = TableRowCtx {
    kind,
    source,
    scope,
    oid_map: &oid_map,
  };
  let mut row_li = Vec::new();
  let mut inner = 0;
  while let Some((row, next_inner)) = table_row_as(&row_ctx, &table, inner, &schema) {
    row_li.push(row);
    inner = next_inner;
  }
  State::Buffer { row_li, next: 0 }
}

pub(super) fn schema_id_from_pg_oid(oid: u32) -> Option<SchemaId> {
  match oid {
    11 => Some(SchemaId::new(0)),
    2_200 => Some(SchemaId::new(1)),
    13_207 => Some(SchemaId::new(u64::MAX)),
    13_208 => Some(SchemaId::new(u64::MAX - 1)),
    other if other >= 16_384 => Some(SchemaId::new(2 + u64::from(other.saturating_sub(16_384)))),
    _ => None,
  }
}

// --- row builders ----------------------------------------------------------

pub(super) fn schema_name_for<S: MetaSource>(
  source: &S,
  scope: Scope,
  schema_id: SchemaId,
) -> String {
  source
    .schema_by_id(scope.org, scope.db, schema_id)
    .map(|schema| schema.name.to_string())
    .unwrap_or_else(|| {
      String::from(if schema_id.get() == 0 {
        PG_CATALOG
      } else {
        "public"
      })
    })
}

pub(super) fn view_row_for<S: MetaSource>(
  kind: CatalogKind,
  source: &S,
  scope: Scope,
  view: &ViewMeta,
) -> Row {
  let schema = schema_name_for(source, scope, view.schema_id);
  let owner = owner_role_name(source, scope, view.schema_id);
  let definition = source
    .view_definition(scope.org, scope.db, view.view_id)
    .unwrap_or_default();
  match kind {
    CatalogKind::View => vec![
      datum::text(schema),
      datum::text(view.name.as_str()),
      datum::text(owner),
      datum::text(definition),
    ],
    CatalogKind::MatView => vec![
      datum::text(schema),
      datum::text(view.name.as_str()),
      datum::text(owner),
      OwnedDatum::Null,
      datum::boolean(false),
      datum::boolean(true),
      datum::text(definition),
    ],
    _ => Vec::new(),
  }
}

pub(super) fn sequence_row_for<S: MetaSource>(
  kind: CatalogKind,
  source: &S,
  scope: Scope,
  sequence: &SequenceMeta,
  oid: u32,
) -> Row {
  let schema = schema_name_for(source, scope, sequence.schema_id);
  let owner = owner_role_name(source, scope, sequence.schema_id);
  match kind {
    CatalogKind::Sequence => vec![
      datum::oid(oid),
      datum::oid(OidMap::INT8),
      datum::int(sequence.start),
      datum::int(sequence.increment),
      datum::int(sequence.max_value),
      datum::int(sequence.min_value),
      datum::int(1),
      datum::boolean(sequence.cycle),
    ],
    CatalogKind::SequenceView => vec![
      datum::text(schema),
      datum::text(sequence.name.as_str()),
      datum::text(owner),
      datum::text("bigint"),
      datum::int(sequence.start),
      datum::int(sequence.min_value),
      datum::int(sequence.max_value),
      datum::int(sequence.increment),
      datum::boolean(sequence.cycle),
      datum::int(1),
      OwnedDatum::Null,
    ],
    _ => Vec::new(),
  }
}

/// Synthesizes role rows from the org role catalog.
///
/// When the source carries no role metadata the scanner falls back to the
/// session's own role, which keeps offline snapshots and existing tests
/// working unchanged.
pub(super) fn database_row<S: MetaSource>(
  source: &S,
  scope: Scope,
  db: &anydb_catalog::DatabaseMeta,
) -> Row {
  vec![
    datum::oid(db.pg_oid),
    datum::text(db.name.as_str()),
    datum::oid(role_pg_oid(source, scope.org, db.owner_role_id)),
    datum::int(i64::from(db.encoding)),
    datum::text(String::from(db.datlocprovider)),
    datum::boolean(db.is_template),
    datum::boolean(db.allow_connections),
    datum::boolean(false),
    datum::int(if db.max_conn == 0 {
      -1
    } else {
      i64::from(db.max_conn)
    }),
    datum::int(0),
    datum::int(0),
    datum::oid(1_663),
    datum::text(db.collate.as_str()),
    datum::text(db.ctype.as_str()),
    datum::text(db.datlocale.as_str()),
    OwnedDatum::Null,
    OwnedDatum::Null,
    format_acl_array_datum(
      source,
      scope.org,
      db.owner_role_id,
      AclBitKind::Database,
      source.obj_acl_grant_li(scope.org, db.db_id, OBJ_ACL_DB, db.db_id.get()),
      true,
    ),
  ]
}

pub(super) fn namespace_row<S: MetaSource>(source: &S, scope: Scope, schema: &SchemaMeta) -> Row {
  vec![
    datum::oid(schema_pg_oid(schema.schema_id)),
    datum::text(schema.name.as_str()),
    datum::oid(role_pg_oid(source, scope.org, schema.owner_role_id)),
    format_acl_array_datum(
      source,
      scope.org,
      schema.owner_role_id,
      AclBitKind::Schema,
      source.obj_acl_grant_li(scope.org, scope.db, OBJ_ACL_SCHEMA, schema.schema_id.get()),
      true,
    ),
  ]
}

/// Builds `pg_default_acl` rows grouped by `(owner, schema, obj_kind)`.
pub(super) fn default_acl_row_li<S: MetaSource>(source: &S, scope_li: &[Scope]) -> Vec<Row> {
  let mut out = Vec::new();
  for scope in scope_li {
    let mut entry_li: Vec<DefaultAclMeta> = source
      .default_acl_li(scope.org, scope.db)
      .iter()
      .copied()
      .filter(|entry| entry.bits != 0)
      .collect();
    entry_li.sort_by_key(|entry| {
      (
        entry.owner_id.get(),
        entry.schema_id.get(),
        entry.obj_kind,
        entry.grantee_id.get(),
      )
    });
    let mut idx = 0;
    while idx < entry_li.len() {
      let head = entry_li[idx];
      let mut grant_li = Vec::new();
      while idx < entry_li.len()
        && entry_li[idx].owner_id == head.owner_id
        && entry_li[idx].schema_id == head.schema_id
        && entry_li[idx].obj_kind == head.obj_kind
      {
        grant_li.push((
          entry_li[idx].grantee_id,
          entry_li[idx].bits,
          0,
          head.owner_id,
        ));
        idx += 1;
      }
      let (bit_kind, obj_type) = match head.obj_kind {
        0 => (AclBitKind::Relation, "r"),
        1 => (AclBitKind::Sequence, "S"),
        2 => (AclBitKind::Routine, "f"),
        _ => (AclBitKind::Relation, "T"),
      };
      let defaclacl =
        format_acl_array_datum(source, scope.org, head.owner_id, bit_kind, &grant_li, false);
      if !matches!(&defaclacl, OwnedDatum::Array(arr) if arr.as_ref().is_empty()) {
        let oid = FIRST_NORMAL_OBJECT_ID.saturating_add(out.len() as u32);
        out.push(vec![
          datum::oid(oid),
          datum::oid(role_pg_oid(source, scope.org, head.owner_id)),
          datum::oid(schema_pg_oid(head.schema_id)),
          datum::text(obj_type),
          defaclacl,
        ]);
      }
    }
  }
  out
}

pub(super) fn setting_row(name: &str, value: &str) -> Row {
  vec![
    datum::text(name),
    datum::text(value),
    OwnedDatum::Null,
    datum::text("Client Connection Defaults"),
    datum::text(name),
    OwnedDatum::Null,
    datum::text("user"),
    datum::text("string"),
    datum::text("default"),
    OwnedDatum::Null,
    OwnedDatum::Null,
    OwnedDatum::Null,
    datum::text(value),
    datum::text(value),
    OwnedDatum::Null,
    OwnedDatum::Null,
    datum::boolean(false),
  ]
}

pub(super) fn dict_row(row_li: DictRowList, index: usize) -> Option<Row> {
  match row_li {
    DictRowList::Type(row_li) => row_li.get(index).map(type_row),
    DictRowList::Operator(row_li) => row_li.get(index).map(operator_row),
    DictRowList::Proc(row_li) => row_li.get(index).map(proc_row),
    DictRowList::Am(row_li) => row_li.get(index).map(|row| {
      vec![
        datum::oid(row.oid),
        datum::text(row.name),
        datum::oid(row.handler),
        datum::text(String::from(row.kind)),
      ]
    }),
    DictRowList::Cast(row_li) => row_li.get(index).map(|row| {
      vec![
        datum::oid(row.oid),
        datum::oid(row.source),
        datum::oid(row.target),
        datum::oid(row.func),
        datum::text(String::from(row.context)),
        datum::text(String::from(row.method)),
      ]
    }),
    DictRowList::Language(row_li) => row_li.get(index).map(|row| {
      vec![
        datum::oid(row.oid),
        datum::text(row.name),
        datum::int(10),
        datum::boolean(row.is_pl),
        datum::boolean(row.trusted),
        datum::oid(row.call),
        datum::oid(0),
        datum::oid(0),
        OwnedDatum::Null,
      ]
    }),
    DictRowList::Collation(row_li) => row_li.get(index).map(|row| {
      vec![
        datum::oid(row.oid),
        datum::text(row.name),
        datum::oid(11),
        datum::int(10),
        datum::text(String::from(row.provider)),
        datum::boolean(true),
        datum::int(i64::from(row.encoding)),
        datum::text(row.collate),
        datum::text(row.ctype),
        datum::text(row.collate),
        OwnedDatum::Null,
        OwnedDatum::Null,
      ]
    }),
    DictRowList::TableSpace(row_li) => row_li.get(index).map(|row| {
      vec![
        datum::oid(row.oid),
        datum::text(row.name),
        datum::int(10),
        OwnedDatum::Null,
        OwnedDatum::Null,
      ]
    }),
    DictRowList::Aggregate(row_li) => row_li.get(index).map(|row| {
      let out = vec![
        datum::oid(row.func),
        datum::text(String::from(row.kind)),
        datum::int(i64::from(row.direct_arg_cnt)),
        datum::oid(row.transfn),
        datum::oid(row.finalfn),
        datum::oid(0),
        datum::oid(0),
        datum::oid(0),
        datum::oid(0),
        datum::oid(0),
        datum::oid(0),
        datum::boolean(false),
        datum::boolean(false),
        datum::text("r"),
        datum::text("r"),
        datum::oid(0),
        datum::oid(row.transtype),
        datum::int(0),
        datum::oid(0),
        datum::int(0),
        OwnedDatum::Null,
        OwnedDatum::Null,
      ];
      out
    }),
    DictRowList::Opclass(row_li) => row_li.get(index).map(|row| {
      vec![
        datum::oid(row.oid),
        datum::oid(row.method),
        datum::text(row.name),
        datum::oid(row.namespace),
        datum::int(10),
        datum::oid(0),
        datum::oid(row.intype),
        datum::boolean(row.is_default),
        datum::oid(0),
      ]
    }),
    DictRowList::Opfamily(row_li) => row_li.get(index).map(|row| {
      vec![
        datum::oid(row.oid),
        datum::oid(row.method),
        datum::text(row.name),
        datum::oid(11),
        datum::int(10),
      ]
    }),
    DictRowList::Amop(row_li) => row_li.get(index).map(|row| {
      vec![
        datum::oid(row.oid),
        datum::oid(row.family),
        datum::oid(row.left),
        datum::oid(row.right),
        datum::int(i64::from(row.strategy)),
        datum::text(String::from(row.purpose)),
        datum::oid(row.operator),
        datum::oid(row.method),
        datum::oid(0),
      ]
    }),
    DictRowList::Amproc(row_li) => row_li.get(index).map(|row| {
      vec![
        datum::oid(row.oid),
        datum::oid(row.family),
        datum::oid(row.left),
        datum::oid(row.right),
        datum::int(i64::from(row.num)),
        datum::oid(row.func),
      ]
    }),
  }
}

pub(super) fn type_row(row: &dict::PgTypeRow) -> Row {
  let nsp_oid = if row.oid >= OidMap::EXT_BASE {
    2_200
  } else {
    11
  };
  vec![
    datum::oid(row.oid),
    datum::text(row.name),
    datum::oid(nsp_oid),
    datum::int(10),
    datum::int(i64::from(row.len)),
    datum::boolean(row.byval),
    datum::text(String::from(row.typtype)),
    datum::text(String::from(row.category)),
    datum::boolean(false),
    datum::boolean(true),
    datum::text(","),
    datum::oid(row.relid),
    datum::oid(row.elem),
    datum::oid(row.array),
    datum::oid(0),
    datum::oid(0),
    datum::oid(0),
    datum::oid(0),
    datum::oid(0),
    datum::oid(0),
    datum::oid(0),
    datum::text(String::from(row.align)),
    datum::text(if row.storage < 0 { "x" } else { "p" }),
    datum::boolean(row.notnull),
    datum::oid(row.basetype),
    datum::int(-1),
    datum::int(0),
    datum::oid(0),
    OwnedDatum::Null,
    OwnedDatum::Null,
    OwnedDatum::Null,
  ]
}

/// Static `pg_type` dictionary rows materialized into generic rows.
pub(super) fn static_type_row_li() -> Vec<Row> {
  let list = dict::dict_row_li(DictKind::Type);
  let mut out = Vec::with_capacity(list.len());
  for index in 0..list.len() {
    if let Some(row) = dict_row(list, index) {
      out.push(row);
    }
  }
  out
}

/// Resolves the `relowner` of a view or sequence through its schema owner,
/// falling back to the database owner when the schema row is unavailable.
pub(super) fn owner_pg_oid<S: MetaSource>(source: &S, scope: Scope, schema_id: SchemaId) -> u32 {
  let role_id = source
    .schema_by_id(scope.org, scope.db, schema_id)
    .map(|schema| schema.owner_role_id)
    .or_else(|| {
      source
        .database_by_id(scope.org, scope.db)
        .map(|database| database.owner_role_id)
    });
  role_id.map_or(10, |role_id| {
    oid_state::role_pg_oid(source, scope.org, role_id)
  })
}

/// Name of the owning role of a schema-scoped object, following the same
/// schema-owner-then-database-owner chain as [`owner_pg_oid`].
///
/// A missing role row renders as the empty name: the catalog has no role to
/// report, and inventing the session user would forge the owner.
pub(super) fn owner_role_name<S: MetaSource>(
  source: &S,
  scope: Scope,
  schema_id: SchemaId,
) -> String {
  let role_id = source
    .schema_by_id(scope.org, scope.db, schema_id)
    .map(|schema| schema.owner_role_id)
    .or_else(|| {
      source
        .database_by_id(scope.org, scope.db)
        .map(|database| database.owner_role_id)
    });
  role_id.map_or(String::new(), |role_id| {
    source
      .role_by_id(scope.org, role_id)
      .map_or(String::new(), |role| role.name.as_str().to_owned())
  })
}
