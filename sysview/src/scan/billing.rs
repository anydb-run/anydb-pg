use super::{stream::system_schema_row, *};

mod stream;
use crate::oid::{cached_db_oid_map, derived_rel_type, missing_pk_constraint};

pub(super) fn resolve_state<S: MetaSource>(
  spec: &'static RelationSpec,
  source: &S,
  ctx: &SysContext,
  scope_li: &[Scope],
  lookup: &Lookup,
) -> State {
  match spec.source {
    RelSource::Dictionary(kind) => {
      if let Some(state) = super::dict_state::dict_state(source, ctx, scope_li, lookup, kind) {
        return state;
      }
      let row_li = dict::dict_row_li(kind);
      match lookup.oid {
        Some(oid) => match row_li.index_of(oid) {
          Some(index) => match dict_row(row_li, index) {
            Some(row) => State::Buffer {
              row_li: vec![row],
              next: 0,
            },
            None => State::Done,
          },
          None => State::Done,
        },
        None => State::Dict { row_li, index: 0 },
      }
    }
    RelSource::Catalog(CatalogKind::DbRoleSetting) if lookup.is_point() => State::Buffer {
      row_li: db_role_setting_row_li(source, ctx, scope_li),
      next: 0,
    },
    RelSource::Catalog(CatalogKind::DbRoleSetting) => {
      let mut db_org_li = Vec::with_capacity(scope_li.len());
      let mut seen = HashSet::default();
      for pos in scope_li {
        if seen.insert(pos.org) {
          db_org_li.push(pos.org);
        }
      }
      State::DbRoleSetting(Box::new(DbRoleSettingCursor {
        db_org_li,
        role_org_li: role_org_li(ctx, source, scope_li),
        org_index: 0,
        index: 0,
        in_roles: false,
      }))
    }
    RelSource::Catalog(CatalogKind::AuthId) if !ctx.session.is_superuser => State::Done,
    RelSource::Catalog(kind)
      if matches!(
        kind,
        CatalogKind::Role | CatalogKind::AuthId | CatalogKind::AuthMember
      ) && lookup.oid.is_some() =>
    {
      State::Buffer {
        row_li: role_row_li(kind, spec.name, ctx, lookup, source, scope_li),
        next: 0,
      }
    }
    RelSource::Catalog(CatalogKind::AuthMember) => State::AuthMember(Box::new(AuthMemberCursor {
      org_li: role_org_li(ctx, source, scope_li),
      org_index: 0,
      index: 0,
      oid_by_name: HashMap::default(),
      loaded: false,
    })),
    RelSource::Catalog(kind @ (CatalogKind::Role | CatalogKind::AuthId)) => {
      State::Role(Box::new(RoleCursor {
        kind,
        org_li: role_org_li(ctx, source, scope_li),
        org_index: 0,
        index: 0,
      }))
    }
    RelSource::Catalog(kind) => resolve_catalog_state(kind, source, ctx, scope_li, lookup),
    RelSource::Information(kind) => match kind {
      InfoKind::Schema => State::InfoSchema { scope: 0, index: 0 },
      InfoKind::View => State::InfoView { scope: 0, index: 0 },
      InfoKind::Table => State::InfoTable {
        scope: 0,
        index: 0,
        phase: 0,
      },
      InfoKind::Column => State::InfoColumn {
        scope: 0,
        index: 0,
        phase: 0,
        table: None,
        inner: 0,
      },
      InfoKind::KeyColumnUsage => State::InfoKeyColumn {
        scope: 0,
        index: 0,
        table: None,
        constraint: 0,
        column: 0,
      },
      InfoKind::ReferentialConstraint => State::InfoReferential {
        scope: 0,
        index: 0,
        table: None,
        fk: 0,
      },
      InfoKind::Trigger => State::InfoTrigger(Box::new(InfoTriggerCursor {
        scope: 0,
        index: 0,
        table: None,
        fk: 0,
        event: 0,
        phase: 0,
        triggers: None,
        trigger: 0,
        trigger_event: 0,
      })),
      InfoKind::Sequence => State::InfoSequence { scope: 0, index: 0 },
      InfoKind::Routine => State::InfoRoutine {
        scope: 0,
        index: 0,
        phase: 0,
        routines: None,
      },
      InfoKind::Parameter => State::InfoParameter {
        scope: 0,
        index: 0,
        arg: 0,
        phase: 0,
        routines: None,
      },
      InfoKind::RoleTableGrant => State::InfoRoleGrant(Box::new(InfoRoleGrantCursor {
        scope: 0,
        index: 0,
        table: None,
        phase: 0,
        entry: 0,
        privilege: 0,
      })),
      _ => State::Info {
        kind,
        scope: 0,
        index: 0,
        table: None,
        inner: 0,
      },
    },
    RelSource::Billing(BillingKind::UsageDaily) => State::Buffer {
      row_li: billing_row_li(BillingKind::UsageDaily, source, ctx, scope_li),
      next: 0,
    },
    RelSource::Billing(BillingKind::UserUsage) if lookup.is_point() => State::Buffer {
      row_li: billing_row_li(BillingKind::UserUsage, source, ctx, scope_li),
      next: 0,
    },
    RelSource::Billing(kind) => {
      let (org_li, scope_set) = match kind {
        BillingKind::OrgUsage => {
          let mut org_li = Vec::new();
          let mut seen = HashSet::default();
          for pos in scope_li {
            if ctx.session.admits(pos.org, pos.db) && seen.insert(pos.org) {
              org_li.push(pos.org);
            }
          }
          for summary in &ctx.usage.org_summary_li {
            if ctx.session.admits(summary.org_id, ctx.session.db_id) && seen.insert(summary.org_id)
            {
              org_li.push(summary.org_id);
            }
          }
          (org_li, HashSet::default())
        }
        BillingKind::UsageHourly => {
          let mut scope_set = HashSet::default();
          for pos in scope_li {
            if ctx.session.admits(pos.org, pos.db) {
              scope_set.insert((pos.org.get(), pos.db.get()));
            }
          }
          (Vec::new(), scope_set)
        }
        _ => (Vec::new(), HashSet::default()),
      };
      State::Billing(Box::new(BillingCursor {
        kind,
        scope_index: 0,
        index: 0,
        org_li,
        scope_set,
      }))
    }
  }
}

/// Resolves a catalog point lookup across every visible scope.
pub(super) fn resolve_catalog_state<S: MetaSource>(
  kind: CatalogKind,
  source: &S,
  ctx: &SysContext,
  scope_li: &[Scope],
  lookup: &Lookup,
) -> State {
  if let Some(oid) = lookup.oid {
    return catalog_oid_state(kind, source, ctx, scope_li, oid);
  }
  if let Some(attrelid) = lookup.attrelid {
    for scope in scope_li {
      if let Some(table) = source.table_by_oid(scope.org, scope.db, attrelid) {
        return point_table_state(kind, table, source, ctx);
      }
    }
    if kind == CatalogKind::Attribute {
      for scope in scope_li {
        if let Some(view) = source.view_by_oid(scope.org, scope.db, attrelid) {
          return State::Buffer {
            row_li: view_attribute_row_li(&view),
            next: 0,
          };
        }
      }
    }
    if kind == CatalogKind::Trigger {
      for scope in scope_li {
        if let Some(view) = source.view_by_oid(scope.org, scope.db, attrelid) {
          let row_li = source
            .trigger_li_for_table(scope.org, scope.db, view.view_id)
            .iter()
            .map(user_trigger_row)
            .collect();
          return State::Buffer { row_li, next: 0 };
        }
      }
    }
    if kind == CatalogKind::Attribute
      && let Some(spec) = relation_by_oid(attrelid)
    {
      return State::Buffer {
        row_li: spec_attribute_row_li(spec),
        next: 0,
      };
    }
    return State::Done;
  }
  if let (Some(name), Some(namespace)) = (&lookup.relname, lookup.relnamespace) {
    let Some(schema_id) = schema_id_from_pg_oid(namespace) else {
      return State::Done;
    };
    for scope in scope_li {
      if let Some(table) = source.table_by_name(scope.org, scope.db, schema_id, name) {
        return point_table_state(kind, table, source, ctx);
      }
    }
    if kind == CatalogKind::Class
      && let Some(row) = lookup_non_table_class_by_name(source, ctx, scope_li, schema_id, name)
    {
      return State::Buffer {
        row_li: vec![row],
        next: 0,
      };
    }
    return State::Done;
  }
  enumeration_state(kind, source, ctx, scope_li)
}

/// Dispatches one `WHERE oid = ...` lookup by the catalog it targets.
pub(super) fn extension_row(ext: ExtensionMeta) -> Row {
  vec![
    datum::oid(ext.oid),
    datum::text(ext.name),
    datum::oid(ext.owner),
    datum::oid(ext.schema_oid),
    datum::boolean(ext.relocatable),
    datum::text(ext.version),
    OwnedDatum::Null,
    OwnedDatum::Null,
  ]
}

pub(super) fn catalog_oid_state<S: MetaSource>(
  kind: CatalogKind,
  source: &S,
  ctx: &SysContext,
  scope_li: &[Scope],
  oid: u32,
) -> State {
  let local_scope_li: Vec<Scope> = scope_li
    .iter()
    .copied()
    .filter(|scope| scope.org == ctx.session.org_id && scope.db == ctx.session.db_id)
    .collect();
  match kind {
    CatalogKind::Class => {
      for scope in scope_li {
        if let Some(table) = source.table_by_oid(scope.org, scope.db, oid) {
          let rel_type = derived_rel_type(table.meta.pg_oid);
          return State::Buffer {
            row_li: vec![class_row(source, scope.org, &table, rel_type)],
            next: 0,
          };
        }
      }
      if let Some(row) = lookup_non_table_class_by_oid(source, ctx, scope_li, oid) {
        return State::Buffer {
          row_li: vec![row],
          next: 0,
        };
      }
      State::Done
    }
    CatalogKind::Namespace => {
      if let Some(row) = system_schema_row(match oid {
        11 => 0,
        13_207 => 1,
        13_208 => 2,
        13_209 => 3,
        _ => usize::MAX,
      }) {
        return State::Buffer {
          row_li: vec![row],
          next: 0,
        };
      }
      let Some(schema_id) = schema_id_from_pg_oid(oid) else {
        return State::Done;
      };
      for scope in scope_li {
        if let Some(schema) = source.schema_by_id(scope.org, scope.db, schema_id) {
          return State::Buffer {
            row_li: vec![namespace_row(source, *scope, &schema)],
            next: 0,
          };
        }
      }
      State::Done
    }
    CatalogKind::Database => {
      for scope in scope_li {
        let mut index = 0;
        while let Some(db) = source.database_at(scope.org, index) {
          if db.pg_oid == oid && ctx.session.admits(scope.org, db.db_id) {
            return State::Buffer {
              row_li: vec![database_row(source, *scope, &db)],
              next: 0,
            };
          }
          index += 1;
        }
      }
      State::Done
    }
    CatalogKind::View | CatalogKind::MatView => {
      for scope in scope_li {
        if let Some(view) = source.view_by_oid(scope.org, scope.db, oid) {
          return State::Buffer {
            row_li: vec![view_row_for(kind, source, *scope, &view)],
            next: 0,
          };
        }
      }
      State::Done
    }
    CatalogKind::Sequence | CatalogKind::SequenceView => {
      for scope in scope_li {
        let mut index = 0;
        while let Some(sequence) = source.sequence_at(scope.org, scope.db, index) {
          if sequence_oid(&sequence) == oid {
            return State::Buffer {
              row_li: vec![sequence_row_for(kind, source, *scope, &sequence, oid)],
              next: 0,
            };
          }
          index += 1;
        }
      }
      State::Done
    }
    CatalogKind::Index => index_oid_state(source, ctx, scope_li, oid),
    CatalogKind::Constraint => constraint_oid_state(source, ctx, scope_li, oid),
    CatalogKind::AttrDef => attrdef_oid_state(source, ctx, scope_li, oid),
    CatalogKind::Policy | CatalogKind::PolicyView => policy_oid_state(source, ctx, scope_li, oid),
    CatalogKind::Trigger => trigger_oid_state(source, ctx, scope_li, oid),
    kind if is_table_oid_catalog(kind) => {
      for scope in scope_li {
        if let Some(table) = source.table_by_oid(scope.org, scope.db, oid) {
          return point_table_state(kind, table, source, ctx);
        }
      }
      State::Done
    }
    CatalogKind::Enum => {
      for scope in scope_li {
        let mut index = 0;
        while let Some(item) = source.enum_at(scope.org, scope.db, index) {
          if let Some(label) = item.label_li.iter().find(|label| label.pg_oid == oid) {
            return State::Buffer {
              row_li: vec![enum_label_row(label, &item)],
              next: 0,
            };
          }
          index += 1;
        }
      }
      State::Done
    }
    CatalogKind::Extension => {
      let mut row_li = Vec::new();
      for scope in &local_scope_li {
        row_li.extend(
          source
            .extension_li(scope.org, scope.db)
            .into_iter()
            .filter(|ext| ext.oid == oid)
            .map(extension_row),
        );
      }
      State::Buffer { row_li, next: 0 }
    }
    CatalogKind::Publication => State::Buffer {
      row_li: publication_row_li(source, &local_scope_li)
        .into_iter()
        .filter(|row| matches!(row.first(), Some(OwnedDatum::Oid(value)) if *value == oid))
        .collect(),
      next: 0,
    },
    CatalogKind::PublicationTable => State::Done,
    CatalogKind::PublicationRel => State::Buffer {
      row_li: publication_rel_row_li(source, &local_scope_li)
        .into_iter()
        .filter(|row| matches!(row.first(), Some(OwnedDatum::Oid(value)) if *value == oid))
        .collect(),
      next: 0,
    },
    CatalogKind::Subscription => State::Buffer {
      row_li: subscription_row_li(source, &local_scope_li)
        .into_iter()
        .filter(|row| matches!(row.first(), Some(OwnedDatum::Oid(value)) if *value == oid))
        .collect(),
      next: 0,
    },
    CatalogKind::DefaultAcl => State::Buffer {
      row_li: default_acl_row_li(source, &local_scope_li)
        .into_iter()
        .filter(|row| matches!(row.first(), Some(OwnedDatum::Oid(value)) if *value == oid))
        .collect(),
      next: 0,
    },
    _ => State::Done,
  }
}

pub(super) fn enumeration_state<S: MetaSource>(
  kind: CatalogKind,
  source: &S,
  ctx: &SysContext,
  scope_li: &[Scope],
) -> State {
  let local_scope_li: Vec<Scope> = scope_li
    .iter()
    .copied()
    .filter(|scope| scope.org == ctx.session.org_id && scope.db == ctx.session.db_id)
    .collect();
  match kind {
    CatalogKind::Class => State::Class(Box::new(ClassCursor {
      scope: 0,
      phase: if scope_li.is_empty() { 3 } else { 0 },
      index: 0,
      table: None,
      inner: 0,
    })),
    CatalogKind::Attribute => State::Buffer {
      row_li: attribute_row_li(source, scope_li),
      next: 0,
    },
    CatalogKind::Database => State::Database {
      org_index: 0,
      db_index: 0,
    },
    CatalogKind::Rewrite => State::Buffer {
      row_li: super::rewrite::view_rule_row_li(source, ctx, scope_li),
      next: 0,
    },
    CatalogKind::Depend => State::Buffer {
      // Constraint-backed indexes carry an internal dependency row, which
      // pgAdmin joins to classify a relation as a primary-key or unique
      // constraint rather than a plain index.
      row_li: depend_row_li(source, ctx, scope_li),
      next: 0,
    },
    CatalogKind::Enum => State::Buffer {
      row_li: enum_label_row_li(source, scope_li),
      next: 0,
    },
    CatalogKind::Inherits => {
      let mut row_li = Vec::new();
      for scope in scope_li {
        row_li.extend(source.inherits_li(scope.org, scope.db).into_iter().map(
          |(child, parent, seqno, pending)| {
            vec![
              datum::oid(child),
              datum::oid(parent),
              datum::int(i64::from(seqno)),
              datum::boolean(pending),
            ]
          },
        ));
      }
      State::Buffer { row_li, next: 0 }
    }
    CatalogKind::Namespace => State::Schema { scope: 0, index: 0 },
    CatalogKind::View | CatalogKind::MatView => State::View {
      kind,
      scope: 0,
      index: 0,
    },
    CatalogKind::Sequence | CatalogKind::SequenceView => State::Sequence {
      kind,
      scope: 0,
      index: 0,
    },
    CatalogKind::SettingView => {
      // Merge the session settings with the live `set_config` overlay so
      // `pg_settings` never reports a stale value for the current statement.
      let mut setting_map: HashMap<String, String> = ctx.setting_li.iter().cloned().collect();
      for (key, value) in ctx.guc.borrow().visible_li() {
        setting_map.insert(key, value);
      }
      let mut setting_li: Vec<(String, String)> = setting_map.into_iter().collect();
      setting_li.sort_by(|left, right| left.0.cmp(&right.0));
      State::Buffer {
        row_li: setting_li
          .iter()
          .map(|(name, value)| setting_row(name, value))
          .collect(),
        next: 0,
      }
    }
    CatalogKind::StatDatabase => State::StatDatabase { scope: 0 },
    CatalogKind::Activity => State::Buffer {
      row_li: activity_row_li(source, ctx),
      next: 0,
    },
    CatalogKind::StatGssapi => State::Buffer {
      row_li: vec![gssapi_row(ctx)],
      next: 0,
    },
    CatalogKind::StatSsl => State::Buffer {
      row_li: vec![ssl_row(ctx)],
      next: 0,
    },
    CatalogKind::TimeZoneName => State::Buffer {
      row_li: super::timezone::timezone_name_row_li(ctx),
      next: 0,
    },
    CatalogKind::Publication => State::Buffer {
      row_li: publication_row_li(source, &local_scope_li),
      next: 0,
    },
    CatalogKind::PublicationTable => State::Buffer {
      row_li: publication_table_row_li(source, &local_scope_li),
      next: 0,
    },
    CatalogKind::PublicationRel => State::Buffer {
      row_li: publication_rel_row_li(source, &local_scope_li),
      next: 0,
    },
    CatalogKind::PublicationNamespace => State::Done,
    CatalogKind::Subscription => State::Buffer {
      row_li: subscription_row_li(source, &local_scope_li),
      next: 0,
    },
    CatalogKind::SubscriptionRel => State::Buffer {
      row_li: subscription_rel_row_li(source, &local_scope_li),
      next: 0,
    },
    CatalogKind::ReplicationSlot => State::Buffer {
      row_li: replication_slot_row_li(source, ctx, &local_scope_li),
      next: 0,
    },
    CatalogKind::StatSubscription => State::Buffer {
      row_li: stat_subscription_row_li(source, ctx, &local_scope_li),
      next: 0,
    },
    CatalogKind::StatSubscriptionStats => State::Buffer {
      row_li: subscription_stats_row_li(source, ctx),
      next: 0,
    },
    CatalogKind::StatioAllSequence => State::Buffer {
      row_li: statio_sequence_row_li(source, ctx),
      next: 0,
    },
    CatalogKind::StatReplication => State::Buffer {
      row_li: replication_row_li(source, ctx),
      next: 0,
    },
    CatalogKind::Extension => {
      let mut row_li = Vec::new();
      for scope in &local_scope_li {
        row_li.extend(
          source
            .extension_li(scope.org, scope.db)
            .into_iter()
            .map(extension_row),
        );
      }
      State::Buffer { row_li, next: 0 }
    }
    CatalogKind::AvailableExtensionView => {
      let mut row_li = Vec::new();
      for scope in &local_scope_li {
        row_li.extend(
          source
            .available_extension_li(scope.org, scope.db)
            .into_iter()
            .map(|ext| {
              vec![
                datum::text(ext.name),
                datum::text(ext.default_version),
                ext
                  .installed_version
                  .map_or(OwnedDatum::Null, |value| datum::text(value.as_str())),
                datum::text(ext.comment),
              ]
            }),
        );
      }
      State::Buffer { row_li, next: 0 }
    }
    CatalogKind::DefaultAcl => State::Buffer {
      row_li: default_acl_row_li(source, &local_scope_li),
      next: 0,
    },
    kind if is_table_catalog(kind) => State::Table {
      kind,
      scope: 0,
      index: 0,
      table: None,
      inner: 0,
    },
    _ => State::Done,
  }
}

/// Whether a catalog derives OIDs for its rows instead of reading stored ones.
pub(super) const fn needs_derived_oid(kind: CatalogKind) -> bool {
  matches!(
    kind,
    CatalogKind::Index
      | CatalogKind::IndexView
      | CatalogKind::StatAllIndex
      | CatalogKind::StatioAllIndex
      | CatalogKind::Constraint
      | CatalogKind::AttrDef
      | CatalogKind::Policy
      | CatalogKind::Trigger
  )
}

pub(super) fn is_table_catalog(kind: CatalogKind) -> bool {
  matches!(
    kind,
    CatalogKind::Index
      | CatalogKind::IndexView
      | CatalogKind::Constraint
      | CatalogKind::AttrDef
      | CatalogKind::TableView
      | CatalogKind::Policy
      | CatalogKind::PolicyView
      | CatalogKind::Trigger
      | CatalogKind::StatView
      | CatalogKind::StatAllTable
      | CatalogKind::StatUserTable
      | CatalogKind::StatioAllTable
      | CatalogKind::StatAllIndex
      | CatalogKind::StatioAllIndex
  )
}

/// Catalogs whose rows are addressed by their own table OID.
pub(super) fn is_table_oid_catalog(kind: CatalogKind) -> bool {
  matches!(
    kind,
    CatalogKind::TableView
      | CatalogKind::StatView
      | CatalogKind::StatAllTable
      | CatalogKind::StatUserTable
      | CatalogKind::StatioAllTable
      | CatalogKind::StatAllIndex
      | CatalogKind::StatioAllIndex
  )
}

/// Point lookup of one index by its own `pg_class` OID.
pub(super) fn index_oid_state<S: MetaSource>(
  source: &S,
  ctx: &SysContext,
  scope_li: &[Scope],
  oid: u32,
) -> State {
  let empty = DerivedOidMap::default();
  for scope in scope_li {
    let mut scope_oid_map: Option<Rc<DerivedOidMap>> = None;
    let mut table_index = 0;
    while let Some(table) = source.table_at(scope.org, scope.db, table_index) {
      if let Some(slot) = table.meta.index_li.iter().position(|idx| idx.pg_oid == oid) {
        if let Some((row, _)) = index_row(&table, slot, &empty) {
          return State::Buffer {
            row_li: vec![row],
            next: 0,
          };
        }
      } else if missing_pk_constraint(&table).is_some() {
        let oid_map =
          scope_oid_map.get_or_insert_with(|| cached_db_oid_map(ctx, source, scope.org, scope.db));
        if oid_map.pk_index(scope.org, scope.db, table.meta.pg_oid) == Some(oid)
          && let Some((row, _)) = index_row(&table, table.meta.index_li.len(), oid_map)
        {
          return State::Buffer {
            row_li: vec![row],
            next: 0,
          };
        }
      }
      table_index += 1;
    }
  }
  State::Done
}

/// Point lookup of one constraint by its stored PostgreSQL OID.
pub(super) fn constraint_oid_state<S: MetaSource>(
  source: &S,
  ctx: &SysContext,
  scope_li: &[Scope],
  oid: u32,
) -> State {
  let empty = DerivedOidMap::default();
  for scope in scope_li {
    let mut table_index = 0;
    while let Some(table) = source.table_at(scope.org, scope.db, table_index) {
      for (slot, constraint) in table.meta.constraint_li.iter().enumerate() {
        if constraint.pg_oid.get() != oid {
          continue;
        }
        let oid_map = if constraint.kind == ConstraintKind::PrimaryKey
          && missing_pk_constraint(&table).is_some()
        {
          Some(cached_db_oid_map(ctx, source, scope.org, scope.db))
        } else {
          None
        };
        let oid_ref = oid_map.as_deref().unwrap_or(&empty);
        if let Some((row, _)) = constraint_row(source, *scope, &table, slot, oid_ref) {
          return State::Buffer {
            row_li: vec![row],
            next: 0,
          };
        }
      }
      table_index += 1;
    }
  }
  State::Done
}
