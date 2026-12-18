//! `pg_class` row builders shared by tables, views and sequences.

use super::*;
use crate::dict::AM_LI;

pub(super) struct ClassEntry<'a> {
  pub(super) oid: u32,
  pub(super) name: &'a str,
  pub(super) schema_id: SchemaId,
  pub(super) rel_type: u32,
  pub(super) relowner: u32,
  pub(super) relam: u32,
  pub(super) relfilenode: i64,
  pub(super) relallfrozen: i64,
  pub(super) relhasindex: bool,
  pub(super) relpersistence: &'static str,
  pub(super) relkind: &'static str,
  pub(super) relnatts: usize,
  pub(super) relchecks: usize,
  pub(super) relrowsecurity: bool,
  pub(super) relforcerowsecurity: bool,
  pub(super) relreplident: char,
  pub(super) relacl: OwnedDatum,
}

pub(super) fn build_class_row(entry: ClassEntry<'_>) -> Row {
  vec![
    datum::oid(entry.oid),
    datum::text(entry.name),
    datum::oid(schema_pg_oid(entry.schema_id)),
    datum::oid(entry.rel_type),
    datum::oid(0),
    datum::oid(entry.relowner),
    datum::oid(entry.relam),
    datum::int(entry.relfilenode),
    datum::oid(0),
    datum::int(0),
    datum::float(-1.0),
    datum::int(0),
    datum::int(entry.relallfrozen),
    datum::oid(0),
    datum::boolean(entry.relhasindex),
    datum::boolean(false),
    datum::text(entry.relpersistence),
    datum::text(entry.relkind),
    datum::int(entry.relnatts as i64),
    datum::int(entry.relchecks as i64),
    datum::boolean(false),
    datum::boolean(false),
    datum::boolean(false),
    datum::boolean(entry.relrowsecurity),
    datum::boolean(entry.relforcerowsecurity),
    datum::boolean(true),
    datum::text(String::from(entry.relreplident)),
    datum::boolean(false),
    datum::oid(0),
    datum::int(0),
    datum::int(0),
    entry.relacl,
    OwnedDatum::Null,
    OwnedDatum::Null,
    datum::oid(1_259),
    datum::int(0),
  ]
}

pub(super) fn class_row<S: MetaSource>(
  source: &S,
  org: OrgId,
  table: &TableSnapshot,
  rel_type: u32,
) -> Row {
  let meta = &table.meta;
  let live_col_cnt = meta.column_li.iter().filter(|col| !col.dropped).count();
  let check_cnt = meta
    .constraint_li
    .iter()
    .filter(|constraint| matches!(constraint.kind, ConstraintKind::Check))
    .count();
  build_class_row(ClassEntry {
    oid: meta.pg_oid,
    name: meta.name.as_str(),
    schema_id: meta.schema_id,
    rel_type,
    relowner: role_row::role_pg_oid(source, org, meta.owner),
    relam: 2,
    relfilenode: meta.phys_table_id,
    relallfrozen: meta.relallfrozen,
    relhasindex: !meta.index_li.is_empty()
      || meta
        .constraint_li
        .iter()
        .any(|constraint| constraint.kind == ConstraintKind::PrimaryKey),
    relpersistence: if meta.temporary {
      "t"
    } else if meta.unlogged {
      "u"
    } else {
      "p"
    },
    relkind: "r",
    relnatts: live_col_cnt,
    relchecks: check_cnt,
    relrowsecurity: table.meta.rls,
    relforcerowsecurity: table.meta.force_rls,
    relreplident: meta.replica_identity.as_char(),
    relacl: format_acl_array_datum(
      source,
      org,
      meta.owner,
      AclBitKind::Relation,
      source.table_acl_grant_li(org, meta.db_id, meta.table_id),
      true,
    ),
  })
}

pub(super) fn index_class_row<S: MetaSource>(
  source: &S,
  org: OrgId,
  table: &TableMeta,
  index: &IndexMeta,
) -> Row {
  build_class_row(ClassEntry {
    oid: index.pg_oid,
    name: index.name.as_str(),
    schema_id: table.schema_id,
    rel_type: 0,
    relowner: role_row::role_pg_oid(source, org, table.owner),
    relam: index_am_oid(&index.kind),
    relfilenode: 0,
    relallfrozen: 0,
    relhasindex: false,
    relpersistence: "p",
    relkind: "i",
    relnatts: index.key_col_li.len() + index.include_col_li.len(),
    relchecks: 0,
    relrowsecurity: false,
    relforcerowsecurity: false,
    relreplident: 'n',
    relacl: OwnedDatum::Null,
  })
}

/// `pg_class.relam` of one stored index access method, resolved through the
/// static `pg_am` dictionary so the row and the dictionary cannot diverge.
pub(super) fn index_am_oid(kind: &IndexKind) -> u32 {
  let name = match kind {
    IndexKind::BTree => "btree",
    IndexKind::Gin { .. } => "gin",
    IndexKind::Hnsw { .. } => "hnsw",
  };
  AM_LI
    .iter()
    .find(|row| row.name == name)
    .map_or(0, |row| row.oid)
}

pub(super) fn view_class_row<S: MetaSource>(
  source: &S,
  scope: Scope,
  view: &ViewMeta,
  rel_type: u32,
) -> Row {
  let fallback_owner = non_table_owner_id(
    source,
    scope,
    OBJ_ACL_VIEW,
    u64::from(view.view_id),
    view.schema_id,
  );
  build_class_row(ClassEntry {
    oid: view.view_id,
    name: view.name.as_str(),
    schema_id: view.schema_id,
    rel_type,
    relowner: oid_state::owner_pg_oid(source, scope, view.schema_id),
    relam: 0,
    relfilenode: 0,
    relallfrozen: 0,
    relhasindex: false,
    relpersistence: "p",
    relkind: "v",
    relnatts: view.col_li.len(),
    relchecks: 0,
    relrowsecurity: false,
    relforcerowsecurity: false,
    relreplident: 'n',
    relacl: format_acl_array_datum(
      source,
      scope.org,
      fallback_owner,
      AclBitKind::Relation,
      source.obj_acl_grant_li(scope.org, scope.db, OBJ_ACL_VIEW, u64::from(view.view_id)),
      true,
    ),
  })
}

pub(super) fn sequence_class_row<S: MetaSource>(
  source: &S,
  scope: Scope,
  sequence: &SequenceMeta,
  oid: u32,
) -> Row {
  let fallback_owner = non_table_owner_id(
    source,
    scope,
    OBJ_ACL_SEQUENCE,
    u64::from(oid),
    sequence.schema_id,
  );
  build_class_row(ClassEntry {
    oid,
    name: sequence.name.as_str(),
    schema_id: sequence.schema_id,
    rel_type: 0,
    relowner: oid_state::owner_pg_oid(source, scope, sequence.schema_id),
    relam: 0,
    relfilenode: 0,
    relallfrozen: 0,
    relhasindex: false,
    relpersistence: "p",
    relkind: "S",
    relnatts: 3,
    relchecks: 0,
    relrowsecurity: false,
    relforcerowsecurity: false,
    relreplident: 'n',
    relacl: format_acl_array_datum(
      source,
      scope.org,
      fallback_owner,
      AclBitKind::Sequence,
      source.obj_acl_grant_li(scope.org, scope.db, OBJ_ACL_SEQUENCE, u64::from(oid)),
      true,
    ),
  })
}

fn non_table_owner_id<S: MetaSource>(
  source: &S,
  scope: Scope,
  kind: u8,
  obj_id: u64,
  schema_id: SchemaId,
) -> RoleId {
  source
    .obj_owner_id(scope.org, scope.db, kind, obj_id)
    .or_else(|| {
      source
        .schema_by_id(scope.org, scope.db, schema_id)
        .map(|schema| schema.owner_role_id)
    })
    .or_else(|| {
      source
        .database_by_id(scope.org, scope.db)
        .map(|database| database.owner_role_id)
    })
    .unwrap_or(RoleId::new(10))
}
