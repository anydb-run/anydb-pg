//! `CREATE TABLE` materialization.

use anydb_base::{ColId, RoleId, SchemaId, ScopeId, TableId, TierPolicy};
use anydb_catalog::{
  ColumnMeta, ConstraintKind, ConstraintMeta, Error as AnyDbCatalogError, FIRST_USER_OID, FkAction,
  FkMatch, ForeignKeyMeta, GeneratedKind, ReplicaIdentity, SchemaState, TableMeta,
};
use anydb_pg_parser::{
  Constraint, Literal, Node, NodeList, Parsed, RefMatch, StmtOptionValue, TableConstraint, TableDef,
};
use anydb_plan::{DefaultValue, Error, ForeignKey, Result, TableSnapshot};
use anydb_sql_ir::ReferentialAction;
use hipstr::LocalHipStr;

use super::{Builder, hip, name_text, type_text};

/// Constraint and foreign-key sinks of one table definition.
struct ConstraintOut<'a> {
  constraint_li: &'a mut Vec<ConstraintMeta>,
  fk_li: &'a mut Vec<ForeignKey>,
  /// Payloads awaiting stored-row resolution once the table is in the snapshot.
  fk_spec_li: &'a mut Vec<FkMetaSpec>,
}

/// Converts the parser referential action to the catalog action.
fn fk_action(action: Option<ReferentialAction>) -> FkAction {
  match action {
    Some(ReferentialAction::Cascade) => FkAction::Cascade,
    Some(ReferentialAction::Restrict) => FkAction::Restrict,
    Some(ReferentialAction::SetNull) => FkAction::SetNull,
    Some(ReferentialAction::SetDefault) => FkAction::SetDefault,
    Some(ReferentialAction::NoAction) | None => FkAction::NoAction,
  }
}

/// Converts the parser match type to the catalog match type.
fn fk_match(kind: Option<RefMatch>) -> FkMatch {
  match kind {
    Some(RefMatch::Full) => FkMatch::Full,
    Some(RefMatch::Partial) => FkMatch::Partial,
    Some(RefMatch::Simple) | None => FkMatch::Simple,
  }
}

/// Schema qualifier of a `REFERENCES` target: `None` when unqualified, the
/// leading part of `schema.table` and the middle part of `db.schema.table`.
fn ref_schema_of(part_li: &[&str]) -> Option<LocalHipStr<'static>> {
  match part_li {
    [schema, _] | [_, schema, _] => Some(hip(*schema)),
    _ => None,
  }
}

/// Deferred `REFERENCES` payload awaiting target resolution in the snapshot.
struct FkMetaSpec {
  /// Referenced table name node.
  target: NodeList,
  /// Referenced column name node list.
  ref_col_name_li: NodeList,
  /// Constraint name.
  name: String,
  /// Constraint OID allocated for the matching declaration row.
  pg_oid: u32,
  /// Referencing columns.
  col_li: Vec<ColId>,
  /// Action applied when the referenced key changes.
  on_update: FkAction,
  /// Action applied when the referenced row is deleted.
  on_delete: FkAction,
  /// Match type of a composite key.
  match_type: FkMatch,
}

impl Builder {
  pub(super) fn create_table(
    &mut self,
    parsed: &Parsed<'_>,
    def: &TableDef,
    sql: &str,
  ) -> Result<()> {
    let part_li = name_text(parsed, def.name);
    let (schema_id, table_name) = self.resolve_schema(&part_li)?;
    if self.table_index(schema_id, &table_name).is_some() {
      if def.if_not_exists {
        return Ok(());
      }
      return Err(Error::Catalog(Box::new(AnyDbCatalogError::InvalidTable {
        reason: "table already exists",
      })));
    }
    let table_id = TableId::new(u64::from(self.next_table));
    self.next_table = self.next_table.saturating_add(1);
    let pg_oid = FIRST_USER_OID + table_id.get() as u32;
    let mut column_li: Vec<ColumnMeta> = Vec::new();
    let mut constraint_li: Vec<ConstraintMeta> = Vec::new();
    let mut fk_li: Vec<ForeignKey> = Vec::new();
    let mut fk_spec_li: Vec<FkMetaSpec> = Vec::new();
    let mut auto_id_col_li: Vec<ColId> = Vec::new();
    let mut column_pk_li: Vec<ColId> = Vec::new();
    for &element_id in parsed.arena.list_slice(def.element_li) {
      match parsed.arena.node(element_id) {
        Node::Column(column) => {
          let col_id = ColId::new(u32::try_from(column_li.len() + 1).unwrap_or(u32::MAX));
          let mut not_null = false;
          let mut attgenerated = GeneratedKind::None;
          let mut identity = false;
          for &constraint_id in parsed.arena.list_slice(column.constraint_li) {
            let Node::Constraint { node, .. } = parsed.arena.node(constraint_id) else {
              continue;
            };
            match node {
              Constraint::NotNull => not_null = true,
              Constraint::PrimaryKey => {
                not_null = true;
                column_pk_li.push(col_id);
              }
              Constraint::Generated { stored, .. } => {
                attgenerated = match stored {
                  Some(false) => GeneratedKind::Virtual,
                  _ => GeneratedKind::Stored,
                };
              }
              Constraint::Identity { .. } => identity = true,
              Constraint::Unique => constraint_li.push(ConstraintMeta {
                name: hip(format!("{}_{}_key", table_name, column.name.as_str())),
                pg_oid: self.alloc_oid()?,
                kind: ConstraintKind::Unique,
                conenforced: true,
                conperiod: false,
                convalidated: true,
                col_li: vec![col_id],
                expr_raw: None,
              }),
              Constraint::Default(_) => {
                self.default_li.push(DefaultValue {
                  table_id,
                  col_id,
                  expr: String::from("DEFAULT"),
                });
              }
              Constraint::References {
                table,
                column_li,
                match_type,
                on_update,
                on_delete,
              } => {
                let fk_name = format!("{}_fkey", column.name.as_str());
                let fk_oid = self.alloc_oid()?;
                let on_update = fk_action(*on_update);
                let on_delete = fk_action(*on_delete);
                let match_type = fk_match(*match_type);
                constraint_li.push(ConstraintMeta {
                  name: hip(&fk_name),
                  pg_oid: fk_oid,
                  kind: ConstraintKind::ForeignKey,
                  conenforced: true,
                  conperiod: false,
                  convalidated: true,
                  col_li: vec![col_id],
                  expr_raw: None,
                });
                let ref_name_li = name_text(parsed, *table);
                fk_li.push(ForeignKey {
                  name: hip(&fk_name),
                  col_li: vec![col_id],
                  ref_table: hip(ref_name_li.last().copied().unwrap_or_default()),
                  ref_schema: ref_schema_of(&ref_name_li),
                  ref_col_name_li: name_text(parsed, *column_li).into_iter().map(hip).collect(),
                  on_update,
                  on_delete,
                  match_type,
                });
                fk_spec_li.push(FkMetaSpec {
                  target: *table,
                  ref_col_name_li: *column_li,
                  name: fk_name,
                  pg_oid: fk_oid.get(),
                  col_li: vec![col_id],
                  on_update,
                  on_delete,
                  match_type,
                });
              }
              _ => {}
            }
          }
          let serial = match parsed.arena.node(column.type_name) {
            Node::Type(ty) => matches!(
              type_text(parsed, ty).to_ascii_lowercase().as_str(),
              "serial" | "serial4" | "bigserial" | "serial8" | "smallserial" | "serial2"
            ),
            _ => false,
          };
          if identity || serial {
            auto_id_col_li.push(col_id);
          }
          let (pg_type, elem_type, enum_type_oid) =
            self.type_and_elem_of(parsed, column.type_name)?;
          let typmod = self.type_mod_of(parsed, column.type_name)?;
          column_li.push(ColumnMeta {
            col_id,
            name: hip(column.name.as_str()),
            pg_type,
            elem_type,
            typmod,
            not_null,
            default_val: None,
            missing_val: None,
            attgenerated,
            dropped: false,
            enum_type_oid,
            state: SchemaState::Public,
            has_non_finite_numeric: false,
          });
        }
        Node::TableConstraint(table) => {
          self.apply_table_constraint(
            parsed,
            table,
            &mut column_li,
            ConstraintOut {
              constraint_li: &mut constraint_li,
              fk_li: &mut fk_li,
              fk_spec_li: &mut fk_spec_li,
            },
            sql,
          )?;
        }
        _ => {}
      }
    }
    if !column_pk_li.is_empty()
      && !constraint_li
        .iter()
        .any(|constraint| constraint.kind == ConstraintKind::PrimaryKey)
    {
      constraint_li.push(ConstraintMeta {
        name: hip(format!("{table_name}_pkey")),
        pg_oid: self.alloc_oid()?,
        kind: ConstraintKind::PrimaryKey,
        conenforced: true,
        conperiod: false,
        convalidated: true,
        col_li: column_pk_li,
        expr_raw: None,
      });
    }
    let pk_col_li: Vec<ColId> = constraint_li
      .iter()
      .filter(|constraint| constraint.kind == ConstraintKind::PrimaryKey)
      .flat_map(|constraint| constraint.col_li.iter().copied())
      .collect();
    for col in &mut column_li {
      if pk_col_li.contains(&col.col_id) {
        col.not_null = true;
      }
    }
    // PostgreSQL 17+ exposes a first-class `NOT NULL` constraint for every
    // not-null column, including the ones implied by the primary key.
    for col in &column_li {
      if !col.not_null {
        continue;
      }
      let covered = constraint_li.iter().any(|constraint| {
        constraint.kind == ConstraintKind::NotNull && constraint.col_li == [col.col_id]
      });
      if !covered {
        constraint_li.push(ConstraintMeta::not_null(
          &format!("{}_{}_not_null", table_name, col.name.as_str()),
          self.alloc_oid()?,
          vec![col.col_id],
        ));
      }
    }
    let (scope_id, phys_table_id) = table_layout(parsed, def, table_id)?;
    let meta = TableMeta {
      org_id: self.org_id,
      db_id: self.db_id,
      schema_id,
      table_id,
      name: hip(&table_name),
      pg_oid,
      phys_table_id,
      scope_id,
      temporary: def.temporary,
      unlogged: def.unlogged,
      replica_identity: ReplicaIdentity::Default,
      replica_identity_index_id: None,
      relallfrozen: 0,
      table_version: 1,
      identity_col: None,
      column_li,
      constraint_li,
      foreign_key_li: Vec::new(),
      index_li: Vec::new(),
      tier_policy: TierPolicy::HOT_ONLY,
      rls: false,
      force_rls: false,
      owner: RoleId::new(1),
    };
    self.table_li.push(TableSnapshot {
      meta,
      policy_li: Vec::new(),
      fk_li,
      auto_id_col_li,
    });
    // Stored `pg_constraint` rows resolve after the snapshot push, so a
    // self-referencing `REFERENCES` takes the same path as any earlier
    // target instead of being skipped for missing from the snapshot.
    let fk_meta_li: Vec<ForeignKeyMeta> = fk_spec_li
      .into_iter()
      .filter_map(|spec| self.fk_meta_row(parsed, schema_id, spec))
      .collect();
    if let Some(table) = self.table_li.last_mut() {
      table.meta.foreign_key_li = fk_meta_li;
    }
    Ok(())
  }

  fn apply_table_constraint(
    &mut self,
    parsed: &Parsed<'_>,
    table: &TableConstraint<'_>,
    col_li: &mut [ColumnMeta],
    out: ConstraintOut<'_>,
    sql: &str,
  ) -> Result<()> {
    let ConstraintOut {
      constraint_li,
      fk_li,
      fk_spec_li,
    } = out;
    let name_li = name_text(parsed, table.column_li);
    let col_id_li: Vec<ColId> = name_li
      .iter()
      .filter_map(|name| {
        col_li
          .iter()
          .find(|col| col.name.as_str() == *name)
          .map(|col| col.col_id)
      })
      .collect();
    let name = table
      .name
      .as_ref()
      .map(|ident| String::from(ident.as_str()))
      .unwrap_or_else(|| format!("constraint_{}", constraint_li.len()));
    match &table.constraint {
      Constraint::PrimaryKey => {
        for col in col_li.iter_mut() {
          if col_id_li.contains(&col.col_id) {
            col.not_null = true;
          }
        }
        constraint_li.push(ConstraintMeta {
          name: hip(&name),
          pg_oid: self.alloc_oid()?,
          kind: ConstraintKind::PrimaryKey,
          conenforced: true,
          conperiod: false,
          convalidated: true,
          col_li: col_id_li,
          expr_raw: None,
        });
      }
      Constraint::Unique => constraint_li.push(ConstraintMeta {
        name: hip(&name),
        pg_oid: self.alloc_oid()?,
        kind: ConstraintKind::Unique,
        conenforced: true,
        conperiod: false,
        convalidated: true,
        col_li: col_id_li,
        expr_raw: None,
      }),
      Constraint::Check(_) => constraint_li.push(ConstraintMeta {
        name: hip(&name),
        pg_oid: self.alloc_oid()?,
        kind: ConstraintKind::Check,
        conenforced: true,
        conperiod: false,
        convalidated: true,
        col_li: col_id_li,
        expr_raw: Some(Vec::from(sql.as_bytes())),
      }),
      Constraint::References {
        table: ref_table,
        column_li,
        match_type,
        on_update,
        on_delete,
      } => {
        let fk_oid = self.alloc_oid()?;
        let on_update = fk_action(*on_update);
        let on_delete = fk_action(*on_delete);
        let match_type = fk_match(*match_type);
        constraint_li.push(ConstraintMeta {
          name: hip(&name),
          pg_oid: fk_oid,
          kind: ConstraintKind::ForeignKey,
          conenforced: true,
          conperiod: false,
          convalidated: true,
          col_li: col_id_li.clone(),
          expr_raw: None,
        });
        let ref_name_li = name_text(parsed, *ref_table);
        fk_li.push(ForeignKey {
          name: hip(&name),
          col_li: col_id_li.clone(),
          ref_table: hip(ref_name_li.last().copied().unwrap_or_default()),
          ref_schema: ref_schema_of(&ref_name_li),
          ref_col_name_li: name_text(parsed, *column_li).into_iter().map(hip).collect(),
          on_update,
          on_delete,
          match_type,
        });
        fk_spec_li.push(FkMetaSpec {
          target: *ref_table,
          ref_col_name_li: *column_li,
          name,
          pg_oid: fk_oid.get(),
          col_li: col_id_li,
          on_update,
          on_delete,
          match_type,
        });
      }
      _ => {}
    }
    Ok(())
  }

  /// Resolves a `REFERENCES` target inside the snapshot and builds the
  /// stored foreign-key row carrying the referential actions. A target that
  /// is not part of the snapshot yields `None`: PostgreSQL would have
  /// rejected the statement, and the declaration row keeps the actions for
  /// the planner.
  fn fk_meta_row(
    &self,
    parsed: &Parsed<'_>,
    schema_id: SchemaId,
    spec: FkMetaSpec,
  ) -> Option<ForeignKeyMeta> {
    let part_li = name_text(parsed, spec.target);
    let table_name = part_li.last().copied()?;
    let target_schema_id = match part_li.len() {
      1 => schema_id,
      2 => self.schema_by_name(part_li[0])?,
      _ => return None,
    };
    let index = self.table_index(target_schema_id, table_name)?;
    let column_meta_li = &self.table_li[index].meta.column_li;
    let ref_col_id_li = name_text(parsed, spec.ref_col_name_li)
      .iter()
      .filter_map(|col_name| {
        column_meta_li
          .iter()
          .find(|col| col.name.as_str() == *col_name)
          .map(|col| col.col_id)
      })
      .collect();
    Some(ForeignKeyMeta {
      name: hip(spec.name),
      pg_oid: spec.pg_oid,
      ref_schema_id: target_schema_id,
      ref_table_id: self.table_li[index].meta.table_id,
      col_li: spec.col_li,
      ref_col_li: ref_col_id_li,
      on_delete: spec.on_delete,
      on_update: spec.on_update,
      match_type: spec.match_type,
      deferrable: false,
      initially_deferred: false,
    })
  }
}

pub(super) fn table_layout(
  parsed: &Parsed<'_>,
  def: &TableDef,
  table_id: TableId,
) -> Result<(Option<ScopeId>, i64)> {
  let mut scope_id = None;
  let mut phys_table_id = None;
  for &option_id in parsed.arena.list_slice(def.option_li) {
    let Node::Option(option) = parsed.arena.node(option_id) else {
      continue;
    };
    let name = option.name.as_str().to_ascii_lowercase();
    let Some(value) = &option.value else {
      continue;
    };
    let text = match value {
      StmtOptionValue::Name(ident) => ident.as_str().to_owned(),
      StmtOptionValue::Literal(Literal::Number { text, .. }) => String::from(*text),
      _ => continue,
    };
    let raw: i64 = text
      .trim_matches('\'')
      .parse()
      .map_err(|_| Error::InvalidParameter("invalid table storage option"))?;
    if name == "scope_id" || name == "scope" {
      scope_id = Some(ScopeId::new(raw.max(0) as u64));
    } else if name == "phys_table_id" || name == "phys" {
      phys_table_id = Some(raw);
    }
  }
  let phys = phys_table_id.unwrap_or(1_024 + table_id.get() as i64);
  Ok((scope_id, phys))
}
