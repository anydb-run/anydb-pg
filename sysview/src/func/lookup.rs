//! Catalog point lookups for indexes, constraints and routine descriptors.

use super::*;

impl<'a, S: MetaSource> SysFuncEval<'a, S> {
  /// Finds an index by its PostgreSQL OID across every visible scope.
  pub(super) fn find_index(&self, oid: u32) -> Option<(String, TableMeta, IndexMeta)> {
    for (org, db) in self.ctx.scope_li(self.source) {
      let mut scope_oid_map: Option<Rc<DerivedOidMap>> = None;
      let mut index = 0;
      while let Some(table) = self.source.table_at(org, db, index) {
        let found = if let Some(stored) = table.meta.index_li.iter().find(|item| item.pg_oid == oid)
        {
          Some(stored.clone())
        } else if missing_pk_constraint(&table).is_some() {
          let oid_map =
            scope_oid_map.get_or_insert_with(|| cached_db_oid_map(self.ctx, self.source, org, db));
          effective_index_li(&table, oid_map)
            .into_iter()
            .find(|(item, _)| item.pg_oid == oid)
            .map(|(item, _)| item)
        } else {
          None
        };
        if let Some(found) = found {
          let schema = self
            .source
            .schema_by_id(org, db, table.meta.schema_id)
            .map_or_else(|| String::from("public"), |schema| schema.name.to_string());
          return Some((schema, table.meta, found));
        }
        index += 1;
      }
    }
    None
  }

  /// Finds a constraint by its stored PostgreSQL OID.
  ///
  /// The whole snapshot travels with the constraint so the foreign-key
  /// renderer can resolve its referenced identity and referential actions.
  pub(super) fn find_constraint(
    &self,
    oid: u32,
  ) -> Option<(String, TableSnapshot, ConstraintMeta)> {
    for (org, db) in self.ctx.scope_li(self.source) {
      let mut index = 0;
      while let Some(table) = self.source.table_at(org, db, index) {
        let found = table
          .meta
          .constraint_li
          .iter()
          .find(|constraint| constraint.pg_oid.get() == oid)
          .cloned();
        if let Some(found) = found {
          let schema = self
            .source
            .schema_by_id(org, db, table.meta.schema_id)
            .map_or_else(|| String::from("public"), |schema| schema.name.to_string());
          return Some((schema, table, found));
        }
        index += 1;
      }
    }
    None
  }

  /// Resolves the foreign-key target of one constraint from its table.
  ///
  /// Names come from the declaration-level foreign key and the referential
  /// actions from the stored catalog foreign key; a foreign key whose
  /// declaration row is missing resolves to `None`.
  pub(super) fn fk_target_of(
    table: &TableSnapshot,
    constraint: &ConstraintMeta,
  ) -> Option<FkTargetMeta> {
    let matches_fk = |name: &str, col_li: &[ColId]| -> bool {
      name == constraint.name.as_str()
        || (!constraint.col_li.is_empty() && col_li == constraint.col_li.as_slice())
    };
    let plan_fk = table
      .fk_li
      .iter()
      .find(|fk| matches_fk(fk.name.as_str(), &fk.col_li))?;
    let stored_fk = table
      .meta
      .foreign_key_li
      .iter()
      .find(|fk| matches_fk(fk.name.as_str(), &fk.col_li));
    Some(FkTargetMeta {
      ref_schema: plan_fk
        .ref_schema
        .as_ref()
        .map(|schema| schema.as_str().to_owned()),
      ref_table: plan_fk.ref_table.as_str().to_owned(),
      ref_col_name_li: plan_fk
        .ref_col_name_li
        .iter()
        .map(|col| col.as_str().to_owned())
        .collect(),
      on_update: stored_fk.map_or(FkAction::NoAction, |fk| fk.on_update),
      on_delete: stored_fk.map_or(FkAction::NoAction, |fk| fk.on_delete),
      match_type: stored_fk.map_or(FkMatch::Simple, |fk| fk.match_type),
    })
  }

  /// Builds a function descriptor from `pg_proc` dictionary or user routines.
  pub(super) fn function_meta(&self, oid: u32) -> Result<FunctionMeta> {
    if let Some(row) = dict::proc_by_oid(oid) {
      // `proallargtypes` carries the full signature once any argument is not
      // a plain `IN`; `pg_proc` stores bare type OIDs, so every typmod is -1.
      let arg_ty_li = if row.all_arg_li.is_empty() {
        row.arg_li
      } else {
        row.all_arg_li
      };
      let arg_li = arg_ty_li
        .iter()
        .enumerate()
        .map(|(idx, arg_oid)| FunctionArgMeta {
          mode: arg_mode(row.arg_mode_li.get(idx).copied()),
          name: None,
          sql_type: OidMap::from_oid(Oid(*arg_oid)).unwrap_or(SqlType::Unknown),
          typmod: -1,
          default_expr: None,
        })
        .collect();
      return Ok(FunctionMeta {
        schema: String::from("pg_catalog"),
        name: String::from(row.name),
        arg_li,
        return_type: OidMap::from_oid(Oid(row.rettype)).unwrap_or(SqlType::Unknown),
        language: if row.lang == 13 {
          String::from("c")
        } else {
          String::from("internal")
        },
        body: String::from(row.src),
        expression_body: false,
      });
    }
    let routine = self
      .ctx
      .scope_li(self.source)
      .into_iter()
      .find_map(|(org, db)| {
        self
          .source
          .routine_li(org, db)
          .into_iter()
          .find(|routine| routine.oid == oid)
      })
      .ok_or_else(|| Error::NotFound(format!("function {oid}")))?;
    let schema = self.routine_schema_name(routine.namespace_oid);
    let language = dict::LANGUAGE_LI
      .iter()
      .find(|lang| lang.oid == routine.lang)
      .map_or_else(|| String::from("sql"), |lang| String::from(lang.name));
    // `proallargtypes`/`proargmodes` travel in parallel; the defaults are the
    // trailing `proargdefaults` arguments in declaration order.
    let arg_ty_li = if routine.all_arg_ty_li.is_empty() {
      &routine.arg_ty_li
    } else {
      &routine.all_arg_ty_li
    };
    let empty_mode_li: &[char] = &[];
    let mode_li = if routine.all_arg_ty_li.is_empty() {
      empty_mode_li
    } else {
      &routine.arg_mode_li[..]
    };
    let default_base = arg_ty_li.len().saturating_sub(routine.arg_default_li.len());
    let arg_li = arg_ty_li
      .iter()
      .enumerate()
      .map(|(idx, arg_oid)| FunctionArgMeta {
        mode: arg_mode(mode_li.get(idx).copied()),
        name: routine
          .arg_name_li
          .get(idx)
          .filter(|n| !n.is_empty())
          .cloned(),
        sql_type: oid_to_sql_type(*arg_oid),
        typmod: -1,
        default_expr: if idx >= default_base {
          routine.arg_default_li.get(idx - default_base).cloned()
        } else {
          None
        },
      })
      .collect();
    Ok(FunctionMeta {
      schema,
      name: routine.name,
      arg_li,
      return_type: oid_to_sql_type(routine.rettype),
      language,
      body: routine.src,
      expression_body: false,
    })
  }
}

/// Argument mode of one `proargmodes` character, defaulting to `IN`.
fn arg_mode(raw: Option<char>) -> ArgMode {
  match raw {
    Some('o') => ArgMode::Out,
    // `'t'` marks a `RETURNS TABLE` output column, printed without keyword.
    Some('t') => ArgMode::Table,
    Some('b') => ArgMode::InOut,
    Some('v') => ArgMode::Variadic,
    _ => ArgMode::In,
  }
}
