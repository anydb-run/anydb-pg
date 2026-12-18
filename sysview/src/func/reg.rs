//! `reg*` name and checked-OID resolution.

use anydb_base::DatabaseId;

use super::*;

impl<'a, S: MetaSource> SysFuncEval<'a, S> {
  /// Resolves one `regtype`, `regproc` or `regrole` name to its OID.
  ///
  /// A bare decimal is treated as an OID only when it names an object of the
  /// requested class, so a fabricated number never resolves. Quoted segments
  /// keep their case, unquoted segments fold, and `schema.object` plus
  /// `func(arg_type)` signatures are honoured.
  pub fn resolve_reg_id(&self, target: SqlType, text: &str) -> Result<u32> {
    let raw = text.trim();
    if raw.is_empty() {
      return Err(Error::NotFound(format!("{} {raw}", target.name())));
    }
    if raw.bytes().all(|byte| byte.is_ascii_digit()) {
      let oid = raw
        .parse::<u32>()
        .map_err(|_| Error::NotFound(format!("{} {raw}", target.name())))?;
      return if self.reg_oid_exists(target, oid) {
        Ok(oid)
      } else {
        Err(Error::NotFound(format!("{} {raw}", target.name())))
      };
    }
    let resolved = match target {
      SqlType::Regtype => self.resolve_regtype(raw),
      SqlType::Regproc | SqlType::Regprocedure => self.resolve_regproc(raw),
      SqlType::Regrole => self.resolve_regrole(raw),
      SqlType::Regnamespace => self.resolve_regnamespace(raw),
      SqlType::Regclass => self.regclass_oid(raw),
      _ => None,
    };
    resolved.ok_or_else(|| Error::NotFound(format!("{} {raw}", target.name())))
  }

  /// Whether `oid` names an existing object of `target`'s class.
  fn reg_oid_exists(&self, target: SqlType, oid: u32) -> bool {
    match target {
      SqlType::Regtype => {
        dict::type_by_oid(oid).is_some()
          || self
            .find_in_scope(|org, db| self.source.enum_by_oid(org, db, oid))
            .is_some()
      }
      SqlType::Regproc | SqlType::Regprocedure => {
        dict::proc_by_oid(oid).is_some()
          || self
            .find_in_scope(|org, db| {
              self
                .source
                .routine_li(org, db)
                .into_iter()
                .find(|routine| routine.oid == oid)
            })
            .is_some()
      }
      SqlType::Regrole => self
        .find_in_scope(|org, _| self.source.role_by_oid(org, oid))
        .is_some(),
      SqlType::Regnamespace => self.schema_by_pg_oid(oid).is_some(),
      SqlType::Regclass => self.relation_exists(oid),
      _ => false,
    }
  }

  /// Resolves an unqualified or `pg_catalog.`-qualified type name.
  fn resolve_regtype(&self, raw: &str) -> Option<u32> {
    let part_li = ident_part_li(raw, 2)?;
    let (schema, name) = split_name_part(&part_li)?;
    if let Some(schema_part) = schema {
      let schema_id = self.schema_id_matching(schema_part)?;
      if schema_id == SchemaId::new(0) {
        return self.builtin_type_oid(name);
      }
      return self.find_in_scope(|org, db| self.enum_oid_matching(org, db, schema_id, name));
    }
    if let Some(oid) = self.builtin_type_oid(name) {
      return Some(oid);
    }
    for schema in self.search_path() {
      let Some(schema_id) = self.schema_id(&schema) else {
        continue;
      };
      let found = self.find_in_scope(|org, db| self.enum_oid_matching(org, db, schema_id, name));
      if found.is_some() {
        return found;
      }
    }
    None
  }

  /// OID of one `pg_catalog` type, including common SQL aliases.
  fn builtin_type_oid(&self, name: &IdentPart) -> Option<u32> {
    let (base, array) = strip_array_suffix(&name.text);
    if array {
      let array_name = format!("_{base}");
      if let Some(row) = dict::type_by_name(&array_name) {
        return Some(row.oid);
      }
    } else if let Some(row) = dict::type_by_name(base) {
      return Some(row.oid);
    }
    let sql_type = match base {
      "integer" | "int" => SqlType::Int4,
      "bigint" => SqlType::Int8,
      "smallint" => SqlType::Int2,
      "boolean" => SqlType::Bool,
      "double precision" => SqlType::Float8,
      "real" => SqlType::Float4,
      "decimal" => SqlType::Numeric,
      "character varying" => SqlType::Varchar,
      "character" => SqlType::Bpchar,
      "timestamp with time zone" => SqlType::TimestampTz,
      "timestamp without time zone" => SqlType::Timestamp,
      "time with time zone" => SqlType::TimeTz,
      "time without time zone" => SqlType::Time,
      _ => return None,
    };
    if array {
      OidMap::array_oid(sql_type).map(|oid| oid.0)
    } else {
      Some(OidMap::oid(sql_type).0)
    }
  }

  /// Resolves a routine name, optionally constrained by an argument signature.
  fn resolve_regproc(&self, raw: &str) -> Option<u32> {
    let (name_text, arg_text) = split_signature(raw)?;
    let part_li = ident_part_li(name_text, 2)?;
    let (schema, name) = split_name_part(&part_li)?;
    let arg_oid_li = match arg_text {
      Some(args) => {
        let mut out = Vec::new();
        for arg in split_arg_li(args) {
          out.push(self.arg_type_oid(arg)?);
        }
        Some(out)
      }
      None => None,
    };
    let schema_ok = |namespace_oid: u32| match schema {
      Some(part) => self.namespace_matches(part, namespace_oid),
      None => true,
    };
    for row in dict::PROC_LI {
      if !name.matches(row.name) || !schema_ok(11) {
        continue;
      }
      if arg_oid_li
        .as_ref()
        .is_none_or(|arg_li| arg_li.as_slice() == row.arg_li)
      {
        return Some(row.oid);
      }
    }
    for (org, db) in self.ctx.scope_li(self.source) {
      for routine in self.source.routine_li(org, db) {
        if !name.matches(routine.name.as_str()) || !schema_ok(routine.namespace_oid) {
          continue;
        }
        if arg_oid_li
          .as_ref()
          .is_none_or(|arg_li| arg_li.as_slice() == routine.arg_ty_li.as_slice())
        {
          return Some(routine.oid);
        }
      }
    }
    None
  }

  /// Resolves a role name to its OID.
  fn resolve_regrole(&self, raw: &str) -> Option<u32> {
    let part_li = ident_part_li(raw, 1)?;
    let name = part_li.first()?;
    self
      .source
      .role_li(self.org())
      .iter()
      .find(|role| name.matches(role.name.as_str()))
      .map(|role| role.pg_oid)
  }

  /// Resolves a schema name to its `regnamespace` OID.
  fn resolve_regnamespace(&self, raw: &str) -> Option<u32> {
    let part_li = ident_part_li(raw, 1)?;
    let name = part_li.first()?;
    self.schema_id_matching(name).map(schema_pg_oid)
  }

  /// Resolves one explicit schema segment, keeping quoted case exact.
  pub(super) fn schema_id_matching(&self, name: &IdentPart) -> Option<SchemaId> {
    if name.matches(PG_CATALOG) {
      return Some(PG_CATALOG_SCHEMA_ID);
    }
    if name.matches(INFORMATION_SCHEMA) {
      return Some(INFORMATION_SCHEMA_ID);
    }
    if name.matches(ANYDB_SCHEMA) {
      return Some(ANYDB_SCHEMA_ID);
    }
    let mut index = 0;
    while let Some(schema) = self.source.schema_at(self.org(), self.db(), index) {
      if name.matches(schema.name.as_str()) {
        return Some(schema.schema_id);
      }
      index += 1;
    }
    None
  }

  /// Resolves a schema OID back to its synthetic identifier.
  pub(super) fn schema_by_pg_oid(&self, oid: u32) -> Option<SchemaId> {
    if oid == schema_pg_oid(PG_CATALOG_SCHEMA_ID) {
      return Some(PG_CATALOG_SCHEMA_ID);
    }
    if oid == schema_pg_oid(INFORMATION_SCHEMA_ID) {
      return Some(INFORMATION_SCHEMA_ID);
    }
    if oid == ANYDB_SCHEMA_OID {
      return Some(ANYDB_SCHEMA_ID);
    }
    let mut index = 0;
    while let Some(schema) = self.source.schema_at(self.org(), self.db(), index) {
      if schema_pg_oid(schema.schema_id) == oid {
        return Some(schema.schema_id);
      }
      index += 1;
    }
    None
  }

  fn namespace_matches(&self, part: &IdentPart, namespace_oid: u32) -> bool {
    if namespace_oid == 11 {
      return part.matches(PG_CATALOG);
    }
    part.matches(&self.routine_schema_name(namespace_oid))
  }

  fn enum_oid_matching(
    &self,
    org: OrgId,
    db: DatabaseId,
    schema_id: SchemaId,
    name: &IdentPart,
  ) -> Option<u32> {
    let mut index = 0;
    while let Some(item) = self.source.enum_at(org, db, index) {
      if item.schema_id == schema_id && name.matches(item.name.as_str()) {
        return Some(item.pg_oid);
      }
      index += 1;
    }
    None
  }

  /// Parses one function-signature argument type into its `pg_type.oid`.
  fn arg_type_oid(&self, arg: &str) -> Option<u32> {
    let part_li = ident_part_li(arg, 2)?;
    let (schema, name) = split_name_part(&part_li)?;
    if schema.is_some() {
      return None;
    }
    self.builtin_type_oid(name)
  }
}
