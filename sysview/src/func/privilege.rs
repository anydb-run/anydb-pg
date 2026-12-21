//! Object privilege, updatability and comment introspection functions.

use anydb_base::{OrgId, RoleId, RoleScope};
use anydb_catalog::DatabaseMeta;
use anydb_plan::{SchemaMeta, TableSnapshot, ViewMeta};

use super::*;
use crate::{
  scan::rewrite::view_base_table,
  source::{
    OBJ_ACL_DB, OBJ_ACL_SCHEMA, OBJ_ACL_SEQUENCE, OBJ_ACL_VIEW, PRIV_ALL, PRIV_COLUMN_ALL,
    PRIV_DB_ALL, PRIV_DB_CONNECT, PRIV_DB_CREATE, PRIV_DB_TEMP, PRIV_DELETE, PRIV_INSERT,
    PRIV_REFERENCES, PRIV_SCHEMA_ALL, PRIV_SCHEMA_CREATE, PRIV_SCHEMA_USAGE, PRIV_SELECT,
    PRIV_SEQ_ALL, PRIV_SEQ_SELECT, PRIV_SEQ_UPDATE, PRIV_SEQ_USAGE, PRIV_TRIGGER, PRIV_TRUNCATE,
    PRIV_UPDATE, TableAclGrantEntry,
  },
};

/// One resolved ACL subject.
pub(super) struct PrivilegeSubject {
  role_id: u64,
  name: String,
  superuser: bool,
}

/// Role id of PostgreSQL's implicit `PUBLIC` grantee.
///
/// The empty grantee list of a recorded ACL means no entry grants anything
/// (the post-`REVOKE ALL` shape); `PUBLIC` must appear as this explicit id.
const PUBLIC_ROLE_ID: u64 = 0;

impl<'a, S: MetaSource> SysFuncEval<'a, S> {
  /// Evaluates one `has_*_privilege` overload.
  pub(super) fn eval_has_object_privilege(
    &self,
    function: &str,
    arg_li: &[OwnedDatum],
  ) -> Result<OwnedDatum> {
    let (role_arg, object_arg, priv_arg) = privilege_args(function, arg_li)?;
    let priv_text =
      datum::as_text(priv_arg).ok_or_else(|| invalid(function, "privilege is not text"))?;
    let token_li = validate_privilege_li(function, priv_text)?;
    let subject = self.privilege_subject(role_arg)?;
    // A superuser holds every privilege on every existing object, but it must
    // still fail the same object-existence check as an ordinary role: a typo in
    // a database, schema, function, sequence or parameter name reports `false`
    // instead of silently succeeding.
    let granted = if subject.superuser {
      self.privilege_object_exists(function, object_arg)
    } else {
      match function {
        "has_database_privilege" => self.database_privilege(object_arg, &subject, &token_li),
        "has_schema_privilege" => self.schema_privilege(object_arg, &subject, &token_li),
        "has_function_privilege" => self.function_privilege(object_arg, &subject, &token_li),
        "has_sequence_privilege" => self.sequence_privilege(object_arg, &subject, &token_li),
        "has_parameter_privilege" => self.parameter_privilege(object_arg, &token_li),
        _ => false,
      }
    };
    Ok(OwnedDatum::Bool(granted))
  }

  /// Whether the target object named by `object` exists in the directory.
  fn privilege_object_exists(&self, function: &str, object: &OwnedDatum) -> bool {
    match function {
      "has_database_privilege" => self.database_object(object).is_some(),
      "has_schema_privilege" => self
        .schema_object(object)
        .and_then(|schema_id| self.schema_meta(schema_id))
        .is_some(),
      "has_function_privilege" => self
        .function_object(object)
        .is_some_and(|oid| self.function_exists(oid)),
      "has_sequence_privilege" => self.sequence_object(object).is_some(),
      "has_parameter_privilege" => {
        datum::as_text(object).is_some_and(|name| self.parameter_exists(name))
      }
      _ => false,
    }
  }

  /// Evaluates `pg_relation_is_updatable(relation, include_triggers)`.
  pub(super) fn eval_relation_is_updatable(&self, arg_li: &[OwnedDatum]) -> Result<OwnedDatum> {
    let oid = self.relation_oid_arg(arg_li.first());
    if oid == 0 {
      return Ok(OwnedDatum::Int4(0));
    }
    let org = self.org();
    let db = self.db();
    if self.source.table_by_oid(org, db, oid).is_some() {
      return Ok(OwnedDatum::Int4(UPDATABLE_ALL));
    }
    let Some(view) = self.source.view_by_oid(org, db, oid) else {
      return Ok(OwnedDatum::Int4(0));
    };
    let scope = Scope { org, db };
    let definition = self.view_definition(view.view_id).unwrap_or_default();
    let mut bits = if view_base_table(self.source, scope, &definition).is_some() {
      UPDATABLE_ALL
    } else {
      0
    };
    if arg_li.get(1).and_then(datum::as_bool).unwrap_or(false) {
      bits |= self.instead_of_trigger_bits(&view);
    }
    Ok(OwnedDatum::Int4(bits))
  }

  /// Evaluates `obj_description`, `shobj_description` and `col_description`.
  pub(super) fn eval_description(
    &self,
    function: &str,
    arg_li: &[OwnedDatum],
  ) -> Result<OwnedDatum> {
    let Some(oid) = arg_li
      .first()
      .and_then(|v| match v {
        OwnedDatum::Text(text) => text.as_str().trim().parse::<u32>().ok(),
        other => as_oid(other),
      })
      .filter(|oid| *oid != 0)
    else {
      return Ok(OwnedDatum::Null);
    };
    if matches!(function, "col_description" | "shobj_description") {
      return Ok(OwnedDatum::Null);
    }
    let catalog = arg_li.get(1).and_then(datum::as_text);
    if catalog.is_some_and(|name| !name.eq_ignore_ascii_case("pg_extension")) {
      return Ok(OwnedDatum::Null);
    }
    Ok(
      self
        .extension_comment(oid)
        .map_or(OwnedDatum::Null, datum::text),
    )
  }

  /// Comment recorded by the manifest of the installed extension `oid`.
  fn extension_comment(&self, oid: u32) -> Option<String> {
    for (org, db) in self.ctx.scope_li(self.source) {
      let Some(extension) = self
        .source
        .extension_li(org, db)
        .into_iter()
        .find(|extension| extension.oid == oid)
      else {
        continue;
      };
      return self
        .source
        .available_extension_li(org, db)
        .into_iter()
        .find(|item| item.name == extension.name)
        .map(|item| item.comment)
        .filter(|comment| !comment.is_empty());
    }
    None
  }

  /// Resolves the ACL subject, defaulting to the session role.
  pub(super) fn privilege_subject(&self, arg: Option<&OwnedDatum>) -> Result<PrivilegeSubject> {
    let Some(arg) = arg else {
      return Ok(PrivilegeSubject {
        role_id: self.ctx.session.role_id.get(),
        name: self.ctx.session.user_name.clone(),
        superuser: self.ctx.session.is_superuser,
      });
    };
    let role = match arg {
      OwnedDatum::Text(name) => self
        .source
        .role_li(self.org())
        .iter()
        .find(|role| role.name.as_str().eq_ignore_ascii_case(name.as_str()))
        .cloned(),
      other => {
        let oid = datum::as_i64(other)
          .and_then(|raw| u32::try_from(raw).ok())
          .ok_or_else(|| invalid("has_privilege", "role is not an OID or name"))?;
        self.find_in_scope(|org, _| self.source.role_by_oid(org, oid))
      }
    }
    .ok_or_else(|| Error::NotFound(String::from("role")))?;
    Ok(PrivilegeSubject {
      role_id: role.role_id.get(),
      name: role.name.to_string(),
      superuser: role.scope == RoleScope::ClusterSuperuser,
    })
  }

  fn database_privilege(
    &self,
    object: &OwnedDatum,
    subject: &PrivilegeSubject,
    token_li: &[String],
  ) -> bool {
    let Some(meta) = self.database_object(object) else {
      return false;
    };
    let owner = meta.owner_role_id.get() == subject.role_id;
    if owner {
      return true;
    }
    let org = self.org();
    let acl = self
      .source
      .obj_acl_grant_li(org, meta.db_id, OBJ_ACL_DB, meta.db_id.get());
    token_li.iter().any(|token| match token.as_str() {
      "connect" => meta.allow_connections && self.connect_role_reaches(&meta, subject),
      "temporary" | "temp" => {
        meta.allow_connections
          && (self.connect_role_reaches(&meta, subject)
            || self.acl_grants_bit(org, subject, acl, PRIV_DB_TEMP))
      }
      "create" => self.acl_grants_bit(org, subject, acl, PRIV_DB_CREATE),
      "all" => {
        (meta.allow_connections && self.connect_role_reaches(&meta, subject))
          || self.acl_grants_bit(org, subject, acl, PRIV_DB_ALL)
      }
      _ => false,
    })
  }

  /// Whether the subject reaches `meta` through a direct org-wide scope,
  /// a home-database boundary, an explicit database `CONNECT` grant, or
  /// ownership, or through a role on its inheritance chain that holds a
  /// boundary grant, an explicit `CONNECT` grant, or database ownership.
  ///
  /// This mirrors the engine login check: org-wide `OrgAdmin` and
  /// `ClusterSuperuser` scopes apply only to the direct subject, whereas the
  /// inheritance chain recognizes only `{boundary grant, CONNECT grant, db owner}`.
  fn connect_role_reaches(&self, meta: &DatabaseMeta, subject: &PrivilegeSubject) -> bool {
    let org = self.org();
    let db_acl = self
      .source
      .obj_acl_grant_li(org, meta.db_id, OBJ_ACL_DB, meta.db_id.get());
    let has_db_connect = |role_id: RoleId| {
      db_acl
        .iter()
        .any(|(grantee, bits, ..)| *grantee == role_id && bits & PRIV_DB_CONNECT != 0)
    };
    if has_db_connect(RoleId::new(PUBLIC_ROLE_ID)) {
      return true;
    }
    if self
      .source
      .role_by_id(org, RoleId::new(subject.role_id))
      .is_some_and(|role| {
        matches!(
          role.scope,
          RoleScope::OrgAdmin | RoleScope::ClusterSuperuser
        ) || role.allowed_db_id == Some(meta.db_id)
          || role.role_id == meta.owner_role_id
          || has_db_connect(role.role_id)
      })
    {
      return true;
    }
    let pair_li = self.source.role_member_li(org);
    self.source.role_li(org).iter().any(|role| {
      (role.allowed_db_id == Some(meta.db_id)
        || role.role_id == meta.owner_role_id
        || has_db_connect(role.role_id))
        && inherits_role(pair_li, subject.name.as_str(), role.name.as_str())
    })
  }

  fn schema_privilege(
    &self,
    object: &OwnedDatum,
    subject: &PrivilegeSubject,
    token_li: &[String],
  ) -> bool {
    let Some(schema_id) = self.schema_object(object) else {
      return false;
    };
    let Some(meta) = self.schema_meta(schema_id) else {
      return false;
    };
    let org = self.org();
    let db = self.db();
    let pair_li = self.source.role_member_li(org);
    if self.role_matches_owner(org, subject, meta.owner_role_id, pair_li) {
      return true;
    }
    let acl = self
      .source
      .obj_acl_grant_li(org, db, OBJ_ACL_SCHEMA, schema_id.get());
    let explicit = self
      .source
      .has_obj_acl_record(org, db, OBJ_ACL_SCHEMA, schema_id.get());
    let default_public_usage = !explicit
      && matches!(
        meta.name.as_str(),
        "public" | PG_CATALOG | INFORMATION_SCHEMA | ANYDB_SCHEMA | CRON_SCHEMA
      );
    token_li.iter().any(|token| {
      let bit = match token.as_str() {
        "usage" => PRIV_SCHEMA_USAGE,
        "create" => PRIV_SCHEMA_CREATE,
        "all" => PRIV_SCHEMA_ALL,
        _ => 0,
      };
      (bit & PRIV_SCHEMA_USAGE != 0 && default_public_usage)
        || (bit != 0 && self.acl_grants_bit(org, subject, acl, bit))
    })
  }

  /// Directory schema row, including the synthetic catalog schemas.
  fn schema_meta(&self, schema_id: SchemaId) -> Option<SchemaMeta> {
    self
      .source
      .schema_by_id(self.org(), self.db(), schema_id)
      .or_else(|| {
        (schema_id == PG_CATALOG_SCHEMA_ID
          || schema_id == INFORMATION_SCHEMA_ID
          || schema_id == ANYDB_SCHEMA_ID
          || schema_id == CRON_SCHEMA_ID)
          .then(|| self.synthetic_schema(schema_id))
      })
  }

  fn synthetic_schema(&self, schema_id: SchemaId) -> SchemaMeta {
    let name = if schema_id == INFORMATION_SCHEMA_ID {
      INFORMATION_SCHEMA
    } else if schema_id == ANYDB_SCHEMA_ID {
      ANYDB_SCHEMA
    } else if schema_id == CRON_SCHEMA_ID {
      CRON_SCHEMA
    } else {
      PG_CATALOG
    };
    SchemaMeta {
      schema_id,
      db_id: self.db(),
      name: name.into(),
      owner_role_id: RoleId::new(10),
    }
  }

  fn function_privilege(
    &self,
    object: &OwnedDatum,
    subject: &PrivilegeSubject,
    token_li: &[String],
  ) -> bool {
    if !token_li
      .iter()
      .any(|token| token == "execute" || token == "all")
    {
      return false;
    }
    let Some(oid) = self.function_object(object) else {
      return false;
    };
    // Built-in functions carry PostgreSQL's default `PUBLIC` execute grant.
    if dict::proc_by_oid(oid).is_some() {
      return true;
    }
    let Some(routine) = self.find_in_scope(|org, db| {
      self
        .source
        .routine_li(org, db)
        .into_iter()
        .find(|routine| routine.oid == oid)
    }) else {
      return false;
    };
    if routine.execute_grantee_li.is_empty() {
      return false;
    }
    let org = self.org();
    let pair_li = self.source.role_member_li(org);
    routine.execute_grantee_li.iter().any(|role_id| {
      role_id.get() == PUBLIC_ROLE_ID || self.role_matches_owner(org, subject, *role_id, pair_li)
    })
  }

  /// Whether `pg_proc` exposes a function with `oid`.
  fn function_exists(&self, oid: u32) -> bool {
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

  /// Checks one sequence privilege against the sequence owner and explicit ACL.
  fn sequence_privilege(
    &self,
    object: &OwnedDatum,
    subject: &PrivilegeSubject,
    token_li: &[String],
  ) -> bool {
    let Some((schema_id, name)) = self.sequence_object(object) else {
      return false;
    };
    let scope = Scope {
      org: self.org(),
      db: self.db(),
    };
    let seq_oid = self.sequence_pg_oid(scope, schema_id, &name);
    let owner_id = seq_oid
      .and_then(|oid| {
        self
          .source
          .obj_owner_id(scope.org, scope.db, OBJ_ACL_SEQUENCE, oid)
      })
      .or_else(|| schema_owner_id(self.source, scope, schema_id));
    let pair_li = self.source.role_member_li(scope.org);
    if owner_id.is_some_and(|owner| self.role_matches_owner(scope.org, subject, owner, pair_li)) {
      return true;
    }
    let Some(oid) = seq_oid else {
      return false;
    };
    let acl = self
      .source
      .obj_acl_grant_li(scope.org, scope.db, OBJ_ACL_SEQUENCE, oid);
    token_li.iter().any(|token| {
      let bit = match token.as_str() {
        "usage" => PRIV_SEQ_USAGE,
        "select" => PRIV_SEQ_SELECT,
        "update" => PRIV_SEQ_UPDATE,
        "all" => PRIV_SEQ_ALL,
        _ => 0,
      };
      bit != 0 && self.acl_grants_bit(scope.org, subject, acl, bit)
    })
  }

  /// Evaluates one table, view, or column privilege against the stored ACL.
  pub(super) fn table_privilege(
    &self,
    function: &str,
    object: &OwnedDatum,
    subject: &PrivilegeSubject,
    token_li: &[String],
  ) -> bool {
    let column_level = function != "has_table_privilege";
    let (scope, owner_id, acl) = if let Some((scope, table)) = self.table_object(object) {
      let acl = self
        .source
        .table_acl_grant_li(scope.org, scope.db, table.meta.table_id);
      (scope, Some(table.meta.owner), acl)
    } else if let Some((scope, view)) = self.view_object(object) {
      let owner_id = self
        .source
        .obj_owner_id(scope.org, scope.db, OBJ_ACL_VIEW, u64::from(view.view_id))
        .or_else(|| schema_owner_id(self.source, scope, view.schema_id));
      let acl =
        self
          .source
          .obj_acl_grant_li(scope.org, scope.db, OBJ_ACL_VIEW, u64::from(view.view_id));
      (scope, owner_id, acl)
    } else {
      return false;
    };
    let pair_li = self.source.role_member_li(scope.org);
    if subject.superuser
      || owner_id.is_some_and(|owner| self.role_matches_owner(scope.org, subject, owner, pair_li))
    {
      return true;
    }
    token_li.iter().any(|token| {
      let bit = table_privilege_bit(token, column_level);
      bit != 0 && self.acl_grants_bit(scope.org, subject, acl, bit)
    })
  }

  fn acl_grants_bit(
    &self,
    org: OrgId,
    subject: &PrivilegeSubject,
    acl: &[TableAclGrantEntry],
    bit: u16,
  ) -> bool {
    let pair_li = self.source.role_member_li(org);
    acl.iter().any(|(grantee, bits, ..)| {
      bits & bit != 0
        && (grantee.get() == PUBLIC_ROLE_ID
          || self.role_matches_owner(org, subject, *grantee, pair_li))
    })
  }

  fn role_matches_owner(
    &self,
    org: OrgId,
    subject: &PrivilegeSubject,
    owner: RoleId,
    pair_li: &[(String, String)],
  ) -> bool {
    owner.get() == subject.role_id
      || self
        .source
        .role_by_id(org, owner)
        .is_some_and(|role| inherits_role(pair_li, subject.name.as_str(), role.name.as_str()))
  }

  fn view_object(&self, object: &OwnedDatum) -> Option<(Scope, ViewMeta)> {
    let oid = self.relation_oid_arg(Some(object));
    if oid == 0 {
      return None;
    }
    self.find_in_scope(|org, db| {
      self
        .source
        .view_by_oid(org, db, oid)
        .map(|view| (Scope { org, db }, view))
    })
  }

  fn sequence_pg_oid(&self, scope: Scope, schema_id: SchemaId, name: &str) -> Option<u64> {
    let mut index = 0;
    while let Some(seq) = self.source.sequence_at(scope.org, scope.db, index) {
      if seq.schema_id == schema_id && seq.name.as_str() == name {
        return Some(u64::from(seq.pg_oid.get()));
      }
      index += 1;
    }
    None
  }

  /// Resolves a relation name or OID to one table snapshot.
  fn table_object(&self, object: &OwnedDatum) -> Option<(Scope, TableSnapshot)> {
    let oid = self.relation_oid_arg(Some(object));
    if oid == 0 {
      return None;
    }
    self.find_in_scope(|org, db| {
      self
        .source
        .table_by_oid(org, db, oid)
        .map(|table| (Scope { org, db }, table))
    })
  }

  fn parameter_privilege(&self, object: &OwnedDatum, token_li: &[String]) -> bool {
    let Some(name) = datum::as_text(object) else {
      return false;
    };
    if !self.parameter_exists(name) {
      return false;
    }
    token_li.iter().any(|token| token == "set")
  }

  fn parameter_exists(&self, name: &str) -> bool {
    self
      .ctx
      .setting_li
      .iter()
      .any(|(key, _)| key.eq_ignore_ascii_case(name))
      || self.ctx.guc.borrow().get(name).is_some()
  }

  fn database_object(&self, object: &OwnedDatum) -> Option<DatabaseMeta> {
    let (oid, name) = match object {
      OwnedDatum::Text(name) => (None, Some(name.as_str())),
      other => (as_oid(other), None),
    };
    let org = self.org();
    let mut index = 0;
    while let Some(meta) = self.source.database_at(org, index) {
      let matched = match (oid, name) {
        (Some(oid), _) => meta.pg_oid == oid,
        (_, Some(name)) => meta.name.as_str() == name,
        _ => false,
      };
      if matched {
        return Some(meta);
      }
      index += 1;
    }
    None
  }

  fn schema_object(&self, object: &OwnedDatum) -> Option<SchemaId> {
    match object {
      OwnedDatum::Text(text) => self.schema_id_matching(ident_part_li(text, 1)?.first()?),
      other => self.schema_by_pg_oid(as_oid(other)?),
    }
  }

  fn function_object(&self, object: &OwnedDatum) -> Option<u32> {
    match object {
      OwnedDatum::Text(text) => self.resolve_reg_id(SqlType::Regproc, text).ok(),
      other => as_oid(other),
    }
  }

  fn sequence_object(&self, object: &OwnedDatum) -> Option<(SchemaId, String)> {
    match object {
      OwnedDatum::Text(text) => self.sequence_by_name(text),
      other => self.sequence_by_oid(as_oid(other)?),
    }
  }

  /// Bits granted by `INSTEAD OF` triggers of one view.
  fn instead_of_trigger_bits(&self, view: &ViewMeta) -> i32 {
    let schema_name = self
      .source
      .schema_by_id(self.org(), self.db(), view.schema_id)
      .map_or_else(|| String::from("public"), |schema| schema.name.to_string());
    let mut bits = 0;
    for trigger in self.source.trigger_li(self.org(), self.db()) {
      if trigger.timing != 'I'
        || trigger.table != view.name.as_str()
        || trigger.schema != schema_name
        || trigger.enabled == 'D'
      {
        continue;
      }
      for event in &trigger.event_li {
        bits |= match event {
          'I' => UPDATABLE_INSERT,
          'U' => UPDATABLE_UPDATE,
          'D' => UPDATABLE_DELETE,
          _ => 0,
        };
      }
    }
    bits
  }
}

fn as_oid(datum: &OwnedDatum) -> Option<u32> {
  datum::as_i64(datum).and_then(|raw| u32::try_from(raw).ok())
}

const UPDATABLE_INSERT: i32 = 8;
const UPDATABLE_UPDATE: i32 = 4;
const UPDATABLE_DELETE: i32 = 16;
const UPDATABLE_ALL: i32 = UPDATABLE_INSERT | UPDATABLE_UPDATE | UPDATABLE_DELETE;

type PrivilegeArgLi<'a> = (Option<&'a OwnedDatum>, &'a OwnedDatum, &'a OwnedDatum);

fn privilege_args<'b>(function: &str, arg_li: &'b [OwnedDatum]) -> Result<PrivilegeArgLi<'b>> {
  match arg_li {
    [object, privilege] => Ok((None, object, privilege)),
    [role, object, privilege] => Ok((Some(role), object, privilege)),
    _ => Err(invalid(function, "expected two or three arguments")),
  }
}

fn parse_privilege_token_li(
  function: &str,
  raw: &str,
  allow: impl Fn(&str) -> bool,
) -> Result<Vec<String>> {
  let mut out = Vec::new();
  for part in raw.split(',') {
    let token = part.trim().to_ascii_lowercase();
    if token.is_empty() {
      continue;
    }
    if !allow(&token) {
      return Err(invalid(function, "invalid privilege type"));
    }
    out.push(if token == "all privileges" {
      String::from("all")
    } else {
      token
    });
  }
  if out.is_empty() {
    return Err(invalid(function, "privilege list is empty"));
  }
  Ok(out)
}

fn validate_privilege_li(function: &str, raw: &str) -> Result<Vec<String>> {
  parse_privilege_token_li(function, raw, |token| {
    matches!(
      (function, token),
      (
        "has_database_privilege",
        "connect" | "create" | "temporary" | "temp" | "all" | "all privileges"
      ) | (
        "has_schema_privilege",
        "create" | "usage" | "all" | "all privileges"
      ) | (
        "has_function_privilege",
        "execute" | "all" | "all privileges"
      ) | (
        "has_sequence_privilege",
        "usage" | "select" | "update" | "all" | "all privileges"
      ) | (
        "has_parameter_privilege",
        "set" | "alter system" | "all" | "all privileges"
      )
    )
  })
}

/// Resolved `(role, object, privilege)` of one table-privilege call.
pub(super) type TablePrivilegeArgLi<'a> = (Option<&'a OwnedDatum>, &'a OwnedDatum, &'a OwnedDatum);

/// Splits the overloaded table-privilege argument forms.
pub(super) fn table_privilege_args<'b>(
  function: &str,
  arg_li: &'b [OwnedDatum],
) -> Result<TablePrivilegeArgLi<'b>> {
  match arg_li {
    [object, privilege] => Ok((None, object, privilege)),
    [object, _, privilege] if function == "has_column_privilege" => Ok((None, object, privilege)),
    [role, object, _, privilege] if function == "has_column_privilege" => {
      Ok((Some(role), object, privilege))
    }
    [role, object, privilege] => Ok((Some(role), object, privilege)),
    _ => Err(invalid(function, "expected two to four arguments")),
  }
}

/// Validates a table or column privilege list.
pub(super) fn validate_table_privilege_li(function: &str, raw: &str) -> Result<Vec<String>> {
  let column_level = function != "has_table_privilege";
  parse_privilege_token_li(function, raw, |token| {
    table_privilege_bit(token, column_level) != 0
  })
}

fn table_privilege_bit(token: &str, column_level: bool) -> u16 {
  match (column_level, token) {
    (_, "select") => PRIV_SELECT,
    (_, "insert") => PRIV_INSERT,
    (_, "update") => PRIV_UPDATE,
    (_, "references") => PRIV_REFERENCES,
    (true, "all" | "all privileges") => PRIV_COLUMN_ALL,
    (false, "delete") => PRIV_DELETE,
    (false, "truncate") => PRIV_TRUNCATE,
    (false, "trigger") => PRIV_TRIGGER,
    (false, "all" | "all privileges") => PRIV_ALL,
    _ => 0,
  }
}

/// Whether `user` inherits `target` through the role membership edges.
fn inherits_role(pair_li: &[(String, String)], user: &str, target: &str) -> bool {
  if user == target {
    return true;
  }
  let mut visited = vec![user];
  let mut frontier = vec![user];
  while let Some(current) = frontier.pop() {
    for (role, member) in pair_li {
      if member != current {
        continue;
      }
      if role == target {
        return true;
      }
      if !visited.contains(&role.as_str()) {
        visited.push(role.as_str());
        frontier.push(role.as_str());
      }
    }
  }
  false
}

pub(super) fn invalid(function: &str, reason: &'static str) -> Error {
  Error::InvalidArgument {
    function: String::from(function),
    reason,
  }
}

/// Owning role of one schema-scoped object: its schema owner, or the database
/// owner when the schema row is unavailable.
pub(super) fn schema_owner_id<S: MetaSource>(
  source: &S,
  scope: Scope,
  schema_id: SchemaId,
) -> Option<RoleId> {
  source
    .schema_by_id(scope.org, scope.db, schema_id)
    .map(|schema| schema.owner_role_id)
    .or_else(|| {
      source
        .database_by_id(scope.org, scope.db)
        .map(|database| database.owner_role_id)
    })
}
