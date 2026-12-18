//! Binder catalog snapshot over one core directory.

use core::cmp::Ordering;

use super::*;

/// Binder catalog snapshot over one core's directory.
#[derive(Debug, Clone, Default)]
pub(crate) struct EmbedCatalog {
  pub db_li: Vec<DatabaseMeta>,
  pub schema_li: Vec<SchemaMeta>,
  pub table_li: Vec<TableSnapshot>,
  pub view_li: Vec<ViewMeta>,
  pub sequence_li: Vec<SequenceMeta>,
  pub enum_li: Vec<EnumTypeMeta>,
  pub role_li: Vec<OrgRole>,
  pub role_member_li: Vec<(LocalHipStr<'static>, LocalHipStr<'static>)>,
  pub trigger_li: Vec<TriggerMeta>,
  pub publication_li: Vec<PublicationMeta>,
  pub subscription_li: Vec<SubscriptionMeta>,
  pub replication_slot_li: Vec<ReplicationSlotMeta>,
  pub plugin_reg: Option<Rc<RefCell<PluginRegistry>>>,
  pub sql_func_li: Vec<SqlRoutine>,
}

impl CatalogView for EmbedCatalog {
  fn database_by_id(&self, db_id: DatabaseId) -> Option<&DatabaseMeta> {
    self.db_li.iter().find(|db| db.db_id == db_id)
  }

  fn database_by_name(&self, name: &str) -> Option<&DatabaseMeta> {
    self.db_li.iter().find(|db| db.name.as_str() == name)
  }

  fn schema_by_name(&self, db_id: DatabaseId, name: &str) -> Option<&SchemaMeta> {
    self
      .schema_li
      .iter()
      .find(|schema| schema.db_id == db_id && schema.name.as_str() == name)
  }

  fn schema_by_id(&self, schema_id: SchemaId) -> Option<&SchemaMeta> {
    self
      .schema_li
      .iter()
      .find(|schema| schema.schema_id == schema_id)
  }

  fn table_by_name(&self, schema_id: SchemaId, name: &str) -> Option<&TableSnapshot> {
    self
      .table_li
      .iter()
      .find(|table| table.meta.schema_id == schema_id && table.meta.name.as_str() == name)
  }

  fn table_by_id(&self, table_id: TableId) -> Option<&TableSnapshot> {
    self
      .table_li
      .iter()
      .find(|table| table.meta.table_id == table_id)
  }

  fn view_by_name(&self, schema_id: SchemaId, name: &str) -> Option<&ViewMeta> {
    self
      .view_li
      .iter()
      .find(|view| view.schema_id == schema_id && view.name.as_str() == name)
  }

  fn sequence_by_name(&self, schema_id: SchemaId, name: &str) -> Option<&SequenceMeta> {
    self
      .sequence_li
      .iter()
      .find(|sequence| sequence.schema_id == schema_id && sequence.name.as_str() == name)
  }

  fn enum_by_name(&self, schema_id: SchemaId, name: &str) -> Option<&EnumTypeMeta> {
    self
      .enum_li
      .iter()
      .find(|item| item.schema_id == schema_id && item.name.as_str() == name)
  }

  fn enum_by_oid(&self, oid: u32) -> Option<&EnumTypeMeta> {
    self.enum_li.iter().find(|item| item.pg_oid == oid)
  }

  fn is_role_member(&self, user: &str, target_role: &str) -> bool {
    resolve_role_member(&self.role_member_li, user, target_role)
  }

  /// Declared argument names of the routine an `arg_cnt`-argument call targets.
  ///
  /// An exact arity match wins. When the call omits trailing parameters, the
  /// only wider overload is accepted so named notation can still reach its
  /// declared names; the binder then rejects an omitted slot it cannot fill,
  /// because `SqlRoutine` records neither default expressions nor which
  /// arguments declare one.
  fn func_arg_name_li(
    &self,
    schema: Option<&str>,
    name: &str,
    arg_cnt: usize,
  ) -> Option<Vec<String>> {
    let lower = name.to_ascii_lowercase();
    let mut exact: Option<&SqlRoutine> = None;
    let mut wider: Option<&SqlRoutine> = None;
    let mut wider_cnt = 0_usize;
    for routine in &self.sql_func_li {
      if routine.name != lower
        || schema.is_some_and(|schema| !routine.schema.eq_ignore_ascii_case(schema))
      {
        continue;
      }
      match routine.arg_ty_li.len().cmp(&arg_cnt) {
        Ordering::Equal => {
          if exact.is_none() {
            exact = Some(routine);
          }
        }
        Ordering::Greater if arg_cnt > 0 => {
          wider_cnt += 1;
          if wider.is_none() {
            wider = Some(routine);
          }
        }
        _ => {}
      }
    }
    // A wider arity is only unambiguous when one overload matches; several
    // wider routines would make the declared-name lookup arbitrary.
    let chosen = exact.or(if wider_cnt == 1 { wider } else { None });
    chosen.map(|routine| routine.arg_name_li.clone())
  }

  fn resolve_plugin_func(
    &self,
    schema: Option<&str>,
    name: &str,
    arg_ty_li: &[SqlType],
  ) -> Option<PluginFuncDef> {
    let lower = name.to_ascii_lowercase();
    let mut best: Option<(u32, &SqlRoutine)> = None;
    for routine in &self.sql_func_li {
      if routine.name != lower || routine.arg_ty_li.len() != arg_ty_li.len() {
        continue;
      }
      if let Some(target_schema) = schema
        && !routine.schema.eq_ignore_ascii_case(target_schema)
      {
        continue;
      }
      let Some(mut score) = overload_match_score(arg_ty_li, &routine.arg_ty_li) else {
        continue;
      };
      if schema.is_none() && routine.schema != "public" {
        score = score.saturating_add(1);
      }
      if best.is_none_or(|(best_score, _)| score < best_score) {
        best = Some((score, routine));
      }
    }
    if let Some((_, routine)) = best {
      return Some(routine.to_plugin_def());
    }
    if let Some(target_schema) = schema
      && !target_schema.eq_ignore_ascii_case("public")
      && !target_schema.eq_ignore_ascii_case("pg_catalog")
      && let Some(reg) = &self.plugin_reg
    {
      let reg_ref = reg.borrow();
      let in_ext_schema = reg_ref.installed_li().into_iter().any(|ext| {
        ext.schema.eq_ignore_ascii_case(target_schema)
          && ext.func_name_li.iter().any(|f| f == &lower)
      });
      if !in_ext_schema {
        return None;
      }
    }
    self
      .plugin_reg
      .as_ref()
      .and_then(|reg| reg.borrow().resolve_func(name, arg_ty_li.len()).cloned())
  }

  fn plugin_op(
    &self,
    symbol: &str,
    left_ty: Option<SqlType>,
    right_ty: SqlType,
  ) -> Option<PluginOpDef> {
    self
      .plugin_reg
      .as_ref()
      .and_then(|reg| reg.borrow().resolve_op(symbol, left_ty, right_ty).cloned())
  }

  fn plugin_type(&self, name: &str) -> Option<PluginTypeDef> {
    self
      .plugin_reg
      .as_ref()
      .and_then(|reg| reg.borrow().resolve_type(name).cloned())
  }
}
