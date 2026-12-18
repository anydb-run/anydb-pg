//! `CREATE POLICY` materialization.

use anydb_pg_parser::{Parsed, PolicyDef};
use anydb_plan::{Error, PolicyMeta, Result};
use anydb_sql_ir::PolicyCommand;

use super::{Builder, expr_span, hip, name_text};

impl Builder {
  pub(super) fn create_policy(
    &mut self,
    parsed: &Parsed<'_>,
    def: &PolicyDef,
    sql: &str,
  ) -> Result<()> {
    let part_li = name_text(parsed, def.table);
    let (schema_id, table_name) = self.resolve_schema(&part_li)?;
    let policy_name = name_text(parsed, def.name).join(".");
    let using_expr = def
      .using
      .map(|expr| hip(expr_span(parsed, expr).slice(sql)));
    let check_expr = def
      .check
      .map(|expr| hip(expr_span(parsed, expr).slice(sql)));
    let table = self
      .table_mut(schema_id, &table_name)
      .ok_or_else(|| Error::UndefinedTable {
        name: table_name.clone().into(),
      })?;
    let policy = PolicyMeta {
      table_id: table.meta.table_id,
      name: hip(&policy_name),
      using_expr,
      check_expr,
      enabled: true,
      permissive: def.permissive.unwrap_or(true),
      command: def.command.unwrap_or(PolicyCommand::All),
      role_li: name_text(parsed, def.role_li)
        .into_iter()
        .map(hip)
        .collect(),
    };
    table
      .policy_li
      .retain(|item| item.name.as_str() != policy.name.as_str());
    table.policy_li.push(policy);
    Ok(())
  }
}
