//! Routine name and identifier resolution helpers.

use anydb_base::DatabaseId;

use super::*;
use crate::engine::OrgId;

pub(crate) fn expr_unquoted_text(
  arena: &AstArena<'_>,
  expr_opt: Option<ExprAstId>,
  sql: &str,
) -> Option<String> {
  let expr_id = expr_opt?;
  let raw = arena.expr(expr_id).span().slice(sql).trim();
  Some(
    raw
      .strip_prefix('\'')
      .and_then(|s| s.strip_suffix('\''))
      .unwrap_or(raw)
      .replace("''", "'"),
  )
}

/// Resolves one schema name inside the current database, raising `3F000`.
pub(crate) fn schema_id_for_name<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  schema: &str,
) -> PgResult<SchemaId> {
  engine
    .catalog
    .dir
    .borrow()
    .schema(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      schema,
    )
    .map(|meta| meta.schema_id)
    .ok_or_else(|| pg_error("3F000", format!("schema \"{schema}\" does not exist")))
}
