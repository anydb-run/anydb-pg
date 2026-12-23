//! View DML expression evaluation and row fetching.

use anydb_base::{DatabaseId, OwnedDatum};
use anydb_pg_binder::bind_sql;
use anydb_plan::{BindContext, RoleContext};
use anydb_spi_tenant::CapMask;
use anydb_trigger::Action;

use super::*;
use crate::sql::{diag::plan_diag, exec_bridge::execute_query_plan};

/// Evaluates one row expression through the routine host's binder.
pub(super) fn eval_expr<B: KvStore + Clone + 'static>(
  host: &EmbedRoutineHost<B>,
  meta: &TableMeta,
  expr_sql: &str,
  old: Option<&RowImage>,
  new: Option<&RowImage>,
) -> PgResult<OwnedDatum> {
  host
    .eval_row_expr(meta, expr_sql, old, new)
    .map_err(pl_diag_err)
}

/// Runs one `SELECT` through the binder and shared executor.
pub(super) async fn run_select<B: KvStore + Clone + 'static>(
  bridge: &BridgeCtx<'_, B>,
  catalog: &Rc<EmbedCatalog>,
  sql: &str,
) -> PgResult<Vec<DataRow>> {
  let search_li = effective_search_path(Some(bridge.guc));
  let path_ref_li: Vec<&str> = search_li.iter().map(String::as_str).collect();
  let tz = bridge.guc.get("timezone").map_or("UTC", String::as_str);
  let ctx = BindContext::new(
    OrgId::new(bridge.auth.tenant_id.get()),
    DatabaseId::new(bridge.auth.db_id.get()),
    bridge.auth.db_name.as_ref(),
    bridge.auth.principal_name.as_ref(),
  )
  .with_search_path(&path_ref_li)
  .with_time_zone(tz);
  let role = RoleContext {
    role_id: RoleId::new(bridge.auth.principal_id.get()),
    is_superuser: bridge.auth.is_superuser,
    bypass_rls: bridge.bypass_rls,
    cap_mask: if bridge.auth.is_superuser {
      CapMask::ALL
    } else {
      CapMask::from_raw(0)
    },
  };
  let plan = bind_sql(catalog.as_ref(), ctx, role, sql).map_err(plan_diag)?;
  execute_query_plan(bridge, &plan, Vec::new(), None, None).await
}

/// Fires one `INSTEAD OF` trigger chain over a view row.
pub(super) async fn fire_instead<B: KvStore + Clone + 'static>(
  req: ViewFireReq<'_, B>,
) -> PgResult<Action> {
  let ViewFireReq {
    bridge,
    meta,
    set,
    event,
    old,
    new,
    host,
    budget,
    abort,
  } = req;
  bridge
    .engine
    .tier2
    .fire_instead_of_row(InsteadOfRowReq {
      set,
      meta,
      event,
      old,
      new,
      host,
      engine: bridge.engine,
      budget,
      abort,
    })
    .await
    .map_err(tier2_diag)
}

/// Fetches the view rows selected by an `UPDATE`/`DELETE` predicate.
pub(super) async fn fetch_rows<B: KvStore + Clone + 'static>(
  bridge: &BridgeCtx<'_, B>,
  catalog: &Rc<EmbedCatalog>,
  relation_sql: &str,
  where_clause: Option<ExprAstId>,
  parsed: &Parsed<'_>,
  sql: &str,
) -> PgResult<Vec<DataRow>> {
  let mut query = format!("SELECT * FROM {relation_sql}");
  if let Some(where_clause) = where_clause {
    query.push_str(" WHERE ");
    query.push_str(parsed.expr(where_clause).span().slice(sql));
  }
  run_select(bridge, catalog, &query).await
}

/// Evaluates every `VALUES` cell before row construction.
pub(super) fn eval_values<B: KvStore + Clone + 'static>(
  parsed: &Parsed<'_>,
  sql: &str,
  meta: &TableMeta,
  host: &EmbedRoutineHost<B>,
  row_li: NodeList,
) -> PgResult<Vec<Vec<OwnedDatum>>> {
  let mut out = Vec::new();
  for &row_id in parsed.arena.list_slice(row_li) {
    let elements = match parsed.arena.node(row_id) {
      Node::Expr(Expr::Row { element_li, .. }) => parsed.arena.list_slice(*element_li).to_vec(),
      _ => vec![row_id],
    };
    let mut values = Vec::with_capacity(elements.len());
    for element in elements {
      let Node::Expr(expr) = parsed.arena.node(element) else {
        values.push(OwnedDatum::Null);
        continue;
      };
      if matches!(expr, Expr::Default { .. }) {
        values.push(OwnedDatum::Null);
        continue;
      }
      let text = parsed.expr(ExprAstId(element.0)).span().slice(sql);
      values.push(eval_expr(host, meta, text, None, None)?);
    }
    out.push(values);
  }
  Ok(out)
}
