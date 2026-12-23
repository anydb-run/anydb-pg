//! `CREATE TABLE AS SELECT` target resolution and row filling.

use anydb_base::DatabaseId;
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::CapMask;

use super::*;
use crate::engine::{OrgId, RoleId};

/// One `CREATE TABLE AS SELECT` statement whose target rows must be filled.
pub(super) struct CtasInfo {
  /// Schema-qualified target relation reference.
  pub(super) target_sql: String,
  /// Source `SELECT` statement text.
  pub(super) query_sql: String,
  /// Whether `WITH NO DATA` suppressed the row copy.
  pub(super) with_data: bool,
  /// Whether `IF NOT EXISTS` tolerates an existing relation.
  pub(super) if_not_exists: bool,
}

/// Collects the target name and source query of one CTAS statement.
pub(super) fn ctas_info(parsed: &Parsed<'_>, stmt_id: StmtId, text: &str) -> Option<CtasInfo> {
  let Stmt::Create(create) = parsed.stmt(stmt_id) else {
    return None;
  };
  let CreateObject::Table(def) = &create.object else {
    return None;
  };
  let query_id = def.query?;
  let mut parts = Vec::new();
  for &id in parsed.arena.list_slice(def.name) {
    let Node::Ident(ident) = parsed.arena.node(id) else {
      return None;
    };
    parts.push(ident.as_str().to_owned());
  }
  if parts.is_empty() {
    return None;
  }
  let target_sql = parts
    .iter()
    .map(|part| format!("\"{}\"", part.replace('"', "\"\"")))
    .collect::<Vec<_>>()
    .join(".");
  Some(CtasInfo {
    target_sql,
    query_sql: parsed.stmt(query_id).span().slice(text).trim().to_owned(),
    with_data: def.with_data.unwrap_or(true),
    if_not_exists: def.if_not_exists,
  })
}

/// Preserves both the fill failure and the failed cleanup diagnostic.
pub(super) fn merge_ctas_cleanup_error(fill: Box<PgDiag>, cleanup: Box<PgDiag>) -> Box<PgDiag> {
  let mut diag = *fill;
  let cleanup_text = format!(
    "CTAS cleanup failed ({}): {}",
    cleanup.sqlstate, cleanup.message
  );
  diag.detail = Some(match diag.detail {
    Some(prev) => format!("{prev}; {cleanup_text}").into(),
    None => cleanup_text.into(),
  });
  Box::new(diag)
}

/// Copies the rows produced by one CTAS query through the DML insert pipeline.
pub(super) async fn fill_ctas_rows<'a, B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  guc: &HashMap<String, String>,
  time_zone: &str,
  bridge_owned: &mut Option<BridgeCtx<'a, B>>,
  ctas: &CtasInfo,
) -> PgResult<usize> {
  let bypass_rls = bridge_owned
    .as_ref()
    .map_or(auth.is_superuser, |bridge| bridge.bypass_rls);
  let temp_owner = bridge_owned
    .as_ref()
    .and_then(|bridge| u32::try_from(bridge.backend_pid).ok())
    .filter(|pid| *pid != 0);
  let database = engine
    .catalog
    .dir
    .borrow()
    .database_meta(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
    )
    .cloned()
    .ok_or_else(|| {
      pg_error(
        SQLSTATE_UNDEFINED_DATABASE,
        format!("database \"{}\" does not exist", auth.db_name),
      )
    })?;
  let catalog = Rc::new(engine.build_catalog_snapshot(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    database,
    RoleId::new(auth.principal_id.get()),
    temp_owner,
  ));
  if let Some(bridge) = bridge_owned.as_mut() {
    bridge.catalog = Some(Rc::clone(&catalog));
  }
  let search_li = util::effective_search_path(Some(guc));
  let path_ref_li: Vec<&str> = search_li.iter().map(String::as_str).collect();
  let bind_ctx = BindContext::new(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    auth.db_name.as_ref(),
    auth.principal_name.as_ref(),
  )
  .with_search_path(&path_ref_li)
  .with_time_zone(time_zone);
  let role_ctx = RoleContext {
    role_id: RoleId::new(auth.principal_id.get()),
    is_superuser: auth.is_superuser,
    bypass_rls,
    cap_mask: if auth.is_superuser {
      CapMask::ALL
    } else {
      CapMask::from_raw(0)
    },
  };
  let insert_sql = format!("INSERT INTO {} {}", ctas.target_sql, ctas.query_sql);
  let plan =
    bind_sql(catalog.as_ref(), bind_ctx, role_ctx, &insert_sql).map_err(|err| err.to_diag())?;
  let plan_rc = Rc::new(plan);
  let root = plan_rc.root();
  let bridge = bridge_owned
    .as_ref()
    .ok_or_else(|| internal("DDL bridge is missing"))?;
  let out = run_dml(bridge, &plan_rc, root, &[], false).await?;
  Ok(out.affected_cnt)
}
