//! Index key extraction and GIN/HNSW registration helpers.

use anydb_index::compile_expr;
use anydb_kv::KvClient;

use super::{
  index_expr::is_binary_expr,
  parse_util::{node_list_name, node_name},
  prelude::*,
};

/// Projects only the child columns that feed the table's GIN indexes.
///
/// The returned pairs map each parent column identifier to its ordinal in the
/// projection, so a projected row feeds `gin_op_upsert` without cloning the
/// unrelated columns of the parent row.
pub(super) struct GinProjection {
  pub(super) col_li: Vec<ColId>,
  pub(super) col_pos_li: Vec<(ColId, usize)>,
}

pub(super) fn gin_projection(
  table_meta: &TableMeta,
  target_meta: &TableMeta,
  parent_col_li: &[ColId],
) -> GinProjection {
  let mut projection = Vec::with_capacity(parent_col_li.len());
  let mut col_pos_li = Vec::with_capacity(parent_col_li.len());
  for &parent_col_id in parent_col_li {
    let child_col_id = if target_meta.table_id == table_meta.table_id {
      Some(parent_col_id)
    } else {
      table_meta.column(parent_col_id).and_then(|pcol| {
        target_meta
          .column_li
          .iter()
          .find(|ccol| !ccol.dropped && ccol.name.as_str().eq_ignore_ascii_case(pcol.name.as_str()))
          .map(|ccol| ccol.col_id)
      })
    };
    let Some(child_col_id) = child_col_id else {
      continue;
    };
    let pos = projection.len();
    projection.push(child_col_id);
    col_pos_li.push((parent_col_id, pos));
  }
  GinProjection {
    col_li: projection,
    col_pos_li,
  }
}

/// Registers a named GIN text-search index definition in `Tier2State`.
pub(super) fn register_gin_index<B: KvClient>(
  engine: &EngineCtx<B>,
  table_meta: &TableMeta,
  new_index: &IndexMeta,
  index_name: &str,
  tokenizer: TsConfig,
  expression: bool,
) -> PgResult<()> {
  let Some(&col_id) = new_index.key_col_li.first() else {
    return Err(pg_error(
      SQLSTATE_INVALID_OBJECT_DEFINITION,
      "GIN index requires at least one key column",
    ));
  };
  engine
    .tier2
    .register_gin_named(GinSpec {
      table_id: table_meta.table_id.get(),
      index_id: new_index.index_id.get(),
      phys_table_id: table_meta.phys_table_id,
      scope_id: table_meta.scope_id,
      col_id,
      tokenizer,
      expression,
      index_name: index_name.to_owned(),
    })
    .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err))
}

/// Whether a column type can feed the text-search GIN runtime.
pub(super) const fn gin_text_col(ty: SqlType) -> bool {
  matches!(
    ty,
    SqlType::Text | SqlType::Varchar | SqlType::Char | SqlType::Bpchar | SqlType::TsVector
  )
}

pub(super) fn index_row_from_val_li(val_li: &[(ColId, OwnedDatum)]) -> IndexRow {
  let mut idx_row = IndexRow::new();
  for (cid, val) in val_li {
    idx_row = idx_row.with_field(*cid, val.clone());
  }
  idx_row
}

/// Compiles the expression and predicate of one index for a concrete table.
///
/// Every stored key and predicate is a binary expression payload; descriptors
/// still carrying SQL text are rejected instead of silently skipping the
/// storage-layer maintenance path.
pub(crate) fn compile_index_spec(meta: &TableMeta, index: &IndexMeta) -> PgResult<IndexSpec> {
  let live_col_id_li: Vec<ColId> = meta
    .column_li
    .iter()
    .filter(|col| !col.dropped)
    .map(|col| col.col_id)
    .collect();
  let pred = match index.pred_raw.as_deref() {
    None => None,
    Some(raw) if is_binary_expr(raw) => Some(
      compile_expr(raw, live_col_id_li.clone())
        .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?,
    ),
    Some(_) => {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "index predicate is not stored as a binary expression",
      ));
    }
  };
  let expr = match index.expr_raw.as_deref() {
    None => None,
    Some(raw) if is_binary_expr(raw) => Some(
      compile_expr(raw, live_col_id_li)
        .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?,
    ),
    Some(_) => {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "index expression is not stored as a binary expression",
      ));
    }
  };
  let handle_kind = meta
    .try_handle_kind()
    .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
  IndexSpec::from_meta(
    meta.org_id,
    meta.phys_table_id,
    meta.scope_id,
    index,
    pred,
    expr,
  )
  .map(|spec| spec.with_handle_kind(handle_kind))
  .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))
}

pub(super) type IndexColCfg = (String, Option<TsConfig>);

/// Extracts the base column name and optional `TsConfig` from an index key expression.
pub(super) fn extract_index_col_name(
  arena: &AstArena<'_>,
  expr_id: ExprAstId,
  is_gin: bool,
) -> PgResult<Option<IndexColCfg>> {
  let mut cur = expr_id;
  loop {
    match arena.expr(cur) {
      Expr::ColumnRef { field_li, .. } => {
        let Some(cname) = arena
          .list_slice(*field_li)
          .iter()
          .filter_map(|id| node_name(arena, *id))
          .next_back()
        else {
          return Ok(None);
        };
        return Ok(Some((cname, None)));
      }
      Expr::Collate { expr, .. } => cur = *expr,
      Expr::Func { name, arg_li, .. } if is_gin => {
        let Ok(fname) = node_list_name(arena, *name) else {
          return Ok(None);
        };
        let arg_slice = arena.list_slice(*arg_li);
        if fname.eq_ignore_ascii_case("to_tsvector")
          && let Some(&last_id) = arg_slice.last()
          && let Node::Expr(Expr::ColumnRef { field_li, .. }) = arena.node(last_id)
        {
          let cfg_opt = match arg_slice {
            [_doc] => Some(TsConfig::Auto),
            [cfg_node, _doc] => {
              let mut cfg_id = *cfg_node;
              while let Node::Expr(Expr::Cast { expr, .. }) = arena.node(cfg_id) {
                cfg_id = expr.node();
              }
              match arena.node(cfg_id) {
                Node::Expr(Expr::Literal {
                  lit: Literal::String { value, .. },
                  ..
                }) => {
                  let cfg =
                    TsConfig::from_name(pg_config_name(value.as_str())).ok_or_else(|| {
                      PgDiag::new(
                        SQLSTATE_UNDEFINED_OBJECT,
                        format!("text search configuration \"{value}\" does not exist"),
                      )
                    })?;
                  Some(cfg)
                }
                _ => None,
              }
            }
            _ => None,
          };
          let Some(cname) = arena
            .list_slice(*field_li)
            .iter()
            .filter_map(|id| node_name(arena, *id))
            .next_back()
          else {
            return Ok(None);
          };
          return Ok(Some((cname, cfg_opt)));
        }
        return Ok(None);
      }
      _ => return Ok(None),
    }
  }
}
