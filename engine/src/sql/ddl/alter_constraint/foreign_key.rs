//! Foreign-key reference resolution and validation.

use anydb_base::DatabaseId;

use super::{
  resolve::{collect_target_meta_li, scan_rows_with_ctx},
  *,
};
use crate::engine::OrgId;

pub(in crate::sql::ddl) fn resolve_ref_meta_for_ddl<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  self_meta: &TableMeta,
  ref_parts: &[String],
  search_li: &[String],
) -> PgResult<TableMeta> {
  if ref_parts.len() == 1
    && let Some(ref_name) = ref_parts.first()
    && ref_name.eq_ignore_ascii_case(self_meta.name.as_str())
  {
    let target_schema_matches =
      resolve_object_schema(engine, auth, ref_parts, search_li, |sid, name| {
        (sid == self_meta.schema_id && name.eq_ignore_ascii_case(self_meta.name.as_str()))
          || engine
            .catalog
            .dir
            .borrow()
            .table_in(
              OrgId::new(auth.tenant_id.get()),
              DatabaseId::new(auth.db_id.get()),
              sid,
              name,
            )
            .is_some()
      });
    if let Some((sid, _)) = target_schema_matches
      && sid == self_meta.schema_id
    {
      return Ok(self_meta.clone());
    }
  } else if ref_parts.len() == 2 {
    let dir = engine.catalog.dir.borrow();
    if let Some(schema) = dir.schema(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      &ref_parts[0],
    ) && schema.schema_id == self_meta.schema_id
      && ref_parts[1].eq_ignore_ascii_case(self_meta.name.as_str())
    {
      return Ok(self_meta.clone());
    }
  }

  let resolved = resolve_object_schema(engine, auth, ref_parts, search_li, |sid, name| {
    engine
      .catalog
      .dir
      .borrow()
      .table_in(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        sid,
        name,
      )
      .is_some()
  });
  let Some((sid, tbl_name)) = resolved else {
    return Err(pg_error(
      SQLSTATE_UNDEFINED_TABLE,
      format!(
        "relation \"{}\" does not exist",
        ref_parts.last().map_or("", String::as_str)
      ),
    ));
  };
  engine
    .catalog
    .dir
    .borrow()
    .table_in(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      sid,
      &tbl_name,
    )
    .map(|embed| embed.meta.clone())
    .ok_or_else(|| {
      pg_error(
        SQLSTATE_UNDEFINED_TABLE,
        format!("relation \"{tbl_name}\" does not exist"),
      )
    })
}

pub(in crate::sql::ddl) fn resolve_ref_col_li_for_ddl(
  ref_meta: &TableMeta,
  ref_col_name_li: &[LocalHipStr<'static>],
) -> PgResult<Vec<ColId>> {
  if ref_col_name_li.is_empty() {
    return target_pk_col_li(ref_meta)?
      .map(<[ColId]>::to_vec)
      .ok_or_else(|| {
        pg_error(
          "42830",
          format!(
            "there is no primary key for referenced table \"{}\"",
            ref_meta.name.as_str()
          ),
        )
      });
  }
  let mut out = Vec::with_capacity(ref_col_name_li.len());
  for name in ref_col_name_li {
    let Some(col) = ref_meta
      .column_li
      .iter()
      .find(|col| !col.dropped && col.name.as_str().eq_ignore_ascii_case(name.as_str()))
    else {
      return Err(pg_error(
        SQLSTATE_UNDEFINED_COLUMN,
        format!(
          "column \"{}\" referenced in foreign key constraint does not exist",
          name.as_str()
        ),
      ));
    };
    out.push(col.col_id);
  }
  Ok(out)
}

pub(in crate::sql::ddl) fn ref_has_matching_unique(
  ref_meta: &TableMeta,
  ref_col_li: &[ColId],
) -> bool {
  if ref_col_li.is_empty() {
    return false;
  }
  let has_dup = ref_col_li
    .iter()
    .enumerate()
    .any(|(i, cid)| ref_col_li[i + 1..].contains(cid));
  if has_dup {
    return false;
  }
  let same_col_set = |cand_li: &[ColId]| -> bool {
    if cand_li.len() != ref_col_li.len() {
      return false;
    }
    let cand_dup = cand_li
      .iter()
      .enumerate()
      .any(|(i, cid)| cand_li[i + 1..].contains(cid));
    !cand_dup && ref_col_li.iter().all(|cid| cand_li.contains(cid))
  };

  if ref_meta.constraint_li.iter().any(|c| {
    matches!(c.kind, ConstraintKind::PrimaryKey | ConstraintKind::Unique)
      && c.conenforced
      && same_col_set(&c.col_li)
  }) {
    return true;
  }
  ref_meta.index_li.iter().any(|idx| {
    idx.unique
      && idx.state.is_public()
      && idx.pred_raw.is_none()
      && idx.expr_raw.is_none()
      && !idx.nulls_not_distinct
      && same_col_set(&idx.key_col_li)
  })
}

pub(in crate::sql::ddl) fn fk_types_compatible(child_ty: SqlType, ref_ty: SqlType) -> bool {
  if child_ty == ref_ty {
    return true;
  }
  let int_family = |ty: SqlType| {
    matches!(
      ty,
      SqlType::Int1
        | SqlType::Int2
        | SqlType::Int4
        | SqlType::Int8
        | SqlType::Uint1
        | SqlType::Uint2
        | SqlType::Uint4
        | SqlType::Uint8
        | SqlType::Oid
    )
  };
  let float_family = |ty: SqlType| matches!(ty, SqlType::Float4 | SqlType::Float8);
  let text_family = |ty: SqlType| {
    matches!(
      ty,
      SqlType::Text | SqlType::Varchar | SqlType::Bpchar | SqlType::Name
    )
  };
  (int_family(child_ty) && int_family(ref_ty))
    || (float_family(child_ty) && float_family(ref_ty))
    || (text_family(child_ty) && text_family(ref_ty))
}

pub(super) async fn validate_fk_existing_rows_for_ddl<B: KvStore + Clone + 'static>(
  req: FkExistingReq<'_, '_, B>,
) -> PgResult<()> {
  let FkExistingReq {
    engine,
    auth,
    bridge,
    parent_meta,
    fk,
    ref_meta,
    ref_col_li,
    is_partitioned,
    budget,
  } = req;
  let target_meta_li = collect_target_meta_li(engine, auth, parent_meta, is_partitioned);
  for target_meta in &target_meta_li {
    let store =
      TableStore::new(target_meta.clone(), handle_col(target_meta)).map_err(store_diag)?;
    let child_fk = if target_meta.table_id == parent_meta.table_id {
      fk.clone()
    } else {
      let mut copy = fk.clone();
      copy.col_li = fk
        .col_li
        .iter()
        .copied()
        .map(|pid| map_parent_col_id(parent_meta, target_meta, pid))
        .collect();
      copy
    };
    let full_proj = store.full_projection();
    let scanned = scan_rows_with_ctx(engine, bridge, &store, &full_proj, budget).await?;
    if scanned.is_empty() {
      continue;
    }
    let row_li: Vec<Vec<(ColId, OwnedDatum)>> = scanned.into_iter().map(|(_, vals)| vals).collect();
    if let Some(bridge) = bridge {
      let mut txn = bridge.txn.lock().await;
      validate_fk_existing_row_li(
        FkExistingRowReq {
          engine,
          auth,
          child_meta: target_meta,
          fk: &child_fk,
          ref_meta,
          ref_col_li,
          row_li: &row_li,
        },
        &mut txn,
      )
      .await?;
    } else {
      let mut aux = engine.begin_aux_txn(budget).await.map_err(engine_diag)?;
      validate_fk_existing_row_li(
        FkExistingRowReq {
          engine,
          auth,
          child_meta: target_meta,
          fk: &child_fk,
          ref_meta,
          ref_col_li,
          row_li: &row_li,
        },
        &mut aux,
      )
      .await?;
    }
  }
  Ok(())
}
