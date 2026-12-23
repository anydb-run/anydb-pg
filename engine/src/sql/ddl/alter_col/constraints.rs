//! Validation and catalog registration of inline constraints declared on
//! `ALTER TABLE ... ADD COLUMN` (`UNIQUE`, `PRIMARY KEY`, `CHECK`, `REFERENCES`).

use anydb_base::DatabaseId;
use anydb_catalog::{FkAction, FkMatch, ForeignKeyMeta, SchemaState};
use anydb_ddl::AddColumnMode;
use anydb_pg_err::{
  SQLSTATE_CHECK_VIOLATION, SQLSTATE_FOREIGN_KEY_VIOLATION, SQLSTATE_NOT_NULL_VIOLATION,
};
use anydb_spi_kv::KvStore;
use anydb_trigger::RowImage;

use super::AddColEnv;
use crate::{
  engine::OrgId,
  sql::{
    ddl::{
      alter_constraint::{
        AlterRollbackState, ApplyRekeyReq, alloc_parent_index_id, apply_rekey_in_txn,
        collect_btree_sec_specs, fk_types_compatible, ref_has_matching_unique,
        resolve_constraint_name, resolve_ref_col_li_for_ddl, resolve_ref_meta_for_ddl,
        scan_rows_with_ctx, validate_index_cols_supported,
      },
      alter_table::{ChildRowPair, validate_unique_index_row_li},
      alter_table_util::PendingColConstraint,
      index_build::{compile_index_spec, index_row_from_val_li},
      prelude::*,
    },
    dml_host::{
      constraint::{FkExistingRowReq, validate_fk_existing_row_li},
      pl_diag_err,
    },
  },
};

/// Pre-resolved metadata for one inline `REFERENCES` constraint.
#[derive(Clone)]
pub(in crate::sql::ddl) struct ValidatedRefSpec {
  pub(in crate::sql::ddl) name: Option<String>,
  pub(in crate::sql::ddl) ref_meta: TableMeta,
  pub(in crate::sql::ddl) ref_schema: Option<LocalHipStr<'static>>,
  pub(in crate::sql::ddl) ref_col_name_li: Vec<LocalHipStr<'static>>,
  pub(in crate::sql::ddl) ref_col_li: Vec<ColId>,
  pub(in crate::sql::ddl) match_type: FkMatch,
  pub(in crate::sql::ddl) on_update: FkAction,
  pub(in crate::sql::ddl) on_delete: FkAction,
}

/// Validated inline constraint ready to run row checks and attach to metadata.
#[derive(Clone)]
pub(in crate::sql::ddl) enum ValidatedColConstraint {
  Unique {
    name: Option<String>,
  },
  PrimaryKey {
    name: Option<String>,
  },
  Check {
    name: Option<String>,
    expr_sql: String,
  },
  References(Box<ValidatedRefSpec>),
}

/// Pure pre-validation of every inline constraint on one `ADD COLUMN` before
/// any catalog write occurs.
pub(super) fn prevalidate_col_constraints<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  meta: &TableMeta,
  col: &ColumnMeta,
  pending_li: &[PendingColConstraint],
  search_li: &[String],
) -> PgResult<Vec<ValidatedColConstraint>> {
  let mut out = Vec::with_capacity(pending_li.len());
  let mut saw_pk = false;
  for item in pending_li {
    match item {
      PendingColConstraint::Unique { name } => {
        validate_index_cols_supported(meta, &[col.col_id])?;
        out.push(ValidatedColConstraint::Unique { name: name.clone() });
      }
      PendingColConstraint::PrimaryKey { name } => {
        if saw_pk
          || meta
            .constraint_li
            .iter()
            .any(|con| con.kind == ConstraintKind::PrimaryKey)
        {
          return Err(pg_error(
            "42P16",
            format!(
              "multiple primary keys for table \"{}\" are not allowed",
              meta.name.as_str()
            ),
          ));
        }
        validate_index_cols_supported(meta, &[col.col_id])?;
        saw_pk = true;
        out.push(ValidatedColConstraint::PrimaryKey { name: name.clone() });
      }
      PendingColConstraint::Check { name, expr_sql } => {
        out.push(ValidatedColConstraint::Check {
          name: name.clone(),
          expr_sql: expr_sql.clone(),
        });
      }
      PendingColConstraint::References {
        name,
        ref_table,
        ref_schema,
        ref_col_name_li,
        match_type,
        on_update,
        on_delete,
      } => {
        let ref_parts: Vec<String> = match ref_schema {
          Some(schema) => vec![schema.to_string(), ref_table.to_string()],
          None => vec![ref_table.to_string()],
        };
        let ref_meta = resolve_ref_meta_for_ddl(engine, auth, meta, &ref_parts, search_li)?;
        let ref_col_li = resolve_ref_col_li_for_ddl(&ref_meta, ref_col_name_li)?;
        if ref_col_li.len() != 1 {
          return Err(pg_error(
            "42830",
            "number of referencing and referenced columns for foreign key disagree",
          ));
        }
        if let Some(ref_col) = ref_meta.column(ref_col_li[0])
          && !fk_types_compatible(col.pg_type, ref_col.pg_type)
        {
          return Err(pg_error(
            "42804",
            format!(
              "foreign key constraint cannot be implemented: incompatible types {} and {}",
              col.pg_type.name(),
              ref_col.pg_type.name()
            ),
          ));
        }
        if !ref_has_matching_unique(&ref_meta, &ref_col_li) {
          return Err(pg_error(
            "42830",
            format!(
              "there is no unique constraint matching given keys for referenced table \"{}\"",
              ref_meta.name.as_str()
            ),
          ));
        }
        out.push(ValidatedColConstraint::References(Box::new(
          ValidatedRefSpec {
            name: name.clone(),
            ref_meta,
            ref_schema: ref_schema.clone(),
            ref_col_name_li: ref_col_name_li.clone(),
            ref_col_li,
            match_type: *match_type,
            on_update: *on_update,
            on_delete: *on_delete,
          },
        )));
      }
    }
  }
  Ok(out)
}

/// Validates existing rows against inline constraints for a metadata-only
/// `ADD COLUMN` before any catalog write occurs.
pub(super) async fn precheck_metadata_col_constraints<B: KvStore + Clone + 'static>(
  env: AddColEnv<'_, '_, B>,
  meta: &TableMeta,
  col: &ColumnMeta,
  mode: AddColumnMode,
  constraint_li: &[ValidatedColConstraint],
) -> PgResult<()> {
  if constraint_li.is_empty() || mode.needs_backfill() {
    return Ok(());
  }
  let mut synth_meta = meta.clone();
  synth_meta.column_li.push(col.clone());
  let store = TableStore::new(meta.clone(), handle_col(meta)).map_err(store_diag)?;
  let proj = store.full_projection();
  let row_li = scan_rows_with_ctx(env.engine, env.bridge, &store, &proj, env.budget).await?;
  let row_with_col_li = attach_col_datum(&row_li, col);
  let synth_store =
    TableStore::new(synth_meta.clone(), handle_col(&synth_meta)).map_err(store_diag)?;
  for item in constraint_li {
    match item {
      ValidatedColConstraint::Unique { name } => {
        if !row_with_col_li.is_empty() {
          let label = name.as_deref().unwrap_or(col.name.as_str());
          let mut idx = IndexMeta::new(IndexId::new(0), label, 0, vec![col.col_id]);
          idx.unique = true;
          validate_unique_index_row_li(&synth_meta, &synth_store, &idx, label, &row_with_col_li)?;
        }
      }
      ValidatedColConstraint::PrimaryKey { name } => {
        check_pk_rows(
          &synth_meta,
          &synth_store,
          col,
          name.as_deref(),
          &row_with_col_li,
        )?;
      }
      ValidatedColConstraint::Check { name, expr_sql } => {
        check_expr_rows(
          env.bridge,
          &synth_meta,
          col,
          name.as_deref(),
          expr_sql,
          &row_with_col_li,
        )?;
      }
      ValidatedColConstraint::References(spec) => {
        check_fk_rows(env, &synth_meta, col, spec, &row_with_col_li).await?;
      }
    }
  }
  Ok(())
}

/// Validates existing rows (including freshly backfilled values) and attaches
/// every inline constraint, unique index, and FK descriptor to `embed`.
pub(super) async fn materialize_col_constraints<B: KvStore + Clone + 'static>(
  env: AddColEnv<'_, '_, B>,
  embed: &mut EmbedTable,
  col: &ColumnMeta,
  constraint_li: &[ValidatedColConstraint],
  rollback: &mut AlterRollbackState,
) -> PgResult<()> {
  if constraint_li.is_empty() {
    return Ok(());
  }
  let store = TableStore::new(embed.meta.clone(), handle_col(&embed.meta)).map_err(store_diag)?;
  let proj = store.full_projection();
  let row_li = scan_rows_with_ctx(env.engine, env.bridge, &store, &proj, env.budget).await?;
  let row_with_col_li = attach_col_datum(&row_li, col);
  for item in constraint_li {
    match item {
      ValidatedColConstraint::Unique { name } => {
        let default_base = format!("{}_{}_key", embed.meta.name.as_str(), col.name.as_str());
        let con_name = resolve_constraint_name(
          env.engine,
          env.auth,
          &embed.meta,
          name.as_deref(),
          &default_base,
          true,
        )?;
        let mut temp_idx = IndexMeta::new(IndexId::new(0), &con_name, 0, vec![col.col_id]);
        temp_idx.unique = true;
        if !row_with_col_li.is_empty() {
          validate_unique_index_row_li(
            &embed.meta,
            &store,
            &temp_idx,
            &con_name,
            &row_with_col_li,
          )?;
        }
        let con_oid = env
          .engine
          .alloc_nonzero_oid(
            OrgId::new(env.auth.tenant_id.get()),
            DatabaseId::new(env.auth.db_id.get()),
            env.budget,
          )
          .await
          .map_err(store_diag)?;
        let (index_id, index_pg_oid) =
          alloc_parent_index_id(env.engine, env.auth, &embed.meta, env.budget).await?;
        let mut new_index = IndexMeta::new(index_id, &con_name, index_pg_oid, vec![col.col_id]);
        new_index.unique = true;
        new_index.state = IndexState::Public;
        if !row_with_col_li.is_empty() {
          backfill_inline_unique_index(env, &embed.meta, &store, &new_index, &row_with_col_li)
            .await?;
          rollback
            .created_index_li
            .push((embed.meta.table_id, new_index.index_id));
        }
        embed.meta.index_li.push(new_index);
        embed.meta.constraint_li.push(ConstraintMeta {
          name: LocalHipStr::from(con_name.as_str()),
          pg_oid: con_oid,
          kind: ConstraintKind::Unique,
          conenforced: true,
          conperiod: false,
          convalidated: true,
          col_li: vec![col.col_id],
          expr_raw: None,
        });
      }
      ValidatedColConstraint::PrimaryKey { name } => {
        check_pk_rows(&embed.meta, &store, col, name.as_deref(), &row_with_col_li)?;
        let con_name = resolve_constraint_name(
          env.engine,
          env.auth,
          &embed.meta,
          name.as_deref(),
          &format!("{}_pkey", embed.meta.name.as_str()),
          true,
        )?;
        let pk_oid = env
          .engine
          .alloc_nonzero_oid(
            OrgId::new(env.auth.tenant_id.get()),
            DatabaseId::new(env.auth.db_id.get()),
            env.budget,
          )
          .await
          .map_err(store_diag)?;
        let has_nn = embed
          .meta
          .constraint_li
          .iter()
          .any(|c| c.kind == ConstraintKind::NotNull && c.col_li == [col.col_id]);
        if !has_nn {
          let nn_name = resolve_constraint_name(
            env.engine,
            env.auth,
            &embed.meta,
            None,
            &format!(
              "{}_{}_not_null",
              embed.meta.name.as_str(),
              col.name.as_str()
            ),
            false,
          )?;
          let nn_oid = env
            .engine
            .alloc_nonzero_oid(
              OrgId::new(env.auth.tenant_id.get()),
              DatabaseId::new(env.auth.db_id.get()),
              env.budget,
            )
            .await
            .map_err(store_diag)?;
          embed.meta.constraint_li.push(ConstraintMeta::not_null(
            &nn_name,
            nn_oid,
            vec![col.col_id],
          ));
        }
        let pk_con = ConstraintMeta {
          name: LocalHipStr::from(con_name.as_str()),
          pg_oid: pk_oid,
          kind: ConstraintKind::PrimaryKey,
          conenforced: true,
          conperiod: false,
          convalidated: true,
          col_li: vec![col.col_id],
          expr_raw: None,
        };
        if !row_with_col_li.is_empty() {
          let old_meta = embed.meta.clone();
          embed.meta.constraint_li.push(pk_con.clone());
          let mut new_meta = embed.meta.clone();
          new_meta.column_li.iter_mut().for_each(|c| {
            if c.col_id == col.col_id {
              c.not_null = true;
              c.state = SchemaState::Public;
            }
          });
          rekey_for_new_pk(
            env,
            &old_meta,
            &store,
            &new_meta,
            col.col_id,
            &row_with_col_li,
          )
          .await?;
          rollback.rekeyed_li.push((old_meta, new_meta));
        } else {
          embed.meta.constraint_li.push(pk_con);
        }
      }
      ValidatedColConstraint::Check { name, expr_sql } => {
        check_expr_rows(
          env.bridge,
          &embed.meta,
          col,
          name.as_deref(),
          expr_sql,
          &row_with_col_li,
        )?;
        let default_base = format!("{}_{}_check", embed.meta.name.as_str(), col.name.as_str());
        let con_name = resolve_constraint_name(
          env.engine,
          env.auth,
          &embed.meta,
          name.as_deref(),
          &default_base,
          false,
        )?;
        let con_oid = env
          .engine
          .alloc_nonzero_oid(
            OrgId::new(env.auth.tenant_id.get()),
            DatabaseId::new(env.auth.db_id.get()),
            env.budget,
          )
          .await
          .map_err(store_diag)?;
        embed.meta.constraint_li.push(ConstraintMeta {
          name: LocalHipStr::from(con_name.as_str()),
          pg_oid: con_oid,
          kind: ConstraintKind::Check,
          conenforced: true,
          conperiod: false,
          convalidated: true,
          col_li: vec![col.col_id],
          expr_raw: Some(expr_sql.as_bytes().to_vec()),
        });
      }
      ValidatedColConstraint::References(spec) => {
        check_fk_rows(env, &embed.meta, col, spec, &row_with_col_li).await?;
        let default_base = format!("{}_{}_fkey", embed.meta.name.as_str(), col.name.as_str());
        let con_name = resolve_constraint_name(
          env.engine,
          env.auth,
          &embed.meta,
          spec.name.as_deref(),
          &default_base,
          false,
        )?;
        let con_oid = env
          .engine
          .alloc_nonzero_oid(
            OrgId::new(env.auth.tenant_id.get()),
            DatabaseId::new(env.auth.db_id.get()),
            env.budget,
          )
          .await
          .map_err(store_diag)?;
        let fk = ForeignKey {
          name: LocalHipStr::from(con_name.as_str()),
          col_li: vec![col.col_id],
          ref_table: LocalHipStr::from(spec.ref_meta.name.as_str()),
          ref_schema: spec.ref_schema.clone(),
          ref_col_name_li: spec.ref_col_name_li.clone(),
          on_update: spec.on_update,
          on_delete: spec.on_delete,
          match_type: spec.match_type,
        };
        let fk_meta = ForeignKeyMeta {
          name: LocalHipStr::from(con_name.as_str()),
          pg_oid: con_oid.get(),
          ref_schema_id: spec.ref_meta.schema_id,
          ref_table_id: spec.ref_meta.table_id,
          col_li: vec![col.col_id],
          ref_col_li: spec.ref_col_li.clone(),
          on_delete: spec.on_delete,
          on_update: spec.on_update,
          match_type: spec.match_type,
          deferrable: false,
          initially_deferred: false,
        };
        embed.meta.constraint_li.push(ConstraintMeta {
          name: LocalHipStr::from(con_name.as_str()),
          pg_oid: con_oid,
          kind: ConstraintKind::ForeignKey,
          conenforced: true,
          conperiod: false,
          convalidated: true,
          col_li: vec![col.col_id],
          expr_raw: None,
        });
        embed.meta.foreign_key_li.push(fk_meta);
        embed.fk_li.push(fk);
      }
    }
  }
  Ok(())
}

/// Ensures every row carries `col`'s materialized datum (stored or missing value).
fn attach_col_datum(row_li: &[ChildRowPair], col: &ColumnMeta) -> Vec<ChildRowPair> {
  row_li
    .iter()
    .map(|(key, val_li)| {
      let mut out = val_li.clone();
      if !out.iter().any(|(cid, _)| *cid == col.col_id) {
        let val = col.missing_val.clone().unwrap_or(OwnedDatum::Null);
        let pos = out.partition_point(|(cid, _)| cid.get() < col.col_id.get());
        out.insert(pos, (col.col_id, val));
      }
      (key.clone(), out)
    })
    .collect()
}

fn check_pk_rows(
  meta: &TableMeta,
  store: &TableStore,
  col: &ColumnMeta,
  explicit_name: Option<&str>,
  row_li: &[ChildRowPair],
) -> PgResult<()> {
  for (_, val_li) in row_li {
    let is_null = val_li
      .iter()
      .find(|(cid, _)| *cid == col.col_id)
      .is_none_or(|(_, val)| val.is_null());
    if is_null {
      return Err(Box::new(
        PgDiag::new(
          SQLSTATE_NOT_NULL_VIOLATION,
          format!(
            "column \"{}\" of relation \"{}\" contains null values",
            col.name.as_str(),
            meta.name.as_str()
          ),
        )
        .with_table(meta.name.as_str())
        .with_column(col.name.as_str()),
      ));
    }
  }
  if !row_li.is_empty() {
    let label = explicit_name.unwrap_or("pkey");
    let mut synth = IndexMeta::new(IndexId::new(0), label, 0, vec![col.col_id]);
    synth.unique = true;
    validate_unique_index_row_li(meta, store, &synth, label, row_li)?;
  }
  Ok(())
}

fn check_expr_rows<B: KvStore + Clone + 'static>(
  bridge: Option<&BridgeCtx<'_, B>>,
  meta: &TableMeta,
  col: &ColumnMeta,
  explicit_name: Option<&str>,
  expr_sql: &str,
  row_li: &[ChildRowPair],
) -> PgResult<()> {
  let bridge_ctx = bridge
    .ok_or_else(|| internal("CHECK constraint validation requires a live execution context"))?;
  let pl_host = bridge_ctx
    .routine_host()
    .ok_or_else(|| internal("routine host unavailable for CHECK constraint validation"))?;
  let con_name = explicit_name.unwrap_or(col.name.as_str());
  // Validate expression binding even on empty tables.
  let empty_img = RowImage::new(
    meta
      .column_li
      .iter()
      .map(|c| {
        if c.col_id == col.col_id {
          col.missing_val.clone().unwrap_or(OwnedDatum::Null)
        } else {
          OwnedDatum::Null
        }
      })
      .collect(),
  );
  let _ = pl_host
    .eval_row_expr(meta, expr_sql, None, Some(&empty_img))
    .map_err(pl_diag_err)?;
  for (_, val_li) in row_li {
    let img = RowImage::new(
      meta
        .column_li
        .iter()
        .map(|c| {
          val_li
            .iter()
            .find(|(cid, _)| *cid == c.col_id)
            .map(|(_, val)| val.clone())
            .or_else(|| (!c.dropped).then(|| c.missing_val.clone()).flatten())
            .unwrap_or(OwnedDatum::Null)
        })
        .collect(),
    );
    let datum = pl_host
      .eval_row_expr(meta, expr_sql, None, Some(&img))
      .map_err(pl_diag_err)?;
    if matches!(datum, OwnedDatum::Bool(false)) {
      return Err(Box::new(
        PgDiag::new(
          SQLSTATE_CHECK_VIOLATION,
          format!(
            "check constraint \"{con_name}\" of relation \"{}\" is violated by some row",
            meta.name.as_str()
          ),
        )
        .with_table(meta.name.as_str())
        .with_constraint(con_name),
      ));
    }
  }
  Ok(())
}

async fn check_fk_rows<B: KvStore + Clone + 'static>(
  env: AddColEnv<'_, '_, B>,
  meta: &TableMeta,
  col: &ColumnMeta,
  spec: &ValidatedRefSpec,
  row_li: &[ChildRowPair],
) -> PgResult<()> {
  if row_li.is_empty() {
    return Ok(());
  }
  let fk = ForeignKey {
    name: LocalHipStr::from(spec.name.as_deref().unwrap_or(col.name.as_str())),
    col_li: vec![col.col_id],
    ref_table: LocalHipStr::from(spec.ref_meta.name.as_str()),
    ref_schema: spec.ref_schema.clone(),
    ref_col_name_li: spec.ref_col_name_li.clone(),
    on_update: spec.on_update,
    on_delete: spec.on_delete,
    match_type: spec.match_type,
  };
  let mut txn = env
    .engine
    .begin_aux_txn(env.budget)
    .await
    .map_err(engine_diag)?;
  let values_only: Vec<Vec<(ColId, OwnedDatum)>> =
    row_li.iter().map(|(_, vals)| vals.clone()).collect();
  let res = validate_fk_existing_row_li(
    FkExistingRowReq {
      engine: env.engine,
      auth: env.auth,
      child_meta: meta,
      fk: &fk,
      ref_meta: &spec.ref_meta,
      ref_col_li: &spec.ref_col_li,
      row_li: &values_only,
    },
    &mut txn,
  )
  .await
  .map_err(|diag| {
    let mut out = diag;
    if out.sqlstate.is_empty() {
      out.sqlstate = SQLSTATE_FOREIGN_KEY_VIOLATION;
    }
    out
  });
  let _ = txn.rollback().await;
  res
}

async fn backfill_inline_unique_index<B: KvStore + Clone + 'static>(
  env: AddColEnv<'_, '_, B>,
  meta: &TableMeta,
  store: &TableStore,
  index: &IndexMeta,
  row_li: &[ChildRowPair],
) -> PgResult<()> {
  let spec = compile_index_spec(meta, index)?;
  let cfg = SqlTxnCfg::new()
    .with_budget(env.budget)
    .with_owner(Some(env.auth.principal_id.get()));
  let mut txn = SqlTxn::begin(env.engine.backend.clone(), cfg)
    .await
    .map_err(store_diag)?;
  env
    .engine
    .attach_txid_allocator(&mut txn, meta.org_id, meta.db_id);
  for (raw_key, val_li) in row_li {
    let handle = store.decode_row_handle(raw_key).map_err(store_diag)?;
    let idx_row = index_row_from_val_li(val_li);
    if let Some(entry) = spec
      .entry(&idx_row, &handle)
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?
    {
      txn.put(&entry.key, &entry.value).map_err(store_diag)?;
    }
  }
  let outcome = txn.commit().await.map_err(store_diag)?;
  env
    .engine
    .record_txn_usage(&outcome.usage, env.auth, outcome.commit_ts);
  Ok(())
}

async fn rekey_for_new_pk<B: KvStore + Clone + 'static>(
  env: AddColEnv<'_, '_, B>,
  old_meta: &TableMeta,
  old_store: &TableStore,
  new_meta: &TableMeta,
  pk_col_id: ColId,
  row_li: &[ChildRowPair],
) -> PgResult<()> {
  let new_store = TableStore::new(new_meta.clone(), handle_col(new_meta)).map_err(store_diag)?;
  let sec_spec_li = collect_btree_sec_specs(old_meta, new_meta)?;
  let cfg = SqlTxnCfg::new()
    .with_budget(env.budget)
    .with_owner(Some(env.auth.principal_id.get()));
  let mut txn = SqlTxn::begin(env.engine.backend.clone(), cfg)
    .await
    .map_err(store_diag)?;
  env
    .engine
    .attach_txid_allocator(&mut txn, new_meta.org_id, new_meta.db_id);
  let _ = apply_rekey_in_txn(
    env.engine,
    env.auth,
    env.budget,
    ApplyRekeyReq {
      old_store,
      new_meta,
      new_store: &new_store,
      pk_col_li: &[pk_col_id],
      row_li,
      sec_spec_li: &sec_spec_li,
    },
    &mut txn,
  )
  .await?;
  let outcome = txn.commit().await.map_err(store_diag)?;
  env
    .engine
    .record_txn_usage(&outcome.usage, env.auth, outcome.commit_ts);
  Ok(())
}
