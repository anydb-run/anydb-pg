//! Locked statement execution for DDL, view DML and planned statements.

use core::cell::Cell;

use anydb_base::DatabaseId;
use anydb_pg_err::SQLSTATE_DUPLICATE_TABLE;

use super::{
  ctas::{ctas_info, fill_ctas_rows, merge_ctas_cleanup_error},
  *,
};
use crate::{engine::OrgId, pl_host::RoutineTrampoline, sql::dml_host::ViewDmlReq};

impl<B: KvStore + Clone + 'static> EmbedSqlSession<B> {
  /// Runs one statement whose implicit table locks are already acquired.
  /// Early returns and `?` both unwind to the caller's single autocommit lock
  /// release path.
  pub(super) async fn exec_locked_statement(
    &mut self,
    stmt: Option<(&Parsed<'_>, StmtId)>,
    req: DispatchReq<'_>,
  ) -> PgResult<()> {
    let DispatchReq {
      sql: text,
      budget,
      abort,
      max_row,
      param_li,
      result_fmt_li,
    } = req;
    if let Some((parsed, stmt_id)) = stmt {
      if is_ddl_stmt(parsed.stmt(stmt_id)) {
        let catalog = pinned(|| self.catalog_snapshot(budget)).await?;
        let ctas = ctas_info(parsed, stmt_id, text);
        let mut ctas_row_cnt = None;
        let explicit = self.txn.state == TransactionStatus::InTransaction;
        if self.txn.shared.is_none() {
          self.txn.shared = Some(Rc::new(Mutex::new(
            pinned(|| self.begin_txn_with(budget, self.default_isolation_level())).await?,
          )));
        }
        self.ensure_plugin_txn();
        let ddl_guc_update_li = Rc::new(RefCell::new(Vec::new()));
        let prev_overlay_len = self.txn.index_overlay.borrow().len();
        let ddl_outcome = {
          let txn_rc = self.txn.shared.clone();
          let cleanup_txn = txn_rc.clone();
          let mut overlay_empty = true;
          let mut txn_start_ts = 0_u64;
          if let Some(rc) = txn_rc.as_ref() {
            let guard = rc.lock().await;
            overlay_empty = guard.overlay().is_none_or(|overlay| overlay.is_empty());
            txn_start_ts = guard.stmt_read_ts();
          }
          let ddl_effect = Rc::new(RefCell::new(EvalEffect::default()));
          ddl_effect
            .borrow_mut()
            .set_time_zone_name(&self.effective_time_zone());
          let mut bridge_owned = txn_rc.as_ref().map(|rc| BridgeCtx {
            engine: self.engine.as_ref(),
            engine_rc: Rc::clone(&self.engine),
            auth: &self.identity.auth,
            auth_clone: self.identity.auth.clone(),
            login_role_name: self.identity.login_auth.principal_name.as_ref(),
            bypass_rls: self.identity.bypass_rls,
            txn: Rc::clone(rc),
            static_rel_txn: Some(Rc::clone(&self.txn.static_rel_txn)),
            overlay_empty,
            explicit_txn: explicit,
            txn_start_ts,
            stmt_now_micro: self.env.stmt_now_micro,
            gin_pending: Rc::clone(&self.txn.gin_pending),
            hnsw_pending: Rc::clone(&self.txn.hnsw_pending),
            fk_ref_cache: Rc::clone(&self.txn.fk_ref_cache),
            sequence: Rc::clone(&self.sequence),
            gin_pushdown_ok: false,
            catalog: Some(Rc::clone(&catalog)),
            transition_table_map: None,
            after_trigger: Rc::clone(&self.txn.after_trigger),
            guc: &self.guc.map,
            guc_update_li: Rc::clone(&ddl_guc_update_li),
            budget,
            lock_timeout_ms: self.effective_timeout().lock_ms,
            abort,
            backend_pid: self.backend_pid(),
            usage_snapshot: OnceCell::new(),
            effect: ddl_effect,
            stale_schema: Cell::new(false),
            listening_channel_li: self.engine.tier2.listening_channel_li(
              self.env.tier2_id,
              OrgId::new(self.identity.auth.tenant_id.get()),
              DatabaseId::new(self.identity.auth.db_id.get()),
            ),
            tier2_id: self.env.tier2_id,
            trampoline: RoutineTrampoline::default(),
          });
          let ddl_result = pinned(|| {
            try_exec_ddl(
              ddl::PluginDdl {
                engine: &self.engine,
                auth: &self.identity.auth,
                txn: self.txn.plugin_txn.as_ref(),
                budget,
              },
              txn_rc,
              catalog.as_ref(),
              (bridge_owned.as_ref(), Some(&self.txn.index_overlay)),
              text,
              explicit,
            )
          })
          .await;
          match ddl_result {
            Err(diag)
              if ctas.as_ref().is_some_and(|ctas| ctas.if_not_exists)
                && diag.sqlstate == SQLSTATE_DUPLICATE_TABLE =>
            {
              // `IF NOT EXISTS` resolves the existing relation inside the
              // atomic create path; the catalog duplicate signal means this
              // statement must skip both creation and row filling.
              ctas_row_cnt = Some(0);
              Ok(Some(String::from("CREATE TABLE")))
            }
            Ok(Some(tag)) => {
              if let Some(ctas) = ctas.as_ref() {
                if ctas.with_data {
                  let time_zone = self.effective_time_zone();
                  let fill = pinned(|| {
                    fill_ctas_rows(
                      self.engine.as_ref(),
                      &self.identity.auth,
                      &self.guc.map,
                      &time_zone,
                      &mut bridge_owned,
                      ctas,
                    )
                  })
                  .await;
                  match fill {
                    Ok(row_cnt) => {
                      ctas_row_cnt = Some(row_cnt);
                      Ok(Some(tag))
                    }
                    Err(diag) => {
                      let cleanup = match cleanup_txn {
                        Some(rc) => {
                          let drop_sql = format!("DROP TABLE IF EXISTS {}", ctas.target_sql);
                          let plugin = ddl::PluginDdl {
                            engine: &self.engine,
                            auth: &self.identity.auth,
                            txn: self.txn.plugin_txn.as_ref(),
                            budget,
                          };
                          pinned(|| {
                            try_exec_ddl(
                              plugin,
                              Some(rc),
                              catalog.as_ref(),
                              (bridge_owned.as_ref(), Some(&self.txn.index_overlay)),
                              &drop_sql,
                              explicit,
                            )
                          })
                          .await
                        }
                        None => Err(internal("CTAS cleanup transaction is missing")),
                      };
                      match cleanup {
                        Ok(Some(_)) => Err(diag),
                        Ok(None) => Err(merge_ctas_cleanup_error(
                          diag,
                          internal("CTAS cleanup DROP TABLE was not handled"),
                        )),
                        Err(cleanup) => Err(merge_ctas_cleanup_error(diag, cleanup)),
                      }
                    }
                  }
                } else {
                  ctas_row_cnt = Some(0);
                  Ok(Some(tag))
                }
              } else {
                Ok(Some(tag))
              }
            }
            other => other,
          }
        };
        match ddl_outcome {
          Ok(Some(mut tag)) => {
            if let Some(row_cnt) = ctas_row_cnt {
              tag = format!("SELECT {row_cnt}");
            }
            self.txn.fk_ref_cache.borrow_mut().clear();
            if !explicit && !self.txn.defer_autocommit {
              if let Some(txn_rc) = self.txn.shared.take()
                && let Err(err) = pinned(|| self.commit_txn(txn_rc, budget)).await
              {
                self.gin_discard();
                self.clear_pending_routine();
                let _ = pinned(|| self.abort_statement()).await;
                return Err(err);
              }
              self.commit_plugin_txn();
              self.release_xact_advisory().await;
            }
            let guc_write_li = take(&mut *ddl_guc_update_li.borrow_mut());
            self.apply_guc_write_li(guc_write_li, budget).await?;
            let staged_index_only =
              explicit && self.txn.index_overlay.borrow().len() > prev_overlay_len;
            if staged_index_only {
              // Staged index DDL remains private to this session until `COMMIT`,
              // so neither the shared catalog epoch nor the shared plan cache advances.
              self.plan.cached_catalog = None;
              self.output.out_tag = tag;
              return Ok(());
            }
            // Publish the new epoch only after the storage commit succeeded.
            self.engine.bump_catalog_epoch(
              OrgId::new(self.identity.auth.tenant_id.get()),
              DatabaseId::new(self.identity.auth.db_id.get()),
              None,
            );
            self.plan.cached_catalog = None;
            let org_id = OrgId::new(self.identity.auth.tenant_id.get());
            let db_id = DatabaseId::new(self.identity.auth.db_id.get());
            let temp_owner = u32::try_from(self.advisory_session()).unwrap_or(0);
            self.plan.has_temp_table = temp_owner != 0
              && self
                .engine
                .catalog
                .dir
                .borrow()
                .table_li(org_id, db_id)
                .any(|(_, table)| table.temp_owner == Some(temp_owner));
            let temp_owner_valid = (temp_owner != 0).then_some(temp_owner);
            let (layout_changed, version_changed) = {
              let dir = self.engine.catalog.dir.borrow();
              let layout_changed = super::super::plan_cache::table_layout_changed(
                catalog.table_li.iter().map(|table| {
                  (
                    table.meta.table_id,
                    table.meta.schema_id,
                    table.meta.name.as_str(),
                  )
                }),
                dir
                  .table_li(org_id, db_id)
                  .filter(|(_, table)| {
                    table
                      .temp_owner
                      .is_none_or(|owner| Some(owner) == temp_owner_valid)
                  })
                  .map(|(_, table)| {
                    (
                      table.meta.table_id,
                      table.meta.schema_id,
                      table.meta.name.as_str(),
                    )
                  }),
              );
              let version_changed = dir
                .table_li(org_id, db_id)
                .filter(|(_, table)| {
                  table
                    .temp_owner
                    .is_none_or(|owner| Some(owner) == temp_owner_valid)
                })
                .any(|(_, table)| {
                  catalog
                    .table_by_id(table.meta.table_id)
                    .is_some_and(|old| old.meta.table_version != table.meta.table_version)
                });
              (layout_changed, version_changed)
            };
            if layout_changed {
              self.engine.invalidate_db_plan_cache(org_id, db_id);
            } else if version_changed {
              self.engine.prune_plan_cache(org_id, db_id);
            } else {
              // Metadata-only DDL (policy, trigger, view, grant) leaves table
              // versions untouched, so a scoped generation bump drops stale
              // bound plans without disturbing other databases or tenants.
              self.engine.invalidate_db_plan_cache(org_id, db_id);
            }
            self.output.out_tag = tag;
            return Ok(());
          }
          Ok(None) => {}
          Err(diag) => {
            let _ = pinned(|| self.abort_statement()).await;
            return Err(diag);
          }
        }
      }

      if matches!(
        parsed.stmt(stmt_id),
        Stmt::Insert(_) | Stmt::Update(_) | Stmt::Delete(_)
      ) && pinned(|| {
        self.try_exec_view_dml(ViewDmlReq {
          parsed,
          stmt_id,
          sql: text,
          budget,
          abort,
          result_fmt_li,
        })
      })
      .await?
      {
        return Ok(());
      }
    }
    let this = &mut *self;
    let outcome = pinned(move || {
      this.exec_planned(DispatchReq {
        sql: text,
        budget,
        abort,
        max_row,
        param_li,
        result_fmt_li,
      })
    })
    .await;
    if outcome.is_err() && self.txn.state == TransactionStatus::InTransaction {
      let _ = pinned(|| self.abort_statement()).await;
    }
    outcome
  }
}
