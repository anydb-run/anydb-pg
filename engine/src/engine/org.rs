//! Org, role, database and usage administration.

use anydb_admin_core::{AdminIdentity, Error as AdminError, GroupAdminSpi, TiKvAdminPlane};
use anydb_org::{DEFAULT_ORG, seed_org_id};
use anydb_runtime::Error as RuntimeError;

use super::*;
use crate::{repl::EmbedReplSlotView, sql::pinned, tier2::view_trigger_rel_id};

impl<B: KvClient> EngineCtx<B> {
  /// Opens the static `<prefix>_sys` control plane shared across engines.
  ///
  /// The platform organization is the bootstrapped default org, matching the
  /// ledger and bootstrap paths. PostgreSQL is the only data-plane engine this
  /// crate owns, so its backend is registered for usage gap recovery.
  #[must_use]
  pub fn admin_plane(&self) -> TiKvAdminPlane<B> {
    TiKvAdminPlane::new(
      self.store.sys_backend.clone(),
      seed_org_id(DEFAULT_ORG),
      DEFAULT_ORG,
    )
    .with_engine(EngineKind::Pg, self.backend.clone())
  }

  /// Idempotently seeds the built-in default CPU groups in `<prefix>_sys`.
  ///
  /// Existing operator-tuned limits are preserved. A retryable storage conflict
  /// stays wrapped in `Error::Kv` so concurrent core boots can retry cleanly.
  ///
  /// # Errors
  ///
  /// Returns the control-plane storage or validation failure.
  pub async fn init_default_cpu_groups(&self) -> Result<()> {
    let identity = AdminIdentity {
      org_id: seed_org_id(DEFAULT_ORG),
      org_name: DEFAULT_ORG.to_owned(),
      role_id: RoleId::new(1),
      role_name: String::from("system"),
      user_id: None,
      scope: RoleScope::ClusterSuperuser,
      platform: true,
    };
    self
      .admin_plane()
      .init_default_groups(&identity, TimeoutBudget::empty())
      .await
      .map_err(|err| match err {
        AdminError::Kv(err) => err.into(),
        other => RuntimeError::Runtime(Box::new(other.to_string())),
      })
  }

  /// Whether `login` is frozen inside `org_id`.
  ///
  /// Warm lookups hit the per-core `org_cache` fenced by the admin plane's
  /// local generation, performing zero TiKV reads and zero PD TSOs.
  ///
  /// # Errors
  ///
  /// Returns the control-plane storage failure of the freeze marker read.
  pub(crate) async fn is_account_frozen(
    &self,
    org_id: OrgId,
    login: &str,
    budget: TimeoutBudget,
  ) -> Result<bool> {
    let observed_gen = TiKvAdminPlane::<B>::frozen_gen();
    if let Some(frozen) = self
      .inval
      .org_cache
      .borrow()
      .get_frozen(org_id, login, observed_gen)
    {
      return Ok(frozen);
    }
    let frozen = self
      .admin_plane()
      .is_account_frozen(org_id, login, budget)
      .await
      .map_err(|err| match err {
        anydb_admin_core::Error::Kv(err) => err.into(),
        other => anydb_runtime::Error::Runtime(Box::new(other.to_string())),
      })?;
    let cur_gen = TiKvAdminPlane::<B>::frozen_gen();
    let cache = self.inval.org_cache.borrow();
    if !cache.insert_frozen_if_fresh(org_id, login, frozen, observed_gen, cur_gen)
      && let Some(fresh) = cache.get_frozen(org_id, login, cur_gen)
    {
      return Ok(fresh);
    }
    Ok(frozen)
  }

  /// Updates the cached frozen-account state from the ordered CDC stream.
  #[inline]
  pub(crate) fn set_account_frozen_cached(&self, org_id: OrgId, login: &str, frozen: bool) {
    let cur_gen = TiKvAdminPlane::<B>::frozen_gen();
    self
      .inval
      .org_cache
      .borrow()
      .set_frozen(org_id, login, frozen, cur_gen);
  }
  /// Records a compacted billing usage slice into the per-core committed map.
  pub fn record_usage_compaction(&self, mut slice: UsageSlice) {
    if slice.is_zero() {
      return;
    }
    // This mirror spans every login in the database.
    slice.user_id = 0;
    slice.role_id = 0;
    let mut map = self.runtime.usage_committed.borrow_mut();
    map
      .entry((slice.org_id, slice.db_id))
      .and_modify(|prev| prev.merge(slice))
      .or_insert(slice);
  }

  /// Returns the committed billing slice observed for `(org_id, db_id)`.
  pub fn committed_usage(&self, org_id: OrgId, db_id: DatabaseId) -> UsageSlice {
    self
      .runtime
      .usage_committed
      .borrow()
      .get(&(org_id.get(), db_id.get()))
      .copied()
      .unwrap_or_default()
  }

  /// Opens a read-only view of the logical replication slots of one database.
  ///
  /// Slot inspection only reads catalog rows, so it never depends on this
  /// core's GC source; a polling stream uses [`Self::repl_backend_with`] and
  /// selects its feed body and GC source explicitly.
  #[must_use]
  pub fn repl_backend(&self, org_id: u64, db_id: u64) -> EmbedReplSlotView<B> {
    EmbedReplSlotView::new(self.backend.clone(), org_id, db_id)
  }

  /// Materializes a binder catalog snapshot for `(org_id, db_id)`.
  pub(crate) fn build_catalog_snapshot(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    db: DatabaseMeta,
    owner_role_id: RoleId,
    temp_owner: Option<u32>,
  ) -> EmbedCatalog {
    let dir = self.catalog.dir.borrow();
    // `pg_database` must name every database of the org, not only the
    // connected one, so the binder snapshot carries the sibling metadata.
    let mut db_li: Vec<DatabaseMeta> = dir
      .database_li(org_id)
      .map(|(name, id)| {
        if id == db_id {
          db.clone()
        } else if let Some(cached) = dir.database_meta(org_id, id) {
          cached.clone()
        } else {
          DatabaseMeta {
            pg_oid: seed_oid(name.as_str()),
            db_id: id,
            owner_role_id,
            name: name.clone(),
            datlocale: LocalHipStr::from("C"),
            datlocprovider: 'c',
            encoding: 6,
            collate: LocalHipStr::from("C"),
            ctype: LocalHipStr::from("C"),
            timeout_ceiling: TimeoutCeiling::default(),
            max_conn: 0,
            is_template: false,
            allow_connections: true,
          }
        }
      })
      .collect();
    if !db_li.iter().any(|item| item.db_id == db_id) {
      db_li.push(db.clone());
    }
    let mut schema_li: Vec<SchemaMeta> = dir.schema_li(org_id, db_id).cloned().collect();
    if schema_li.is_empty() {
      schema_li.push(SchemaMeta {
        schema_id: DEFAULT_SCHEMA_ID,
        db_id,
        name: LocalHipStr::from("public"),
        owner_role_id,
      });
    }
    let enum_li: Vec<EnumTypeMeta> = dir.enum_li(org_id, db_id).cloned().collect();
    let table_li: Vec<TableSnapshot> = dir
      .table_li(org_id, db_id)
      .filter(|(_, table)| {
        table
          .temp_owner
          .is_none_or(|owner| Some(owner) == temp_owner)
      })
      .map(|(_, table)| TableSnapshot {
        meta: table.meta.clone(),
        policy_li: table.policy_li.clone(),
        fk_li: table.fk_li.clone(),
        auto_id_col_li: table.identity_col.into_iter().collect(),
      })
      .collect();
    // A temporary namespace has no persisted schema row, so the snapshot
    // synthesizes exactly the caller's `pg_temp_<pid>` entry. Other sessions'
    // temporary schemas are never visible.
    if let Some(pid) = temp_owner
      && table_li
        .iter()
        .any(|table| table.meta.schema_id == temp_schema_id(pid))
      && !schema_li
        .iter()
        .any(|schema| schema.schema_id == temp_schema_id(pid))
    {
      schema_li.push(SchemaMeta {
        schema_id: temp_schema_id(pid),
        db_id,
        name: LocalHipStr::from(temp_schema_name(pid)),
        owner_role_id,
      });
    }
    let view_li: Vec<ViewMeta> = dir
      .view_li(org_id, db_id)
      .map(|entry| entry.meta.clone())
      .collect();
    let sequence_li = dir
      .sequence_li(org_id, db_id)
      .map(|entry| entry.meta.clone())
      .collect();
    let schema_for_id = |schema_id: SchemaId| -> String {
      schema_li
        .iter()
        .find(|schema| schema.schema_id == schema_id)
        .map_or_else(|| String::from("public"), |schema| schema.name.to_string())
    };
    let publication_li = dir
      .publication_li(org_id, db_id)
      .map(|entry| PublicationMeta {
        oid: if entry.pg_oid != 0 {
          entry.pg_oid
        } else {
          seed_oid(&format!("publication.{}", entry.name))
        },
        name: entry.name.clone(),
        owner_oid: owner_role_id.get() as u32,
        all_tables: entry.all_table,
        table_li: entry
          .table_name_li
          .iter()
          .map(|raw| {
            // A publication keeps the qualifier the caller wrote, so
            // `schema.table` must be split before catalog rows are emitted.
            let (schema, name) = match raw.rsplit_once('.') {
              Some((schema, name)) => (schema.to_owned(), name.to_owned()),
              None => {
                let schema = dir.table(org_id, db_id, raw).map_or_else(
                  || String::from("public"),
                  |table| schema_for_id(table.meta.schema_id),
                );
                (schema, raw.clone())
              }
            };
            PublicationTableMeta {
              schema,
              name,
              attnames: None,
              rowfilter: None,
            }
          })
          .collect(),
      })
      .collect();
    let subscription_li = dir
      .subscription_li(org_id, db_id)
      .map(|entry| SubscriptionMeta {
        oid: if entry.pg_oid != 0 {
          entry.pg_oid
        } else {
          seed_oid(&format!("subscription.{}", entry.name))
        },
        name: entry.name.clone(),
        owner_oid: owner_role_id.get() as u32,
        enabled: entry.enabled,
        slot_name: (!entry.slot_name.is_empty()).then(|| entry.slot_name.clone()),
        conninfo: entry.conninfo.clone(),
        pub_li: entry.pub_li.clone(),
        binary: entry.binary,
        active: entry.enabled && !entry.conninfo.trim().is_empty(),
        worker_pid: 0,
        received_lsn: 0,
        latest_end_lsn: 0,
      })
      .collect();
    let table_by_id: HashMap<u64, &TableSnapshot> = table_li
      .iter()
      .map(|table| (table.meta.table_id.get(), table))
      .collect();
    let view_by_id: HashMap<u64, &ViewMeta> = view_li
      .iter()
      .map(|view| (view_trigger_rel_id(org_id, db_id, view.view_id), view))
      .collect();
    let trigger_li = self
      .tier2
      .trigger_snapshot_li()
      .into_iter()
      .filter_map(|(rel_id, trigger)| {
        let (table_oid, schema_id, rel_name, table_opt) =
          if let Some(table) = table_by_id.get(&rel_id) {
            (
              table.meta.pg_oid,
              table.meta.schema_id,
              table.meta.name.to_string(),
              Some(*table),
            )
          } else {
            let view = view_by_id.get(&rel_id)?;
            (view.view_id, view.schema_id, view.name.to_string(), None)
          };
        let oid = u32::try_from(trigger.oid)
          .ok()
          .filter(|&id| id != 0)
          .unwrap_or_else(|| seed_oid(&format!("trigger.{}.{}", table_oid, trigger.name.as_str())));
        let update_col_li: Vec<i16> = trigger
          .update_col_li
          .iter()
          .filter_map(|col_id| i16::try_from(col_id.get()).ok())
          .collect();
        let update_col_name_li: Vec<String> = if let Some(table) = table_opt {
          trigger
            .update_col_li
            .iter()
            .filter_map(|col_id| {
              table
                .meta
                .column(*col_id)
                .filter(|col| !col.dropped)
                .map(|col| col.name.to_string())
            })
            .collect()
        } else {
          Vec::new()
        };
        let (constr_rel_oid, constr_rel_schema, constr_rel_table) = trigger
          .constr_rel_id
          .and_then(|ref_id| table_by_id.get(&ref_id.get()))
          .map_or((0, None, None), |ref_table| {
            (
              ref_table.meta.pg_oid,
              Some(schema_for_id(ref_table.meta.schema_id)),
              Some(ref_table.meta.name.to_string()),
            )
          });
        Some(TriggerMeta {
          oid,
          table_oid,
          // Match the `pg_proc` OID the routine catalog derives so
          // `pg_trigger.tgfoid` joins to the trigger function. Trigger
          // functions take no arguments and default to the `public` schema.
          function_oid: {
            let lower = trigger.function.as_str().to_ascii_lowercase();
            let sig = if lower.contains('.') {
              lower
            } else {
              format!("public.{lower}")
            };
            seed_oid(&format!("routine.pl.{sig}()"))
          },
          name: trigger.name.to_string(),
          schema: schema_for_id(schema_id),
          table: rel_name,
          timing: match trigger.timing {
            Timing::Before => 'B',
            Timing::InsteadOf => 'I',
            Timing::After => 'A',
          },
          for_each_row: trigger.level == Level::Row,
          event_li: [
            (Event::Insert, 'I'),
            (Event::Update, 'U'),
            (Event::Delete, 'D'),
            (Event::Truncate, 'T'),
          ]
          .into_iter()
          .filter_map(|(event, code)| trigger.event_set.has(event).then_some(code))
          .collect(),
          update_col_li,
          update_col_name_li,
          when_expr: trigger.when_expr.as_ref().map(ToString::to_string),
          function: trigger.function.to_string(),
          arg_li: trigger.arg_li.iter().map(ToString::to_string).collect(),
          enabled: trigger.enable.as_char(),
          old_table: trigger.transition.old.as_ref().map(ToString::to_string),
          new_table: trigger.transition.new.as_ref().map(ToString::to_string),
          is_constraint: trigger.is_constraint,
          constraint_oid: if trigger.is_constraint { oid } else { 0 },
          constr_rel_oid,
          constr_rel_schema,
          constr_rel_table,
          deferrable: trigger.deferrable,
          initially_deferred: trigger.initially_deferred,
        })
      })
      .collect();
    EmbedCatalog {
      db_li,
      schema_li,
      table_li,
      view_li,
      sequence_li,
      enum_li,
      role_li: Vec::new(),
      role_member_li: Vec::new(),
      trigger_li,
      publication_li,
      subscription_li,
      replication_slot_li: Vec::new(),
      plugin_reg: Some(Rc::clone(&self.plugin.reg)),
      sql_func_li: self.tier2.sql_function_li(org_id, db_id),
    }
  }

  /// Worker-local group cache. Only the trusted login service updates bindings.
  pub fn cpu_policy(&self) -> &GroupPolicy {
    &self.runtime.cpu_policy
  }

  /// Installs the worker usage sink bound to the Infra collector ring.
  pub fn set_usage_sink(&self, sink: UsageSink) {
    *self.runtime.usage_sink.borrow_mut() = Some(sink);
  }

  /// Builds the TiKV-backed usage store of this core.
  ///
  /// Use the PostgreSQL slot for engine rows and their writer fence. A
  /// single-keyspace deployment may bind both clients to the same slot.
  /// # Errors
  ///
  /// Returns a configuration failure when no KV backend is reachable.
  pub fn usage_store(&self) -> Result<TiKvUsageStore<B>> {
    Ok(TiKvUsageStore::new(self.sys_kv_backend()).with_engine(EngineKind::Pg, self.kv_backend()))
  }

  /// Installs the invalidation producer forwarding local DDL updates to the Infra core.
  pub fn set_invalidation_tx(&self, tx: MAsyncTx<mpmc::Ring<CatalogInvalidation>>) {
    *self.inval.inv_tx.borrow_mut() = Some(tx);
  }

  /// Registers one per-core org plane for local snapshot invalidation.
  pub(crate) fn register_org_plane(&self, plane: &Rc<EmbedOrgPlane<B>>) {
    let mut plane_li = self.inval.org_plane_li.borrow_mut();
    plane_li.retain(|weak| weak.strong_count() > 0);
    plane_li.push(Rc::downgrade(plane));
  }

  /// Builds the TiKV-backed org control-plane store of this core.
  /// # Errors
  ///
  /// Returns a configuration failure when no KV backend is reachable.
  pub fn org_store(&self) -> Result<TiKvOrgStore<B>> {
    Ok(TiKvOrgStore::new(self.store.sys_backend.clone()))
  }

  /// Forwards one org control-plane change to every sibling worker core.
  ///
  /// The issuing core already refreshed its own snapshot; the Infra core fans
  /// the targeted invalidation out so a second SQL core never serves the old
  /// role, membership or database list.
  fn forward_org_invalidation(&self, org_id: OrgId) {
    self.forward_invalidation(CatalogInvalidation::org(org_id.get()));
  }

  /// Applies one invalidation to every live org plane of this core.
  pub(crate) fn invalidate_org_plane_li(&self, msg: OrgInvalidation) {
    let mut plane_li = self.inval.org_plane_li.borrow_mut();
    plane_li.retain(|weak| match weak.upgrade() {
      Some(plane) => {
        plane.apply_invalidation(msg);
        true
      }
      None => false,
    });
  }

  /// Replaces one org primary row and its name index.
  ///
  /// The write is incremental: child allocations, roles, ACLs and bindings are
  /// never rewritten, so an org policy change cannot erase dynamic ACL state.
  ///
  /// # Errors
  ///
  /// Returns the `<prefix>_sys` write failure.
  pub async fn update_org(&self, meta: &OrgMeta) -> Result<()> {
    let store = self.org_store()?;
    let commit_ts = store.upsert_org(meta, TimeoutBudget::empty()).await?;
    self.ensure_pg_allocation(meta.org_id).await?;
    self
      .catalog
      .dir
      .borrow_mut()
      .insert_org(meta.name.as_str(), meta.org_id);
    self.invalidate_sys_org_cache(meta.org_id);
    self.invalidate_org_plane_li(OrgInvalidation::org(meta.org_id, commit_ts));
    self.forward_org_invalidation(meta.org_id);
    Ok(())
  }

  /// Creates one role row and its name index without touching org children.
  ///
  /// # Errors
  ///
  /// Returns the `<prefix>_sys` write failure.
  pub async fn register_role(&self, meta: &OrgRole) -> Result<()> {
    let store = self.org_store()?;
    let commit_ts = store.create_role(meta, TimeoutBudget::empty()).await?;
    self.invalidate_sys_org_cache(meta.org_id);
    self.invalidate_org_plane_li(OrgInvalidation::org(meta.org_id, commit_ts));
    self.forward_org_invalidation(meta.org_id);
    Ok(())
  }

  /// Replaces one role row and moves its name index on rename.
  ///
  /// # Errors
  ///
  /// Returns the `<prefix>_sys` write failure.
  pub async fn alter_role(&self, meta: &OrgRole) -> Result<()> {
    self.alter_role_budget(meta, TimeoutBudget::empty()).await
  }

  /// Replaces one role under an explicit statement budget.
  pub async fn alter_role_budget(&self, meta: &OrgRole, budget: TimeoutBudget) -> Result<()> {
    let store = self.org_store()?;
    let commit_ts = store.alter_role(meta, budget).await?;
    self.invalidate_sys_org_cache(meta.org_id);
    self.invalidate_org_plane_li(OrgInvalidation::org(meta.org_id, commit_ts));
    self.forward_org_invalidation(meta.org_id);
    Ok(())
  }

  /// Drops one role, its name index and every membership edge of its degree.
  ///
  /// # Errors
  ///
  /// Returns the `<prefix>_sys` write failure.
  pub async fn drop_role(&self, org_id: OrgId, role_id: RoleId) -> Result<()> {
    self
      .drop_role_budget(org_id, role_id, TimeoutBudget::empty())
      .await
  }

  /// Drops one role under an explicit statement budget.
  pub async fn drop_role_budget(
    &self,
    org_id: OrgId,
    role_id: RoleId,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let store = self.org_store()?;
    let commit_ts = store
      .drop_role(org_id, EngineKind::Pg, role_id, budget)
      .await?;
    self.invalidate_sys_org_cache(org_id);
    self.invalidate_org_plane_li(OrgInvalidation::org(org_id, commit_ts));
    self.forward_org_invalidation(org_id);
    Ok(())
  }

  /// Grants one role to a member and records both membership edges.
  ///
  /// # Errors
  ///
  /// Returns the `<prefix>_sys` write failure.
  pub async fn grant_role_member(&self, member: &RoleMember, budget: TimeoutBudget) -> Result<()> {
    let store = self.org_store()?;
    let commit_ts = store.grant_role_member(member, budget).await?;
    self.invalidate_sys_org_cache(member.org_id);
    self.invalidate_org_plane_li(OrgInvalidation::org(member.org_id, commit_ts));
    self.forward_org_invalidation(member.org_id);
    Ok(())
  }

  /// Revokes one role membership edge.
  ///
  /// # Errors
  ///
  /// Returns the `<prefix>_sys` write failure.
  pub async fn revoke_role_member(
    &self,
    org_id: OrgId,
    role_id: RoleId,
    member_id: RoleId,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let store = self.org_store()?;
    let commit_ts = store
      .revoke_role_member(org_id, EngineKind::Pg, role_id, member_id, budget)
      .await?;
    self.invalidate_sys_org_cache(org_id);
    self.invalidate_org_plane_li(OrgInvalidation::org(org_id, commit_ts));
    self.forward_org_invalidation(org_id);
    Ok(())
  }

  /// Initializes the PostgreSQL allocation only when it is absent.
  ///
  /// Seeding and org updates must never overwrite an operator-assigned
  /// keyspace or quota, and must never touch the ACL and binding tables.
  async fn ensure_pg_allocation(&self, org_id: OrgId) -> Result<()> {
    let allocation =
      EngineAllocation::new(org_id, EngineKind::Pg, self.store.keyspace.id().get(), 0);
    let store = self.org_store()?;
    if let Some(commit_ts) = store
      .ensure_allocation(&allocation, TimeoutBudget::empty())
      .await?
    {
      self.invalidate_sys_org_cache(org_id);
      self.invalidate_org_plane_li(OrgInvalidation::org(org_id, commit_ts));
      self.forward_org_invalidation(org_id);
    }
    Ok(())
  }

  /// Creates one org row and indexes its name.
  ///
  /// # Errors
  ///
  /// Returns the catalog write failure.
  pub async fn create_org(&self, name: &str, timeout: TimeoutCeiling) -> Result<OrgMeta> {
    self
      .create_org_budget(name, timeout, TimeoutBudget::empty())
      .await
  }

  /// Creates one org row under an explicit statement budget.
  pub async fn create_org_budget(
    &self,
    name: &str,
    timeout: TimeoutCeiling,
    budget: TimeoutBudget,
  ) -> Result<OrgMeta> {
    let org_id = seed_org_id(name);
    let meta = OrgMeta {
      org_id,
      name: LocalHipStr::from(name),
      timeout_ceiling: timeout,
      max_conn: 0,
      require_tls: false,
      suspended: false,
      enabled_engine_set: EnabledEngineSet::ALL,
    };
    let store = self.org_store()?;
    let commit_ts = store.upsert_org(&meta, budget).await?;
    self.catalog.dir.borrow_mut().insert_org(name, org_id);
    self.invalidate_sys_org_cache(org_id);
    self.invalidate_org_plane_li(OrgInvalidation::org(org_id, commit_ts));
    self.forward_org_invalidation(org_id);
    self.ensure_pg_allocation(org_id).await?;
    Ok(meta)
  }

  /// Creates one login role.
  ///
  /// # Errors
  ///
  /// Returns the catalog write failure.
  pub async fn create_role(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    name: &str,
    scope: RoleScope,
    scram_verifier: Option<Vec<u8>>,
  ) -> Result<OrgRole> {
    self
      .create_role_budget(
        CreateRoleSpec {
          org_id,
          allowed_db_id: Some(db_id),
          name,
          scope,
          can_login: true,
          can_create_db: matches!(scope, RoleScope::ClusterSuperuser),
          can_create_role: matches!(scope, RoleScope::ClusterSuperuser),
          bypass_rls: matches!(scope, RoleScope::ClusterSuperuser),
          can_replicate: true,
          scram_verifier,
        },
        TimeoutBudget::empty(),
      )
      .await
  }

  /// Creates one login role under an explicit statement budget.
  pub async fn create_role_budget(
    &self,
    spec: CreateRoleSpec<'_>,
    budget: TimeoutBudget,
  ) -> Result<OrgRole> {
    let CreateRoleSpec {
      org_id,
      allowed_db_id,
      name,
      scope,
      can_login,
      can_create_db,
      can_create_role,
      bypass_rls,
      can_replicate,
      scram_verifier,
    } = spec;
    let role_id = RoleId::new(seed_id(&format!("{}.role", org_id.get()), name));
    let meta = OrgRole {
      user_id: None,
      org_id,
      role_id,
      engine: EngineKind::Pg,
      pg_oid: seed_oid(name),
      name: LocalHipStr::from(name),
      credential: scram_verifier.map_or(AuthCredential::None, AuthCredential::ScramSha256),
      scope,
      allowed_db_id,
      can_login,
      can_create_db,
      can_create_role,
      bypass_rls,
      can_replicate,
      conn_limit: -1,
      valid_until_us: None,
      timeout_ceiling: TimeoutCeiling::default(),
    };
    let store = self.org_store()?;
    let commit_ts = store.create_role(&meta, budget).await?;
    self.invalidate_sys_org_cache(org_id);
    self.invalidate_org_plane_li(OrgInvalidation::org(org_id, commit_ts));
    self.forward_org_invalidation(org_id);
    Ok(meta)
  }

  /// Seeds one org, database and superuser used by embedded sessions.
  ///
  /// # Errors
  ///
  /// Returns the first catalog write failure.
  pub async fn seed(
    &self,
    org_name: &str,
    db_name: &str,
    role_name: &str,
    timeout: TimeoutCeiling,
  ) -> Result<(OrgMeta, DatabaseMeta, OrgRole)> {
    let candidate_org = seed_org_id(org_name);
    let store = self.org_store()?;
    let existing_org = store.get_org(candidate_org, TimeoutBudget::empty()).await?;
    let org = match existing_org {
      Some(existing) => {
        self
          .catalog
          .dir
          .borrow_mut()
          .insert_org(existing.name.as_str(), existing.org_id);
        existing
      }
      None => pinned(|| self.create_org(org_name, timeout)).await?,
    };
    pinned(|| self.ensure_pg_allocation(org.org_id)).await?;
    let role_id = RoleId::new(seed_id(&format!("{}.role", org.org_id.get()), role_name));
    let db = pinned(|| self.ensure_database(org.org_id, db_name, role_id)).await?;
    let existing_role = store
      .get_role(org.org_id, EngineKind::Pg, role_id, TimeoutBudget::empty())
      .await?;
    let role = match existing_role {
      Some(existing) => existing,
      None => {
        pinned(|| {
          self.create_role(
            org.org_id,
            db.db_id,
            role_name,
            RoleScope::ClusterSuperuser,
            None,
          )
        })
        .await?
      }
    };
    Ok((org, db, role))
  }
}
