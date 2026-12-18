//! Targeted `_sys` and `_pg` authentication cache lookups.

use std::rc::Rc;

use anydb_base::{DatabaseId, OrgId, RoleId, TimeoutBudget};
use anydb_kv::KvClient;
use anydb_runtime::Result as RuntimeResult;
use hipstr::LocalHipStr;

use super::{
  payload::{
    db_obj_acl_meta_key, decode_db_obj_acl_payload, decode_role_default_payload,
    role_default_meta_key,
  },
  snapshot::OrgSnapshot,
};
#[cfg(test)]
use crate::engine::OrgCacheStat;
use crate::engine::{EngineCtx, PRIV_DB_CONNECT, PgDbAuth, PgRoleDefault};

/// Bounded reload attempts when a concurrent invalidation lands across an await.
const AUTH_RELOAD_RETRY: u32 = 3;

/// Targeted lookup key for a single `_pg` database.
#[derive(Clone, Copy)]
pub(crate) enum DbLookupKey<'a> {
  Name(&'a str),
  Id(DatabaseId),
}
impl<B: KvClient> EngineCtx<B> {
  /// Updates the entry-count and byte-count limits of this core's `org_cache`.
  #[cfg(test)]
  pub(crate) fn set_org_cache_limit(&self, max_entry_cnt: usize, max_byte_cnt: usize) {
    self
      .inval
      .org_cache
      .borrow_mut()
      .set_limit(max_entry_cnt, max_byte_cnt);
  }

  /// Returns sizing, eviction and domain-generation metrics of `org_cache`.
  #[cfg(test)]
  pub(crate) fn org_cache_stat(&self) -> OrgCacheStat {
    self.inval.org_cache.borrow().stat()
  }

  /// Returns the cached `_sys` role and membership snapshot of one org.
  ///
  /// # Errors
  ///
  /// Returns the first `_sys` control-plane read failure.
  pub(crate) async fn org_snapshot(
    &self,
    org_id: OrgId,
    budget: TimeoutBudget,
  ) -> RuntimeResult<Rc<OrgSnapshot>> {
    if let Some(snapshot) = self.inval.org_cache.borrow_mut().get_sys(org_id) {
      return Ok(snapshot);
    }
    let store = self.org_store()?;
    let mut latest = None;
    for _ in 0..AUTH_RELOAD_RETRY {
      let observed = self.inval.org_cache.borrow().observe_sys(org_id);
      let role_li = store.list_role_li(org_id, budget).await?;
      let role_member_li = store.list_role_member_li(org_id, budget).await?;
      let user_li = store.list_user_li(org_id, budget).await?;
      let grant_li = store.list_grant_li(org_id, budget).await?;
      let snapshot = Rc::new(OrgSnapshot::from_sys(
        role_li,
        role_member_li,
        user_li,
        grant_li,
      ));
      if self.inval.org_cache.borrow_mut().insert_sys_if_fresh(
        org_id,
        Rc::clone(&snapshot),
        observed,
      ) {
        return Ok(snapshot);
      }
      latest = Some(snapshot);
    }
    match latest {
      Some(snapshot) => Ok(snapshot),
      None => {
        let role_li = store.list_role_li(org_id, budget).await?;
        let role_member_li = store.list_role_member_li(org_id, budget).await?;
        let user_li = store.list_user_li(org_id, budget).await?;
        let grant_li = store.list_grant_li(org_id, budget).await?;
        Ok(Rc::new(OrgSnapshot::from_sys(
          role_li,
          role_member_li,
          user_li,
          grant_li,
        )))
      }
    }
  }

  /// Returns the resident `_sys` org snapshot without hitting storage.
  pub(crate) fn cached_org_snapshot(&self, org_id: OrgId) -> Option<Rc<OrgSnapshot>> {
    self.inval.org_cache.borrow().peek_sys(org_id)
  }

  /// Resolves one `_pg` database descriptor and its `CONNECT` ACL by point reads.
  pub(crate) async fn resolve_pg_db_auth(
    &self,
    org_id: OrgId,
    target: DbLookupKey<'_>,
    budget: TimeoutBudget,
  ) -> RuntimeResult<Option<Rc<PgDbAuth>>> {
    {
      let mut cache = self.inval.org_cache.borrow_mut();
      let hit = match target {
        DbLookupKey::Name(name) => cache.get_pg_db_by_name(org_id, name),
        DbLookupKey::Id(db_id) => cache.get_pg_db_by_id(org_id, db_id),
      };
      if let Some(entry) = hit {
        return Ok(Some(entry));
      }
    }
    let mut latest: Option<Rc<PgDbAuth>> = None;
    for _ in 0..AUTH_RELOAD_RETRY {
      let observed = self.inval.org_cache.borrow().observe_pg(org_id, 0);
      let (meta_opt, read_ts) = match target {
        DbLookupKey::Name(name) => {
          self
            .catalog
            .kv
            .get_database_by_name_with_ts(org_id, name, budget)
            .await?
        }
        DbLookupKey::Id(db_id) => {
          self
            .catalog
            .kv
            .get_database_with_ts(org_id, db_id, budget)
            .await?
        }
      };
      let Some(meta) = meta_opt else {
        if self.inval.org_cache.borrow().is_pg_db_fresh(observed) {
          return Ok(None);
        }
        latest = None;
        continue;
      };
      if self.is_db_dropped_at_or_after(org_id, meta.db_id, read_ts) {
        latest = None;
        continue;
      }
      let acl_key = db_obj_acl_meta_key(org_id, meta.db_id);
      let grant_li = match self.catalog.kv.get_meta_object(acl_key, budget).await? {
        Some(obj) => decode_db_obj_acl_payload(&obj)?,
        None => Vec::new(),
      };
      let entry = Rc::new(PgDbAuth::new(meta.clone(), &grant_li, PRIV_DB_CONNECT));
      if self.inval.org_cache.borrow_mut().insert_pg_db_if_fresh(
        org_id,
        Rc::clone(&entry),
        observed,
      ) {
        self.record_db_created(org_id, meta.db_id, read_ts);
        return Ok(Some(entry));
      }
      latest = Some(entry);
    }
    Ok(latest)
  }

  /// Resolves one role's startup `ALTER ROLE ... SET role` target by point reads.
  pub(crate) async fn resolve_pg_role_default(
    &self,
    org_id: OrgId,
    role_id: RoleId,
    db_id: DatabaseId,
    budget: TimeoutBudget,
  ) -> RuntimeResult<Option<(RoleId, LocalHipStr<'static>)>> {
    if let Some(target) = self
      .resolve_one_role_default(org_id, role_id, Some(db_id), budget)
      .await?
    {
      return Ok(Some(target));
    }
    self
      .resolve_one_role_default(org_id, role_id, None, budget)
      .await
  }

  /// Resolves one `(org_id, role_id, scope_db)` startup-role slot and syncs `catalog.acl`.
  async fn resolve_one_role_default(
    &self,
    org_id: OrgId,
    role_id: RoleId,
    scope_db: Option<DatabaseId>,
    budget: TimeoutBudget,
  ) -> RuntimeResult<Option<(RoleId, LocalHipStr<'static>)>> {
    let cur_gen = self.catalog.acl.borrow().role_default_gen(org_id);
    if let Some(cached) = self
      .inval
      .org_cache
      .borrow_mut()
      .get_pg_role_default(org_id, role_id, scope_db, cur_gen)
    {
      self.catalog.acl.borrow_mut().sync_role_default_role(
        org_id,
        role_id,
        scope_db,
        cached.target.clone(),
      );
      return Ok(cached.target.clone());
    }
    let mut latest = None;
    for _ in 0..AUTH_RELOAD_RETRY {
      let acl_gen = self.catalog.acl.borrow().role_default_gen(org_id);
      let observed = self.inval.org_cache.borrow().observe_pg(org_id, acl_gen);
      let key = role_default_meta_key(org_id, role_id, scope_db);
      let target = match self.catalog.kv.get_meta_object(key, budget).await? {
        Some(obj) => Some(decode_role_default_payload(&obj)?),
        None => None,
      };
      let after_gen = self.catalog.acl.borrow().role_default_gen(org_id);
      let entry = Rc::new(PgRoleDefault::new(target.clone(), after_gen));
      if self
        .inval
        .org_cache
        .borrow_mut()
        .insert_pg_role_default_if_fresh(role_id, scope_db, entry, observed, after_gen)
      {
        self.catalog.acl.borrow_mut().sync_role_default_role(
          org_id,
          role_id,
          scope_db,
          target.clone(),
        );
        return Ok(target);
      }
      latest = target;
    }
    Ok(latest)
  }

  /// Drops `_pg` cached database auth entries and the database-list residency
  /// mark of one org after a database DDL or database-level ACL change.
  pub fn invalidate_org_cache(&self, org_id: OrgId) {
    self.invalidate_pg_org_cache(org_id);
  }

  /// Drops only the `_sys` role and membership snapshot of `org_id`.
  pub(crate) fn invalidate_sys_org_cache(&self, org_id: OrgId) {
    self.inval.org_cache.borrow_mut().invalidate_sys_org(org_id);
  }

  /// Drops one `_pg` database auth entry of `org_id` without touching `_sys`.
  pub(crate) fn invalidate_pg_db_cache(&self, org_id: OrgId, db_id: DatabaseId) {
    self
      .inval
      .org_cache
      .borrow_mut()
      .invalidate_pg_db(org_id, db_id);
  }

  /// Drops every `_pg` auth entry and complete-list mark of `org_id`.
  pub(crate) fn invalidate_pg_org_cache(&self, org_id: OrgId) {
    self.inval.org_cache.borrow_mut().invalidate_pg_org(org_id);
    self.catalog.dir.borrow_mut().clear_org_dbs_loaded(org_id);
  }
}
