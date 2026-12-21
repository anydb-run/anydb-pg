//! Targeted `_sys` and `_pg` authentication cache lookups.

use core::{
  future::{Future, poll_fn},
  pin::pin,
  task::Poll,
};
use std::{
  cell::RefCell,
  rc::Rc,
  time::Instant,
};

use anydb_base::{DatabaseId, EngineKind, OrgId, PrefixRange, RoleId, TimeoutBudget, Tso};
use anydb_kv::{GetReq, KvClient, ReadMode, ScanReq};
use anydb_org::{
  DbGrant, Error as OrgError, OrgMeta, OrgMetaRow, OrgRole, RoleMember, UserRecord,
  grant_org_prefix, grant_user_prefix, org_key, org_role_key, org_role_main_prefix,
  org_role_member_key, org_role_member_org_prefix, org_role_member_rev_prefix, parse_grant_key,
  parse_grant_rev_key, user_key, user_org_prefix,
};
use anydb_runtime::{Error as RuntimeError, Result as RuntimeResult};
use anydb_tuple::PREFIX_LEN;
use hipstr::LocalHipStr;
use ihash::{HashMap, HashSet};

use super::{
  payload::{
    db_obj_acl_meta_key, decode_db_obj_acl_payload, decode_role_default_payload,
    role_default_meta_key,
  },
  snapshot::OrgSnapshot,
};
use crate::engine::{EngineCtx, PRIV_DB_CONNECT, PgDbAuth, PgRoleDefault};

/// Bounded reload attempts when a concurrent invalidation lands across an await.
const AUTH_RELOAD_RETRY: u32 = 3;
/// Forward membership row tag inside `SYS_ORG_ROLE`.
const ROLE_MEMBER_TAG: u8 = b'm';
/// Reverse membership row tag inside `SYS_ORG_ROLE`.
const ROLE_MEMBER_REV_TAG: u8 = b'x';
/// Fixed byte length of a `(org, tag, engine, role, member)` key.
const ROLE_MEMBER_KEY_LEN: usize = PREFIX_LEN + 8 + 1 + 1 + 8 + 8;
/// Request source tag attached to `_sys` control-plane auth reads.
const AUTH_READ_SOURCE: &str = "pg_org_auth";
/// Maximum keys returned by one control-plane prefix scan.
const AUTH_SCAN_LIMIT: u32 = u32::MAX;
/// Maximum scoped role snapshots kept by the per-core lookup cache.
const ROLE_SNAPSHOT_CACHE_CAP: usize = 256;

/// Key of one cached scoped role snapshot.
type RoleSnapshotKey = ([u8; 16], OrgId, RoleId);

/// One cached scoped role snapshot fenced by its `_sys` observation.
struct RoleSnapshotEntry {
  clear_gen: u64,
  org_gen: u64,
  snapshot: Rc<OrgSnapshot>,
}

thread_local! {
  /// Scoped role snapshots shared by every warm login on this worker core.
  static ROLE_SNAPSHOT_CACHE: RefCell<HashMap<RoleSnapshotKey, RoleSnapshotEntry>> =
    RefCell::new(HashMap::default());
}

/// Targeted lookup key for a single `_pg` database.
#[derive(Clone, Copy)]
pub(crate) enum DbLookupKey<'a> {
  Name(&'a str),
  Id(DatabaseId),
}

/// Polls five futures concurrently on the current task without spawning.
async fn join5<T0, T1, T2, T3, T4, F0, F1, F2, F3, F4>(
  f0: F0,
  f1: F1,
  f2: F2,
  f3: F3,
  f4: F4,
) -> (T0, T1, T2, T3, T4)
where
  F0: Future<Output = T0>,
  F1: Future<Output = T1>,
  F2: Future<Output = T2>,
  F3: Future<Output = T3>,
  F4: Future<Output = T4>,
{
  let (mut f0, mut f1, mut f2, mut f3, mut f4) = (pin!(f0), pin!(f1), pin!(f2), pin!(f3), pin!(f4));
  let (mut r0, mut r1, mut r2, mut r3, mut r4) = (None, None, None, None, None);
  poll_fn(|cx| {
    if r0.is_none()
      && let Poll::Ready(v) = f0.as_mut().poll(cx)
    {
      r0 = Some(v);
    }
    if r1.is_none()
      && let Poll::Ready(v) = f1.as_mut().poll(cx)
    {
      r1 = Some(v);
    }
    if r2.is_none()
      && let Poll::Ready(v) = f2.as_mut().poll(cx)
    {
      r2 = Some(v);
    }
    if r3.is_none()
      && let Poll::Ready(v) = f3.as_mut().poll(cx)
    {
      r3 = Some(v);
    }
    if r4.is_none()
      && let Poll::Ready(v) = f4.as_mut().poll(cx)
    {
      r4 = Some(v);
    }
    if r0.is_some() && r1.is_some() && r2.is_some() && r3.is_some() && r4.is_some() {
      match (r0.take(), r1.take(), r2.take(), r3.take(), r4.take()) {
        (Some(v0), Some(v1), Some(v2), Some(v3), Some(v4)) => Poll::Ready((v0, v1, v2, v3, v4)),
        _ => Poll::Pending,
      }
    } else {
      Poll::Pending
    }
  })
  .await
}

fn decode_u64_at(key: &[u8], off: usize) -> Option<u64> {
  let raw: [u8; 8] = key.get(off..off + 8)?.try_into().ok()?;
  Some(u64::from_be_bytes(raw))
}

fn parse_pg_member_edge(key: &[u8], expected_tag: u8) -> Option<(OrgId, RoleId, RoleId)> {
  if key.len() != ROLE_MEMBER_KEY_LEN || key[PREFIX_LEN + 8] != expected_tag {
    return None;
  }
  if EngineKind::from_tag(key[PREFIX_LEN + 9]) != Some(EngineKind::Pg) {
    return None;
  }
  let org_id = OrgId::new(decode_u64_at(key, PREFIX_LEN)?);
  let first = RoleId::new(decode_u64_at(key, PREFIX_LEN + 10)?);
  let second = RoleId::new(decode_u64_at(key, PREFIX_LEN + 18)?);
  Some((org_id, first, second))
}

async fn scan_sys_prefix<B: KvClient>(
  backend: &B,
  prefix: Vec<u8>,
  ts: u64,
  budget: TimeoutBudget,
) -> RuntimeResult<Vec<(Vec<u8>, Vec<u8>)>> {
  let (begin, end_opt) = PrefixRange::new(&prefix).into_bound();
  let end = end_opt.unwrap_or_default();
  Ok(
    backend
      .scan(ScanReq {
        begin,
        end,
        limit: AUTH_SCAN_LIMIT,
        ts,
        mode: ReadMode::Leader,
        busy_threshold_ms: 0,
        not_fill_cache: false,
        request_source: AUTH_READ_SOURCE.into(),
        budget,
        now: Instant::now(),
      })
      .await?,
  )
}

async fn get_sys_org_meta<B: KvClient>(
  backend: &B,
  org_id: OrgId,
  ts: u64,
  budget: TimeoutBudget,
) -> RuntimeResult<Option<OrgMeta>> {
  let mut val_li = backend
    .get(GetReq {
      key_li: vec![org_key(org_id)],
      ts,
      mode: ReadMode::Leader,
      budget,
      now: Instant::now(),
      request_source: Some(AUTH_READ_SOURCE.into()),
    })
    .await?;
  match val_li.pop().flatten() {
    Some(raw) => {
      let meta = OrgMetaRow::decode(&raw)
        .map_err(|err| RuntimeError::Org(Box::new(err)))?
        .meta;
      Ok(Some(meta))
    }
    None => Ok(None),
  }
}

impl<B: KvClient> EngineCtx<B> {
  /// Returns the cached `_sys` role and membership snapshot of one org.
  ///
  /// Concurrent cold misses coalesce through `SingleFlight`, and each load
  /// issues exactly one PD TSO followed by five concurrent `_sys` reads
  /// scoped to `EngineKind::Pg` roles.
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
    let flight = Rc::clone(&self.inval.org_cache.borrow().sys_flight);
    let mut latest = None;
    for _ in 0..AUTH_RELOAD_RETRY {
      if let Some(snapshot) = self.inval.org_cache.borrow_mut().get_sys(org_id) {
        return Ok(snapshot);
      }
      let Some(lead) = flight.enter(org_id) else {
        flight.wait(&org_id).await;
        if let Some(snapshot) = self.inval.org_cache.borrow_mut().get_sys(org_id) {
          return Ok(snapshot);
        }
        continue;
      };
      let observed = self.inval.org_cache.borrow().observe_sys(org_id);
      let loaded = self.load_org_snapshot_once(org_id, budget).await;
      let snapshot = match loaded {
        Ok(snap) => Rc::new(snap),
        Err(err) => {
          drop(lead);
          return Err(err);
        }
      };
      let installed = self.inval.org_cache.borrow_mut().insert_sys_if_fresh(
        org_id,
        Rc::clone(&snapshot),
        observed,
      );
      drop(lead);
      if installed {
        return Ok(snapshot);
      }
      latest = Some(snapshot);
    }
    match latest {
      Some(snapshot) => Ok(snapshot),
      None => Ok(Rc::new(self.load_org_snapshot_once(org_id, budget).await?)),
    }
  }

  /// Loads one org's PG auth snapshot at a single PD TSO with concurrent scans.
  async fn load_org_snapshot_once(
    &self,
    org_id: OrgId,
    budget: TimeoutBudget,
  ) -> RuntimeResult<OrgSnapshot> {
    let backend = &self.store.sys_backend;
    let read_ts = backend.tso().await?;
    let (org_res, role_res, member_res, user_res, grant_res) = join5(
      get_sys_org_meta(backend, org_id, read_ts, budget),
      scan_sys_prefix(
        backend,
        org_role_main_prefix(org_id, EngineKind::Pg),
        read_ts,
        budget,
      ),
      scan_sys_prefix(backend, org_role_member_org_prefix(org_id), read_ts, budget),
      scan_sys_prefix(backend, user_org_prefix(org_id), read_ts, budget),
      scan_sys_prefix(backend, grant_org_prefix(org_id), read_ts, budget),
    )
    .await;
    let org_meta = org_res?;
    let mut role_li = Vec::new();
    for (_, raw) in role_res? {
      role_li.push(OrgRole::decode(&raw).map_err(|err| RuntimeError::Org(Box::new(err)))?);
    }
    let mut role_member_li = Vec::new();
    for (key, raw) in member_res? {
      let Some((key_org, role_id, member_id)) = parse_pg_member_edge(&key, ROLE_MEMBER_TAG) else {
        continue;
      };
      if key_org != org_id {
        return Err(RuntimeError::Org(Box::new(OrgError::CorruptKey)));
      }
      role_member_li.push(
        RoleMember::decode_flag(key_org, EngineKind::Pg, role_id, member_id, &raw)
          .map_err(|err| RuntimeError::Org(Box::new(err)))?,
      );
    }
    let mut user_li = Vec::new();
    for (_, raw) in user_res? {
      user_li.push(UserRecord::decode(&raw).map_err(|err| RuntimeError::Org(Box::new(err)))?);
    }
    let mut grant_li = Vec::new();
    for (key, raw) in grant_res? {
      let Some((key_org, db_id, user_id)) = parse_grant_key(&key) else {
        return Err(RuntimeError::Org(Box::new(OrgError::CorruptKey)));
      };
      if key_org != org_id || !raw.is_empty() {
        return Err(RuntimeError::Org(Box::new(OrgError::CorruptKey)));
      }
      grant_li.push(DbGrant {
        org_id,
        db_id,
        user_id,
      });
    }
    grant_li.sort_unstable();
    grant_li.dedup();
    Ok(OrgSnapshot::from_sys(
      org_meta,
      Tso::new(read_ts),
      role_li,
      role_member_li,
      user_li,
      grant_li,
    ))
  }

  /// Loads only the transitive PG role closure granted to `login_role_id`.
  ///
  /// Uses the reverse membership index `(org, 'x', pg, member, role)` at one
  /// PD TSO so callers verifying a single login never scan unrelated roles.
  ///
  /// # Errors
  ///
  /// Returns the first `_sys` control-plane read failure.
  pub async fn load_role_closure(
    &self,
    org_id: OrgId,
    login_role_id: RoleId,
    budget: TimeoutBudget,
  ) -> RuntimeResult<HashSet<RoleId>> {
    let backend = &self.store.sys_backend;
    let read_ts = backend.tso().await?;
    let (visited, _) = self.load_role_closure_at(org_id, login_role_id, read_ts, budget).await?;
    Ok(visited)
  }

  /// Scans the transitive reverse membership closure at one fixed timestamp.
  async fn load_role_closure_at(
    &self,
    org_id: OrgId,
    login_role_id: RoleId,
    read_ts: u64,
    budget: TimeoutBudget,
  ) -> RuntimeResult<(HashSet<RoleId>, Vec<RoleMember>)> {
    let backend = &self.store.sys_backend;
    let mut visited = HashSet::default();
    let mut edge_li = Vec::new();
    let mut queue = vec![login_role_id];
    visited.insert(login_role_id);
    while let Some(member_id) = queue.pop() {
      let pair_li = scan_sys_prefix(
        backend,
        org_role_member_rev_prefix(org_id, EngineKind::Pg, member_id),
        read_ts,
        budget,
      )
      .await?;
      for (key, raw) in pair_li {
        let Some((key_org, key_member, granted_id)) =
          parse_pg_member_edge(&key, ROLE_MEMBER_REV_TAG)
        else {
          continue;
        };
        if key_org != org_id || key_member != member_id {
          continue;
        }
        let flag_raw = if raw.is_empty() {
          let forward = org_role_member_key(org_id, EngineKind::Pg, granted_id, member_id);
          backend.get(GetReq {
            key_li: vec![forward], ts: read_ts, mode: ReadMode::Leader, budget,
            now: Instant::now(), request_source: Some(AUTH_READ_SOURCE.into()),
          }).await?.into_iter().next().flatten()
            .ok_or_else(|| RuntimeError::Org(Box::new(OrgError::CorruptKey)))?
        } else {
          raw
        };
        let edge = RoleMember::decode_flag(key_org, EngineKind::Pg, granted_id, member_id, &flag_raw)
          .map_err(|err| RuntimeError::Org(Box::new(err)))?;
        edge_li.push(edge);
        if visited.insert(granted_id) {
          queue.push(granted_id);
        }
      }
    }
    Ok((visited, edge_li))
  }

  /// Loads only the rows needed to authorize one PG role.
  async fn load_pg_role_snapshot_once(
    &self,
    org_id: OrgId,
    role_id: RoleId,
    budget: TimeoutBudget,
  ) -> RuntimeResult<Option<OrgSnapshot>> {
    let backend = &self.store.sys_backend;
    let read_ts = backend.tso().await?;
    let val_li = backend
      .get(GetReq {
        key_li: vec![
          org_key(org_id),
          org_role_key(org_id, EngineKind::Pg, role_id),
        ],
        ts: read_ts,
        mode: ReadMode::Leader,
        budget,
        now: Instant::now(),
        request_source: Some(AUTH_READ_SOURCE.into()),
      })
      .await?;
    let org_meta = match val_li.first().and_then(|value| value.as_ref()) {
      Some(raw) => Some(
        OrgMetaRow::decode(raw)
          .map_err(|err| RuntimeError::Org(Box::new(err)))?
          .meta,
      ),
      None => None,
    };
    let Some(role_raw) = val_li.get(1).and_then(|value| value.as_ref()) else {
      return Ok(None);
    };
    let role = OrgRole::decode(role_raw).map_err(|err| RuntimeError::Org(Box::new(err)))?;
    if role.org_id != org_id || role.engine != EngineKind::Pg || role.role_id != role_id {
      return Err(RuntimeError::Org(Box::new(OrgError::CorruptKey)));
    }
    let (visited, role_member_li) = self
      .load_role_closure_at(org_id, role_id, read_ts, budget)
      .await?;
    let mut extra_id_li: Vec<RoleId> = visited
      .iter()
      .copied()
      .filter(|granted| *granted != role_id)
      .collect();
    extra_id_li.sort_unstable();
    let mut role_li = Vec::with_capacity(extra_id_li.len().saturating_add(1));
    role_li.push(role);
    if !extra_id_li.is_empty() {
      let key_li = extra_id_li
        .iter()
        .map(|granted| org_role_key(org_id, EngineKind::Pg, *granted))
        .collect();
      let extra_li = backend
        .get(GetReq {
          key_li,
          ts: read_ts,
          mode: ReadMode::Leader,
          budget,
          now: Instant::now(),
          request_source: Some(AUTH_READ_SOURCE.into()),
        })
        .await?;
      for raw in extra_li.into_iter().flatten() {
        let extra = OrgRole::decode(&raw).map_err(|err| RuntimeError::Org(Box::new(err)))?;
        if extra.org_id != org_id || extra.engine != EngineKind::Pg {
          return Err(RuntimeError::Org(Box::new(OrgError::CorruptKey)));
        }
        role_li.push(extra);
      }
    }
    let mut user_li = Vec::new();
    let mut grant_li = Vec::new();
    if let Some(user_id) = role_li
      .first()
      .and_then(|login| login.user_id)
    {
      let user_val_li = backend
        .get(GetReq {
          key_li: vec![user_key(org_id, user_id)],
          ts: read_ts,
          mode: ReadMode::Leader,
          budget,
          now: Instant::now(),
          request_source: Some(AUTH_READ_SOURCE.into()),
        })
        .await?;
      if let Some(raw) = user_val_li.into_iter().next().flatten() {
        let user = UserRecord::decode(&raw).map_err(|err| RuntimeError::Org(Box::new(err)))?;
        if user.org_id != org_id || user.user_id != user_id {
          return Err(RuntimeError::Org(Box::new(OrgError::CorruptKey)));
        }
        user_li.push(user);
      }
      let pair_li = scan_sys_prefix(
        backend,
        grant_user_prefix(org_id, user_id),
        read_ts,
        budget,
      )
      .await?;
      for (rev_key, rev_raw) in pair_li {
        let Some((key_org, key_user, db_id)) = parse_grant_rev_key(&rev_key) else {
          return Err(RuntimeError::Org(Box::new(OrgError::CorruptKey)));
        };
        if key_org != org_id || key_user != user_id || !rev_raw.is_empty() {
          return Err(RuntimeError::Org(Box::new(OrgError::CorruptKey)));
        }
        grant_li.push(DbGrant {
          org_id,
          db_id,
          user_id,
        });
      }
    }
    Ok(Some(OrgSnapshot::from_sys(
      org_meta,
      Tso::new(read_ts),
      role_li,
      role_member_li,
      user_li,
      grant_li,
    )))
  }

  /// Returns the cached scoped snapshot of one PG role when still fresh.
  fn cached_pg_role_snapshot(
    &self,
    key: RoleSnapshotKey,
    org_id: OrgId,
  ) -> Option<Rc<OrgSnapshot>> {
    let observed = self.inval.org_cache.borrow().observe_sys(org_id);
    ROLE_SNAPSHOT_CACHE.with(|cell| {
      let cache = cell.borrow();
      let entry = cache.get(&key)?;
      (entry.clear_gen == observed.clear_gen && entry.org_gen == observed.org_gen)
        .then(|| Rc::clone(&entry.snapshot))
    })
  }

  /// Stores one scoped role snapshot fenced by its pre-load observation.
  fn store_pg_role_snapshot(
    &self,
    key: RoleSnapshotKey,
    clear_gen: u64,
    org_gen: u64,
    snapshot: Rc<OrgSnapshot>,
  ) {
    ROLE_SNAPSHOT_CACHE.with(|cell| {
      let mut cache = cell.borrow_mut();
      if cache.len() >= ROLE_SNAPSHOT_CACHE_CAP
        && !cache.contains_key(&key)
        && let Some(oldest) = cache.keys().next().copied()
      {
        cache.remove(&oldest);
      }
      cache.insert(
        key,
        RoleSnapshotEntry {
          clear_gen,
          org_gen,
          snapshot,
        },
      );
    });
  }

  /// Loads or reuses the scoped `_sys` snapshot of one PG role.
  ///
  /// A warm entry needs no storage read; concurrent misses on the same org
  /// coalesce through the `_sys` single-flight table.
  pub(crate) async fn pg_role_snapshot(
    &self,
    org_id: OrgId,
    role_id: RoleId,
    budget: TimeoutBudget,
  ) -> RuntimeResult<Option<Rc<OrgSnapshot>>> {
    let key = (self.cluster.advisory.owner_id().get(), org_id, role_id);
    let flight = Rc::clone(&self.inval.org_cache.borrow().sys_flight);
    let mut latest = None;
    for _ in 0..AUTH_RELOAD_RETRY {
      if let Some(snapshot) = self.cached_pg_role_snapshot(key, org_id) {
        return Ok(Some(snapshot));
      }
      if let Some(snapshot) = self.inval.org_cache.borrow().get_sys(org_id) {
        return Ok(Some(snapshot));
      }
      let observed = self.inval.org_cache.borrow().observe_sys(org_id);
      let Some(lead) = flight.enter(org_id) else {
        flight.wait(&org_id).await;
        continue;
      };
      let loaded = self
        .load_pg_role_snapshot_once(org_id, role_id, budget)
        .await;
      let snapshot = match loaded {
        Ok(Some(snapshot)) => snapshot,
        Ok(None) => {
          drop(lead);
          return Ok(None);
        }
        Err(err) => {
          drop(lead);
          return Err(err);
        }
      };
      drop(lead);
      if !self.inval.org_cache.borrow().is_sys_fresh(observed) {
        latest = Some(snapshot);
        continue;
      }
      let snapshot = Rc::new(snapshot);
      self.store_pg_role_snapshot(
        key,
        observed.clear_gen,
        observed.org_gen,
        Rc::clone(&snapshot),
      );
      return Ok(Some(snapshot));
    }
    match latest {
      Some(snapshot) => Ok(Some(Rc::new(snapshot))),
      None => Ok(
        self
          .load_pg_role_snapshot_once(org_id, role_id, budget)
          .await?
          .map(Rc::new),
      ),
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
    self.catalog.catalog_snap_cache.evict_org(org_id);
  }

  /// Drops one `_pg` database auth entry of `org_id` without touching `_sys`.
  pub(crate) fn invalidate_pg_db_cache(&self, org_id: OrgId, db_id: DatabaseId) {
    self
      .inval
      .org_cache
      .borrow_mut()
      .invalidate_pg_db(org_id, db_id);
    self.catalog.catalog_snap_cache.evict_db(org_id, db_id);
  }

  /// Drops every `_pg` auth entry and complete-list mark of `org_id`.
  pub(crate) fn invalidate_pg_org_cache(&self, org_id: OrgId) {
    self.inval.org_cache.borrow_mut().invalidate_pg_org(org_id);
    self.catalog.dir.borrow_mut().clear_org_dbs_loaded(org_id);
    self.catalog.catalog_snap_cache.evict_org(org_id);
  }
}
