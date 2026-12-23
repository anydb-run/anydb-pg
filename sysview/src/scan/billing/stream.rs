use super::*;

/// Cursor state shared by the streaming role and billing views.
fn streaming_state(kind: CatalogKind, scope: usize, index: usize, inner: usize) -> State {
  State::Table {
    kind,
    scope,
    index,
    table: None,
    inner,
  }
}

fn setting_text_array(item_li: &[String]) -> OwnedDatum {
  let ref_li: Vec<&str> = item_li.iter().map(String::as_str).collect();
  SqlArray::from_text_slice(&ref_li).map_or(OwnedDatum::Null, OwnedDatum::Array)
}

fn day_start(ts: i64) -> i64 {
  ts.div_euclid(86_400) * 86_400
}

fn encode_day(day: i64) -> usize {
  day.wrapping_add(1) as usize
}

fn decode_day(inner: usize) -> i64 {
  (inner as u64) as i64 - 1
}

impl<S: MetaSource> VirtualSysTableScan<'_, S> {
  /// Advances one streaming role, `pg_authid` or `pg_auth_members` scan.
  pub(in crate::scan) fn step_role(
    &self,
    kind: CatalogKind,
    mut scope: usize,
    mut index: usize,
  ) -> (Option<Row>, State) {
    if kind == CatalogKind::AuthId && !self.ctx.session.is_superuser {
      return (None, State::Done);
    }
    if self.lookup.oid.is_some() {
      let row_li = role_row_li(
        kind,
        self.spec.name,
        self.ctx,
        &self.lookup,
        self.source,
        &self.scope_li,
      );
      return match row_li.into_iter().nth(index) {
        Some(row) => (Some(row), streaming_state(kind, 0, index + 1, 0)),
        None => (None, State::Done),
      };
    }
    let org_li = role_org_li(self.ctx, self.source, &self.scope_li);
    if kind == CatalogKind::AuthMember {
      loop {
        let Some(&org) = org_li.get(scope) else {
          return (None, State::Done);
        };
        let pair_li = self.source.role_member_li(org);
        if let Some((grant, member)) = pair_li.get(index) {
          index += 1;
          let role_li = self.source.role_li(org);
          let grant_oid = role_li
            .iter()
            .find(|role| role.name.as_str() == grant.as_str())
            .map(|role| role.pg_oid);
          let member_oid = role_li
            .iter()
            .find(|role| role.name.as_str() == member.as_str())
            .map(|role| role.pg_oid);
          let (Some(grant_oid), Some(member_oid)) = (grant_oid, member_oid) else {
            continue;
          };
          let oid = grant_oid.wrapping_mul(31).wrapping_add(member_oid);
          if self.lookup.oid.is_some_and(|want| want != oid) {
            continue;
          }
          let row = vec![
            datum::oid(oid),
            datum::oid(grant_oid),
            datum::oid(member_oid),
            datum::oid(10),
            datum::boolean(false),
            datum::boolean(true),
            datum::boolean(true),
          ];
          return (
            Some(row),
            streaming_state(kind, scope, index, 0),
          );
        }
        scope += 1;
        index = 0;
      }
    }
    let login_only = kind == CatalogKind::Role && self.spec.name == "pg_user";
    loop {
      let Some(&org) = org_li.get(scope) else {
        return (None, State::Done);
      };
      if let Some(oid) = self.lookup.oid {
        if index > 0 {
          scope += 1;
          index = 0;
          continue;
        }
        if let Some(role) = self.source.role_by_oid(org, oid)
          && (!login_only || role.can_login)
        {
          let row = role_row_for(kind, self.spec.name, &role);
          return (
            Some(row),
            streaming_state(kind, scope + 1, 0, 0),
          );
        }
        scope += 1;
        index = 0;
        continue;
      }
      let role_li = self.source.role_li(org);
      if let Some(role) = role_li.get(index) {
        index += 1;
        if !login_only || role.can_login {
          let row = role_row_for(kind, self.spec.name, role);
          return (Some(row), streaming_state(kind, scope, index, 0));
        }
        continue;
      }
      scope += 1;
      index = 0;
    }
  }

  /// Advances one streaming `pg_db_role_setting` scan.
  pub(in crate::scan) fn step_db_role_setting(
    &self,
    mut scope: usize,
    mut index: usize,
    inner: usize,
  ) -> (Option<Row>, State) {
    let kind = CatalogKind::DbRoleSetting;
    if self.lookup.is_point() || inner == 2 {
      let row_li = db_role_setting_row_li(self.source, self.ctx, &self.scope_li);
      return match row_li.into_iter().nth(index) {
        Some(row) => (Some(row), streaming_state(kind, 0, index + 1, 2)),
        None => (None, State::Done),
      };
    }
    if inner == 0 {
      loop {
        let Some(pos) = self.scope_li.get(scope).copied() else {
          scope = 0;
          index = 0;
          break;
        };
        if self.scope_li[..scope].iter().any(|seen| seen.org == pos.org) {
          scope += 1;
          index = 0;
          continue;
        }
        if let Some(db) = self.source.database_at(pos.org, index) {
          index += 1;
          if self.ctx.session.admits(pos.org, db.db_id)
            && let Some(setting_li) = ceiling_setting_li(&db.timeout_ceiling)
          {
            let row = vec![
              datum::oid(db.pg_oid),
              datum::oid(0),
              setting_text_array(&setting_li),
            ];
            return (Some(row), streaming_state(kind, scope, index, 0));
          }
          continue;
        }
        scope += 1;
        index = 0;
      }
    }
    let org_li = role_org_li(self.ctx, self.source, &self.scope_li);
    loop {
      let Some(&org) = org_li.get(scope) else {
        return (None, State::Done);
      };
      let role_li = self.source.role_li(org);
      if let Some(role) = role_li.get(index) {
        index += 1;
        if let Some(setting_li) = ceiling_setting_li(&role.timeout_ceiling) {
          let row = vec![
            datum::oid(0),
            datum::oid(role.pg_oid),
            setting_text_array(&setting_li),
          ];
          return (Some(row), streaming_state(kind, scope, index, 1));
        }
        continue;
      }
      scope += 1;
      index = 0;
    }
  }

  /// Advances one streaming billing or usage view scan.
  pub(in crate::scan) fn step_billing(
    &self,
    kind: BillingKind,
    mut scope: usize,
    mut index: usize,
    inner: usize,
  ) -> (Option<Row>, State) {
    let dummy = CatalogKind::Class;
    match kind {
      BillingKind::OrgUsage => {
        while let Some(pos) = self.scope_li.get(scope).copied() {
          if !self.ctx.session.admits(pos.org, pos.db)
            || self.scope_li[..scope]
              .iter()
              .any(|seen| seen.org == pos.org && self.ctx.session.admits(seen.org, seen.db))
          {
            scope += 1;
            continue;
          }
          let row = org_usage_row(self.source, self.ctx, pos.org);
          return (Some(row), streaming_state(dummy, scope + 1, 0, 0));
        }
        (None, State::Done)
      }
      BillingKind::DatabaseUsage | BillingKind::Current => {
        while let Some(pos) = self.scope_li.get(scope).copied() {
          scope += 1;
          if !self.ctx.session.admits(pos.org, pos.db) {
            continue;
          }
          let row = if matches!(kind, BillingKind::DatabaseUsage) {
            database_usage_row(self.source, self.ctx, pos)
          } else {
            current_row(self.ctx, pos)
          };
          return (Some(row), streaming_state(dummy, scope, 0, 0));
        }
        (None, State::Done)
      }
      BillingKind::UsageHourly => {
        while let Some(pos) = self.scope_li.get(scope).copied() {
          if !self.ctx.session.admits(pos.org, pos.db) {
            scope += 1;
            index = 0;
            continue;
          }
          while let Some(bucket) = self.ctx.usage.bucket_li.get(index) {
            index += 1;
            if bucket.org_id != pos.org || bucket.db_id != pos.db {
              continue;
            }
            let row = hourly_row(bucket);
            return (Some(row), streaming_state(dummy, scope, index, 0));
          }
          scope += 1;
          index = 0;
        }
        (None, State::Done)
      }
      BillingKind::UsageDaily => {
        let mut threshold = decode_day(inner);
        let mut has_threshold = inner != 0;
        while let Some(pos) = self.scope_li.get(scope).copied() {
          if !self.ctx.session.admits(pos.org, pos.db) {
            scope += 1;
            index = 0;
            has_threshold = false;
            threshold = 0;
            continue;
          }
          while let Some(bucket) = self.ctx.usage.bucket_li.get(index) {
            index += 1;
            if bucket.org_id != pos.org || bucket.db_id != pos.db {
              continue;
            }
            let day = day_start(bucket.bucket_start);
            if has_threshold && day <= threshold {
              continue;
            }
            let mut acc = UsageBucket {
              org_id: bucket.org_id,
              db_id: bucket.db_id,
              bucket_start: day,
              ..UsageBucket::default()
            };
            for other in &self.ctx.usage.bucket_li {
              if other.org_id == pos.org
                && other.db_id == pos.db
                && day_start(other.bucket_start) == day
              {
                accumulate_bucket(&mut acc, other);
              }
            }
            let row = daily_row(&acc);
            return (
              Some(row),
              streaming_state(dummy, scope, index, encode_day(day)),
            );
          }
          scope += 1;
          index = 0;
          has_threshold = false;
          threshold = 0;
        }
        (None, State::Done)
      }
      BillingKind::UserUsage if self.lookup.is_point() => {
        let row_li = billing_row_li(kind, self.source, self.ctx, &self.scope_li);
        match row_li.into_iter().nth(index) {
          Some(row) => (Some(row), streaming_state(dummy, 0, index + 1, 0)),
          None => (None, State::Done),
        }
      }
      BillingKind::UserUsage => {
        let session = &self.ctx.session;
        while let Some(summary) = self.ctx.usage.user_summary_li.get(index) {
          let next = index + 1;
          index = next;
          if !session.admits(summary.org_id, session.db_id) {
            continue;
          }
          if !session.is_superuser && session.cap_mask.raw() != 0 && summary.org_id != session.org_id
          {
            continue;
          }
          if session.is_db_scoped()
            && session
              .user_id
              .is_some_and(|user_id| user_id != summary.user_id)
          {
            continue;
          }
          let row = user_usage_row(summary, self.ctx.now_ts);
          return (Some(row), streaming_state(dummy, 0, index, 0));
        }
        let _ = scope;
        (None, State::Done)
      }
    }
  }
}
