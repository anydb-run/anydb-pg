use super::*;

fn setting_text_array(item_li: &[String]) -> OwnedDatum {
  let ref_li: Vec<&str> = item_li.iter().map(String::as_str).collect();
  SqlArray::from_text_slice(&ref_li).map_or(OwnedDatum::Null, OwnedDatum::Array)
}

impl<S: MetaSource> VirtualSysTableScan<'_, S> {
  /// Advances one streaming `pg_auth_members` scan with `O(R + M)` org indexing.
  pub(in crate::scan) fn step_auth_member(
    &self,
    mut cursor: AuthMemberCursor,
  ) -> (Option<Row>, State) {
    loop {
      let Some(&org) = cursor.org_li.get(cursor.org_index) else {
        return (None, State::Done);
      };
      let pair_li = self.source.role_member_li(org);
      if !cursor.loaded {
        cursor.oid_by_name = if pair_li.is_empty() {
          HashMap::default()
        } else {
          role_oid_map(self.source.role_li(org))
        };
        cursor.index = 0;
        cursor.loaded = true;
      }
      if let Some((grant, member)) = pair_li.get(cursor.index) {
        cursor.index += 1;
        if let Some(row) = auth_member_row(
          &cursor.oid_by_name,
          grant.as_str(),
          member.as_str(),
          self.lookup.oid,
        ) {
          return (Some(row), State::AuthMember(Box::new(cursor)));
        }
        continue;
      }
      cursor.org_index += 1;
      cursor.loaded = false;
      cursor.oid_by_name.clear();
      cursor.index = 0;
    }
  }

  /// Advances one streaming role or `pg_authid` scan using precomputed `org_li`.
  pub(in crate::scan) fn step_role(&self, mut cursor: RoleCursor) -> (Option<Row>, State) {
    if cursor.kind == CatalogKind::AuthId && !self.ctx.session.is_superuser {
      return (None, State::Done);
    }
    let login_only = cursor.kind == CatalogKind::Role && self.spec.name == "pg_user";
    loop {
      let Some(&org) = cursor.org_li.get(cursor.org_index) else {
        return (None, State::Done);
      };
      let role_li = self.source.role_li(org);
      if let Some(role) = role_li.get(cursor.index) {
        cursor.index += 1;
        if !login_only || role.can_login {
          let row = role_row_for(cursor.kind, self.spec.name, role);
          return (Some(row), State::Role(Box::new(cursor)));
        }
        continue;
      }
      cursor.org_index += 1;
      cursor.index = 0;
    }
  }

  /// Advances one streaming `pg_db_role_setting` scan using precomputed org lists.
  pub(in crate::scan) fn step_db_role_setting(
    &self,
    mut cursor: DbRoleSettingCursor,
  ) -> (Option<Row>, State) {
    if !cursor.in_roles {
      loop {
        let Some(&org) = cursor.db_org_li.get(cursor.org_index) else {
          cursor.in_roles = true;
          cursor.org_index = 0;
          cursor.index = 0;
          break;
        };
        if let Some(db) = self.source.database_at(org, cursor.index) {
          cursor.index += 1;
          if self.ctx.session.admits(org, db.db_id)
            && let Some(setting_li) = ceiling_setting_li(&db.timeout_ceiling)
          {
            let row = vec![
              datum::oid(db.pg_oid),
              datum::oid(0),
              setting_text_array(&setting_li),
            ];
            return (Some(row), State::DbRoleSetting(Box::new(cursor)));
          }
          continue;
        }
        cursor.org_index += 1;
        cursor.index = 0;
      }
    }
    loop {
      let Some(&org) = cursor.role_org_li.get(cursor.org_index) else {
        return (None, State::Done);
      };
      let role_li = self.source.role_li(org);
      if let Some(role) = role_li.get(cursor.index) {
        cursor.index += 1;
        if let Some(setting_li) = ceiling_setting_li(&role.timeout_ceiling) {
          let row = vec![
            datum::oid(0),
            datum::oid(role.pg_oid),
            setting_text_array(&setting_li),
          ];
          return (Some(row), State::DbRoleSetting(Box::new(cursor)));
        }
        continue;
      }
      cursor.org_index += 1;
      cursor.index = 0;
    }
  }

  /// Advances one streaming billing or usage view scan.
  pub(in crate::scan) fn step_billing(&self, mut cursor: BillingCursor) -> (Option<Row>, State) {
    match cursor.kind {
      BillingKind::OrgUsage => {
        let Some(&org) = cursor.org_li.get(cursor.scope_index) else {
          return (None, State::Done);
        };
        cursor.scope_index += 1;
        let row = org_usage_row(self.source, self.ctx, org);
        (Some(row), State::Billing(Box::new(cursor)))
      }
      BillingKind::DatabaseUsage | BillingKind::Current => {
        while let Some(pos) = self.scope_li.get(cursor.scope_index).copied() {
          cursor.scope_index += 1;
          if !self.ctx.session.admits(pos.org, pos.db) {
            continue;
          }
          let row = if matches!(cursor.kind, BillingKind::DatabaseUsage) {
            database_usage_row(self.source, self.ctx, pos)
          } else {
            current_row(self.ctx, pos)
          };
          return (Some(row), State::Billing(Box::new(cursor)));
        }
        (None, State::Done)
      }
      BillingKind::UsageHourly => {
        while let Some(bucket) = self.ctx.usage.bucket_li.get(cursor.index) {
          cursor.index += 1;
          if !cursor
            .scope_set
            .contains(&(bucket.org_id.get(), bucket.db_id.get()))
          {
            continue;
          }
          let row = hourly_row(bucket);
          return (Some(row), State::Billing(Box::new(cursor)));
        }
        (None, State::Done)
      }
      BillingKind::UsageDaily => (None, State::Done),
      BillingKind::UserUsage => {
        let session = &self.ctx.session;
        while let Some(summary) = self.ctx.usage.user_summary_li.get(cursor.index) {
          cursor.index += 1;
          if !session.admits(summary.org_id, session.db_id) {
            continue;
          }
          if !session.is_superuser
            && session.cap_mask.raw() != 0
            && summary.org_id != session.org_id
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
          return (Some(row), State::Billing(Box::new(cursor)));
        }
        (None, State::Done)
      }
    }
  }
}
