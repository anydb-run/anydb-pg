//! Row loaders for each `anydb.*` relation preload.

use super::*;

/// Readable column count of `anydb.db`.
const DB_READ_COL_LEN: usize = 7;
/// Index of `dedicated_db` in the readable `anydb.org_user` row.
const USER_READ_DEDICATED_DB_IDX: usize = 5;
/// Index of `role_id` in the readable `anydb.org_user` row.
const USER_READ_ROLE_ID_IDX: usize = 6;
/// Readable column count of `anydb.org_user`.
const USER_READ_COL_LEN: usize = 7;

fn opt_int8(value: Option<u64>) -> OwnedDatum {
  value.map_or(OwnedDatum::Null, |raw| OwnedDatum::Int8(raw as i64))
}

/// Keeps only the readable columns declared by `anydb.db`.
fn db_row(db: DbView) -> DataRow {
  let mut row = db_view_row(db);
  row.truncate(DB_READ_COL_LEN);
  row
}

fn bound_role_id(role_li: &[anydb_org::OrgRole], user_id: UserId) -> Option<u64> {
  role_li
    .iter()
    .find(|role| role.user_id == Some(user_id))
    .map(|role| role.role_id.get())
}

/// Builds one `anydb.org_user` row with the real binding columns filled in.
fn user_row(user: UserView, dedicated_db: Option<u64>, role_id: Option<u64>) -> DataRow {
  let mut row = user_view_row(user);
  row.truncate(USER_READ_COL_LEN);
  row[USER_READ_DEDICATED_DB_IDX] = opt_int8(dedicated_db);
  row[USER_READ_ROLE_ID_IDX] = opt_int8(role_id);
  row
}

pub(super) async fn load_org_row_li<B: KvClient + Clone + 'static>(
  plane: &TiKvAdminPlane<B>,
  identity: &AdminIdentity,
  filter: &AdminScanFilter,
  budget: TimeoutBudget,
) -> PgResult<Vec<DataRow>> {
  let mut sink = RowSink::new(filter.limit);
  if let Some(raw) = filter.org_id {
    if !identity.is_platform_admin() && raw != identity.org_id.get() {
      return Ok(sink.into_vec());
    }
    let org = plane
      .org_view(identity, OrgId::new(raw), budget)
      .await
      .map_err(admin_err_diag)?;
    if let Some(org) = org {
      sink.push(org_view_row(org))?;
    }
    return Ok(sink.into_vec());
  }
  let mut after = None;
  loop {
    if sink.done() {
      break;
    }
    let page = plane
      .org_list_page(identity, after, sink.request_limit(), budget)
      .await
      .map_err(admin_err_diag)?;
    let more = page.next.is_some();
    let last_id = page.item_li.last().map(|item| item.org_id);
    for org in page.item_li {
      if sink.push(org_view_row(org))? {
        return Ok(sink.into_vec());
      }
    }
    if !more {
      break;
    }
    after = last_id;
    if after.is_none() {
      break;
    }
  }
  Ok(sink.into_vec())
}

pub(super) async fn load_db_row_li<B: KvClient + Clone + 'static>(
  plane: &TiKvAdminPlane<B>,
  identity: &AdminIdentity,
  filter: &AdminScanFilter,
  budget: TimeoutBudget,
) -> PgResult<Vec<DataRow>> {
  let mut sink = RowSink::new(filter.limit);
  if let Some(raw_db) = filter.db_id {
    let db_id = DatabaseId::new(raw_db);
    let Some(owner) = plane
      .org_store()
      .org_of_db(db_id, budget)
      .await
      .map_err(org_err_diag)?
    else {
      return Ok(sink.into_vec());
    };
    if !identity.is_platform_admin() && owner != identity.org_id {
      return Ok(sink.into_vec());
    }
    if filter
      .org_id
      .is_some_and(|org_id| org_id != owner.get())
    {
      return Ok(sink.into_vec());
    }
    let Some(entry) = plane
      .org_store()
      .get_db_resource_entry(owner, db_id, budget)
      .await
      .map_err(org_err_diag)?
    else {
      return Ok(sink.into_vec());
    };
    let default_li = plane
      .org_store()
      .default_user_li(from_ref(&entry), budget)
      .await
      .map_err(org_err_diag)?;
    let default_user = default_li
      .into_iter()
      .next()
      .flatten()
      .map(|user_id| user_id.get());
    sink.push(db_row(DbView::from_entry(&entry, default_user)))?;
    return Ok(sink.into_vec());
  }
  let mut org_cursor = OrgIdCursor::new(plane, identity, filter.org_id);
  while let Some(org_raw) = org_cursor.next(budget).await? {
    let oid = Some(OrgId::new(org_raw));
    let mut after = None;
    loop {
      if sink.done() {
        break;
      }
      let page = plane
        .db_list_page(identity, oid, after, sink.request_limit(), budget)
        .await
        .map_err(admin_err_diag)?;
      let more = page.next.is_some();
      let last_id = page.item_li.last().map(|item| item.db_id);
      for db in page.item_li {
        if sink.push(db_row(db))? {
          return Ok(sink.into_vec());
        }
      }
      if !more {
        break;
      }
      after = last_id;
      if after.is_none() {
        break;
      }
    }
  }
  Ok(sink.into_vec())
}

pub(super) async fn load_user_row_li<B: KvClient + Clone + 'static>(
  plane: &TiKvAdminPlane<B>,
  identity: &AdminIdentity,
  filter: &AdminScanFilter,
  budget: TimeoutBudget,
) -> PgResult<Vec<DataRow>> {
  let mut sink = RowSink::new(filter.limit);
  if let Some(raw_uid) = filter.user_id {
    let user_id = UserId::new(raw_uid);
    let Some(owner) = plane
      .org_store()
      .org_of_user(user_id, budget)
      .await
      .map_err(org_err_diag)?
    else {
      return Ok(sink.into_vec());
    };
    if !identity.is_platform_admin() && owner != identity.org_id {
      return Ok(sink.into_vec());
    }
    if filter
      .org_id
      .is_some_and(|org_id| org_id != owner.get())
    {
      return Ok(sink.into_vec());
    }
    let Some(record) = plane
      .org_store()
      .get_user(owner, user_id, budget)
      .await
      .map_err(org_err_diag)?
    else {
      return Ok(sink.into_vec());
    };
    let meta = plane
      .org_store()
      .get_org(owner, budget)
      .await
      .map_err(org_err_diag)?;
    let role_li = plane
      .org_store()
      .list_role_li(owner, budget)
      .await
      .map_err(org_err_diag)?;
    let now_us = plane
      .org_store()
      .tso_us()
      .await
      .map_err(org_err_diag)?;
    let view = UserView::from_record(&record, &role_li, meta.as_ref(), now_us);
    let dedicated_db = record.dedicated_db_id.map(|db| db.get());
    let role_id = bound_role_id(&role_li, record.user_id);
    sink.push(user_row(view, dedicated_db, role_id))?;
    return Ok(sink.into_vec());
  }
  let mut org_cursor = OrgIdCursor::new(plane, identity, filter.org_id);
  while let Some(org_raw) = org_cursor.next(budget).await? {
    let org_id = OrgId::new(org_raw);
    let oid = Some(org_id);
    let mut role_cache = None;
    let mut after = None;
    loop {
      if sink.done() {
        break;
      }
      let page = plane
        .user_list_page(identity, oid, after, sink.request_limit(), budget)
        .await
        .map_err(admin_err_diag)?;
      let more = page.next.is_some();
      let last_id = page.item_li.last().map(|item| item.user_id);
      if role_cache.is_none() && !page.item_li.is_empty() {
        role_cache = Some(
          plane
            .org_store()
            .list_role_li(org_id, budget)
            .await
            .map_err(org_err_diag)?,
        );
      }
      for user in page.item_li {
        let uid = UserId::new(user.user_id);
        let record = plane
          .org_store()
          .get_user(org_id, uid, budget)
          .await
          .map_err(org_err_diag)?;
        let dedicated_db = record
          .as_ref()
          .and_then(|record| record.dedicated_db_id)
          .map(|db| db.get());
        let role_id = role_cache
          .as_deref()
          .and_then(|role_li| bound_role_id(role_li, uid));
        if sink.push(user_row(user, dedicated_db, role_id))? {
          return Ok(sink.into_vec());
        }
      }
      if !more {
        break;
      }
      after = last_id;
      if after.is_none() {
        break;
      }
    }
  }
  Ok(sink.into_vec())
}

pub(super) async fn load_grant_row_li<B: KvClient + Clone + 'static>(
  plane: &TiKvAdminPlane<B>,
  identity: &AdminIdentity,
  filter: &AdminScanFilter,
  budget: TimeoutBudget,
) -> PgResult<Vec<DataRow>> {
  let mut sink = RowSink::new(filter.limit);
  let mut org_cursor = OrgIdCursor::new(plane, identity, filter.org_id);
  while let Some(org_raw) = org_cursor.next(budget).await? {
    if sink.done() {
      break;
    }
    let grant_li = plane
      .db_grant_list(identity, Some(OrgId::new(org_raw)), budget)
      .await
      .map_err(admin_err_diag)?;
    for grant in grant_li {
      if filter.db_id.is_some_and(|db_id| grant.db_id != db_id) {
        continue;
      }
      if filter.user_id.is_some_and(|user_id| grant.user_id != user_id) {
        continue;
      }
      let row = vec![
        OwnedDatum::Int8(grant.org_id as i64),
        OwnedDatum::Int8(grant.db_id as i64),
        OwnedDatum::Int8(grant.user_id as i64),
      ];
      if sink.push(row)? {
        return Ok(sink.into_vec());
      }
    }
  }
  Ok(sink.into_vec())
}

pub(super) async fn load_cpu_group_row_li<B: KvClient + Clone + 'static>(
  plane: &TiKvAdminPlane<B>,
  filter: &AdminScanFilter,
  budget: TimeoutBudget,
) -> PgResult<Vec<DataRow>> {
  let mut sink = RowSink::new(filter.limit);
  if let Some(group_id) = filter.group_id {
    let group = plane
      .get_group(group_id, budget)
      .await
      .map_err(admin_err_diag)?;
    if let Some(CpuGroup { group_id, cpu_ms }) = group {
      sink.push(vec![
        OwnedDatum::Int4(group_id as i32),
        OwnedDatum::Int4(cpu_ms as i32),
      ])?;
    }
    return Ok(sink.into_vec());
  }
  let mut after = None;
  loop {
    if sink.done() {
      break;
    }
    let page = plane
      .list_group_page(after, sink.request_limit(), budget)
      .await
      .map_err(admin_err_diag)?;
    let more = page.next.is_some();
    let last_id = page.item_li.last().map(|item| item.group_id);
    for group in page.item_li {
      if sink.push(vec![
        OwnedDatum::Int4(group.group_id as i32),
        OwnedDatum::Int4(group.cpu_ms as i32),
      ])? {
        return Ok(sink.into_vec());
      }
    }
    if !more {
      break;
    }
    after = last_id;
    if after.is_none() {
      break;
    }
  }
  Ok(sink.into_vec())
}

pub(super) async fn load_org_cpu_group_row_li<B: KvClient + Clone + 'static>(
  plane: &TiKvAdminPlane<B>,
  identity: &AdminIdentity,
  filter: &AdminScanFilter,
  budget: TimeoutBudget,
) -> PgResult<Vec<DataRow>> {
  let mut sink = RowSink::new(filter.limit);
  if !identity.is_platform_admin()
    && filter
      .org_id
      .is_some_and(|org_id| org_id != identity.org_id.get())
  {
    return Ok(sink.into_vec());
  }
  let item_li = plane
    .list_org_group(identity, filter.org_id.map(OrgId::new), budget)
    .await
    .map_err(admin_err_diag)?;
  for item in item_li {
    if filter
      .group_id
      .is_some_and(|group_id| item.group_id != group_id)
    {
      continue;
    }
    if sink.push(vec![
      OwnedDatum::Int8(item.org_id as i64),
      OwnedDatum::Int4(item.group_id as i32),
    ])? {
      break;
    }
  }
  Ok(sink.into_vec())
}

pub(super) async fn load_user_cpu_group_row_li<B: KvClient + Clone + 'static>(
  plane: &TiKvAdminPlane<B>,
  identity: &AdminIdentity,
  filter: &AdminScanFilter,
  budget: TimeoutBudget,
) -> PgResult<Vec<DataRow>> {
  let mut sink = RowSink::new(filter.limit);
  if !identity.is_platform_admin()
    && filter
      .org_id
      .is_some_and(|org_id| org_id != identity.org_id.get())
  {
    return Ok(sink.into_vec());
  }
  let item_li = plane
    .list_user_group(
      identity,
      filter.org_id.map(OrgId::new),
      filter.user_id.map(UserId::new),
      budget,
    )
    .await
    .map_err(admin_err_diag)?;
  for item in item_li {
    if filter
      .group_id
      .is_some_and(|group_id| item.group_id != group_id)
    {
      continue;
    }
    if sink.push(vec![
      OwnedDatum::Int8(item.org_id as i64),
      OwnedDatum::Int8(item.user_id as i64),
      OwnedDatum::Int4(item.group_id as i32),
    ])? {
      break;
    }
  }
  Ok(sink.into_vec())
}

pub(super) async fn load_frozen_row_li<B: KvClient + Clone + 'static>(
  plane: &TiKvAdminPlane<B>,
  identity: &AdminIdentity,
  filter: &AdminScanFilter,
  budget: TimeoutBudget,
) -> PgResult<Vec<DataRow>> {
  let mut sink = RowSink::new(filter.limit);
  let cap = if filter.limit.is_some() {
    sink.cap()
  } else {
    ADMIN_PRELOAD_MAX_ROWS.saturating_add(1)
  };
  let row_li = plane
    .scan_frozen_filtered(
      identity,
      filter.org_id,
      filter.login.as_deref(),
      cap,
      budget,
    )
    .await
    .map_err(admin_err_diag)?;
  if filter.limit.is_none() && row_li.len() > ADMIN_PRELOAD_MAX_ROWS {
    return Err(preload_limit_err());
  }
  for item in row_li {
    if sink.push(vec![
      OwnedDatum::Text(item.login.into()),
      OwnedDatum::Bool(true),
      OwnedDatum::Int8(item.org_id as i64),
    ])? {
      break;
    }
  }
  Ok(sink.into_vec())
}

pub(super) async fn load_usage_row_li<B: KvClient + Clone + 'static>(
  plane: &TiKvAdminPlane<B>,
  identity: &AdminIdentity,
  filter: &AdminScanFilter,
  budget: TimeoutBudget,
) -> PgResult<Vec<DataRow>> {
  let mut sink = RowSink::new(filter.limit);
  let mut org_cursor = OrgIdCursor::new(plane, identity, filter.org_id);
  while let Some(org_raw) = org_cursor.next(budget).await? {
    let oid = Some(OrgId::new(org_raw));
    if filter.user_id.is_none() {
      let mut after: Option<Vec<u8>> = None;
      loop {
        if sink.done() {
          return Ok(sink.into_vec());
        }
        let page = plane
          .scan_usage_manifest(AdminScanReq {
            identity,
            org_id: oid,
            month: filter.month,
            after: after.as_deref(),
            limit: sink.request_limit(),
            budget,
          })
          .await
          .map_err(admin_err_diag)?;
        let next = page.next;
        for row in page.item_li {
          let UsageManifestRow {
            org_id,
            month,
            field,
            manifest,
          } = row;
          let encoded =
            sonic_rs::to_string(&manifest).map_err(|err| admin_err_diag(err.into()))?;
          let row = vec![
            OwnedDatum::Int8(org_id as i64),
            OwnedDatum::Int4(month as i32),
            OwnedDatum::Null,
            OwnedDatum::Text(field.into()),
            OwnedDatum::Text(encoded.into()),
          ];
          if sink.push(row)? {
            return Ok(sink.into_vec());
          }
        }
        let Some(next) = next else {
          break;
        };
        if sink.more_pages()? {
          return Ok(sink.into_vec());
        }
        after = Some(next);
      }
    }
    let mut after: Option<Vec<u8>> = None;
    loop {
      if sink.done() {
        return Ok(sink.into_vec());
      }
      let page = plane
        .scan_usage_detail(UsageDetailScanReq {
          identity,
          org_id: oid,
          month: filter.month,
          user_id: filter.user_id.map(UserId::new),
          after: after.as_deref(),
          limit: sink.request_limit(),
          budget,
        })
        .await
        .map_err(admin_err_diag)?;
      let next = page.next;
      for row in page.item_li {
        let UsageDetailRow {
          org_id,
          month,
          user_id,
          field,
          detail,
        } = row;
        let encoded = sonic_rs::to_string(&detail).map_err(|err| admin_err_diag(err.into()))?;
        let row = vec![
          OwnedDatum::Int8(org_id as i64),
          OwnedDatum::Int4(month as i32),
          OwnedDatum::Int8(user_id as i64),
          OwnedDatum::Text(field.into()),
          OwnedDatum::Text(encoded.into()),
        ];
        if sink.push(row)? {
          return Ok(sink.into_vec());
        }
      }
      let Some(next) = next else {
        break;
      };
      if sink.more_pages()? {
        return Ok(sink.into_vec());
      }
      after = Some(next);
    }
  }
  Ok(sink.into_vec())
}

pub(super) async fn load_bill_row_li<B: KvClient + Clone + 'static>(
  plane: &TiKvAdminPlane<B>,
  identity: &AdminIdentity,
  filter: &AdminScanFilter,
  budget: TimeoutBudget,
) -> PgResult<Vec<DataRow>> {
  let mut sink = RowSink::new(filter.limit);
  let mut org_cursor = OrgIdCursor::new(plane, identity, filter.org_id);
  while let Some(org_raw) = org_cursor.next(budget).await? {
    let oid = Some(OrgId::new(org_raw));
    let mut after: Option<Vec<u8>> = None;
    loop {
      if sink.done() {
        return Ok(sink.into_vec());
      }
      let page = plane
        .scan_bill_page(AdminScanReq {
          identity,
          org_id: oid,
          month: filter.month,
          after: after.as_deref(),
          limit: sink.request_limit(),
          budget,
        })
        .await
        .map_err(admin_err_diag)?;
      let next = page.next;
      for row in page.item_li {
        let BillEntryRow {
          org_id,
          month,
          field,
          bill,
        } = row;
        let encoded = sonic_rs::to_string(&bill).map_err(|err| admin_err_diag(err.into()))?;
        let row = vec![
          OwnedDatum::Int8(org_id as i64),
          OwnedDatum::Int4(month as i32),
          OwnedDatum::Text(field.into()),
          OwnedDatum::Text(encoded.into()),
        ];
        if sink.push(row)? {
          return Ok(sink.into_vec());
        }
      }
      let Some(next) = next else {
        break;
      };
      if sink.more_pages()? {
        return Ok(sink.into_vec());
      }
      after = Some(next);
    }
  }
  Ok(sink.into_vec())
}

pub(super) async fn load_payment_row_li<B: KvClient + Clone + 'static>(
  plane: &TiKvAdminPlane<B>,
  identity: &AdminIdentity,
  filter: &AdminScanFilter,
  budget: TimeoutBudget,
) -> PgResult<Vec<DataRow>> {
  let mut sink = RowSink::new(filter.limit);
  let mut org_cursor = OrgIdCursor::new(plane, identity, filter.org_id);
  while let Some(org_raw) = org_cursor.next(budget).await? {
    let oid = Some(OrgId::new(org_raw));
    let mut after: Option<Vec<u8>> = None;
    loop {
      if sink.done() {
        return Ok(sink.into_vec());
      }
      let page = plane
        .scan_payment_page(AdminScanReq {
          identity,
          org_id: oid,
          month: filter.month,
          after: after.as_deref(),
          limit: sink.request_limit(),
          budget,
        })
        .await
        .map_err(admin_err_diag)?;
      let next = page.next;
      for row in page.item_li {
        let PaymentEntryRow {
          org_id,
          month,
          transaction,
          payment,
        } = row;
        let encoded = sonic_rs::to_string(&payment).map_err(|err| admin_err_diag(err.into()))?;
        let row = vec![
          OwnedDatum::Int8(org_id as i64),
          OwnedDatum::Int4(month as i32),
          OwnedDatum::Text(transaction.into()),
          OwnedDatum::Text(encoded.into()),
        ];
        if sink.push(row)? {
          return Ok(sink.into_vec());
        }
      }
      let Some(next) = next else {
        break;
      };
      if sink.more_pages()? {
        return Ok(sink.into_vec());
      }
      after = Some(next);
    }
  }
  Ok(sink.into_vec())
}

pub(super) async fn load_org_weight_row_li<B: KvClient + Clone + 'static>(
  plane: &TiKvAdminPlane<B>,
  identity: &AdminIdentity,
  filter: &AdminScanFilter,
  budget: TimeoutBudget,
) -> PgResult<Vec<DataRow>> {
  let mut sink = RowSink::new(filter.limit);
  let mut org_cursor = OrgIdCursor::new(plane, identity, filter.org_id);
  while let Some(org_raw) = org_cursor.next(budget).await? {
    if sink.done() {
      break;
    }
    let weight = plane
      .effective_org_weight(OrgId::new(org_raw), budget)
      .await
      .map_err(admin_err_diag)?;
    let row = vec![
      OwnedDatum::Int8(org_raw as i64),
      OwnedDatum::Int4(i32::try_from(weight.get()).unwrap_or(i32::MAX)),
    ];
    if sink.push(row)? {
      break;
    }
  }
  Ok(sink.into_vec())
}
