//! Binary codecs for extended table ACLs (with grant option + grantor),
//! non-table object ACLs, and non-table object owners.

use anydb_base::{RoleId, TableId};
use anydb_runtime::Result;

use super::wire::{Reader, corrupt, put_len, put_u32, put_u64};
use crate::engine::{ObjAclKind, ObjAclPayload, ObjOwnerPayload, TableAclGrant, TableAclPayload};

pub(super) fn encode_grant_li(w: &mut Vec<u8>, grant_li: &[TableAclGrant]) {
  put_len(w, grant_li.len());
  for grant in grant_li {
    put_u64(w, grant.role_id.get());
    put_u32(w, u32::from(grant.bits));
    put_u32(w, u32::from(grant.grant_option_bits));
    put_u64(w, grant.grantor.get());
  }
}

pub(super) fn decode_grant_li(r: &mut Reader<'_>) -> Result<Vec<TableAclGrant>> {
  let grant_cnt = r.bounded_len(24)?;
  let mut grant_li = Vec::with_capacity(grant_cnt);
  for _ in 0..grant_cnt {
    let role_id = RoleId::new(r.u64()?);
    let bits = u16::try_from(r.u32()?).map_err(|_| corrupt("invalid acl bits"))?;
    let grant_option_bits =
      u16::try_from(r.u32()?).map_err(|_| corrupt("invalid acl grant option bits"))? & bits;
    let grantor = RoleId::new(r.u64()?);
    grant_li.push(TableAclGrant {
      role_id,
      bits,
      grant_option_bits,
      grantor,
    });
  }
  Ok(grant_li)
}

pub(super) fn decode_table_acl_v2(r: &mut Reader<'_>) -> Result<TableAclPayload> {
  let table_id = TableId::new(r.u64()?);
  let grant_li = decode_grant_li(r)?;
  Ok(TableAclPayload { table_id, grant_li })
}

pub(super) fn encode_obj_acl_body(w: &mut Vec<u8>, acl: &ObjAclPayload) {
  w.push(acl.kind.tag());
  put_u64(w, acl.obj_id);
  encode_grant_li(w, &acl.grant_li);
}

pub(super) fn decode_obj_acl(r: &mut Reader<'_>) -> Result<ObjAclPayload> {
  let kind = ObjAclKind::from_tag(r.u8()?).ok_or_else(|| corrupt("invalid object acl kind"))?;
  let obj_id = r.u64()?;
  let grant_li = decode_grant_li(r)?;
  Ok(ObjAclPayload {
    kind,
    obj_id,
    grant_li,
  })
}

pub(super) fn encode_obj_owner_body(w: &mut Vec<u8>, owner: &ObjOwnerPayload) {
  w.push(owner.kind.tag());
  put_u64(w, owner.obj_id);
  put_u64(w, owner.owner_role_id.get());
}

pub(super) fn decode_obj_owner(r: &mut Reader<'_>) -> Result<ObjOwnerPayload> {
  let kind = ObjAclKind::from_tag(r.u8()?).ok_or_else(|| corrupt("invalid object owner kind"))?;
  let obj_id = r.u64()?;
  let owner_role_id = RoleId::new(r.u64()?);
  Ok(ObjOwnerPayload {
    kind,
    obj_id,
    owner_role_id,
  })
}
