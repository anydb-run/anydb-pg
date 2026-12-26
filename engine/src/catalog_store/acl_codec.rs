//! `icode` codecs for table/object ACL grants and object ownership records.

use anydb_base::{RoleId, TableId};

use super::codec::corrupt;
use crate::{
  Result,
  engine::{ObjAclKind, ObjAclPayload, ObjOwnerPayload, TableAclGrant, TableAclPayload},
};

#[derive(Debug, Default, icode::Encode, icode::Decode)]
pub(super) struct AclGrantWire(pub u64, pub u16, pub u16, #[icode(default)] pub u64);

pub(super) type TableAclWire = (u64, Vec<AclGrantWire>);
pub(super) type ObjAclWire = (u8, u64, Vec<AclGrantWire>);
pub(super) type ObjOwnerWire = (u8, u64, u64);

fn to_grants(li: &[TableAclGrant]) -> Vec<AclGrantWire> {
  li.iter()
    .map(|g| {
      AclGrantWire(
        g.role_id.get(),
        g.bits,
        g.grant_option_bits,
        g.grantor.get(),
      )
    })
    .collect()
}

fn from_grants(li: Vec<AclGrantWire>) -> Vec<TableAclGrant> {
  li.into_iter()
    .map(|g| TableAclGrant {
      role_id: RoleId::new(g.0),
      bits: g.1,
      grant_option_bits: g.2 & g.1,
      grantor: RoleId::new(g.3),
    })
    .collect()
}

pub(super) fn table_acl_to_wire(a: &TableAclPayload) -> TableAclWire {
  (a.table_id.get(), to_grants(&a.grant_li))
}

pub(super) fn table_acl_from_wire((tid, li): TableAclWire) -> TableAclPayload {
  TableAclPayload {
    table_id: TableId::new(tid),
    grant_li: from_grants(li),
  }
}

pub(super) fn obj_acl_to_wire(a: &ObjAclPayload) -> ObjAclWire {
  (a.kind.tag(), a.obj_id, to_grants(&a.grant_li))
}

pub(super) fn obj_acl_from_wire((k, id, li): ObjAclWire) -> Result<ObjAclPayload> {
  let kind = ObjAclKind::from_tag(k).ok_or_else(|| corrupt("invalid object acl kind"))?;
  Ok(ObjAclPayload {
    kind,
    obj_id: id,
    grant_li: from_grants(li),
  })
}

pub(super) fn obj_owner_to_wire(o: &ObjOwnerPayload) -> ObjOwnerWire {
  (o.kind.tag(), o.obj_id, o.owner_role_id.get())
}

pub(super) fn obj_owner_from_wire((k, id, owner): ObjOwnerWire) -> Result<ObjOwnerPayload> {
  let kind = ObjAclKind::from_tag(k).ok_or_else(|| corrupt("invalid object owner kind"))?;
  Ok(ObjOwnerPayload {
    kind,
    obj_id: id,
    owner_role_id: RoleId::new(owner),
  })
}
