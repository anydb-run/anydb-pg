//! Non-routine, non-database object `GRANT` / `REVOKE` resolution and persistence.

use anydb_base::{DatabaseId, RoleId, TableId};
use anydb_pg_parser::{GrantFamily, GrantObject, GrantStmt};
use anydb_spi_kv::KvStore;

pub(super) use super::acl_check::{
  caller_effective_role_id_li, effective_obj_owner, require_db_create, require_schema_create_acl,
  require_schema_create_strict, require_schema_owner_strict, require_type_usage_acl,
};
use super::{
  acl_owner::{
    PRIV_TYPE_USAGE_DEFAULT, build_acl_delta_li, collect_name_li, commit_acl_batch,
    parse_seq_priv_bits, parse_type_priv_bits,
  },
  context::{DdlCtx, node_id_part_li, resolve_object_schema},
  default_acl::parse_table_priv_bits,
  prelude::*,
};
use crate::{
  catalog_store::{AclWriteSpec, AclWriteTarget},
  engine::{
    ObjAclKind, ObjAclTarget, OrgId, PRIV_SCHEMA_ALL, PRIV_SCHEMA_CREATE, PRIV_SCHEMA_USAGE,
    PUBLIC_ROLE_ID, TableAclGrant, TableAclUpdate,
  },
};

enum GrantTarget {
  Table {
    table_id: TableId,
    priv_bits: u16,
    match_any_grantor: bool,
  },
  Obj {
    kind: ObjAclKind,
    obj_id: u64,
    owner: RoleId,
    priv_bits: u16,
    seed_public_bit: u16,
    keep_empty: bool,
    match_any_grantor: bool,
  },
}

enum AclAuthTarget {
  Table(TableId),
  Obj(ObjAclKind, u64),
}

struct TargetCtx<'a, B: KvStore + Clone + 'static> {
  engine: &'a EngineCtx<B>,
  auth: &'a SessionIdentity,
  caller_role_li: &'a [RoleId],
  is_revoke: bool,
  org_id: OrgId,
  db_id: DatabaseId,
}

struct ObjTargetReq<'a> {
  kind: ObjAclKind,
  obj_id: u64,
  owner: RoleId,
  priv_bits: u16,
  seed_public_bit: u16,
  keep_empty: bool,
  name: &'a str,
  is_table_msg: bool,
}

impl<'a, B: KvStore + Clone + 'static> TargetCtx<'a, B> {
  fn new(ctx: &'a DdlCtx<'a, '_, B>, caller_role_li: &'a [RoleId], is_revoke: bool) -> Self {
    Self {
      engine: ctx.engine,
      auth: ctx.auth,
      caller_role_li,
      is_revoke,
      org_id: OrgId::new(ctx.auth.tenant_id.get()),
      db_id: DatabaseId::new(ctx.auth.db_id.get()),
    }
  }

  fn effective_owner(&self, kind: ObjAclKind, obj_id: u64, sid: SchemaId) -> PgResult<RoleId> {
    effective_obj_owner(self.engine, self.org_id, self.db_id, kind, obj_id, sid)
      .ok_or_else(|| internal("missing catalog object owner metadata"))
  }

  fn table(&self, tid: TableId, owner: RoleId, bits: u16, name: &str) -> PgResult<GrantTarget> {
    let check = GrantAuthCheck {
      target: AclAuthTarget::Table(tid),
      owner,
      priv_bits: bits,
      is_revoke: self.is_revoke,
      name,
      is_table_msg: true,
    };
    let match_any_grantor = authorize_grant(self.engine, self.auth, self.caller_role_li, &check)?;
    Ok(GrantTarget::Table {
      table_id: tid,
      priv_bits: bits,
      match_any_grantor,
    })
  }

  fn obj(&self, req: ObjTargetReq<'_>) -> PgResult<GrantTarget> {
    let match_any_grantor = authorize_grant(
      self.engine,
      self.auth,
      self.caller_role_li,
      &GrantAuthCheck {
        target: AclAuthTarget::Obj(req.kind, req.obj_id),
        owner: req.owner,
        priv_bits: req.priv_bits,
        is_revoke: self.is_revoke,
        name: req.name,
        is_table_msg: req.is_table_msg,
      },
    )?;
    Ok(GrantTarget::Obj {
      kind: req.kind,
      obj_id: req.obj_id,
      owner: req.owner,
      priv_bits: req.priv_bits,
      seed_public_bit: req.seed_public_bit,
      keep_empty: req.keep_empty,
      match_any_grantor,
    })
  }

  fn seq(&self, oid: u64, sid: SchemaId, bits: u16, name: &str) -> PgResult<GrantTarget> {
    let owner = self.effective_owner(ObjAclKind::Sequence, oid, sid)?;
    self.obj(ObjTargetReq {
      kind: ObjAclKind::Sequence,
      obj_id: oid,
      owner,
      priv_bits: bits,
      seed_public_bit: 0,
      keep_empty: false,
      name,
      is_table_msg: false,
    })
  }

  fn view(&self, vid: u64, sid: SchemaId, bits: u16, name: &str) -> PgResult<GrantTarget> {
    let owner = self.effective_owner(ObjAclKind::View, vid, sid)?;
    self.obj(ObjTargetReq {
      kind: ObjAclKind::View,
      obj_id: vid,
      owner,
      priv_bits: bits,
      seed_public_bit: 0,
      keep_empty: false,
      name,
      is_table_msg: true,
    })
  }
}

struct GrantAuthCheck<'a> {
  target: AclAuthTarget,
  owner: RoleId,
  priv_bits: u16,
  is_revoke: bool,
  name: &'a str,
  is_table_msg: bool,
}

struct RelPrivCache<'a> {
  priv_li: &'a [String],
  table_bits: Option<u16>,
  seq_bits: Option<u16>,
}

impl<'a> RelPrivCache<'a> {
  fn table(&mut self) -> PgResult<u16> {
    if let Some(bits) = self.table_bits {
      return Ok(bits);
    }
    let bits = parse_table_priv_bits(self.priv_li)?;
    self.table_bits = Some(bits);
    Ok(bits)
  }

  fn seq(&mut self) -> PgResult<u16> {
    if let Some(bits) = self.seq_bits {
      return Ok(bits);
    }
    let bits = parse_seq_priv_bits(self.priv_li)?;
    self.seq_bits = Some(bits);
    Ok(bits)
  }
}

struct RelationLookup<'a, B: KvStore + Clone + 'static> {
  engine: &'a EngineCtx<B>,
  auth: &'a SessionIdentity,
  search_li: &'a [String],
  part_li: &'a [String],
  name: &'a str,
  is_revoke: bool,
  caller_role_li: &'a [RoleId],
  allow_sequence_fallback: bool,
}

/// Validates and applies `GRANT`/`REVOKE` for tables, views, sequences, schemas,
/// and enum types.
pub(super) async fn exec_non_routine_object_grant<B: KvStore + Clone + 'static>(
  ctx: &DdlCtx<'_, '_, B>,
  grant: &GrantStmt,
  grantee_id_li: &[RoleId],
  priv_li: &[String],
) -> PgResult<()> {
  let DdlCtx {
    engine,
    auth,
    budget,
    ..
  } = *ctx;
  if matches!(
    grant.object,
    Some(GrantObject::Function | GrantObject::Language)
  ) || (grant.object == Some(GrantObject::Generic)
    && matches!(
      grant.all_in_schema,
      Some(GrantFamily::Function | GrantFamily::Routine)
    ))
  {
    return Ok(());
  }

  let caller_role_li = caller_effective_role_id_li(engine, auth, budget).await;
  let target_li = resolve_targets(ctx, grant, priv_li, &caller_role_li)?;
  if target_li.is_empty() {
    return Ok(());
  }

  let org_id = OrgId::new(auth.tenant_id.get());
  let db_id = DatabaseId::new(auth.db_id.get());
  let strict_db =
    (!engine.catalog.acl.borrow().is_db_acl_strict(org_id, db_id)).then_some((org_id, db_id));
  let mut spec_li = Vec::new();
  if !grantee_id_li.is_empty() {
    spec_li.reserve(target_li.len());
    for target in target_li {
      if let Some(spec) =
        build_target_write_spec(ctx, grant, grantee_id_li, &caller_role_li, target)
      {
        spec_li.push(spec);
      }
    }
  }
  commit_acl_batch(engine, strict_db, spec_li, budget).await
}

fn resolve_targets<B: KvStore + Clone + 'static>(
  ctx: &DdlCtx<'_, '_, B>,
  grant: &GrantStmt,
  priv_li: &[String],
  caller_role_li: &[RoleId],
) -> PgResult<Vec<GrantTarget>> {
  let DdlCtx {
    engine,
    auth,
    arena,
    search_li,
    ..
  } = *ctx;
  let org_id = OrgId::new(auth.tenant_id.get());
  let db_id = DatabaseId::new(auth.db_id.get());
  let tctx = TargetCtx::new(ctx, caller_role_li, grant.revoke);
  let mut target_li = Vec::new();

  if grant.object == Some(GrantObject::Generic)
    && matches!(
      grant.all_in_schema,
      Some(GrantFamily::Table | GrantFamily::Sequence)
    )
  {
    let is_seq = grant.all_in_schema == Some(GrantFamily::Sequence);
    let seq_bits = if is_seq {
      parse_seq_priv_bits(priv_li)?
    } else {
      parse_table_priv_bits(priv_li)?
    };
    for schema_name in collect_name_li(arena, grant.object_li) {
      let schema = engine
        .catalog
        .dir
        .borrow()
        .schema(org_id, db_id, &schema_name)
        .cloned()
        .ok_or_else(|| PgDiag::new("3F000", format!("schema \"{schema_name}\" does not exist")))?;
      let dir = engine.catalog.dir.borrow();
      if is_seq {
        for seq in dir.sequence_li(org_id, db_id) {
          if seq.meta.schema_id == schema.schema_id {
            let oid = u64::from(seq.meta.pg_oid.get());
            target_li.push(tctx.seq(oid, schema.schema_id, seq_bits, seq.meta.name.as_str())?);
          }
        }
      } else {
        for (_, embed) in dir.table_li(org_id, db_id) {
          if embed.meta.schema_id == schema.schema_id {
            target_li.push(tctx.table(
              embed.meta.table_id,
              embed.meta.owner,
              seq_bits,
              embed.meta.name.as_str(),
            )?);
          }
        }
        for view in dir.view_li(org_id, db_id) {
          if view.meta.schema_id == schema.schema_id {
            target_li.push(tctx.view(
              u64::from(view.meta.view_id),
              schema.schema_id,
              seq_bits,
              view.meta.name.as_str(),
            )?);
          }
        }
      }
    }
    return Ok(target_li);
  }

  let fixed_bits = match grant.object {
    Some(GrantObject::Schema) => Some(parse_schema_priv_bits(priv_li)?),
    Some(GrantObject::Sequence) => Some(parse_seq_priv_bits(priv_li)?),
    Some(GrantObject::Type | GrantObject::Domain) => Some(parse_type_priv_bits(priv_li)?),
    Some(GrantObject::Table) => Some(parse_table_priv_bits(priv_li)?),
    _ => None,
  };
  let mut rel_privs = RelPrivCache {
    priv_li,
    table_bits: (grant.object == Some(GrantObject::Table))
      .then_some(fixed_bits)
      .flatten(),
    seq_bits: None,
  };

  for &id in arena.list_slice(grant.object_li) {
    let part_li = node_id_part_li(arena, id);
    let name = part_li.last().map_or("", String::as_str);
    match grant.object {
      Some(GrantObject::Schema) => {
        let Some(priv_bits) = fixed_bits else {
          continue;
        };
        let schema = engine
          .catalog
          .dir
          .borrow()
          .schema(org_id, db_id, name)
          .cloned()
          .ok_or_else(|| PgDiag::new("3F000", format!("schema \"{name}\" does not exist")))?;
        let seed = if schema.name.as_str() == "public" {
          PRIV_SCHEMA_USAGE
        } else {
          0
        };
        target_li.push(tctx.obj(ObjTargetReq {
          kind: ObjAclKind::Schema,
          obj_id: schema.schema_id.get(),
          owner: schema.owner_role_id,
          priv_bits,
          seed_public_bit: seed,
          keep_empty: true,
          name,
          is_table_msg: false,
        })?);
      }
      Some(GrantObject::Sequence) => {
        let Some(priv_bits) = fixed_bits else {
          continue;
        };
        let seq = resolve_object_schema(engine, auth, &part_li, search_li, |sid, sname| {
          engine
            .catalog
            .dir
            .borrow()
            .sequence_in(org_id, db_id, sid, sname)
            .is_some()
        })
        .and_then(|(sid, sname)| {
          engine
            .catalog
            .dir
            .borrow()
            .sequence_in(org_id, db_id, sid, &sname)
            .cloned()
        })
        .ok_or_else(|| {
          PgDiag::new(
            SQLSTATE_UNDEFINED_OBJECT,
            format!("sequence \"{name}\" does not exist"),
          )
        })?;
        target_li.push(tctx.seq(
          u64::from(seq.meta.pg_oid.get()),
          seq.meta.schema_id,
          priv_bits,
          name,
        )?);
      }
      Some(GrantObject::Type | GrantObject::Domain) => {
        let Some(priv_bits) = fixed_bits else {
          continue;
        };
        let enum_meta = resolve_object_schema(engine, auth, &part_li, search_li, |sid, ename| {
          engine
            .catalog
            .dir
            .borrow()
            .enum_in(org_id, db_id, sid, ename)
            .is_some()
        })
        .and_then(|(sid, ename)| {
          engine
            .catalog
            .dir
            .borrow()
            .enum_in(org_id, db_id, sid, &ename)
            .cloned()
        })
        .ok_or_else(|| {
          PgDiag::new(
            SQLSTATE_UNDEFINED_OBJECT,
            format!("type \"{name}\" does not exist"),
          )
        })?;
        let oid = u64::from(enum_meta.pg_oid);
        let owner = tctx.effective_owner(ObjAclKind::Type, oid, enum_meta.schema_id)?;
        target_li.push(tctx.obj(ObjTargetReq {
          kind: ObjAclKind::Type,
          obj_id: oid,
          owner,
          priv_bits,
          seed_public_bit: PRIV_TYPE_USAGE_DEFAULT,
          keep_empty: true,
          name,
          is_table_msg: false,
        })?);
      }
      Some(GrantObject::Table) => {
        target_li.push(resolve_relation_target(
          &RelationLookup {
            engine,
            auth,
            search_li,
            part_li: &part_li,
            name,
            is_revoke: grant.revoke,
            caller_role_li,
            allow_sequence_fallback: false,
          },
          &mut rel_privs,
        )?);
      }
      Some(GrantObject::Generic) if grant.all_in_schema.is_none() => {
        target_li.push(resolve_relation_target(
          &RelationLookup {
            engine,
            auth,
            search_li,
            part_li: &part_li,
            name,
            is_revoke: grant.revoke,
            caller_role_li,
            allow_sequence_fallback: true,
          },
          &mut rel_privs,
        )?);
      }
      _ => {}
    }
  }
  Ok(target_li)
}

fn resolve_relation_target<B: KvStore + Clone + 'static>(
  req: &RelationLookup<'_, B>,
  privs: &mut RelPrivCache<'_>,
) -> PgResult<GrantTarget> {
  let engine = req.engine;
  let auth = req.auth;
  let org_id = OrgId::new(auth.tenant_id.get());
  let db_id = DatabaseId::new(auth.db_id.get());
  let tctx = TargetCtx {
    engine,
    auth,
    caller_role_li: req.caller_role_li,
    is_revoke: req.is_revoke,
    org_id,
    db_id,
  };
  if let Some((sid, tname)) =
    resolve_object_schema(engine, auth, req.part_li, req.search_li, |sid, rel| {
      engine
        .catalog
        .dir
        .borrow()
        .table_in(org_id, db_id, sid, rel)
        .is_some()
    })
    && let Some(embed) = engine
      .catalog
      .dir
      .borrow()
      .table_in(org_id, db_id, sid, &tname)
  {
    let priv_bits = privs.table()?;
    return tctx.table(embed.meta.table_id, embed.meta.owner, priv_bits, req.name);
  }
  if let Some((sid, vname)) =
    resolve_object_schema(engine, auth, req.part_li, req.search_li, |sid, rel| {
      engine
        .catalog
        .dir
        .borrow()
        .view_in(org_id, db_id, sid, rel)
        .is_some()
    })
    && let Some(view) = engine
      .catalog
      .dir
      .borrow()
      .view_in(org_id, db_id, sid, &vname)
      .cloned()
  {
    let priv_bits = privs.table()?;
    return tctx.view(
      u64::from(view.meta.view_id),
      view.meta.schema_id,
      priv_bits,
      req.name,
    );
  }
  if req.allow_sequence_fallback
    && let Some((sid, sname)) =
      resolve_object_schema(engine, auth, req.part_li, req.search_li, |sid, rel| {
        engine
          .catalog
          .dir
          .borrow()
          .sequence_in(org_id, db_id, sid, rel)
          .is_some()
      })
    && let Some(seq) = engine
      .catalog
      .dir
      .borrow()
      .sequence_in(org_id, db_id, sid, &sname)
      .cloned()
  {
    let priv_bits = privs.seq()?;
    return tctx.seq(
      u64::from(seq.meta.pg_oid.get()),
      seq.meta.schema_id,
      priv_bits,
      req.name,
    );
  }
  Err(pg_error(
    SQLSTATE_UNDEFINED_TABLE,
    format!("relation \"{}\" does not exist", req.name),
  ))
}

fn build_target_write_spec<B: KvStore + Clone + 'static>(
  ctx: &DdlCtx<'_, '_, B>,
  grant: &GrantStmt,
  grantee_id_li: &[RoleId],
  caller_role_li: &[RoleId],
  target: GrantTarget,
) -> Option<AclWriteSpec> {
  let org_id = OrgId::new(ctx.auth.tenant_id.get());
  let db_id = DatabaseId::new(ctx.auth.db_id.get());
  let (priv_bits, match_any, seed_owner, write_target) = match target {
    GrantTarget::Table {
      table_id,
      priv_bits,
      match_any_grantor,
    } => (
      priv_bits,
      match_any_grantor,
      None,
      AclWriteTarget::Table {
        org_id,
        db_id,
        table_id,
      },
    ),
    GrantTarget::Obj {
      kind,
      obj_id,
      owner,
      priv_bits,
      seed_public_bit,
      keep_empty,
      match_any_grantor,
    } => (
      priv_bits,
      match_any_grantor,
      (seed_public_bit != 0).then_some((seed_public_bit, owner)),
      AclWriteTarget::Obj {
        target: ObjAclTarget {
          org_id,
          db_id,
          kind,
          obj_id,
        },
        keep_empty,
      },
    ),
  };
  if priv_bits == 0 {
    return None;
  }
  let delta_li = build_acl_delta_li(grantee_id_li, caller_role_li, priv_bits, grant, match_any);
  let update = match seed_owner {
    Some((seed_public_bit, owner)) => TableAclUpdate::SeedAndDelta {
      seed_li: vec![TableAclGrant {
        role_id: PUBLIC_ROLE_ID,
        bits: seed_public_bit,
        grant_option_bits: 0,
        grantor: owner,
      }],
      delta_li,
    },
    None => TableAclUpdate::DeltaList(delta_li),
  };
  Some(AclWriteSpec {
    target: write_target,
    update,
  })
}

fn authorize_grant<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  caller_role_li: &[RoleId],
  check: &GrantAuthCheck<'_>,
) -> PgResult<bool> {
  if auth.is_superuser || caller_role_li.contains(&check.owner) {
    return Ok(true);
  }
  let org_id = OrgId::new(auth.tenant_id.get());
  let db_id = DatabaseId::new(auth.db_id.get());
  let acl = engine.catalog.acl.borrow();
  let grant_opt = caller_role_li.iter().fold(0_u16, |acc, &rid| {
    acc
      | match check.target {
        AclAuthTarget::Table(tid) => acl.table_grant_option_bits(org_id, db_id, tid, rid),
        AclAuthTarget::Obj(kind, oid) => acl.obj_grant_option_bits(org_id, db_id, kind, oid, rid),
      }
  });
  let granted_bits = if check.is_revoke {
    let list = match check.target {
      AclAuthTarget::Table(tid) => acl.table_acl_grant_li(org_id, db_id, tid),
      AclAuthTarget::Obj(kind, oid) => acl.obj_acl_grant_li(org_id, db_id, kind, oid),
    };
    list
      .iter()
      .filter(|item| caller_role_li.contains(&item.grantor))
      .fold(0_u16, |acc, item| acc | item.bits)
  } else {
    0
  };
  let ok = if check.is_revoke {
    ((grant_opt | granted_bits) & check.priv_bits) == check.priv_bits
  } else {
    (grant_opt & check.priv_bits) == check.priv_bits
  };
  if ok {
    Ok(false)
  } else {
    let msg = if check.is_table_msg {
      format!("must be owner of table {}", check.name)
    } else {
      format!("must be owner of {}", check.name)
    };
    Err(pg_error(SQLSTATE_INSUFFICIENT_PRIVILEGE, msg))
  }
}

fn parse_schema_priv_bits(priv_li: &[String]) -> PgResult<u16> {
  super::acl_owner::parse_priv_bitmap(priv_li, |name| match name {
    "all" | "all privileges" => Some(PRIV_SCHEMA_ALL),
    "usage" => Some(PRIV_SCHEMA_USAGE),
    "create" => Some(PRIV_SCHEMA_CREATE),
    _ => None,
  })
}
