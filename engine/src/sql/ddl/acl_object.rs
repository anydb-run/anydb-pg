//! Non-routine, non-database object `GRANT` / `REVOKE` resolution and persistence.

use anydb_base::{DatabaseId, RoleId, TableId};
use anydb_pg_parser::{GrantFamily, GrantObject, GrantStmt};
use anydb_spi_kv::KvStore;

pub(super) use super::acl_check::{
  caller_effective_role_id_li, effective_obj_owner, require_db_create, require_schema_create_acl,
  require_schema_create_strict, require_schema_owner_strict, require_type_usage_acl,
};
use super::{
  acl_owner::{build_acl_delta_li, collect_name_li, parse_seq_priv_bits, parse_type_priv_bits},
  acl_owner_to::require_object_owner,
  context::{DdlCtx, node_id_part_li, resolve_object_schema},
  default_acl::{mark_db_acl_strict, parse_table_priv_bits},
  prelude::*,
};
use crate::{
  engine,
  engine::{
    ObjAclKind, ObjAclTarget, OrgId, PRIV_SCHEMA_ALL, PRIV_SCHEMA_CREATE, PRIV_SCHEMA_USAGE,
    PUBLIC_ROLE_ID, TableAclGrant, TableAclUpdate,
  },
};

enum GrantTarget {
  Table {
    table_id: TableId,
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

struct GrantAuthCheck<'a> {
  target: AclAuthTarget,
  owner: RoleId,
  priv_bits: u16,
  is_revoke: bool,
  name: &'a str,
  is_table_msg: bool,
}

struct RelationLookup<'a, B: KvStore + Clone + 'static> {
  engine: &'a EngineCtx<B>,
  auth: &'a SessionIdentity,
  search_li: &'a [String],
  part_li: &'a [String],
  name: &'a str,
  priv_li: &'a [String],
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

  mark_db_acl_strict(
    engine,
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    budget,
  )
  .await?;
  if grantee_id_li.is_empty() {
    return Ok(());
  }
  for target in target_li {
    apply_target_grant(ctx, grant, grantee_id_li, priv_li, target).await?;
  }
  Ok(())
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
        .schema(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          &schema_name,
        )
        .cloned()
        .ok_or_else(|| PgDiag::new("3F000", format!("schema \"{schema_name}\" does not exist")))?;
      require_object_owner(auth, schema.owner_role_id, &schema_name)?;
      let dir = engine.catalog.dir.borrow();
      if is_seq {
        for seq in dir.sequence_li(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
        ) {
          if seq.meta.schema_id == schema.schema_id {
            let oid = u64::from(seq.meta.pg_oid.get());
            let owner = effective_obj_owner(
              engine,
              OrgId::new(auth.tenant_id.get()),
              DatabaseId::new(auth.db_id.get()),
              ObjAclKind::Sequence,
              oid,
              schema.schema_id,
            )
            .unwrap_or(schema.owner_role_id);
            target_li.push(GrantTarget::Obj {
              kind: ObjAclKind::Sequence,
              obj_id: oid,
              owner,
              priv_bits: seq_bits,
              seed_public_bit: 0,
              keep_empty: false,
              match_any_grantor: true,
            });
          }
        }
      } else {
        for (_, embed) in dir.table_li(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
        ) {
          if embed.meta.schema_id == schema.schema_id {
            target_li.push(GrantTarget::Table {
              table_id: embed.meta.table_id,
              match_any_grantor: true,
            });
          }
        }
        for view in dir.view_li(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
        ) {
          if view.meta.schema_id == schema.schema_id {
            let view_id = u64::from(view.meta.view_id);
            let owner = effective_obj_owner(
              engine,
              OrgId::new(auth.tenant_id.get()),
              DatabaseId::new(auth.db_id.get()),
              ObjAclKind::View,
              view_id,
              schema.schema_id,
            )
            .unwrap_or(schema.owner_role_id);
            target_li.push(GrantTarget::Obj {
              kind: ObjAclKind::View,
              obj_id: view_id,
              owner,
              priv_bits: seq_bits,
              seed_public_bit: 0,
              keep_empty: false,
              match_any_grantor: true,
            });
          }
        }
      }
    }
    return Ok(target_li);
  }

  for &id in arena.list_slice(grant.object_li) {
    let part_li = node_id_part_li(arena, id);
    let name = part_li.last().map(String::as_str).unwrap_or_default();
    match grant.object {
      Some(GrantObject::Schema) => {
        let priv_bits = parse_schema_priv_bits(priv_li)?;
        let schema = engine
          .catalog
          .dir
          .borrow()
          .schema(
            OrgId::new(auth.tenant_id.get()),
            DatabaseId::new(auth.db_id.get()),
            name,
          )
          .cloned()
          .ok_or_else(|| PgDiag::new("3F000", format!("schema \"{name}\" does not exist")))?;
        let match_any = authorize_grant(
          engine,
          auth,
          caller_role_li,
          &GrantAuthCheck {
            target: AclAuthTarget::Obj(ObjAclKind::Schema, schema.schema_id.get()),
            owner: schema.owner_role_id,
            priv_bits,
            is_revoke: grant.revoke,
            name,
            is_table_msg: false,
          },
        )?;
        target_li.push(GrantTarget::Obj {
          kind: ObjAclKind::Schema,
          obj_id: schema.schema_id.get(),
          owner: schema.owner_role_id,
          priv_bits,
          seed_public_bit: if schema.name.as_str() == "public" {
            PRIV_SCHEMA_USAGE
          } else {
            0
          },
          keep_empty: true,
          match_any_grantor: match_any,
        });
      }
      Some(GrantObject::Sequence) => {
        let priv_bits = parse_seq_priv_bits(priv_li)?;
        let seq = resolve_object_schema(engine, auth, &part_li, search_li, |sid, sname| {
          engine
            .catalog
            .dir
            .borrow()
            .sequence_in(
              OrgId::new(auth.tenant_id.get()),
              DatabaseId::new(auth.db_id.get()),
              sid,
              sname,
            )
            .is_some()
        })
        .and_then(|(sid, sname)| {
          engine
            .catalog
            .dir
            .borrow()
            .sequence_in(
              OrgId::new(auth.tenant_id.get()),
              DatabaseId::new(auth.db_id.get()),
              sid,
              &sname,
            )
            .cloned()
        })
        .ok_or_else(|| {
          PgDiag::new(
            SQLSTATE_UNDEFINED_OBJECT,
            format!("sequence \"{name}\" does not exist"),
          )
        })?;
        let oid = u64::from(seq.meta.pg_oid.get());
        let owner = effective_obj_owner(
          engine,
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          ObjAclKind::Sequence,
          oid,
          seq.meta.schema_id,
        )
        .unwrap_or(RoleId::new(0));
        let match_any = authorize_grant(
          engine,
          auth,
          caller_role_li,
          &GrantAuthCheck {
            target: AclAuthTarget::Obj(ObjAclKind::Sequence, oid),
            owner,
            priv_bits,
            is_revoke: grant.revoke,
            name,
            is_table_msg: false,
          },
        )?;
        target_li.push(GrantTarget::Obj {
          kind: ObjAclKind::Sequence,
          obj_id: oid,
          owner,
          priv_bits,
          seed_public_bit: 0,
          keep_empty: false,
          match_any_grantor: match_any,
        });
      }
      Some(GrantObject::Type | GrantObject::Domain) => {
        let priv_bits = parse_type_priv_bits(priv_li)?;
        let enum_meta = resolve_object_schema(engine, auth, &part_li, search_li, |sid, ename| {
          engine
            .catalog
            .dir
            .borrow()
            .enum_in(
              OrgId::new(auth.tenant_id.get()),
              DatabaseId::new(auth.db_id.get()),
              sid,
              ename,
            )
            .is_some()
        })
        .and_then(|(sid, ename)| {
          engine
            .catalog
            .dir
            .borrow()
            .enum_in(
              OrgId::new(auth.tenant_id.get()),
              DatabaseId::new(auth.db_id.get()),
              sid,
              &ename,
            )
            .cloned()
        })
        .ok_or_else(|| {
          PgDiag::new(
            SQLSTATE_UNDEFINED_OBJECT,
            format!("type \"{name}\" does not exist"),
          )
        })?;
        let oid = u64::from(enum_meta.pg_oid);
        let owner = effective_obj_owner(
          engine,
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          ObjAclKind::Type,
          oid,
          enum_meta.schema_id,
        )
        .unwrap_or(RoleId::new(0));
        let match_any = authorize_grant(
          engine,
          auth,
          caller_role_li,
          &GrantAuthCheck {
            target: AclAuthTarget::Obj(ObjAclKind::Type, oid),
            owner,
            priv_bits,
            is_revoke: grant.revoke,
            name,
            is_table_msg: false,
          },
        )?;
        target_li.push(GrantTarget::Obj {
          kind: ObjAclKind::Type,
          obj_id: oid,
          owner,
          priv_bits,
          seed_public_bit: super::acl_owner::PRIV_TYPE_USAGE_DEFAULT,
          keep_empty: true,
          match_any_grantor: match_any,
        });
      }
      Some(GrantObject::Table) => {
        target_li.push(resolve_relation_target(&RelationLookup {
          engine,
          auth,
          search_li,
          part_li: &part_li,
          name,
          priv_li,
          is_revoke: grant.revoke,
          caller_role_li,
          allow_sequence_fallback: false,
        })?);
      }
      Some(GrantObject::Generic) if grant.all_in_schema.is_none() => {
        target_li.push(resolve_relation_target(&RelationLookup {
          engine,
          auth,
          search_li,
          part_li: &part_li,
          name,
          priv_li,
          is_revoke: grant.revoke,
          caller_role_li,
          allow_sequence_fallback: true,
        })?);
      }
      _ => {}
    }
  }
  Ok(target_li)
}

fn resolve_relation_target<B: KvStore + Clone + 'static>(
  req: &RelationLookup<'_, B>,
) -> PgResult<GrantTarget> {
  let engine = req.engine;
  let auth = req.auth;
  if let Some((sid, tname)) =
    resolve_object_schema(engine, auth, req.part_li, req.search_li, |sid, rel| {
      engine
        .catalog
        .dir
        .borrow()
        .table_in(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          sid,
          rel,
        )
        .is_some()
    })
    && let Some(embed) = engine.catalog.dir.borrow().table_in(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      sid,
      &tname,
    )
  {
    let priv_bits = parse_table_priv_bits(req.priv_li)?;
    let match_any = authorize_grant(
      engine,
      auth,
      req.caller_role_li,
      &GrantAuthCheck {
        target: AclAuthTarget::Table(embed.meta.table_id),
        owner: embed.meta.owner,
        priv_bits,
        is_revoke: req.is_revoke,
        name: req.name,
        is_table_msg: true,
      },
    )?;
    return Ok(GrantTarget::Table {
      table_id: embed.meta.table_id,
      match_any_grantor: match_any,
    });
  }
  if let Some((sid, vname)) =
    resolve_object_schema(engine, auth, req.part_li, req.search_li, |sid, rel| {
      engine
        .catalog
        .dir
        .borrow()
        .view_in(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          sid,
          rel,
        )
        .is_some()
    })
    && let Some(view) = engine
      .catalog
      .dir
      .borrow()
      .view_in(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        sid,
        &vname,
      )
      .cloned()
  {
    let priv_bits = parse_table_priv_bits(req.priv_li)?;
    let view_id = u64::from(view.meta.view_id);
    let owner = effective_obj_owner(
      engine,
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      ObjAclKind::View,
      view_id,
      view.meta.schema_id,
    )
    .unwrap_or(RoleId::new(0));
    let match_any = authorize_grant(
      engine,
      auth,
      req.caller_role_li,
      &GrantAuthCheck {
        target: AclAuthTarget::Obj(ObjAclKind::View, view_id),
        owner,
        priv_bits,
        is_revoke: req.is_revoke,
        name: req.name,
        is_table_msg: true,
      },
    )?;
    return Ok(GrantTarget::Obj {
      kind: ObjAclKind::View,
      obj_id: view_id,
      owner,
      priv_bits,
      seed_public_bit: 0,
      keep_empty: false,
      match_any_grantor: match_any,
    });
  }
  if req.allow_sequence_fallback
    && let Some((sid, sname)) =
      resolve_object_schema(engine, auth, req.part_li, req.search_li, |sid, rel| {
        engine
          .catalog
          .dir
          .borrow()
          .sequence_in(
            OrgId::new(auth.tenant_id.get()),
            DatabaseId::new(auth.db_id.get()),
            sid,
            rel,
          )
          .is_some()
      })
    && let Some(seq) = engine
      .catalog
      .dir
      .borrow()
      .sequence_in(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        sid,
        &sname,
      )
      .cloned()
  {
    let priv_bits = parse_seq_priv_bits(req.priv_li)?;
    let oid = u64::from(seq.meta.pg_oid.get());
    let owner = effective_obj_owner(
      engine,
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      ObjAclKind::Sequence,
      oid,
      seq.meta.schema_id,
    )
    .unwrap_or(RoleId::new(0));
    let match_any = authorize_grant(
      engine,
      auth,
      req.caller_role_li,
      &GrantAuthCheck {
        target: AclAuthTarget::Obj(ObjAclKind::Sequence, oid),
        owner,
        priv_bits,
        is_revoke: req.is_revoke,
        name: req.name,
        is_table_msg: false,
      },
    )?;
    return Ok(GrantTarget::Obj {
      kind: ObjAclKind::Sequence,
      obj_id: oid,
      owner,
      priv_bits,
      seed_public_bit: 0,
      keep_empty: false,
      match_any_grantor: match_any,
    });
  }
  Err(pg_error(
    SQLSTATE_UNDEFINED_TABLE,
    format!("relation \"{}\" does not exist", req.name),
  ))
}

async fn apply_target_grant<B: KvStore + Clone + 'static>(
  ctx: &DdlCtx<'_, '_, B>,
  grant: &GrantStmt,
  grantee_id_li: &[RoleId],
  priv_li: &[String],
  target: GrantTarget,
) -> PgResult<()> {
  let DdlCtx {
    engine,
    auth,
    budget,
    ..
  } = *ctx;
  match target {
    GrantTarget::Table {
      table_id,
      match_any_grantor,
    } => {
      let priv_bits = parse_table_priv_bits(priv_li)?;
      if priv_bits == 0 {
        return Ok(());
      }
      let delta_li = build_acl_delta_li(
        grantee_id_li,
        engine::RoleId::new(auth.principal_id.get()),
        priv_bits,
        grant,
        match_any_grantor,
      );
      let merged_li = catalog_store::persist_table_acl(
        &engine.catalog.kv,
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        table_id,
        TableAclUpdate::DeltaList(delta_li),
        budget,
      )
      .await
      .map_err(engine_diag)?;
      engine.catalog.acl.borrow_mut().set_table_acl(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        table_id,
        &merged_li,
      );
    }
    GrantTarget::Obj {
      kind,
      obj_id,
      owner,
      priv_bits,
      seed_public_bit,
      keep_empty,
      match_any_grantor,
    } => {
      if priv_bits == 0 {
        return Ok(());
      }
      let delta_li = build_acl_delta_li(
        grantee_id_li,
        engine::RoleId::new(auth.principal_id.get()),
        priv_bits,
        grant,
        match_any_grantor,
      );
      let update = if seed_public_bit != 0 {
        TableAclUpdate::SeedAndDelta {
          seed_li: vec![TableAclGrant {
            role_id: PUBLIC_ROLE_ID,
            bits: seed_public_bit,
            grant_option_bits: 0,
            grantor: owner,
          }],
          delta_li,
        }
      } else {
        TableAclUpdate::DeltaList(delta_li)
      };
      let target = ObjAclTarget {
        org_id: OrgId::new(auth.tenant_id.get()),
        db_id: DatabaseId::new(auth.db_id.get()),
        kind,
        obj_id,
      };
      let merged_li =
        catalog_store::persist_obj_acl(&engine.catalog.kv, target, update, keep_empty, budget)
          .await
          .map_err(engine_diag)?;
      engine.catalog.acl.borrow_mut().set_obj_acl(
        target,
        &merged_li,
        keep_empty || !merged_li.is_empty(),
      );
    }
  }
  Ok(())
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
  let acl = engine.catalog.acl.borrow();
  let (grant_opt, granted_any) = match check.target {
    AclAuthTarget::Table(table_id) => {
      let opt = caller_role_li.iter().fold(0_u16, |acc, &rid| {
        acc
          | acl.table_grant_option_bits(
            OrgId::new(auth.tenant_id.get()),
            DatabaseId::new(auth.db_id.get()),
            table_id,
            rid,
          )
      });
      let granted = check.is_revoke
        && acl
          .table_acl_grant_li(
            OrgId::new(auth.tenant_id.get()),
            DatabaseId::new(auth.db_id.get()),
            table_id,
          )
          .iter()
          .any(|item| caller_role_li.contains(&item.grantor) && (item.bits & check.priv_bits) != 0);
      (opt, granted)
    }
    AclAuthTarget::Obj(kind, obj_id) => {
      let opt = caller_role_li.iter().fold(0_u16, |acc, &rid| {
        acc
          | acl.obj_grant_option_bits(
            OrgId::new(auth.tenant_id.get()),
            DatabaseId::new(auth.db_id.get()),
            kind,
            obj_id,
            rid,
          )
      });
      let granted = check.is_revoke
        && acl
          .obj_acl_grant_li(
            OrgId::new(auth.tenant_id.get()),
            DatabaseId::new(auth.db_id.get()),
            kind,
            obj_id,
          )
          .iter()
          .any(|item| caller_role_li.contains(&item.grantor) && (item.bits & check.priv_bits) != 0);
      (opt, granted)
    }
  };
  let ok = if check.is_revoke {
    (grant_opt & check.priv_bits) != 0 || granted_any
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
