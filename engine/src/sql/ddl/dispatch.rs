//! Top-level DDL statement dispatch over the parsed AST.

use anydb_base::EngineKind;
use anydb_kv::KvClient;

use super::{
  acl_object::require_schema_create_acl,
  acl_owner::{exec_drop_owned, exec_grant_stmt, exec_reassign_owned},
  acl_owner_to::{exec_alter_routine_owner, exec_alter_schema_owner, persist_non_table_owner},
  alter_object::exec_alter_view,
  alter_seq::exec_alter_sequence,
  alter_table::exec_alter_table,
  context::{
    DdlCtx, PluginDdl, check_schema_name, node_list_part_li, resolve_create_schema,
    resolve_object_schema,
  },
  database_role::{
    exec_alter_database, exec_alter_role, exec_create_database, exec_create_role,
    exec_drop_database, exec_drop_role, require_org_admin, require_superuser,
  },
  default_acl::{exec_alter_default_priv, validate_operator_class},
  drop::exec_drop,
  extension::{ExtCreateReq, exec_create_extension},
  extension_install::{ExtAlterReq, exec_alter_extension},
  index::exec_create_index,
  parse_util::node_list_name,
  policy_trigger::{exec_alter_trigger, exec_create_policy, exec_create_trigger},
  prelude::*,
  pubsub::{
    exec_alter_publication, exec_alter_subscription, exec_create_publication,
    exec_create_subscription,
  },
  routine::exec_create_function,
  schema_type::{exec_alter_type, exec_create_enum, exec_create_schema},
  storage::exec_truncate,
  table::exec_create_table,
  view::{CreateViewReq, RefreshMatViewReq, exec_create_view, exec_refresh_matview},
};
use crate::engine::{ObjAclKind, ObjAclTarget, TableAclGrant, TableAclUpdate};

/// Attempts to execute a DDL statement directly from its parsed AST.
///
/// Returns `Ok(Some(tag))` when handled, or `Ok(None)` when the statement is not DDL
/// (so normal DML / query / session commands proceed cleanly).
pub(crate) async fn try_exec_ddl<B: KvClient>(
  plugin: PluginDdl<'_, B>,
  txn: Option<Rc<Mutex<SqlTxn<B>>>>,
  catalog: &EmbedCatalog,
  bridge: Option<&BridgeCtx<'_, B>>,
  sql: &str,
  explicit_txn: bool,
) -> PgResult<Option<String>> {
  Box::pin(async move {
    let PluginDdl {
      engine,
      auth,
      txn: plugin_txn,
      budget,
    } = plugin;
    let bypass_rls = bridge.map_or(auth.is_superuser, |bridged| bridged.bypass_rls);
    let engine_rc = bridge.map(|ctx| Rc::clone(&ctx.engine_rc));
    let trimmed = sql.trim_start();
    if !trimmed.starts_with("--") && !trimmed.starts_with("/*") {
      let kw_end = trimmed
        .as_bytes()
        .iter()
        .position(|b| !b.is_ascii_alphanumeric() && *b != b'_')
        .unwrap_or(trimmed.len());
      let kw = &trimmed[..kw_end];
      if !kw.eq_ignore_ascii_case("create")
        && !kw.eq_ignore_ascii_case("alter")
        && !kw.eq_ignore_ascii_case("drop")
        && !kw.eq_ignore_ascii_case("truncate")
        && !kw.eq_ignore_ascii_case("refresh")
        && !kw.eq_ignore_ascii_case("grant")
        && !kw.eq_ignore_ascii_case("revoke")
        && !kw.eq_ignore_ascii_case("reassign")
      {
        return Ok(None);
      }
    }
    engine
      .ensure_db_loaded(auth.org_id, auth.db_id, budget)
      .await
      .map_err(store_diag)?;
    let Ok(parsed) = parse(sql) else {
      return Ok(None);
    };
    let Some(&stmt_id) = parsed.stmt_li.first() else {
      return Ok(None);
    };
    let arena = &parsed.arena;
    let search_li = effective_search_path(bridge.map(|ctx| ctx.guc));
    let ctx = DdlCtx {
      engine,
      auth,
      arena,
      sql,
      search_li: &search_li,
      budget,
      temp_owner: bridge
        .and_then(|ctx| u32::try_from(ctx.backend_pid).ok())
        .filter(|pid| *pid != 0),
    };
    // Keep a handle for the fence refresh even though the DDL arms move `txn`.
    let fence_txn = txn.clone();
    // Descriptor versions this transaction planned against, captured before the
    // DDL mutates them, so same-transaction fences can be refreshed afterwards.
    let version_snapshot_li: Vec<(TableId, u64)> = engine
      .catalog
      .dir
      .borrow()
      .table_li(auth.org_id, auth.db_id)
      .map(|(_, embed)| (embed.meta.table_id, embed.meta.table_version))
      .collect();
    let tag = match parsed.stmt(stmt_id) {
      Stmt::Create(create) => match &create.object {
        CreateObject::Org(def) => {
          require_superuser(auth, "create org")?;
          let name = node_list_name(arena, def.name)?;
          pinned(|| engine.create_org_budget(&name, engine.runtime.default_org_timeout, budget))
            .await
            .map_err(store_diag)?;
          Some(String::from("CREATE ORG"))
        }
        CreateObject::Database(def) => {
          require_org_admin(auth, "create database")?;
          // `CREATEDB` is an explicit catalog privilege; an org administrator
          // without the flag must not create databases.
          if !auth.is_superuser {
            let creator = engine
              .org_store()
              .map_err(store_diag)?
              .get_role(auth.org_id, EngineKind::Pg, auth.role_id, budget)
              .await
              .map_err(store_diag)?;
            if !creator.is_some_and(|role| role.can_create_db) {
              return Err(pg_error(
                SQLSTATE_INSUFFICIENT_PRIVILEGE,
                "permission denied to create database",
              ));
            }
          }
          Box::pin(exec_create_database(engine, auth, arena, def, sql, budget)).await?;
          Some(String::from("CREATE DATABASE"))
        }
        CreateObject::Schema(def) => {
          pinned(|| exec_create_schema(engine, auth, arena, def, budget)).await?;
          Some(String::from("CREATE SCHEMA"))
        }
        CreateObject::Type(def) if def.kind == TypeDefKind::Enum => {
          pinned(|| exec_create_enum(engine, auth, arena, def, &search_li, budget)).await?;
          Some(String::from("CREATE TYPE"))
        }
        CreateObject::Role(def) => {
          pinned(|| exec_create_role(engine, auth, arena, def, sql, budget)).await?;
          Some(String::from("CREATE ROLE"))
        }
        CreateObject::Table(def) => {
          pinned(|| exec_create_table(&ctx, def)).await?;
          Some(String::from("CREATE TABLE"))
        }
        CreateObject::Index(def) => {
          pinned(|| exec_create_index(&ctx, catalog, txn, def, explicit_txn)).await?;
          Some(String::from("CREATE INDEX"))
        }
        CreateObject::View(def) => {
          pinned(|| {
            exec_create_view(CreateViewReq {
              engine,
              auth,
              bypass_rls,
              bridge,
              catalog,
              arena,
              def,
              sql,
              search_li: &search_li,
              budget,
            })
          })
          .await?;
          Some(if def.materialized {
            String::from("CREATE MATERIALIZED VIEW")
          } else {
            String::from("CREATE VIEW")
          })
        }
        CreateObject::Sequence(def) => {
          let parts = node_list_part_li(arena, def.name);
          let (schema_id, name) = resolve_create_schema(engine, auth, &parts, &search_li)?;
          pinned(|| require_schema_create_acl(engine, auth, schema_id, budget)).await?;
          let exists_in_dir = engine
            .catalog
            .dir
            .borrow()
            .sequence_in(auth.org_id, auth.db_id, schema_id, &name)
            .is_some();
          let live_exists = !exists_in_dir
            && pinned(|| {
              engine.catalog.kv.meta_object_exists_by_name(
                MetaKind::Sequence,
                (auth.org_id, auth.db_id, schema_id),
                &name,
                budget,
              )
            })
            .await
            .map_err(store_diag)?;
          if exists_in_dir || live_exists {
            if def.if_not_exists {
              return Ok(Some(String::from("CREATE SEQUENCE")));
            }
            return Err(pg_error(
              "42P07",
              format!("relation \"{name}\" already exists"),
            ));
          }
          let spec = &def.spec;
          let increment_by = int_of(arena, spec.increment).unwrap_or(1);
          if increment_by == 0 {
            return Err(pg_error(
              SQLSTATE_INVALID_PARAMETER_VALUE,
              "INCREMENT must not be zero",
            ));
          }
          let min_value = if spec.no_min_value {
            i64::MIN
          } else {
            int_of(arena, spec.min_value).unwrap_or(1)
          };
          let max_value = if spec.no_max_value {
            i64::MAX
          } else {
            int_of(arena, spec.max_value).unwrap_or(i64::MAX)
          };
          let start_val = int_of(arena, spec.start).unwrap_or_else(|| {
            if increment_by < 0 {
              if spec.max_value.is_some() && !spec.no_max_value {
                max_value
              } else {
                -1
              }
            } else if spec.min_value.is_some() && !spec.no_min_value {
              min_value
            } else {
              1
            }
          });
          let pg_oid = pinned(|| engine.alloc_nonzero_oid(auth.org_id, auth.db_id, budget))
            .await
            .map_err(store_diag)?;
          let entry = SequenceEntry {
            meta: SequenceMeta {
              pg_oid,
              schema_id,
              name: LocalHipStr::from(name.as_str()),
              start: start_val,
              increment: increment_by,
              min_value,
              max_value,
              cycle: spec.cycle.unwrap_or(false),
            },
            owned_by: None,
            binds_column_auto_id: false,
            current_val: start_val,
            called: false,
            revision: 0,
          };
          pinned(|| {
            catalog_store::persist_sequence_row(
              &engine.catalog.kv,
              auth.org_id,
              auth.db_id,
              &entry,
              budget,
            )
          })
          .await
          .map_err(store_diag)?;
          pinned(|| {
            persist_non_table_owner(
              engine,
              auth,
              ObjAclKind::Sequence,
              u64::from(pg_oid.get()),
              auth.role_id,
              budget,
            )
          })
          .await?;
          let def_seq_li = engine.catalog.acl.borrow().matching_default_grantee_li(
            auth.org_id,
            auth.db_id,
            auth.role_id,
            schema_id,
            1,
          );
          if !def_seq_li.is_empty() {
            let grant_li: Vec<TableAclGrant> = def_seq_li
              .into_iter()
              .map(|(role_id, bits)| TableAclGrant {
                role_id,
                bits,
                grant_option_bits: 0,
                grantor: auth.role_id,
              })
              .collect();
            let target = ObjAclTarget {
              org_id: auth.org_id,
              db_id: auth.db_id,
              kind: ObjAclKind::Sequence,
              obj_id: u64::from(pg_oid.get()),
            };
            let merged_li = pinned(|| {
              catalog_store::persist_obj_acl(
                &engine.catalog.kv,
                target,
                TableAclUpdate::Full(grant_li),
                false,
                budget,
              )
            })
            .await
            .map_err(store_diag)?;
            engine
              .catalog
              .acl
              .borrow_mut()
              .set_obj_acl(target, &merged_li, !merged_li.is_empty());
          }
          if start_val != 1 || increment_by != 1 {
            let (key, kind) = engine
              .sequence_auto_key(auth.org_id, auth.db_id, schema_id, &name, pg_oid)
              .map_err(store_diag)?;
            engine
              .catalog
              .auto_id
              .force_rebase_budget(key, kind, start_val.saturating_sub(1), budget)
              .await
              .map_err(store_diag)?;
          }
          engine.catalog.sequence.borrow_mut().invalidate_seq(
            auth.org_id,
            auth.db_id,
            schema_id,
            &name,
          );
          engine
            .catalog
            .dir
            .borrow_mut()
            .insert_sequence(auth.org_id, auth.db_id, entry);
          engine.bump_catalog_epoch(auth.org_id, auth.db_id, None);
          Some(String::from("CREATE SEQUENCE"))
        }
        CreateObject::Policy(def) => {
          pinned(|| exec_create_policy(&ctx, def)).await?;
          Some(String::from("CREATE POLICY"))
        }
        CreateObject::Trigger(def) => {
          pinned(|| exec_create_trigger(&ctx, def)).await?;
          Some(String::from("CREATE TRIGGER"))
        }
        CreateObject::Publication(def) => {
          pinned(|| exec_create_publication(&ctx, def)).await?;
          Some(String::from("CREATE PUBLICATION"))
        }
        CreateObject::Subscription(def) => {
          pinned(|| exec_create_subscription(&ctx, engine_rc.clone(), def)).await?;
          Some(String::from("CREATE SUBSCRIPTION"))
        }
        // `LANGUAGE sql` bodies are stored for session execution; `LANGUAGE C`
        // binds native V1 `.so` symbols; PL/pgSQL falls through.
        CreateObject::Function(def) => {
          pinned(|| exec_create_function(&ctx, def, plugin_txn)).await?
        }
        CreateObject::Extension(def) => {
          Box::pin(exec_create_extension(ExtCreateReq {
            engine,
            auth,
            txn,
            catalog,
            bridge,
            arena,
            def,
            sql,
            plugin_txn,
            budget,
          }))
          .await?;
          Some(String::from("CREATE EXTENSION"))
        }
        CreateObject::Generic(def)
          if node_list_name(arena, def.kind)
            .is_ok_and(|kind| kind.eq_ignore_ascii_case("statistics")) =>
        {
          return Err(pg_error(
            SQLSTATE_FEATURE_NOT_SUPPORTED,
            "CREATE STATISTICS is not supported",
          ));
        }
        CreateObject::OperatorClass(def) => {
          validate_operator_class(engine, auth, arena, def)?;
          return Err(pg_error(
            SQLSTATE_FEATURE_NOT_SUPPORTED,
            "CREATE OPERATOR CLASS is not supported",
          ));
        }
        _ => None,
      },
      Stmt::Alter(alter) => match &alter.object {
        AlterObject::Table(tbl) => {
          pinned(|| exec_alter_table(&ctx, bridge, tbl, alter.if_exists)).await?;
          Some(String::from("ALTER TABLE"))
        }
        AlterObject::Type(tbl) => {
          pinned(|| exec_alter_type(&ctx, tbl)).await?;
          Some(String::from("ALTER TYPE"))
        }
        AlterObject::Schema(def) => {
          let name = node_list_name(arena, def.name)?;
          check_schema_name(&name)?;
          if let Some(owner_li) = def.owner {
            let owner_name = node_list_name(arena, owner_li)?;
            pinned(|| exec_alter_schema_owner(engine, auth, &name, &owner_name, budget)).await?;
          }
          Some(String::from("ALTER SCHEMA"))
        }
        AlterObject::Database(def) => {
          let name = node_list_name(arena, def.name)?;
          pinned(|| exec_alter_database(&ctx, def, &name)).await?;
          Some(String::from("ALTER DATABASE"))
        }
        AlterObject::Role(def) => {
          pinned(|| exec_alter_role(engine, auth, arena, def, sql, budget)).await?;
          Some(String::from("ALTER ROLE"))
        }
        AlterObject::Publication(def) => {
          pinned(|| exec_alter_publication(&ctx, def)).await?;
          Some(String::from("ALTER PUBLICATION"))
        }
        AlterObject::Subscription(def) => {
          pinned(|| exec_alter_subscription(&ctx, engine_rc.clone(), def)).await?;
          Some(String::from("ALTER SUBSCRIPTION"))
        }
        AlterObject::Extension(def) => {
          Box::pin(exec_alter_extension(ExtAlterReq {
            engine,
            auth,
            txn,
            catalog,
            bridge,
            arena,
            def,
            sql,
            plugin_txn,
            budget,
          }))
          .await?;
          Some(String::from("ALTER EXTENSION"))
        }
        AlterObject::View(def) => {
          pinned(|| exec_alter_view(&ctx, def, alter.if_exists)).await?;
          Some(String::from("ALTER VIEW"))
        }
        AlterObject::Trigger(def) => {
          pinned(|| exec_alter_trigger(&ctx, def)).await?;
          Some(String::from("ALTER TRIGGER"))
        }
        AlterObject::Sequence(def) => {
          pinned(|| exec_alter_sequence(&ctx, def)).await?;
          Some(String::from("ALTER SEQUENCE"))
        }
        AlterObject::Org(_) => {
          require_superuser(auth, "alter org")?;
          return Err(pg_error(
            SQLSTATE_FEATURE_NOT_SUPPORTED,
            "ALTER ORG is not supported",
          ));
        }
        AlterObject::Function(def) => {
          pinned(|| exec_alter_routine_owner(engine, auth, arena, def, &search_li, budget)).await?;
          let tag = if has_kw_prefix(sql, &["ALTER", "PROCEDURE"]) {
            "ALTER PROCEDURE"
          } else if has_kw_prefix(sql, &["ALTER", "AGGREGATE"]) {
            "ALTER AGGREGATE"
          } else {
            "ALTER FUNCTION"
          };
          Some(String::from(tag))
        }
        AlterObject::DefaultPrivileges(def) => {
          pinned(|| exec_alter_default_priv(engine, auth, arena, def, budget)).await?;
          Some(String::from("ALTER DEFAULT PRIVILEGES"))
        }
        _ => None,
      },
      Stmt::Drop(drop) => {
        if drop.kind == DropKind::Database {
          pinned(|| exec_drop_database(engine, auth, arena, drop, sql, budget)).await?;
        } else if drop.kind == DropKind::Role {
          pinned(|| exec_drop_role(engine, auth, arena, drop, budget)).await?;
        } else if drop.kind == DropKind::Owned {
          pinned(|| exec_drop_owned(engine, auth, arena, drop, budget)).await?;
          return Ok(Some(String::from("DROP OWNED")));
        } else {
          exec_drop(&ctx, drop, plugin_txn).await?;
        }
        let tag = match drop.kind {
          DropKind::Org => "DROP ORG",
          DropKind::Database => "DROP DATABASE",
          DropKind::Schema => "DROP SCHEMA",
          DropKind::Table => "DROP TABLE",
          DropKind::Index => "DROP INDEX",
          DropKind::View => "DROP VIEW",
          DropKind::MaterializedView => "DROP MATERIALIZED VIEW",
          DropKind::Sequence => "DROP SEQUENCE",
          DropKind::Type => "DROP TYPE",
          DropKind::Policy => "DROP POLICY",
          DropKind::Trigger => "DROP TRIGGER",
          DropKind::Function => {
            if has_kw_prefix(sql, &["DROP", "PROCEDURE"]) {
              "DROP PROCEDURE"
            } else {
              "DROP FUNCTION"
            }
          }
          DropKind::Publication => "DROP PUBLICATION",
          DropKind::Subscription => "DROP SUBSCRIPTION",
          DropKind::Role => "DROP ROLE",
          DropKind::Extension => "DROP EXTENSION",
          _ => "DROP",
        };
        Some(String::from(tag))
      }
      Stmt::Truncate(trunc) => {
        pinned(|| exec_truncate(&ctx, trunc, bridge)).await?;
        Some(String::from("TRUNCATE TABLE"))
      }
      Stmt::RefreshMaterializedView(refresh) => {
        let parts = node_list_part_li(arena, refresh.name);
        let raw_name = parts.last().cloned().unwrap_or_default();
        let (schema_id, name) =
          resolve_object_schema(engine, auth, &parts, &search_li, |schema_id, name| {
            engine
              .catalog
              .dir
              .borrow()
              .view_in(auth.org_id, auth.db_id, schema_id, name)
              .is_some()
          })
          .ok_or_else(|| {
            PgDiag::new(
              SQLSTATE_UNDEFINED_TABLE,
              format!("materialized view \"{raw_name}\" does not exist"),
            )
          })?;
        pinned(|| {
          exec_refresh_matview(RefreshMatViewReq {
            engine,
            auth,
            bridge,
            catalog,
            schema_id,
            name: &name,
            concurrently: refresh.concurrently,
            with_data: refresh.with_data.unwrap_or(true),
            budget,
          })
        })
        .await?;
        Some(String::from("REFRESH MATERIALIZED VIEW"))
      }
      Stmt::Grant(grant) => {
        let tag = pinned(|| exec_grant_stmt(&ctx, grant)).await?;
        Some(String::from(tag))
      }
      Stmt::ReassignOwned(stmt) => {
        pinned(|| exec_reassign_owned(engine, auth, arena, stmt, budget)).await?;
        Some(String::from("REASSIGN OWNED"))
      }
      _ => None,
    };
    // A same-transaction DDL commits its catalog rows immediately, while the
    // statement plan still carries the pre-DDL fence. Refresh every descriptor
    // this transaction advanced to its committed version, and drop the fence
    // of a table the DDL removed so the transaction can commit cleanly.
    if tag.is_some()
      && let Some(txn_rc) = fence_txn.as_ref()
    {
      // Collect first so no `RefCell` borrow is held across the lock await.
      let fence_reset_li: Vec<(TableId, Option<TableMeta>)> = {
        let dir = engine.catalog.dir.borrow();
        version_snapshot_li
          .into_iter()
          .filter_map(|(table_id, planned_version)| {
            match dir.table_by_id(auth.org_id, auth.db_id, table_id) {
              Some(embed) if embed.meta.table_version != planned_version => {
                Some((table_id, Some(embed.meta.clone())))
              }
              Some(_) => None,
              None => Some((table_id, None)),
            }
          })
          .collect()
      };
      let mut guard = txn_rc.lock().await;
      for (table_id, meta) in fence_reset_li {
        guard.clear_schema_fence(table_id);
        if let Some(meta) = meta {
          guard.set_schema_fence(SchemaFence::from_meta(&meta));
        }
      }
    }
    // The caller advances the catalog epoch only after the DDL transaction
    // commits, so a failed auto-commit never publishes a phantom epoch.
    Ok(tag)
  })
  .await
}

fn int_of(arena: &AstArena<'_>, expr: Option<ExprAstId>) -> Option<i64> {
  let id = expr?;
  let (sign, text) = match arena.expr(id) {
    Expr::Literal {
      lit: Literal::Number { text, .. },
      ..
    } => (1_i64, *text),
    Expr::Unary {
      op: UnaryOp::Minus,
      expr,
      ..
    } => {
      let Expr::Literal {
        lit: Literal::Number { text, .. },
        ..
      } = arena.expr(*expr)
      else {
        return None;
      };
      (-1_i64, *text)
    }
    _ => return None,
  };
  sign.checked_mul(text.parse::<i64>().ok()?)
}
