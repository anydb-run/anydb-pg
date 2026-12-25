//! Embedded DDL executor over `anydb_pg_parser` AST, `EngineCtx` catalog, `Tier2State`, and `GcQueue`.

mod acl_check;
mod acl_object;
mod acl_owned;
mod acl_owner;
mod acl_owner_to;
mod alter_col;
mod alter_constraint;
mod alter_object;
mod alter_seq;
mod alter_table;
mod alter_table_util;
pub(crate) mod context;
mod database_role;
mod db_clone;
mod db_clone_acl;
mod default_acl;
mod dispatch;
mod drop;
mod enum_type;
mod extension;
mod extension_drop;
mod extension_install;
mod gin_host;
mod index;
mod index_build;
mod index_exec;
mod index_expr;
mod index_txn;
mod maintenance;
mod matview_host;
mod parse_table;
mod parse_util;
mod partition_spec;
mod policy_trigger;
mod preflight;
mod prelude;
mod pubsub;
mod role_sql;
mod routine;
mod routine_c;
mod schema_type;
pub(crate) mod storage;
mod table;
mod temp;
mod view;

pub use self::database_role::PgTenantDestroy;
pub(crate) use self::{
  context::PluginDdl,
  dispatch::{is_subtxn_ddl_safe, try_exec_ddl},
  index_build::compile_index_spec,
  preflight::preflight_ddl_li,
  routine::{
    default_routine_schema, persist_routine_obj, require_routine_replace_owner,
    require_schema_create, schema_id_for_name,
  },
  temp::{drop_session_temp_tables, sweep_stale_temp_tables},
};
