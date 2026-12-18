//! Shared builtin-function name table.
//!
//! The binder, deparser and `pg_proc` dictionary agree on one sorted name list
//! so a function added to the dialect cannot be schema-qualified by one layer
//! and rejected by another.

/// Every builtin function name, sorted for binary search.
pub static BUILTIN_FUNC_LI: &[&str] = &[
  "aclexplode",
  "array_agg",
  "array_to_string",
  "avg",
  "bool_and",
  "bool_or",
  "bytea_output",
  "col_description",
  "concat",
  "count",
  "current_catalog",
  "current_database",
  "current_org",
  "current_role",
  "current_schema",
  "current_schemas",
  "current_setting",
  "current_user",
  "date_part",
  "date_trunc",
  "format",
  "format_type",
  "generate_series",
  "generate_subscripts",
  "has_database_privilege",
  "has_function_privilege",
  "has_schema_privilege",
  "has_sequence_privilege",
  "has_table_privilege",
  "json_agg",
  "jsonb_agg",
  "length",
  "lower",
  "max",
  "min",
  "nextval",
  "now",
  "obj_description",
  "pg_advisory_lock",
  "pg_advisory_lock_shared",
  "pg_advisory_unlock",
  "pg_advisory_unlock_all",
  "pg_advisory_unlock_shared",
  "pg_advisory_xact_lock",
  "pg_advisory_xact_lock_shared",
  "pg_backend_pid",
  "pg_blocking_pids",
  "pg_cancel_backend",
  "pg_database_size",
  "pg_encoding_to_char",
  "pg_get_constraintdef",
  "pg_get_expr",
  "pg_get_function_arguments",
  "pg_get_function_identity_arguments",
  "pg_get_function_result",
  "pg_get_functiondef",
  "pg_get_indexdef",
  "pg_get_keywords",
  "pg_get_partbounddef",
  "pg_get_partkeydef",
  "pg_get_ruledef",
  "pg_get_serial_sequence",
  "pg_get_statisticsobjdef",
  "pg_get_triggerdef",
  "pg_get_userbyid",
  "pg_get_viewdef",
  "pg_has_role",
  "pg_indexes_size",
  "pg_is_in_recovery",
  "pg_is_other_temp_schema",
  "pg_is_wal_replay_paused",
  "pg_listening_channels",
  "pg_relation_filenode",
  "pg_relation_is_publishable",
  "pg_relation_size",
  "pg_show_all_settings",
  "pg_size_pretty",
  "pg_table_size",
  "pg_tablespace_location",
  "pg_tablespace_size",
  "pg_terminate_backend",
  "pg_total_relation_size",
  "pg_try_advisory_lock",
  "pg_try_advisory_lock_shared",
  "pg_try_advisory_xact_lock",
  "pg_try_advisory_xact_lock_shared",
  "pg_typeof",
  "quote_ident",
  "quote_literal",
  "regexp_replace",
  "row_to_json",
  "session_user",
  "set_config",
  "shobj_description",
  "split_part",
  "string_agg",
  "string_to_array",
  "substring",
  "sum",
  "to_char",
  "to_json",
  "to_jsonb",
  "to_regclass",
  "to_timestamp",
  "unnest",
  "upper",
  "version",
];

/// Resolves `name` case-insensitively to its canonical spelling.
#[must_use]
pub fn builtin_func_name(name: &str) -> Option<&'static str> {
  let lower = name.to_ascii_lowercase();
  let index = BUILTIN_FUNC_LI
    .binary_search_by(|probe| probe.cmp(&lower.as_str()))
    .ok()?;
  BUILTIN_FUNC_LI.get(index).copied()
}

/// Whether `name` names a builtin function.
#[inline]
#[must_use]
pub fn is_builtin_func(name: &str) -> bool {
  builtin_func_name(name).is_some()
}
