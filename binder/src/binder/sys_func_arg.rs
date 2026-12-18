//! Named parameter tables for PostgreSQL system functions.

use super::sys_func::PgSysFunc;

impl PgSysFunc {
  /// Declared parameter names of the overload taking `arg_cnt` arguments.
  ///
  /// The overload is chosen before named notation is resolved, so functions
  /// with an optional leading role argument expose the names of the form the
  /// caller used. An empty slice means the call cannot be validated by name and
  /// named values bind positionally.
  pub(crate) const fn arg_name_li(self, arg_cnt: usize) -> &'static [&'static str] {
    match (self, arg_cnt) {
      (Self::CurrentSetting, 1) => &["setting_name"],
      (Self::CurrentSetting, _) => &["setting_name", "missing_ok"],
      (Self::SetConfig, _) => &["setting_name", "new_value", "is_local"],
      (Self::CurrentSchemas, _) => &["include_implicit"],
      (Self::PgGetExpr, _) => &["pg_node_tree", "relation", "pretty_bool"],
      (Self::PgGetIndexdef, _) => &["index_oid", "column_no", "pretty_bool"],
      (Self::PgGetConstraintdef, _) => &["constraint_oid", "pretty_bool"],
      (Self::PgGetTriggerdef, _) => &["trigger_oid", "pretty_bool"],
      (Self::PgGetRuledef, _) => &["rule_oid", "pretty_bool"],
      (Self::PgGetViewdef, _) => &["view_oid", "pretty_bool"],
      (
        Self::PgGetFunctiondef
        | Self::PgGetFunctionArguments
        | Self::PgGetFunctionIdentityArguments
        | Self::PgGetFunctionResult,
        _,
      ) => &["func_oid"],
      (Self::ObjDescription | Self::ShobjDescription, _) => &["object_oid", "catalog_name"],
      (Self::ColDescription, _) => &["table_oid", "column_number"],
      (Self::PgRelationSize, _) => &["relation", "fork"],
      (Self::PgTerminateBackend, _) => &["pid", "timeout"],
      (Self::ParseIdent, _) => &["str", "strict"],
      (Self::FormatType, _) => &["type_oid", "typemod"],
      (Self::PgEncodingToChar, _) => &["encoding"],
      (Self::PgTablespaceLocation, _) => &["tablespace_oid"],
      (Self::QuoteIdent | Self::QuoteLiteral | Self::ToRegclass, _) => &["str"],
      (Self::HasTablePrivilege, 2) => &["table", "privilege"],
      (Self::HasDatabasePrivilege, 2) => &["database", "privilege"],
      (Self::HasSchemaPrivilege, 2) => &["schema", "privilege"],
      (Self::HasFunctionPrivilege, 2) => &["function", "privilege"],
      (Self::HasSequencePrivilege, 2) => &["sequence", "privilege"],
      (Self::HasParameterPrivilege, 2) => &["parameter", "privilege"],
      (Self::PgHasRole, 2) => &["role", "privilege"],
      (Self::HasTablePrivilege, _) => &["user", "table", "privilege"],
      (Self::HasDatabasePrivilege, _) => &["user", "database", "privilege"],
      (Self::HasSchemaPrivilege, _) => &["user", "schema", "privilege"],
      (Self::HasFunctionPrivilege, _) => &["user", "function", "privilege"],
      (Self::HasSequencePrivilege, _) => &["user", "sequence", "privilege"],
      (Self::HasParameterPrivilege, _) => &["user", "parameter", "privilege"],
      (Self::PgHasRole, _) => &["user", "role", "privilege"],
      _ => &[],
    }
  }
}
