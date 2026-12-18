use super::{proc_aggregate::PROC_TAIL_LI, proc_oid::PROC_OID, *};

/// `_aclitem` array type OID.
const ACL_ITEM_ARRAY: u32 = 1_034;

/// One `pg_proc` row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PgProcRow {
  /// `pg_proc.oid`.
  pub oid: u32,
  /// `pg_proc.proname`.
  pub name: &'static str,
  /// `pg_proc.prorettype`.
  pub rettype: u32,
  /// `pg_proc.proargtypes`, one OID per input argument.
  pub arg_li: &'static [u32],
  /// `pg_proc.proallargtypes`; empty when every argument is `IN`.
  pub all_arg_li: &'static [u32],
  /// `pg_proc.proargmodes`; empty when every argument is `IN`.
  pub arg_mode_li: &'static [char],
  /// `pg_proc.proargnames`; empty when unnamed.
  pub arg_name_li: &'static [&'static str],
  /// `pg_proc.proargdefaults` node text; absent for built-ins without defaults.
  pub default_node: Option<&'static str>,
  /// `pg_proc.pronargdefaults`.
  pub narg_defaults: i16,
  /// `pg_proc.proconfig` settings.
  pub config_li: &'static [&'static str],
  /// `pg_proc.prokind`: `f`, `p` or `a`.
  pub kind: char,
  /// `pg_proc.provolatile`.
  pub volatile: char,
  /// `pg_proc.prosecdef`.
  pub secdef: bool,
  /// `pg_proc.prosrc`.
  pub src: &'static str,
  /// `pg_proc.prolang`.
  pub lang: u32,
}

impl PgProcRow {
  /// Whether the function returns a set rather than one value.
  pub fn retset(&self) -> bool {
    matches!(
      self.name,
      "pg_get_keywords"
        | "pg_show_all_settings"
        | "pg_listening_channels"
        | "aclexplode"
        | "unnest"
        | "generate_series"
        | "generate_subscripts"
    )
  }
}

/// Every builtin and information function exposed by `pg_proc`.
static PROC_HEAD_LI: &[PgProcRow] = &[
  p!(11001, "version", OidMap::TEXT, &[], 'f', 's', false),
  p!(
    11002,
    "current_database",
    OidMap::NAME,
    &[],
    'f',
    's',
    false
  ),
  p!(11003, "current_schema", OidMap::NAME, &[], 'f', 's', false),
  p!(
    11004,
    "current_schemas",
    NAME_ARRAY,
    &[OidMap::BOOL],
    'f',
    's',
    false
  ),
  p!(11005, "current_org", OidMap::NAME, &[], 'f', 's', false),
  p!(11006, "pg_backend_pid", OidMap::INT4, &[], 'f', 's', false),
  p!(
    11007,
    "pg_is_in_recovery",
    OidMap::BOOL,
    &[],
    'f',
    's',
    false
  ),
  p!(
    11008,
    "pg_relation_is_publishable",
    OidMap::BOOL,
    &[OidMap::REGCLASS],
    'f',
    's',
    false
  ),
  p!(
    11009,
    "pg_is_wal_replay_paused",
    OidMap::BOOL,
    &[],
    'f',
    's',
    false
  ),
  p!(
    11010,
    "pg_is_other_temp_schema",
    OidMap::BOOL,
    &[OidMap::OID],
    'f',
    's',
    false
  ),
  p!(
    11011,
    "pg_encoding_to_char",
    OidMap::NAME,
    &[OidMap::INT4],
    'f',
    'i',
    false
  ),
  p!(
    11012,
    "pg_get_keywords",
    OidMap::RECORD,
    &[],
    'f',
    's',
    false,
    all: &[OidMap::TEXT, OidMap::CHAR, OidMap::TEXT],
    modes: &['o', 'o', 'o']
  ),
  p!(
    11013,
    "pg_tablespace_location",
    OidMap::TEXT,
    &[OidMap::OID],
    'f',
    's',
    false
  ),
  p!(
    11014,
    "current_setting",
    OidMap::TEXT,
    &[OidMap::TEXT],
    'f',
    's',
    false
  ),
  p!(
    11015,
    "current_setting",
    OidMap::TEXT,
    &[OidMap::TEXT, OidMap::BOOL],
    'f',
    's',
    false
  ),
  p!(
    11016,
    "set_config",
    OidMap::TEXT,
    &[OidMap::TEXT, OidMap::TEXT, OidMap::BOOL],
    'f',
    'v',
    false
  ),
  p!(
    11017,
    "pg_show_all_settings",
    OidMap::RECORD,
    &[],
    'f',
    's',
    false
  ),
  p!(
    11018,
    "pg_get_expr",
    OidMap::TEXT,
    &[OidMap::PG_NODE_TREE, OidMap::OID],
    'f',
    's',
    false
  ),
  p!(
    11019,
    "pg_get_expr",
    OidMap::TEXT,
    &[OidMap::PG_NODE_TREE, OidMap::OID, OidMap::BOOL],
    'f',
    's',
    false
  ),
  p!(
    11020,
    "pg_get_viewdef",
    OidMap::TEXT,
    &[OidMap::OID],
    'f',
    's',
    false
  ),
  p!(
    11021,
    "pg_get_viewdef",
    OidMap::TEXT,
    &[OidMap::OID, OidMap::BOOL],
    'f',
    's',
    false
  ),
  p!(
    11022,
    "pg_get_indexdef",
    OidMap::TEXT,
    &[OidMap::OID],
    'f',
    's',
    false
  ),
  p!(
    11023,
    "pg_get_indexdef",
    OidMap::TEXT,
    &[OidMap::OID, OidMap::INT4, OidMap::BOOL],
    'f',
    's',
    false
  ),
  p!(
    11024,
    "pg_get_constraintdef",
    OidMap::TEXT,
    &[OidMap::OID],
    'f',
    's',
    false
  ),
  p!(
    11025,
    "pg_get_constraintdef",
    OidMap::TEXT,
    &[OidMap::OID, OidMap::BOOL],
    'f',
    's',
    false
  ),
  p!(
    11026,
    "pg_get_partkeydef",
    OidMap::TEXT,
    &[OidMap::OID],
    'f',
    's',
    false
  ),
  p!(
    11027,
    "pg_get_partbounddef",
    OidMap::TEXT,
    &[OidMap::OID],
    'f',
    's',
    false
  ),
  p!(
    11028,
    "pg_get_triggerdef",
    OidMap::TEXT,
    &[OidMap::OID],
    'f',
    's',
    false
  ),
  p!(
    11029,
    "pg_get_triggerdef",
    OidMap::TEXT,
    &[OidMap::OID, OidMap::BOOL],
    'f',
    's',
    false
  ),
  p!(
    11030,
    "pg_get_functiondef",
    OidMap::TEXT,
    &[OidMap::OID],
    'f',
    's',
    false
  ),
  p!(
    11031,
    "pg_get_function_arguments",
    OidMap::TEXT,
    &[OidMap::OID],
    'f',
    's',
    false
  ),
  p!(
    11032,
    "pg_get_function_identity_arguments",
    OidMap::TEXT,
    &[OidMap::OID],
    'f',
    's',
    false
  ),
  p!(
    11033,
    "pg_get_function_result",
    OidMap::TEXT,
    &[OidMap::OID],
    'f',
    's',
    false
  ),
  p!(
    11034,
    "pg_get_ruledef",
    OidMap::TEXT,
    &[OidMap::OID],
    'f',
    's',
    false
  ),
  p!(
    11035,
    "pg_get_ruledef",
    OidMap::TEXT,
    &[OidMap::OID, OidMap::BOOL],
    'f',
    's',
    false
  ),
  p!(
    11036,
    "pg_get_userbyid",
    OidMap::NAME,
    &[OidMap::OID],
    'f',
    's',
    false
  ),
  p!(
    11037,
    "format_type",
    OidMap::TEXT,
    &[OidMap::OID, OidMap::INT4],
    'f',
    's',
    false
  ),
  p!(
    11038,
    "quote_ident",
    OidMap::TEXT,
    &[OidMap::TEXT],
    'f',
    'i',
    false
  ),
  p!(
    11039,
    "quote_literal",
    OidMap::TEXT,
    &[OidMap::TEXT],
    'f',
    'i',
    false
  ),
  p!(
    11040,
    "pg_typeof",
    OidMap::REGTYPE,
    &[OidMap::ANY],
    'f',
    's',
    false
  ),
  p!(
    11041,
    "to_regclass",
    OidMap::REGCLASS,
    &[OidMap::TEXT],
    'f',
    's',
    false
  ),
  p!(
    11042,
    "has_table_privilege",
    OidMap::BOOL,
    &[OidMap::OID, OidMap::TEXT],
    'f',
    's',
    false
  ),
  p!(
    11043,
    "has_database_privilege",
    OidMap::BOOL,
    &[OidMap::OID, OidMap::TEXT],
    'f',
    's',
    false
  ),
  p!(
    11044,
    "has_schema_privilege",
    OidMap::BOOL,
    &[OidMap::OID, OidMap::TEXT],
    'f',
    's',
    false
  ),
  p!(
    11045,
    "has_function_privilege",
    OidMap::BOOL,
    &[OidMap::OID, OidMap::TEXT],
    'f',
    's',
    false
  ),
  p!(
    11046,
    "has_sequence_privilege",
    OidMap::BOOL,
    &[OidMap::OID, OidMap::TEXT],
    'f',
    's',
    false
  ),
  p!(
    11047,
    "pg_has_role",
    OidMap::BOOL,
    &[OidMap::OID, OidMap::TEXT],
    'f',
    's',
    false
  ),
  p!(
    11048,
    "aclexplode",
    OidMap::RECORD,
    &[ACL_ITEM_ARRAY],
    'f',
    's',
    false,
    all: &[
      ACL_ITEM_ARRAY,
      OidMap::OID,
      OidMap::OID,
      OidMap::TEXT,
      OidMap::BOOL,
    ],
    modes: &['i', 'o', 'o', 'o', 'o'],
    names: &["acl", "grantor", "grantee", "privilege_type", "is_grantable"]
  ),
  p!(
    11049,
    "obj_description",
    OidMap::TEXT,
    &[OidMap::OID],
    'f',
    's',
    false
  ),
  p!(
    11050,
    "obj_description",
    OidMap::TEXT,
    &[OidMap::OID, OidMap::NAME],
    'f',
    's',
    false
  ),
  p!(
    11051,
    "shobj_description",
    OidMap::TEXT,
    &[OidMap::OID, OidMap::NAME],
    'f',
    's',
    false
  ),
  p!(
    11052,
    "col_description",
    OidMap::TEXT,
    &[OidMap::OID, OidMap::INT4],
    'f',
    's',
    false
  ),
  p!(
    11053,
    "pg_relation_size",
    OidMap::INT8,
    &[OidMap::REGCLASS],
    'f',
    's',
    false
  ),
  p!(
    11054,
    "pg_table_size",
    OidMap::INT8,
    &[OidMap::REGCLASS],
    'f',
    's',
    false
  ),
  p!(
    11055,
    "pg_total_relation_size",
    OidMap::INT8,
    &[OidMap::REGCLASS],
    'f',
    's',
    false
  ),
  p!(
    11056,
    "pg_database_size",
    OidMap::INT8,
    &[OidMap::OID],
    'f',
    's',
    false
  ),
  p!(
    11057,
    "pg_tablespace_size",
    OidMap::INT8,
    &[OidMap::OID],
    'f',
    's',
    false
  ),
  p!(
    11058,
    "pg_size_pretty",
    OidMap::TEXT,
    &[OidMap::INT8],
    'f',
    'i',
    false
  ),
  p!(
    11059,
    "pg_blocking_pids",
    INT4_ARRAY,
    &[OidMap::INT4],
    'f',
    's',
    false
  ),
  p!(
    11060,
    "pg_cancel_backend",
    OidMap::BOOL,
    &[OidMap::INT4],
    'f',
    'v',
    false
  ),
  p!(
    11061,
    "pg_terminate_backend",
    OidMap::BOOL,
    &[OidMap::INT4],
    'f',
    'v',
    false
  ),
  p!(
    11089,
    "pg_terminate_backend",
    OidMap::BOOL,
    &[OidMap::INT4, OidMap::INT8],
    'f',
    'v',
    false
  ),
];

/// Total number of builtin `pg_proc` rows.
const PROC_LEN: usize = PROC_HEAD_LI.len() + PROC_TAIL_LI.len();

const PROC_ALL_LI: [PgProcRow; PROC_LEN] = concat_proc(PROC_HEAD_LI, PROC_TAIL_LI);

/// Every builtin and information function exposed by `pg_proc`.
pub static PROC_LI: &[PgProcRow] = &PROC_ALL_LI;

const fn concat_proc(head: &[PgProcRow], tail: &[PgProcRow]) -> [PgProcRow; PROC_LEN] {
  let mut out = [PROC_HEAD_LI[0]; PROC_LEN];
  let mut index = 0;
  while index < head.len() {
    out[index] = head[index];
    index += 1;
  }
  index = 0;
  while index < tail.len() {
    out[head.len() + index] = tail[index];
    index += 1;
  }
  out
}

/// Looks up a function row by OID.
pub fn proc_by_oid(oid: u32) -> Option<&'static PgProcRow> {
  PROC_LI.iter().find(|row| row.oid == oid)
}

/// Looks up the first function row with `name`.
pub fn proc_by_name(name: &str) -> Option<&'static PgProcRow> {
  PROC_OID.get(name).and_then(|oid| proc_by_oid(*oid))
}
