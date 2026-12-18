use anydb_base::SqlType;

use super::*;

/// One `pg_operator` row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PgOperatorRow {
  /// `pg_operator.oid`.
  pub oid: u32,
  /// `pg_operator.oprname`.
  pub name: &'static str,
  /// `pg_operator.oprleft`.
  pub left: u32,
  /// `pg_operator.oprright`.
  pub right: u32,
  /// `pg_operator.oprresult`.
  pub result: u32,
  /// `pg_operator.oprcanmerge`.
  pub can_merge: bool,
  /// `pg_operator.oprcanhash`.
  pub can_hash: bool,
}

const fn op(oid: u32, name: &'static str, left: u32, right: u32, result: u32) -> PgOperatorRow {
  PgOperatorRow {
    oid,
    name,
    left,
    right,
    result,
    can_merge: false,
    can_hash: false,
  }
}

const fn op_merge(
  oid: u32,
  name: &'static str,
  left: u32,
  right: u32,
  result: u32,
) -> PgOperatorRow {
  PgOperatorRow {
    can_merge: true,
    can_hash: false,
    ..op(oid, name, left, right, result)
  }
}

const fn op_merge_hash(
  oid: u32,
  name: &'static str,
  left: u32,
  right: u32,
  result: u32,
) -> PgOperatorRow {
  PgOperatorRow {
    can_merge: true,
    can_hash: true,
    ..op(oid, name, left, right, result)
  }
}

/// Common builtin operators.
pub static OPERATOR_LI: &[PgOperatorRow] = &[
  op_merge_hash(96, "=", OidMap::INT4, OidMap::INT4, OidMap::BOOL),
  op_merge(97, "<", OidMap::INT4, OidMap::INT4, OidMap::BOOL),
  op_merge_hash(98, "=", OidMap::INT2, OidMap::INT2, OidMap::BOOL),
  op(521, "+", OidMap::INT4, OidMap::INT4, OidMap::INT4),
  op(551, "-", OidMap::INT4, OidMap::INT4, OidMap::INT4),
  op(529, "*", OidMap::INT4, OidMap::INT4, OidMap::INT4),
  op(528, "/", OidMap::INT4, OidMap::INT4, OidMap::INT4),
  op_merge_hash(410, "=", OidMap::INT8, OidMap::INT8, OidMap::BOOL),
  op_merge(411, "<", OidMap::INT8, OidMap::INT8, OidMap::BOOL),
  op_merge_hash(672, "=", OidMap::TEXT, OidMap::TEXT, OidMap::BOOL),
  op_merge(664, "<", OidMap::TEXT, OidMap::TEXT, OidMap::BOOL),
  op_merge_hash(1751, "=", OidMap::OID, OidMap::OID, OidMap::BOOL),
  op_merge_hash(2357, "=", OidMap::NAME, OidMap::NAME, OidMap::BOOL),
];

/// One `pg_am` row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PgAmRow {
  /// `pg_am.oid`.
  pub oid: u32,
  /// `pg_am.amname`.
  pub name: &'static str,
  /// `pg_am.amhandler`.
  pub handler: u32,
  /// `pg_am.amtype`.
  pub kind: char,
}

/// Access methods exposed to clients.
pub static AM_LI: &[PgAmRow] = &[
  PgAmRow {
    oid: 2,
    name: "heap",
    handler: 3,
    kind: 't',
  },
  PgAmRow {
    oid: 403,
    name: "btree",
    handler: 330,
    kind: 'i',
  },
  PgAmRow {
    oid: 405,
    name: "hash",
    handler: 331,
    kind: 'i',
  },
  PgAmRow {
    oid: 2742,
    name: "gin",
    handler: 2743,
    kind: 'i',
  },
  PgAmRow {
    oid: 8,
    name: "hnsw",
    handler: 11080,
    kind: 'i',
  },
  PgAmRow {
    oid: 3580,
    name: "brin",
    handler: 335,
    kind: 'i',
  },
];

/// One `pg_cast` row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PgCastRow {
  /// `pg_cast.oid`.
  pub oid: u32,
  /// `pg_cast.castsource`.
  pub source: u32,
  /// `pg_cast.casttarget`.
  pub target: u32,
  /// `pg_cast.castfunc`.
  pub func: u32,
  /// `pg_cast.castcontext`: `i`, `a` or `e`.
  pub context: char,
  /// `pg_cast.castmethod`: `f`, `i` or `b`.
  pub method: char,
}

const fn cast(
  oid: u32,
  source: u32,
  target: u32,
  func: u32,
  context: char,
  method: char,
) -> PgCastRow {
  PgCastRow {
    oid,
    source,
    target,
    func,
    context,
    method,
  }
}

/// Common builtin casts.
pub static CAST_LI: &[PgCastRow] = &[
  PgCastRow {
    oid: 113,
    source: OidMap::INT8,
    target: OidMap::INT2,
    func: 714,
    context: 'a',
    method: 'f',
  },
  PgCastRow {
    oid: 114,
    source: OidMap::INT8,
    target: OidMap::INT4,
    func: 480,
    context: 'a',
    method: 'f',
  },
  PgCastRow {
    oid: 115,
    source: OidMap::INT2,
    target: OidMap::INT8,
    func: 714,
    context: 'i',
    method: 'f',
  },
  PgCastRow {
    oid: 116,
    source: OidMap::INT4,
    target: OidMap::INT8,
    func: 481,
    context: 'i',
    method: 'f',
  },
  PgCastRow {
    oid: 117,
    source: OidMap::INT4,
    target: OidMap::INT2,
    func: 313,
    context: 'a',
    method: 'f',
  },
  PgCastRow {
    oid: 118,
    source: OidMap::INT2,
    target: OidMap::INT4,
    func: 314,
    context: 'i',
    method: 'f',
  },
  PgCastRow {
    oid: 173,
    source: OidMap::INT4,
    target: OidMap::NUMERIC,
    func: 1740,
    context: 'i',
    method: 'f',
  },
  PgCastRow {
    oid: 178,
    source: OidMap::TEXT,
    target: OidMap::NAME,
    func: 2248,
    context: 'i',
    method: 'f',
  },
  PgCastRow {
    oid: 401,
    source: OidMap::TEXT,
    target: OidMap::VARCHAR,
    func: 401,
    context: 'i',
    method: 'b',
  },
  // json/jsonb conversion and the I/O casts catalog clients rely on.
  cast(3_804, OidMap::JSON, OidMap::JSONB, 3_804, 'a', 'f'),
  cast(3_805, OidMap::JSONB, OidMap::JSON, 3_805, 'a', 'f'),
  cast(3_806, OidMap::INT4, OidMap::TEXT, 0, 'a', 'i'),
  // Binary-coercible `reg*` to `oid` conversions.
  cast(3_810, OidMap::REGCLASS, OidMap::OID, 0, 'i', 'b'),
  cast(3_811, OidMap::REGPROC, OidMap::OID, 0, 'i', 'b'),
  cast(3_812, OidMap::REGTYPE, OidMap::OID, 0, 'i', 'b'),
  cast(3_813, OidMap::REGPROCEDURE, OidMap::OID, 0, 'i', 'b'),
  cast(3_814, OidMap::REGOPER, OidMap::OID, 0, 'i', 'b'),
  cast(3_815, OidMap::REGOPERATOR, OidMap::OID, 0, 'i', 'b'),
  cast(3_816, OidMap::REGNAMESPACE, OidMap::OID, 0, 'i', 'b'),
  cast(3_817, OidMap::REGROLE, OidMap::OID, 0, 'i', 'b'),
  cast(3_818, OidMap::REGCOLLATION, OidMap::OID, 0, 'i', 'b'),
  cast(3_819, OidMap::REGCONFIG, OidMap::OID, 0, 'i', 'b'),
  cast(3_820, OidMap::REGDICTIONARY, OidMap::OID, 0, 'i', 'b'),
];

/// One `pg_language` row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PgLanguageRow {
  /// `pg_language.oid`.
  pub oid: u32,
  /// `pg_language.lanname`.
  pub name: &'static str,
  /// `pg_language.lanispl`.
  pub is_pl: bool,
  /// `pg_language.lanpltrusted`.
  pub trusted: bool,
  /// `pg_language.lanplcallfoid`.
  pub call: u32,
}

/// Procedural languages.
pub static LANGUAGE_LI: &[PgLanguageRow] = &[
  PgLanguageRow {
    oid: 12,
    name: "internal",
    is_pl: false,
    trusted: false,
    call: 0,
  },
  PgLanguageRow {
    oid: 13,
    name: "c",
    is_pl: false,
    trusted: false,
    call: 0,
  },
  PgLanguageRow {
    oid: 14,
    name: "sql",
    is_pl: true,
    trusted: true,
    call: 0,
  },
  PgLanguageRow {
    oid: 9020,
    name: "plpgsql",
    is_pl: true,
    trusted: true,
    call: 11081,
  },
];

/// One `pg_collation` row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PgCollationRow {
  /// `pg_collation.oid`.
  pub oid: u32,
  /// `pg_collation.collname`.
  pub name: &'static str,
  /// `pg_collation.collprovider`.
  pub provider: char,
  /// `pg_collation.collencoding`.
  pub encoding: i32,
  /// `pg_collation.collcollate`.
  pub collate: &'static str,
  /// `pg_collation.collctype`.
  pub ctype: &'static str,
}

/// Builtin collations.
pub static COLLATION_LI: &[PgCollationRow] = &[
  PgCollationRow {
    oid: 100,
    name: "default",
    provider: 'd',
    encoding: -1,
    collate: "",
    ctype: "",
  },
  PgCollationRow {
    oid: 950,
    name: "C",
    provider: 'c',
    encoding: -1,
    collate: "C",
    ctype: "C",
  },
  PgCollationRow {
    oid: 951,
    name: "POSIX",
    provider: 'c',
    encoding: -1,
    collate: "POSIX",
    ctype: "POSIX",
  },
  PgCollationRow {
    oid: 3140,
    name: "ucs_basic",
    provider: 'c',
    encoding: 6,
    collate: "C",
    ctype: "C",
  },
];

/// One `pg_tablespace` row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PgTablespaceRow {
  /// `pg_tablespace.oid`.
  pub oid: u32,
  /// `pg_tablespace.spcname`.
  pub name: &'static str,
}

/// Builtin tablespaces.
pub static TABLESPACE_LI: &[PgTablespaceRow] = &[
  PgTablespaceRow {
    oid: 1663,
    name: "pg_default",
  },
  PgTablespaceRow {
    oid: 1664,
    name: "pg_global",
  },
];

/// One `pg_aggregate` row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PgAggregateRow {
  /// `pg_aggregate.aggfnoid`, referencing `pg_proc`.
  pub func: u32,
  /// `pg_aggregate.aggkind`.
  pub kind: char,
  /// `pg_aggregate.aggnumdirectargs`.
  pub direct_arg_cnt: i16,
  /// `pg_aggregate.aggtransfn`.
  pub transfn: u32,
  /// `pg_aggregate.aggfinalfn`.
  pub finalfn: u32,
  /// `pg_aggregate.aggtranstype`.
  pub transtype: u32,
}

/// Builtin aggregate implementations.
const fn aggregate(func: u32, transfn: u32, finalfn: u32, transtype: u32) -> PgAggregateRow {
  PgAggregateRow {
    func,
    kind: 'n',
    direct_arg_cnt: 0,
    transfn,
    finalfn,
    transtype,
  }
}

pub static AGGREGATE_LI: &[PgAggregateRow] = &[
  PgAggregateRow {
    func: 11062,
    kind: 'n',
    direct_arg_cnt: 0,
    transfn: 11090,
    finalfn: 11091,
    transtype: OidMap::ANY_ARRAY,
  },
  PgAggregateRow {
    func: 11064,
    kind: 'n',
    direct_arg_cnt: 0,
    transfn: 11092,
    finalfn: 0,
    transtype: OidMap::TEXT,
  },
  // Builtin aggregate implementations used by ordinary reporting queries.
  aggregate(12_101, 0, 0, OidMap::INT8),
  aggregate(12_102, 0, 0, OidMap::NUMERIC),
  aggregate(12_103, 0, 0, OidMap::NUMERIC),
  aggregate(12_104, 0, 0, OidMap::INT4),
  aggregate(12_105, 0, 0, OidMap::INT4),
  aggregate(12_106, 0, 0, OidMap::BOOL),
  aggregate(12_107, 0, 0, OidMap::BOOL),
  aggregate(12_108, 0, 0, OidMap::JSON),
  aggregate(12_109, 0, 0, OidMap::JSONB),
];

/// One `pg_opclass` row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PgOpclassRow {
  /// `pg_opclass.oid`.
  pub oid: u32,
  /// `pg_opclass.opcmethod`.
  pub method: u32,
  /// `pg_opclass.opcname`.
  pub name: &'static str,
  /// `pg_opclass.opcnamespace`.
  pub namespace: u32,
  /// `pg_opclass.opcintype`.
  pub intype: u32,
  /// `pg_opclass.opcdefault`.
  pub is_default: bool,
}

/// Builtin operator classes.
pub static OPCLASS_LI: &[PgOpclassRow] = &[
  PgOpclassRow {
    oid: 1978,
    method: 403,
    name: "int4_ops",
    namespace: 11,
    intype: OidMap::INT4,
    is_default: true,
  },
  PgOpclassRow {
    oid: 1979,
    method: 403,
    name: "int2_ops",
    namespace: 11,
    intype: OidMap::INT2,
    is_default: true,
  },
  PgOpclassRow {
    oid: 1981,
    method: 403,
    name: "int8_ops",
    namespace: 11,
    intype: OidMap::INT8,
    is_default: true,
  },
  PgOpclassRow {
    oid: 3124,
    method: 403,
    name: "text_ops",
    namespace: 11,
    intype: OidMap::TEXT,
    is_default: true,
  },
  PgOpclassRow {
    oid: 10003,
    method: 405,
    name: "text_ops",
    namespace: 11,
    intype: OidMap::TEXT,
    is_default: true,
  },
  PgOpclassRow {
    oid: 10010,
    method: 3580,
    name: "u64_minmax_ops",
    namespace: 2_200,
    intype: OidMap::oid(SqlType::Uint8).0,
    is_default: true,
  },
];

/// One `pg_opfamily` row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PgOpfamilyRow {
  /// `pg_opfamily.oid`.
  pub oid: u32,
  /// `pg_opfamily.opfmethod`.
  pub method: u32,
  /// `pg_opfamily.opfname`.
  pub name: &'static str,
}

/// Builtin operator families.
pub static OPFAMILY_LI: &[PgOpfamilyRow] = &[
  PgOpfamilyRow {
    oid: 1976,
    method: 403,
    name: "integer_ops",
  },
  PgOpfamilyRow {
    oid: 1994,
    method: 403,
    name: "text_ops",
  },
  PgOpfamilyRow {
    oid: 1984,
    method: 403,
    name: "numeric_ops",
  },
];

/// One `pg_amop` row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PgAmopRow {
  /// `pg_amop.oid`.
  pub oid: u32,
  /// `pg_amop.amopfamily`.
  pub family: u32,
  /// `pg_amop.amoplefttype`.
  pub left: u32,
  /// `pg_amop.amoprighttype`.
  pub right: u32,
  /// `pg_amop.amopstrategy`.
  pub strategy: i16,
  /// `pg_amop.amoppurpose`.
  pub purpose: char,
  /// `pg_amop.amopopr`.
  pub operator: u32,
  /// `pg_amop.amopmethod`.
  pub method: u32,
}

/// Builtin access-method operators.
pub static AMOP_LI: &[PgAmopRow] = &[
  PgAmopRow {
    oid: 2001,
    family: 1976,
    left: OidMap::INT4,
    right: OidMap::INT4,
    strategy: 1,
    purpose: 's',
    operator: 97,
    method: 403,
  },
  PgAmopRow {
    oid: 2002,
    family: 1976,
    left: OidMap::INT4,
    right: OidMap::INT4,
    strategy: 3,
    purpose: 's',
    operator: 96,
    method: 403,
  },
  PgAmopRow {
    oid: 2003,
    family: 1994,
    left: OidMap::TEXT,
    right: OidMap::TEXT,
    strategy: 1,
    purpose: 's',
    operator: 664,
    method: 403,
  },
];

/// One `pg_amproc` row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PgAmprocRow {
  /// `pg_amproc.oid`.
  pub oid: u32,
  /// `pg_amproc.amprocfamily`.
  pub family: u32,
  /// `pg_amproc.amproclefttype`.
  pub left: u32,
  /// `pg_amproc.amprocrighttype`.
  pub right: u32,
  /// `pg_amproc.amprocnum`.
  pub num: i16,
  /// `pg_amproc.amproc`.
  pub func: u32,
}

/// Builtin support procedures.
pub static AMPROC_LI: &[PgAmprocRow] = &[
  PgAmprocRow {
    oid: 2004,
    family: 1976,
    left: OidMap::INT4,
    right: OidMap::INT4,
    num: 1,
    func: 351,
  },
  PgAmprocRow {
    oid: 2005,
    family: 1994,
    left: OidMap::TEXT,
    right: OidMap::TEXT,
    num: 1,
    func: 360,
  },
];
