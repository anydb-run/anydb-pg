//! SQL type name resolution.

use anydb_pg_parser::Node;

use super::*;

/// One resolved base type and its optional array element type.
pub(crate) type ResolvedType = (SqlType, Option<SqlType>);

/// Resolves one exact PostgreSQL type name without building a diagnostic.
///
/// Uses the SQL parser's `TypeName` AST so modifiers (`numeric(10, 2)`),
/// schema prefixes (`pg_catalog.int4`), quoted identifiers and array dimensions
/// (`varchar(10)[]`, `int4[][]`) are handled cleanly.
pub(crate) fn resolve_exact_type_and_elem(raw: &str) -> Option<ResolvedType> {
  let parsed = anydb_pg_parser::parse_type(raw).ok()?;
  let ty = parsed.type_name();
  let mut part_li = Vec::new();
  for &id in parsed.arena().list_slice(ty.name) {
    let Node::Ident(ident) = parsed.arena().node(id) else {
      return None;
    };
    part_li.push(ident.as_str());
  }
  if part_li.is_empty() {
    return None;
  }
  let name_li = match part_li.first().copied() {
    Some("public" | "pg_catalog") if part_li.len() >= 2 => &part_li[1..],
    _ => &part_li[..],
  };
  let name = if name_li.first().copied() == Some("interval") {
    String::from("interval")
  } else {
    name_li.join(" ")
  };
  let is_array = ty.array_dim > 0;
  if !is_array
    && let Some(elem_name) = name.strip_prefix('_')
    && let Some(elem) = match_scalar_type_name(elem_name)
  {
    return Some((SqlType::AnyArray, Some(elem)));
  }
  let exact = match_scalar_type_name(&name)?;
  if is_array {
    Some((SqlType::AnyArray, Some(exact)))
  } else {
    Some((exact, None))
  }
}

/// Resolves one PostgreSQL type name through the canonical static map.
///
/// Unknown names are rejected with `42704`; no substring guessing or silent
/// `text` fallback is allowed because both would change a declared type.
pub(crate) fn resolve_type_and_elem(raw: &str) -> PgResult<ResolvedType> {
  resolve_exact_type_and_elem(raw).ok_or_else(|| unknown_type_error(raw))
}

/// Builds the `42704` diagnostic of one undeclared type.
pub(crate) fn unknown_type_error(raw: &str) -> Box<PgDiag> {
  pg_error(
    "42704",
    format!("type \"{}\" does not exist", raw.trim().trim_matches('"')),
  )
}

pub(super) fn match_scalar_type_name(clean: &str) -> Option<SqlType> {
  Some(match clean {
    "i8" | "int1" => SqlType::Int1,
    "u8" | "uint1" => SqlType::Uint1,
    "i16" | "int2" | "smallint" => SqlType::Int2,
    "u16" | "uint2" => SqlType::Uint2,
    "i32" | "int" | "int4" | "integer" => SqlType::Int4,
    "u32" | "uint4" => SqlType::Uint4,
    "i64" | "int8" | "bigint" => SqlType::Int8,
    "u64" | "uint8" => SqlType::Uint8,
    "i128" | "int16" => SqlType::Int128,
    "u128" | "uint16" => SqlType::Uint128,
    "bool" | "boolean" => SqlType::Bool,
    "float4" | "real" | "f32" => SqlType::Float4,
    "float8" | "double precision" | "float" | "f64" => SqlType::Float8,
    "numeric" | "decimal" => SqlType::Numeric,
    "vector" => SqlType::Vector,
    "text" => SqlType::Text,
    "varchar" | "character varying" => SqlType::Varchar,
    "bpchar" | "char" | "character" => SqlType::Bpchar,
    "bit" => SqlType::Bit,
    "bit varying" | "varbit" => SqlType::VarBit,
    "bytea" => SqlType::Bytea,
    "uuid" => SqlType::Uuid,
    "json" => SqlType::Json,
    "jsonb" => SqlType::Jsonb,
    "date" => SqlType::Date,
    "time" | "time without time zone" => SqlType::Time,
    "timetz" | "time with time zone" => SqlType::TimeTz,
    "timestamp" | "timestamp without time zone" => SqlType::Timestamp,
    "timestamptz" | "timestamp with time zone" => SqlType::TimestampTz,
    "interval" => SqlType::Interval,
    "inet" => SqlType::Inet,
    "cidr" => SqlType::Cidr,
    "int4range" => SqlType::Int4Range,
    "numrange" => SqlType::NumRange,
    "tsrange" => SqlType::TsRange,
    "tstzrange" => SqlType::TsTzRange,
    "daterange" => SqlType::DateRange,
    "int8range" => SqlType::Int8Range,
    "int4multirange" => SqlType::Int4MultiRange,
    "nummultirange" => SqlType::NumMultiRange,
    "tsmultirange" => SqlType::TsMultiRange,
    "tstzmultirange" => SqlType::TsTzMultiRange,
    "datemultirange" => SqlType::DateMultiRange,
    "int8multirange" => SqlType::Int8MultiRange,
    "oid" => SqlType::Oid,
    "void" => SqlType::Void,
    "name" => SqlType::Name,
    "xml" => SqlType::Xml,
    "point" => SqlType::Point,
    "lseg" => SqlType::Lseg,
    "path" => SqlType::Path,
    "box" => SqlType::Box,
    "polygon" => SqlType::Polygon,
    "line" => SqlType::Line,
    "circle" => SqlType::Circle,
    "macaddr" => SqlType::MacAddr,
    "macaddr8" => SqlType::MacAddr8,
    "money" => SqlType::Money,
    "tid" => SqlType::Tid,
    "xid" => SqlType::Xid,
    "xid8" => SqlType::Xid8,
    "cid" => SqlType::Cid,
    "aclitem" => SqlType::AclItem,
    "int2vector" => SqlType::Int2Vector,
    "oidvector" => SqlType::OidVector,
    "regproc" => SqlType::Regproc,
    "regprocedure" => SqlType::Regprocedure,
    "regoper" => SqlType::Regoper,
    "regoperator" => SqlType::Regoperator,
    "regclass" => SqlType::Regclass,
    "regtype" => SqlType::Regtype,
    "regconfig" => SqlType::Regconfig,
    "regdictionary" => SqlType::Regdictionary,
    "regnamespace" => SqlType::Regnamespace,
    "regrole" => SqlType::Regrole,
    "regcollation" => SqlType::Regcollation,
    "refcursor" => SqlType::RefCursor,
    "record" => SqlType::Record,
    "cstring" => SqlType::Cstring,
    "any" => SqlType::Any,
    "anyarray" => SqlType::AnyArray,
    "anyelement" => SqlType::AnyElement,
    "anynonarray" => SqlType::AnyNonArray,
    "anyenum" => SqlType::AnyEnum,
    "anyrange" => SqlType::AnyRange,
    "anycompatible" => SqlType::AnyCompatible,
    "anycompatiblearray" => SqlType::AnyCompatibleArray,
    "anycompatiblenonarray" => SqlType::AnyCompatibleNonArray,
    "anycompatiblerange" => SqlType::AnyCompatibleRange,
    "trigger" => SqlType::Trigger,
    "event_trigger" => SqlType::EventTrigger,
    "language_handler" => SqlType::LanguageHandler,
    "internal" => SqlType::Internal,
    "fdw_handler" => SqlType::FdwHandler,
    "tsm_handler" => SqlType::TsmHandler,
    "table_am_handler" => SqlType::TableAmHandler,
    "index_am_handler" => SqlType::IndexAmHandler,
    "pg_ddl_command" => SqlType::PgDdlCommand,
    "pg_node_tree" => SqlType::PgNodeTree,
    "smgr" => SqlType::Smgr,
    "tsvector" => SqlType::TsVector,
    "tsquery" => SqlType::TsQuery,
    "gtsvector" => SqlType::GtsVector,
    "txid_snapshot" => SqlType::TxidSnapshot,
    "pg_lsn" => SqlType::PgLsn,
    "pg_ndistinct" => SqlType::PgNdistinct,
    "pg_dependencies" => SqlType::PgDependency,
    "pg_brin_bloom_summary" => SqlType::PgBrinBloomSummary,
    "pg_brin_minmax_multi_summary" => SqlType::PgBrinMinmaxMultiSummary,
    "pg_mcv_list" => SqlType::PgMcvList,
    "pg_snapshot" => SqlType::PgSnapshot,
    "jsonpath" => SqlType::Jsonpath,
    "unknown" => SqlType::Unknown,
    "year" => SqlType::Year,
    "set64" => SqlType::Set64,
    "binary_float" => SqlType::BinaryFloat,
    "binary_double" => SqlType::BinaryDouble,
    "raw" => SqlType::Raw,
    "blob" => SqlType::Blob,
    "clob" => SqlType::Clob,
    _ => return None,
  })
}
