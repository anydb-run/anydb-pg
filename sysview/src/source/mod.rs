//! Catalog access contract, immutable session authority and usage counters.
//!
//! The scanner never receives a SQL `WHERE` clause. It receives an immutable
//! [`SessionAuth`] whose capability mask produces a physical clamp, and a
//! [`MetaSource`] whose OID lookup is backed by `SYS_META_OID`. A database
//! scoped session therefore cannot widen its scan by crafting a predicate.
//!
//! Every metadata accessor is keyed by `(org, database)` so a session never
//! sees sibling databases and a multi-database scan emits each object once.

use core::ops::Range;

use anydb_base::{DatabaseId, OrgId, RoleId, SchemaId, TableId, TimeoutCeiling};
use anydb_catalog::{DatabaseMeta, EnumTypeMeta};
use anydb_plan::{SchemaMeta, SchemaSnapshot, SequenceMeta, TableSnapshot, ViewMeta};
use anydb_spi_tenant::CapMask;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use crate::{
  deparse::{TriggerEvent, TriggerTiming},
  error::{Error, Result},
};

mod acl;
mod backend;
mod contract;
mod model;
mod snapshot;
mod usage_summary;

pub use self::{acl::*, contract::*, model::*, snapshot::*, usage_summary::*};

/// PostgreSQL `pg_namespace.oid` of one schema identifier.
///
/// Sharded 64-bit identifiers that do not fit the linear window fall back to a
/// stable high-range allocation; the inverse only accepts the linear window so
/// an unrelated low OID never aliases `pg_catalog`.
pub const fn schema_pg_oid(schema_id: SchemaId) -> u32 {
  match schema_id.get() {
    0 => 11,
    1 => 2_200,
    val if val == u64::MAX - 2 => 13_209,
    val if val == u64::MAX - 1 => 13_208,
    u64::MAX => 13_207,
    other => {
      let offset = other.saturating_sub(2);
      if offset <= (u32::MAX - 16_384) as u64 {
        16_384 + offset as u32
      } else {
        16_384 + (fnv_u64(other) & 0x7FFF_FFFF) as u32
      }
    }
  }
}

// `schema_pg_oid` is `pub const fn` and `ihash::hash64` is not const-evaluable;
// keep this single compile-time hash for sharded 64-bit fallback OIDs only.
const fn fnv_u64(raw: u64) -> u64 {
  let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
  let byte_li = raw.to_le_bytes();
  let mut index = 0;
  while index < byte_li.len() {
    hash ^= byte_li[index] as u64;
    hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    index += 1;
  }
  hash
}
