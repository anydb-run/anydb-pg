//! `icode` catalog payload encoders, decoders, and semantic validators.

use core::num::NonZeroU32;

use anydb_base::{ColId, LeaseOwnerId, Oid, OidMap, RoleId, SqlType, TableId};
use anydb_catalog::{
  EnumLabelMeta, EnumTypeMeta, IndexKind, IndexMeta, MetaObject, PartitionMeta, PgTableExt,
  TableExt, TableExtList, TableMeta,
};
use anydb_partition::PartitionStrategy;
use anydb_plan::{
  ForeignKey, PolicyMeta, SchemaMeta, SequenceMeta, ViewColumn, ViewMeta, rls::RlsPolicy,
};
use anydb_trigger::TriggerMeta;
use hipstr::LocalHipStr;

use super::{
  ext_codec::{GinKindDecoded, HnswKindDecoded, decode_gin_kind_raw, decode_hnsw_kind_raw},
  tier2_codec::{
    ForeignKeyWire, PartTreeWire, PolicyMetaWire, RlsPolicyWire, decode_part_child,
    decode_value_kind, encode_part_child, fk_from_wire, fk_to_wire, policy_meta_from_wire,
    policy_meta_to_wire, rls_policy_from_wire, rls_policy_to_wire, value_kind_tag,
  },
};
use crate::{
  Error, Result,
  engine::{PublicationEntry, SequenceEntry, SubscriptionEntry, ViewEntry, ViewRefreshLease},
  tier2::{GinEntrySnapshot, HnswEntrySnapshot, PartEntrySnapshot},
};

pub(super) fn corrupt(reason: &'static str) -> Error {
  Error::Config(Box::new(String::from(reason)))
}

#[derive(Default)]
pub(crate) struct DecodedTableExt {
  pub identity_col: Option<ColId>,
  pub fk_li: Vec<ForeignKey>,
  pub temp_owner: Option<u32>,
  pub part_entry: Option<PartEntrySnapshot>,
  pub gin_snapshot_li: Vec<GinEntrySnapshot>,
  pub hnsw_snapshot_li: Vec<HnswEntrySnapshot>,
}

pub(crate) struct DecodedPolicy {
  pub policy_meta: PolicyMeta,
  pub rls_policy: RlsPolicy,
}

pub(crate) struct DecodedTrigger {
  pub table_id: u64,
  pub meta: TriggerMeta,
}

#[derive(Debug, Default, icode::Encode, icode::Decode)]
struct TableExtPgWire(
  Option<u32>,
  Vec<ForeignKeyWire>,
  #[icode(default)] Option<u32>,
);

type ViewMatRefreshWire = ([u8; 16], u64, u64);

#[derive(Debug, Default, icode::Encode, icode::Decode)]
struct ViewWire(
  Vec<(String, u32, bool)>,
  String,
  bool,
  Option<u64>,
  bool,
  u64,
  #[icode(default)] Option<ViewMatRefreshWire>,
);

#[derive(Debug, Default, icode::Encode, icode::Decode)]
struct SeqWire(
  i64,
  i64,
  i64,
  i64,
  i64,
  bool,
  bool,
  Option<(u64, u32)>,
  bool,
  #[icode(default)] u64,
);

#[derive(Debug, Default, icode::Encode, icode::Decode)]
struct EnumWire(u32, #[icode(default)] Vec<(String, u32, u32)>);

#[derive(Debug, Default, icode::Encode, icode::Decode)]
struct PubWire(bool, #[icode(default)] Vec<String>);

#[derive(Debug, Default, icode::Encode, icode::Decode)]
struct SubWire(
  String,
  Vec<String>,
  bool,
  bool,
  bool,
  bool,
  #[icode(default)] String,
);

pub(super) fn decode_sql_type(raw: u32) -> Result<SqlType> {
  OidMap::from_oid(Oid::new(raw))
    .ok_or_else(|| corrupt("unknown sql type oid in catalog object payload"))
}

pub(crate) fn encode_schema_payload(owner_role_id: RoleId) -> Vec<u8> {
  icode::encode(&owner_role_id.get())
}

pub(crate) fn decode_schema_meta(obj: &MetaObject) -> Result<SchemaMeta> {
  let owner: u64 = icode::decode(&obj.payload).map_err(|_| corrupt("corrupt schema payload"))?;
  Ok(SchemaMeta {
    schema_id: obj.schema_id,
    db_id: obj.db_id,
    name: obj.name.clone(),
    owner_role_id: RoleId::new(owner),
  })
}

pub(crate) fn encode_table_ext(
  identity_col: Option<ColId>,
  fk_li: &[ForeignKey],
  temp_owner: Option<u32>,
  part_entry: Option<&PartEntrySnapshot>,
) -> TableExtList {
  if identity_col.is_none() && fk_li.is_empty() && temp_owner.is_none() && part_entry.is_none() {
    return TableExtList::default();
  }
  let mut ext_li = Vec::with_capacity(2);
  if identity_col.is_some() || !fk_li.is_empty() || temp_owner.is_some() {
    let raw = icode::encode(&TableExtPgWire(
      identity_col.map(ColId::get),
      fk_li.iter().map(fk_to_wire).collect(),
      temp_owner,
    ));
    ext_li.push(TableExt::Pg(PgTableExt {
      reloption_raw: raw,
      toast_rel_id: 0,
    }));
  }
  if let Some(part) = part_entry {
    let tree_raw = icode::encode(&PartTreeWire(
      part.parent.clone(),
      part.root_table_id,
      part.root_phys_table_id,
      part
        .key_kind_li
        .iter()
        .map(|k| value_kind_tag(*k))
        .collect(),
      part
        .child_li
        .iter()
        .map(|(n, m, b)| encode_part_child(n, m, b))
        .collect(),
    ));
    let (strategy, hash_modulus) = match part.strategy {
      PartitionStrategy::Range => (0, 0),
      PartitionStrategy::List => (1, 0),
      PartitionStrategy::Hash { modulus } => (2, modulus),
    };
    ext_li.push(TableExt::Partition(PartitionMeta::new(
      strategy,
      hash_modulus,
      part.key_col_li.clone(),
      tree_raw,
      part.schema_epoch,
    )));
  }
  TableExtList::new(ext_li)
}

fn gin_key_col(meta: &TableMeta, index: &IndexMeta) -> Result<ColId> {
  let cid = index
    .key_col_li
    .first()
    .copied()
    .ok_or_else(|| corrupt("GIN index descriptor is missing its key column"))?;
  let col = meta
    .column(cid)
    .ok_or_else(|| corrupt("GIN index descriptor references a missing key column"))?;
  if col.dropped {
    return Err(corrupt(
      "GIN index descriptor references a dropped key column",
    ));
  }
  Ok(cid)
}

fn hnsw_key_col(meta: &TableMeta, index: &IndexMeta) -> Result<ColId> {
  let [cid] = index.key_col_li.as_slice() else {
    return Err(corrupt(
      "HNSW index descriptor requires exactly one key column",
    ));
  };
  let col = meta
    .column(*cid)
    .ok_or_else(|| corrupt("HNSW index descriptor references a missing key column"))?;
  if col.dropped {
    return Err(corrupt(
      "HNSW index descriptor references a dropped key column",
    ));
  }
  if col.pg_type != SqlType::Vector {
    return Err(corrupt("HNSW key column is not a vector column"));
  }
  Ok(*cid)
}

fn validate_partition_snapshot(meta: &TableMeta, part: &PartEntrySnapshot) -> Result<()> {
  if part.root_table_id != meta.table_id.get() {
    return Err(corrupt("partition snapshot root does not match its table"));
  }
  if part.key_col_li.len() != part.key_kind_li.len() {
    return Err(corrupt("partition snapshot key column list mismatch"));
  }
  for &cid in &part.key_col_li {
    let col = meta
      .column(cid)
      .ok_or_else(|| corrupt("partition snapshot references a missing key column"))?;
    if col.dropped {
      return Err(corrupt(
        "partition snapshot references a dropped key column",
      ));
    }
  }
  Ok(())
}

pub(crate) fn decode_table_ext(meta: &TableMeta, ext_li: &TableExtList) -> Result<DecodedTableExt> {
  let mut decoded = DecodedTableExt::default();
  if let Some(pg) = ext_li.pg()
    && !pg.reloption_raw.is_empty()
  {
    let w: TableExtPgWire =
      icode::decode(&pg.reloption_raw).map_err(|_| corrupt("corrupt table extension payload"))?;
    decoded.identity_col = w.0.map(ColId::new);
    decoded.fk_li = w.1.into_iter().map(fk_from_wire).collect::<Result<_>>()?;
    decoded.temp_owner = w.2;
  }
  for index in &meta.index_li {
    if !index.state.is_public() {
      continue;
    }
    match &index.kind {
      IndexKind::Gin { raw } => {
        let col_id = gin_key_col(meta, index)?;
        if let GinKindDecoded::Registered(tokenizer) = decode_gin_kind_raw(raw)? {
          decoded.gin_snapshot_li.push(GinEntrySnapshot {
            table_id: meta.table_id.get(),
            index_id: index.index_id.get(),
            phys_table_id: meta.phys_table_id,
            col_id,
            tokenizer,
            index_name: index.name.as_str().to_owned(),
          });
        }
      }
      IndexKind::Hnsw { raw } => {
        let col_id = hnsw_key_col(meta, index)?;
        if let HnswKindDecoded::Registered(metric) = decode_hnsw_kind_raw(raw)? {
          decoded.hnsw_snapshot_li.push(HnswEntrySnapshot {
            table_id: meta.table_id.get(),
            index_id: index.index_id.get(),
            phys_table_id: meta.phys_table_id,
            col_id,
            metric,
            index_name: index.name.as_str().to_owned(),
          });
        }
      }
      IndexKind::BTree => {}
    }
  }
  if let Some(part) = ext_li.partition() {
    let tree: PartTreeWire =
      icode::decode(&part.tree_raw).map_err(|_| corrupt("corrupt partition tree payload"))?;
    let strategy = match part.strategy {
      0 => PartitionStrategy::Range,
      1 => PartitionStrategy::List,
      2 => PartitionStrategy::Hash {
        modulus: part.hash_modulus,
      },
      _ => return Err(corrupt("invalid partition strategy")),
    };
    let entry = PartEntrySnapshot {
      parent: tree.0,
      root_table_id: tree.1,
      root_phys_table_id: tree.2,
      key_col_li: part.key_col_li.clone(),
      key_kind_li: tree
        .3
        .into_iter()
        .map(decode_value_kind)
        .collect::<Result<_>>()?,
      strategy,
      schema_epoch: part.schema_epoch,
      child_li: tree
        .4
        .into_iter()
        .map(decode_part_child)
        .collect::<Result<_>>()?,
    };
    validate_partition_snapshot(meta, &entry)?;
    decoded.part_entry = Some(entry);
  }
  Ok(decoded)
}

pub(crate) fn encode_view_payload(e: &ViewEntry) -> Vec<u8> {
  let cols = e
    .meta
    .col_li
    .iter()
    .map(|c| {
      (
        c.name.to_string(),
        OidMap::oid(c.sql_type).get(),
        c.nullable,
      )
    })
    .collect();
  let fence = e
    .refresh_fence
    .map(|l| (*l.owner_id.as_bytes(), l.expire_ms, l.fence_token));
  icode::encode(&ViewWire(
    cols,
    e.query_sql.clone(),
    e.materialized,
    e.backing_table.map(TableId::get),
    e.populated,
    e.refresh_epoch,
    fence,
  ))
}

pub(crate) fn decode_view_entry(obj: &MetaObject) -> Result<ViewEntry> {
  let w: ViewWire = icode::decode(&obj.payload).map_err(|_| corrupt("corrupt view payload"))?;
  let view_id = u32::try_from(obj.object_id).map_err(|_| corrupt("view_id overflow"))?;
  let col_li = w
    .0
    .into_iter()
    .map(|(n, o, null)| {
      Ok(ViewColumn {
        name: LocalHipStr::from(n),
        sql_type: decode_sql_type(o)?,
        nullable: null,
      })
    })
    .collect::<Result<_>>()?;
  Ok(ViewEntry {
    meta: ViewMeta {
      view_id,
      schema_id: obj.schema_id,
      name: obj.name.clone(),
      col_li,
    },
    query_sql: w.1,
    materialized: w.2,
    backing_table: w.3.map(TableId::new),
    populated: w.4,
    refresh_epoch: w.5,
    refresh_fence: w.6.map(|(o, exp, tok)| ViewRefreshLease {
      owner_id: LeaseOwnerId::new(o),
      expire_ms: exp,
      fence_token: tok,
    }),
  })
}

pub(crate) fn encode_seq_payload(e: &SequenceEntry) -> Vec<u8> {
  icode::encode(&SeqWire(
    e.current_val,
    e.meta.start,
    e.meta.increment,
    e.meta.min_value,
    e.meta.max_value,
    e.called,
    e.meta.cycle,
    e.owned_by.map(|(t, c)| (t.get(), c.get())),
    e.binds_column_auto_id,
    e.revision,
  ))
}

pub(crate) fn decode_seq_entry(obj: &MetaObject) -> Result<SequenceEntry> {
  let w: SeqWire = icode::decode(&obj.payload).map_err(|_| corrupt("corrupt sequence payload"))?;
  let pg_oid =
    NonZeroU32::new(obj.pg_oid).ok_or_else(|| corrupt("sequence oid must be non-zero"))?;
  Ok(SequenceEntry {
    meta: SequenceMeta {
      pg_oid,
      schema_id: obj.schema_id,
      name: obj.name.clone(),
      start: w.1,
      increment: w.2,
      min_value: w.3,
      max_value: w.4,
      cycle: w.6,
    },
    owned_by: w.7.map(|(t, c)| (TableId::new(t), ColId::new(c))),
    binds_column_auto_id: w.8,
    current_val: w.0,
    called: w.5,
    revision: w.9,
  })
}

pub(crate) fn encode_enum_payload(item: &EnumTypeMeta) -> Vec<u8> {
  let labels = item
    .label_li
    .iter()
    .map(|l| (l.name.to_string(), l.pg_oid, l.sort_order.to_bits()))
    .collect();
  icode::encode(&EnumWire(item.array_oid, labels))
}

pub(crate) fn decode_enum_meta(obj: &MetaObject) -> Result<EnumTypeMeta> {
  let w: EnumWire = icode::decode(&obj.payload).map_err(|_| corrupt("corrupt enum payload"))?;
  let pg_oid = if obj.pg_oid != 0 {
    obj.pg_oid
  } else {
    u32::try_from(obj.object_id).map_err(|_| corrupt("enum oid overflow"))?
  };
  Ok(EnumTypeMeta {
    pg_oid,
    array_oid: w.0,
    schema_id: obj.schema_id,
    name: obj.name.clone(),
    label_li: w
      .1
      .into_iter()
      .map(|(n, o, s)| EnumLabelMeta {
        name: LocalHipStr::from(n),
        pg_oid: o,
        sort_order: f32::from_bits(s),
      })
      .collect(),
  })
}

pub(crate) fn encode_policy_payload(policy: &PolicyMeta, rls: &RlsPolicy) -> Vec<u8> {
  icode::encode(&(policy_meta_to_wire(policy), rls_policy_to_wire(rls)))
}

pub(crate) fn decode_policy(obj: &MetaObject) -> Result<DecodedPolicy> {
  let (pm, rls): (PolicyMetaWire, RlsPolicyWire) =
    icode::decode(&obj.payload).map_err(|_| corrupt("corrupt policy payload"))?;
  Ok(DecodedPolicy {
    policy_meta: policy_meta_from_wire(pm)?,
    rls_policy: rls_policy_from_wire(rls)?,
  })
}

pub(crate) fn encode_trigger_payload(table_id: u64, trig: &TriggerMeta) -> Result<Vec<u8>> {
  let raw = trig
    .encode()
    .map_err(|_| corrupt("trigger metadata exceeds wire limit"))?;
  Ok(icode::encode(&(table_id, raw)))
}

pub(crate) fn decode_trigger(obj: &MetaObject) -> Result<DecodedTrigger> {
  let (table_id, raw): (u64, Vec<u8>) =
    icode::decode(&obj.payload).map_err(|_| corrupt("corrupt trigger payload"))?;
  let mut meta = TriggerMeta::decode(&raw).map_err(|_| corrupt("corrupt trigger metadata"))?;
  if meta.oid == 0 {
    meta.oid = obj.object_id;
  }
  Ok(DecodedTrigger { table_id, meta })
}

pub(crate) fn encode_publication_payload(entry: &PublicationEntry) -> Vec<u8> {
  icode::encode(&PubWire(entry.all_table, entry.table_name_li.clone()))
}

pub(crate) fn decode_publication_entry(obj: &MetaObject) -> Result<PublicationEntry> {
  let w: PubWire =
    icode::decode(&obj.payload).map_err(|_| corrupt("corrupt publication payload"))?;
  let pg_oid = if obj.pg_oid != 0 {
    obj.pg_oid
  } else {
    u32::try_from(obj.object_id).map_err(|_| corrupt("publication oid overflow"))?
  };
  Ok(PublicationEntry {
    pg_oid,
    name: obj.name.to_string(),
    all_table: w.0,
    table_name_li: w.1,
  })
}

pub(crate) fn encode_subscription_payload(e: &SubscriptionEntry) -> Vec<u8> {
  icode::encode(&SubWire(
    e.conninfo.clone(),
    e.pub_li.clone(),
    e.enabled,
    e.binary,
    e.copy_data,
    e.create_slot,
    e.slot_name.clone(),
  ))
}

pub(crate) fn decode_subscription_entry(obj: &MetaObject) -> Result<SubscriptionEntry> {
  let w: SubWire =
    icode::decode(&obj.payload).map_err(|_| corrupt("corrupt subscription payload"))?;
  let pg_oid = if obj.pg_oid != 0 {
    obj.pg_oid
  } else {
    u32::try_from(obj.object_id).map_err(|_| corrupt("subscription oid overflow"))?
  };
  Ok(SubscriptionEntry {
    pg_oid,
    name: obj.name.to_string(),
    conninfo: w.0,
    pub_li: w.1,
    enabled: w.2,
    binary: w.3,
    copy_data: w.4,
    create_slot: w.5,
    slot_name: w.6,
  })
}
