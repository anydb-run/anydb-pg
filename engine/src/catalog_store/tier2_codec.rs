//! Codecs for nested Tier-2, RLS, trigger, foreign-key, partition, and GIN descriptors.

use anydb_base::{
  ColId, RoleId, ScopeId, StorageEpoch, StorageTier, TableId, TierPolicy, TierWritePolicy, Tso,
};
use anydb_catalog::{FkAction, FkMatch};
use anydb_fts_core::TsConfig;
use anydb_partition::{
  BoundValue, DecimalKey, FloatKey, PartBound, PartValue, PartitionMeta, PartitionState,
  PartitionStrategy, ValueKind,
};
use anydb_plan::{
  ForeignKey, PolicyMeta,
  rls::{PolicyCmd, RlsExpr, RlsPolicy, RlsPred},
};
use anydb_runtime::Result;
use anydb_sql_ir::PolicyCommand;
use hipstr::LocalHipStr;

use super::wire::{
  Reader, corrupt, put_bool, put_i64, put_len, put_opt_str, put_raw_buf, put_str, put_u32, put_u64,
};
use crate::tier2::PartEntrySnapshot;

/// Marker introducing the canonical foreign-key record layout.
const FK_RECORD_MARKER: u8 = 0xFF;

/// Version of the canonical foreign-key record layout.
const FK_RECORD_VER: u8 = 1;

pub(crate) fn encode_policy_meta(w: &mut Vec<u8>, policy: &PolicyMeta) {
  put_u64(w, policy.table_id.get());
  put_str(w, policy.name.as_str());
  put_opt_str(w, policy.using_expr.as_ref().map(LocalHipStr::as_str));
  put_opt_str(w, policy.check_expr.as_ref().map(LocalHipStr::as_str));
  put_bool(w, policy.enabled);
  put_bool(w, policy.permissive);
  w.push(match policy.command {
    PolicyCommand::All => 0,
    PolicyCommand::Select => 1,
    PolicyCommand::Insert => 2,
    PolicyCommand::Update => 3,
    PolicyCommand::Delete => 4,
  });
  put_len(w, policy.role_li.len());
  for role in &policy.role_li {
    put_str(w, role.as_str());
  }
}

pub(crate) fn decode_policy_meta(r: &mut Reader<'_>) -> Result<PolicyMeta> {
  let table_id = TableId::new(r.u64()?);
  let name = r.hip()?;
  let using_expr = r.opt_hip()?;
  let check_expr = r.opt_hip()?;
  let enabled = r.bool()?;
  let permissive = r.bool()?;
  let command = match r.u8()? {
    0 => PolicyCommand::All,
    1 => PolicyCommand::Select,
    2 => PolicyCommand::Insert,
    3 => PolicyCommand::Update,
    4 => PolicyCommand::Delete,
    _ => return Err(corrupt("invalid policy command")),
  };
  let role_cnt = r.bounded_len(4)?;
  let mut role_li = Vec::with_capacity(role_cnt);
  for _ in 0..role_cnt {
    role_li.push(r.hip()?);
  }
  Ok(PolicyMeta {
    table_id,
    name,
    using_expr,
    check_expr,
    enabled,
    permissive,
    command,
    role_li,
  })
}

pub(crate) fn encode_fk(w: &mut Vec<u8>, fk: &ForeignKey) {
  w.push(FK_RECORD_MARKER);
  w.push(FK_RECORD_VER);
  put_str(w, fk.name.as_str());
  put_len(w, fk.col_li.len());
  for col in &fk.col_li {
    put_u32(w, col.get());
  }
  put_str(w, fk.ref_table.as_str());
  put_opt_str(w, fk.ref_schema.as_ref().map(LocalHipStr::as_str));
  put_len(w, fk.ref_col_name_li.len());
  for col_name in &fk.ref_col_name_li {
    put_str(w, col_name.as_str());
  }
  w.push(fk.on_update as u8);
  w.push(fk.on_delete as u8);
  w.push(fk.match_type as u8);
}

pub(crate) fn decode_fk(r: &mut Reader<'_>) -> Result<ForeignKey> {
  if r.u8()? != FK_RECORD_MARKER {
    return Err(corrupt("invalid foreign-key record marker"));
  }
  if r.u8()? != FK_RECORD_VER {
    return Err(corrupt("unsupported foreign-key record version"));
  }
  let name = r.hip()?;
  let col_cnt = r.bounded_len(4)?;
  let mut col_li = Vec::with_capacity(col_cnt);
  for _ in 0..col_cnt {
    col_li.push(ColId::new(r.u32()?));
  }
  let ref_table = r.hip()?;
  let ref_schema = r.opt_hip()?;
  let ref_cnt = r.bounded_len(4)?;
  let mut ref_col_name_li = Vec::with_capacity(ref_cnt);
  for _ in 0..ref_cnt {
    ref_col_name_li.push(r.hip()?);
  }
  let on_update = decode_fk_action(r.u8()?)?;
  let on_delete = decode_fk_action(r.u8()?)?;
  let match_type = decode_fk_match(r.u8()?)?;
  Ok(ForeignKey {
    name,
    col_li,
    ref_table,
    ref_schema,
    ref_col_name_li,
    on_update,
    on_delete,
    match_type,
  })
}

/// Decodes one referential action byte.
fn decode_fk_action(raw: u8) -> Result<FkAction> {
  match raw {
    0 => Ok(FkAction::NoAction),
    1 => Ok(FkAction::Restrict),
    2 => Ok(FkAction::Cascade),
    3 => Ok(FkAction::SetNull),
    4 => Ok(FkAction::SetDefault),
    _ => Err(corrupt("invalid foreign-key action")),
  }
}

/// Decodes one foreign-key match byte.
fn decode_fk_match(raw: u8) -> Result<FkMatch> {
  match raw {
    0 => Ok(FkMatch::Full),
    1 => Ok(FkMatch::Partial),
    2 => Ok(FkMatch::Simple),
    _ => Err(corrupt("invalid foreign-key match type")),
  }
}

pub(crate) fn encode_rls_policy(w: &mut Vec<u8>, policy: &RlsPolicy) {
  put_u64(w, policy.id);
  put_u64(w, policy.table_id);
  w.push(match policy.cmd {
    PolicyCmd::All => 0,
    PolicyCmd::Select => 1,
    PolicyCmd::Insert => 2,
    PolicyCmd::Update => 3,
    PolicyCmd::Delete => 4,
  });
  put_bool(w, policy.is_permissive);
  put_len(w, policy.role_li.len());
  for role in &policy.role_li {
    put_u64(w, role.get());
  }
  encode_opt_rls_expr(w, policy.using_expr.as_ref());
  encode_opt_rls_expr(w, policy.with_check_expr.as_ref());
  put_bool(w, policy.is_leakproof);
}

pub(crate) fn decode_rls_policy(r: &mut Reader<'_>) -> Result<RlsPolicy> {
  let id = r.u64()?;
  let table_id = r.u64()?;
  let cmd = match r.u8()? {
    0 => PolicyCmd::All,
    1 => PolicyCmd::Select,
    2 => PolicyCmd::Insert,
    3 => PolicyCmd::Update,
    4 => PolicyCmd::Delete,
    _ => return Err(corrupt("invalid rls cmd")),
  };
  let is_permissive = r.bool()?;
  let role_cnt = r.bounded_len(8)?;
  let mut role_li = Vec::with_capacity(role_cnt);
  for _ in 0..role_cnt {
    role_li.push(RoleId::new(r.u64()?));
  }
  let using_expr = decode_opt_rls_expr(r)?;
  let with_check_expr = decode_opt_rls_expr(r)?;
  let is_leakproof = r.bool()?;
  Ok(RlsPolicy {
    id,
    table_id,
    cmd,
    is_permissive,
    role_li,
    using_expr,
    with_check_expr,
    is_leakproof,
  })
}

fn encode_opt_rls_expr(w: &mut Vec<u8>, expr: Option<&RlsExpr>) {
  match expr {
    None => w.push(0),
    Some(inner) => {
      w.push(1);
      encode_rls_expr(w, inner);
    }
  }
}

fn decode_opt_rls_expr(r: &mut Reader<'_>) -> Result<Option<RlsExpr>> {
  match r.u8()? {
    0 => Ok(None),
    1 => Ok(Some(decode_rls_expr(r)?)),
    _ => Err(corrupt("invalid optional rls expr")),
  }
}

fn encode_rls_expr(w: &mut Vec<u8>, expr: &RlsExpr) {
  match expr {
    RlsExpr::True => w.push(0),
    RlsExpr::False => w.push(1),
    RlsExpr::Pred(pred) => {
      w.push(2);
      put_str(w, &pred.name);
      put_bool(w, pred.leakproof);
    }
    RlsExpr::Scope(scope_id) => {
      w.push(3);
      put_u64(w, scope_id.get());
    }
    RlsExpr::And(item_li) => {
      w.push(4);
      put_len(w, item_li.len());
      for item in item_li {
        encode_rls_expr(w, item);
      }
    }
    RlsExpr::Or(item_li) => {
      w.push(5);
      put_len(w, item_li.len());
      for item in item_li {
        encode_rls_expr(w, item);
      }
    }
    RlsExpr::Not(inner) => {
      w.push(6);
      encode_rls_expr(w, inner);
    }
  }
}

fn decode_rls_expr(r: &mut Reader<'_>) -> Result<RlsExpr> {
  match r.u8()? {
    0 => Ok(RlsExpr::True),
    1 => Ok(RlsExpr::False),
    2 => {
      let name = r.string()?;
      let leakproof = r.bool()?;
      Ok(RlsExpr::Pred(RlsPred::new(name, leakproof)))
    }
    3 => Ok(RlsExpr::Scope(ScopeId::new(r.u64()?))),
    4 => {
      let cnt = r.bounded_len(1)?;
      let mut item_li = Vec::with_capacity(cnt);
      for _ in 0..cnt {
        item_li.push(decode_rls_expr(r)?);
      }
      Ok(RlsExpr::And(item_li))
    }
    5 => {
      let cnt = r.bounded_len(1)?;
      let mut item_li = Vec::with_capacity(cnt);
      for _ in 0..cnt {
        item_li.push(decode_rls_expr(r)?);
      }
      Ok(RlsExpr::Or(item_li))
    }
    6 => Ok(RlsExpr::Not(Box::new(decode_rls_expr(r)?))),
    _ => Err(corrupt("invalid rls expr")),
  }
}

pub(crate) fn encode_part_snapshot(w: &mut Vec<u8>, part: &PartEntrySnapshot) {
  put_str(w, &part.parent);
  put_u64(w, part.root_table_id);
  put_i64(w, part.root_phys_table_id);
  put_len(w, part.key_col_li.len());
  for cid in &part.key_col_li {
    put_u32(w, cid.get());
  }
  put_len(w, part.key_kind_li.len());
  for kind in &part.key_kind_li {
    w.push(value_kind_tag(*kind));
  }
  match part.strategy {
    PartitionStrategy::Range => w.push(0),
    PartitionStrategy::List => w.push(1),
    PartitionStrategy::Hash { modulus } => {
      w.push(2);
      put_u32(w, modulus);
    }
  }
  put_u64(w, part.schema_epoch);
  put_len(w, part.child_li.len());
  for (child_name, meta, bound) in &part.child_li {
    put_str(w, child_name);
    put_u64(w, meta.table_id);
    put_i64(w, meta.phys_table_id);
    put_opt_tier(w, meta.tier_policy);
    encode_part_state(w, meta.state);
    encode_part_bound(w, bound);
  }
}

pub(crate) fn decode_part_snapshot(r: &mut Reader<'_>) -> Result<PartEntrySnapshot> {
  let parent = r.string()?;
  let root_table_id = r.u64()?;
  let root_phys_table_id = r.i64()?;
  let key_cnt = r.bounded_len(4)?;
  let mut key_col_li = Vec::with_capacity(key_cnt);
  for _ in 0..key_cnt {
    key_col_li.push(ColId::new(r.u32()?));
  }
  let kind_cnt = r.bounded_len(8)?;
  let mut key_kind_li = Vec::with_capacity(kind_cnt);
  for _ in 0..kind_cnt {
    key_kind_li.push(decode_value_kind(r.u8()?)?);
  }
  let strategy = match r.u8()? {
    0 => PartitionStrategy::Range,
    1 => PartitionStrategy::List,
    2 => PartitionStrategy::Hash { modulus: r.u32()? },
    _ => return Err(corrupt("invalid partition strategy")),
  };
  let schema_epoch = r.u64()?;
  let child_cnt = r.bounded_len(23)?;
  let mut child_li = Vec::with_capacity(child_cnt);
  for _ in 0..child_cnt {
    let child_name = r.string()?;
    let table_id = r.u64()?;
    let phys_table_id = r.i64()?;
    let tier_policy = decode_opt_tier(r)?;
    let state = decode_part_state(r)?;
    let mut meta = PartitionMeta::new(child_name.clone(), table_id, phys_table_id);
    if let Some(policy) = tier_policy {
      meta = meta.with_tier_policy(policy);
    }
    meta.state = state;
    let bound = decode_part_bound(r)?;
    child_li.push((child_name, meta, bound));
  }
  Ok(PartEntrySnapshot {
    parent,
    root_table_id,
    root_phys_table_id,
    key_col_li,
    key_kind_li,
    strategy,
    schema_epoch,
    child_li,
  })
}

fn encode_part_state(w: &mut Vec<u8>, state: PartitionState) {
  match state {
    PartitionState::Attached => w.push(0),
    PartitionState::PendingDetach { fence_ts } => {
      w.push(1);
      put_u64(w, fence_ts);
    }
    PartitionState::Detached => w.push(2),
  }
}

fn decode_part_state(r: &mut Reader<'_>) -> Result<PartitionState> {
  match r.u8()? {
    0 => Ok(PartitionState::Attached),
    1 => Ok(PartitionState::PendingDetach { fence_ts: r.u64()? }),
    2 => Ok(PartitionState::Detached),
    _ => Err(corrupt("invalid partition state")),
  }
}

/// Stable byte tag of one partition key value family.
const fn value_kind_tag(kind: ValueKind) -> u8 {
  match kind {
    ValueKind::Null => 0,
    ValueKind::Bool => 1,
    ValueKind::Int => 2,
    ValueKind::Uint => 3,
    ValueKind::Float => 4,
    ValueKind::Decimal => 5,
    ValueKind::Text => 6,
    ValueKind::Bytes => 7,
  }
}

/// Decodes one partition key value family tag.
fn decode_value_kind(tag: u8) -> Result<ValueKind> {
  match tag {
    0 => Ok(ValueKind::Null),
    1 => Ok(ValueKind::Bool),
    2 => Ok(ValueKind::Int),
    3 => Ok(ValueKind::Uint),
    4 => Ok(ValueKind::Float),
    5 => Ok(ValueKind::Decimal),
    6 => Ok(ValueKind::Text),
    7 => Ok(ValueKind::Bytes),
    _ => Err(corrupt("invalid partition key value kind")),
  }
}

fn put_opt_tier(w: &mut Vec<u8>, policy: Option<TierPolicy>) {
  match policy {
    None => w.push(0),
    Some(p) => {
      w.push(1);
      w.push(p.tier.as_u8());
      w.push(p.write_policy.as_u8());
      put_u64(w, p.cold_after_sec);
      put_u64(w, p.cold_watermark_ts.0);
      put_u64(w, p.cold_epoch.get());
    }
  }
}

fn decode_opt_tier(r: &mut Reader<'_>) -> Result<Option<TierPolicy>> {
  match r.u8()? {
    0 => Ok(None),
    1 => {
      let tier = StorageTier::from_u8(r.u8()?).ok_or_else(|| corrupt("invalid storage tier"))?;
      let write_policy =
        TierWritePolicy::from_u8(r.u8()?).ok_or_else(|| corrupt("invalid tier write policy"))?;
      let cold_after_sec = r.u64()?;
      let cold_watermark_ts = Tso::new(r.u64()?);
      let cold_epoch = StorageEpoch::new(r.u64()?);
      Ok(Some(TierPolicy {
        tier,
        write_policy,
        cold_after_sec,
        cold_watermark_ts,
        cold_epoch,
      }))
    }
    _ => Err(corrupt("invalid opt tier policy")),
  }
}

fn encode_part_bound(w: &mut Vec<u8>, bound: &PartBound) {
  match bound {
    PartBound::Range { lower, upper } => {
      w.push(0);
      put_len(w, lower.len());
      for bv in lower {
        encode_bound_val(w, bv);
      }
      put_len(w, upper.len());
      for bv in upper {
        encode_bound_val(w, bv);
      }
    }
    PartBound::List { value_li } => {
      w.push(1);
      put_len(w, value_li.len());
      for tuple in value_li {
        put_len(w, tuple.len());
        for val in tuple {
          encode_part_val(w, val);
        }
      }
    }
    PartBound::Hash { modulus, remainder } => {
      w.push(2);
      put_u32(w, *modulus);
      put_u32(w, *remainder);
    }
    PartBound::Default => w.push(3),
  }
}

fn decode_part_bound(r: &mut Reader<'_>) -> Result<PartBound> {
  match r.u8()? {
    0 => {
      let low_cnt = r.bounded_len(1)?;
      let mut lower = Vec::with_capacity(low_cnt);
      for _ in 0..low_cnt {
        lower.push(decode_bound_val(r)?);
      }
      let up_cnt = r.bounded_len(1)?;
      let mut upper = Vec::with_capacity(up_cnt);
      for _ in 0..up_cnt {
        upper.push(decode_bound_val(r)?);
      }
      Ok(PartBound::Range { lower, upper })
    }
    1 => {
      let row_cnt = r.bounded_len(4)?;
      let mut value_li = Vec::with_capacity(row_cnt);
      for _ in 0..row_cnt {
        let col_cnt = r.bounded_len(1)?;
        let mut tuple = Vec::with_capacity(col_cnt);
        for _ in 0..col_cnt {
          tuple.push(decode_part_val(r)?);
        }
        value_li.push(tuple);
      }
      Ok(PartBound::List { value_li })
    }
    2 => Ok(PartBound::Hash {
      modulus: r.u32()?,
      remainder: r.u32()?,
    }),
    3 => Ok(PartBound::Default),
    _ => Err(corrupt("invalid partition bound")),
  }
}

fn encode_bound_val(w: &mut Vec<u8>, bv: &BoundValue) {
  match bv {
    BoundValue::Min => w.push(0),
    BoundValue::Value(pv) => {
      w.push(1);
      encode_part_val(w, pv);
    }
    BoundValue::Max => w.push(2),
  }
}

fn decode_bound_val(r: &mut Reader<'_>) -> Result<BoundValue> {
  match r.u8()? {
    0 => Ok(BoundValue::Min),
    1 => Ok(BoundValue::Value(decode_part_val(r)?)),
    2 => Ok(BoundValue::Max),
    _ => Err(corrupt("invalid bound value")),
  }
}

fn encode_part_val(w: &mut Vec<u8>, pv: &PartValue) {
  match pv {
    PartValue::Bool(b) => {
      w.push(0);
      put_bool(w, *b);
    }
    PartValue::Int(i) => {
      w.push(1);
      put_i64(w, *i);
    }
    PartValue::Float(f) => {
      w.push(2);
      put_u64(w, f.get().to_bits());
    }
    PartValue::Text(t) => {
      w.push(3);
      put_str(w, t.as_str());
    }
    PartValue::Bytes(b) => {
      w.push(4);
      put_raw_buf(w, b.as_ref());
    }
    PartValue::Null => w.push(5),
    PartValue::Uint(u) => {
      w.push(6);
      put_u64(w, *u);
    }
    PartValue::Decimal(d) => {
      w.push(7);
      w.extend_from_slice(&d.mantissa().to_le_bytes());
      put_u32(w, d.scale());
    }
  }
}

fn decode_part_val(r: &mut Reader<'_>) -> Result<PartValue> {
  match r.u8()? {
    0 => Ok(PartValue::Bool(r.bool()?)),
    1 => Ok(PartValue::Int(r.i64()?)),
    2 => Ok(PartValue::Float(FloatKey::new(f64::from_bits(r.u64()?)))),
    3 => Ok(PartValue::Text(r.hip()?)),
    4 => Ok(PartValue::Bytes(r.raw_buf()?.to_vec().into())),
    5 => Ok(PartValue::Null),
    6 => Ok(PartValue::Uint(r.u64()?)),
    7 => {
      let mantissa = i128::from_le_bytes(r.take_fixed::<16>()?);
      let scale = u32::from_le_bytes(r.take_fixed::<4>()?);
      Ok(PartValue::Decimal(DecimalKey::new(mantissa, scale)))
    }
    _ => Err(corrupt("invalid part value")),
  }
}

pub(crate) const fn ts_config_tag(cfg: TsConfig) -> u8 {
  match cfg {
    TsConfig::Auto => 0,
    TsConfig::Simple => 1,
    TsConfig::English => 2,
    TsConfig::German => 3,
    TsConfig::French => 4,
    TsConfig::Spanish => 5,
    TsConfig::Portuguese => 6,
    TsConfig::Italian => 7,
    TsConfig::Dutch => 8,
    TsConfig::Swedish => 9,
    TsConfig::Turkish => 10,
    TsConfig::Chinese => 11,
    TsConfig::Japanese => 12,
    TsConfig::Korean => 13,
    TsConfig::Russian => 14,
    TsConfig::Arabic => 15,
    TsConfig::Greek => 16,
  }
}

pub(crate) fn ts_config_from_tag(tag: u8) -> Result<TsConfig> {
  Ok(match tag {
    0 => TsConfig::Auto,
    1 => TsConfig::Simple,
    2 => TsConfig::English,
    3 => TsConfig::German,
    4 => TsConfig::French,
    5 => TsConfig::Spanish,
    6 => TsConfig::Portuguese,
    7 => TsConfig::Italian,
    8 => TsConfig::Dutch,
    9 => TsConfig::Swedish,
    10 => TsConfig::Turkish,
    11 => TsConfig::Chinese,
    12 => TsConfig::Japanese,
    13 => TsConfig::Korean,
    14 => TsConfig::Russian,
    15 => TsConfig::Arabic,
    16 => TsConfig::Greek,
    _ => return Err(corrupt("invalid TsConfig tag")),
  })
}
