//! `icode` codecs for Tier-2 RLS, foreign-key, partition tree, and GIN descriptors.

use anydb_base::{
  ColId, RoleId, StorageEpoch, StorageTier, TableId, TierPolicy, TierWritePolicy, Tso,
};
use anydb_catalog::{FkAction, FkMatch};
use anydb_partition::{
  BoundValue, DecimalKey, FloatKey, PartBound, PartValue, PartitionMeta, PartitionState, ValueKind,
};
use anydb_plan::{
  ForeignKey, PolicyMeta,
  rls::{RlsExpr, RlsPolicy, RlsPred},
};
use anydb_sql_ir::PolicyCommand;
use fts_kernel::TsConfig;
use hipstr::LocalHipStr;

use super::codec::corrupt;
use crate::Result;

const TS_CONFIGS: [TsConfig; 17] = [
  TsConfig::Auto,
  TsConfig::Simple,
  TsConfig::English,
  TsConfig::German,
  TsConfig::French,
  TsConfig::Spanish,
  TsConfig::Portuguese,
  TsConfig::Italian,
  TsConfig::Dutch,
  TsConfig::Swedish,
  TsConfig::Turkish,
  TsConfig::Chinese,
  TsConfig::Japanese,
  TsConfig::Korean,
  TsConfig::Russian,
  TsConfig::Arabic,
  TsConfig::Greek,
];

const VALUE_KINDS: [ValueKind; 8] = [
  ValueKind::Null,
  ValueKind::Bool,
  ValueKind::Int,
  ValueKind::Uint,
  ValueKind::Float,
  ValueKind::Decimal,
  ValueKind::Text,
  ValueKind::Bytes,
];

const POLICY_CMDS: [PolicyCommand; 5] = [
  PolicyCommand::All,
  PolicyCommand::Select,
  PolicyCommand::Insert,
  PolicyCommand::Update,
  PolicyCommand::Delete,
];

const FK_ACTIONS: [FkAction; 5] = [
  FkAction::NoAction,
  FkAction::Restrict,
  FkAction::Cascade,
  FkAction::SetNull,
  FkAction::SetDefault,
];

const FK_MATCHES: [FkMatch; 3] = [FkMatch::Full, FkMatch::Partial, FkMatch::Simple];

#[derive(Debug, Default, icode::Encode, icode::Decode)]
pub(super) struct PolicyMetaWire(
  pub u64,
  pub String,
  pub Option<String>,
  pub Option<String>,
  pub bool,
  pub bool,
  pub u8,
  #[icode(default)] pub Vec<String>,
);

#[derive(Debug, Default, icode::Encode, icode::Decode)]
pub(super) struct ForeignKeyWire(
  pub String,
  pub Vec<u32>,
  pub String,
  pub Option<String>,
  pub Vec<String>,
  pub u8,
  pub u8,
  #[icode(default)] pub u8,
);

#[derive(Debug, icode::Encode, icode::Decode)]
pub(super) enum RlsExprNodeWire {
  True,
  False,
  Pred(String, bool),
  And(Vec<u32>),
  Or(Vec<u32>),
  Not(u32),
}

#[derive(Debug, Default, icode::Encode, icode::Decode)]
pub(super) struct RlsPolicyWire(
  pub u64,
  pub u64,
  pub u8,
  pub bool,
  pub Vec<u64>,
  pub Option<Vec<RlsExprNodeWire>>,
  pub Option<Vec<RlsExprNodeWire>>,
  #[icode(default)] pub bool,
);

#[derive(Debug, icode::Encode, icode::Decode)]
pub(super) enum PartValWire {
  Bool(bool),
  Int(i64),
  Float(u64),
  Text(String),
  Bytes(Vec<u8>),
  Null,
  Uint(u64),
  Decimal(i128, u32),
}

#[derive(Debug, icode::Encode, icode::Decode)]
pub(super) enum BoundValWire {
  Min,
  Value(PartValWire),
  Max,
}

#[derive(Debug, icode::Encode, icode::Decode)]
pub(super) enum PartBoundWire {
  Range(Vec<BoundValWire>, Vec<BoundValWire>),
  List(Vec<Vec<PartValWire>>),
  Hash(u32, u32),
  Default,
}

pub(super) type TierWire = (u8, u8, u64, u64, u64);
pub(super) type PartChildWire = (String, u64, i64, Option<TierWire>, (u8, u64), PartBoundWire);

/// Partition snapshot stored in `PartitionMeta::tree_raw` without duplicating
/// outer `strategy`, `hash_modulus`, `key_col_li`, or `schema_epoch`.
#[derive(Debug, Default, icode::Encode, icode::Decode)]
pub(super) struct PartTreeWire(
  pub String,
  pub u64,
  pub i64,
  pub Vec<u8>,
  #[icode(default)] pub Vec<PartChildWire>,
);

pub(super) fn policy_meta_to_wire(p: &PolicyMeta) -> PolicyMetaWire {
  let cmd = POLICY_CMDS
    .iter()
    .position(|c| *c == p.command)
    .map_or(0, |i| i as u8);
  PolicyMetaWire(
    p.table_id.get(),
    p.name.to_string(),
    p.using_expr.as_ref().map(ToString::to_string),
    p.check_expr.as_ref().map(ToString::to_string),
    p.enabled,
    p.permissive,
    cmd,
    p.role_li.iter().map(ToString::to_string).collect(),
  )
}

pub(super) fn policy_meta_from_wire(w: PolicyMetaWire) -> Result<PolicyMeta> {
  let command = POLICY_CMDS
    .get(usize::from(w.6))
    .copied()
    .ok_or_else(|| corrupt("invalid policy command"))?;
  Ok(PolicyMeta {
    table_id: TableId::new(w.0),
    name: LocalHipStr::from(w.1),
    using_expr: w.2.map(LocalHipStr::from),
    check_expr: w.3.map(LocalHipStr::from),
    enabled: w.4,
    permissive: w.5,
    command,
    role_li: w.7.into_iter().map(LocalHipStr::from).collect(),
  })
}

pub(super) fn fk_to_wire(fk: &ForeignKey) -> ForeignKeyWire {
  ForeignKeyWire(
    fk.name.to_string(),
    fk.col_li.iter().map(|c| c.get()).collect(),
    fk.ref_table.to_string(),
    fk.ref_schema.as_ref().map(ToString::to_string),
    fk.ref_col_name_li.iter().map(ToString::to_string).collect(),
    fk.on_update as u8,
    fk.on_delete as u8,
    fk.match_type as u8,
  )
}

pub(super) fn fk_from_wire(w: ForeignKeyWire) -> Result<ForeignKey> {
  Ok(ForeignKey {
    name: LocalHipStr::from(w.0),
    col_li: w.1.into_iter().map(ColId::new).collect(),
    ref_table: LocalHipStr::from(w.2),
    ref_schema: w.3.map(LocalHipStr::from),
    ref_col_name_li: w.4.into_iter().map(LocalHipStr::from).collect(),
    on_update: FK_ACTIONS
      .get(usize::from(w.5))
      .copied()
      .ok_or_else(|| corrupt("invalid foreign-key action"))?,
    on_delete: FK_ACTIONS
      .get(usize::from(w.6))
      .copied()
      .ok_or_else(|| corrupt("invalid foreign-key action"))?,
    match_type: FK_MATCHES
      .get(usize::from(w.7))
      .copied()
      .ok_or_else(|| corrupt("invalid foreign-key match type"))?,
  })
}

fn push_rls_node(out: &mut Vec<RlsExprNodeWire>, expr: &RlsExpr) -> u32 {
  let node = match expr {
    RlsExpr::True => RlsExprNodeWire::True,
    RlsExpr::False => RlsExprNodeWire::False,
    RlsExpr::Pred(p) => RlsExprNodeWire::Pred(p.name.to_string(), p.leakproof),
    RlsExpr::And(li) => RlsExprNodeWire::And(li.iter().map(|c| push_rls_node(out, c)).collect()),
    RlsExpr::Or(li) => RlsExprNodeWire::Or(li.iter().map(|c| push_rls_node(out, c)).collect()),
    RlsExpr::Not(inner) => RlsExprNodeWire::Not(push_rls_node(out, inner)),
  };
  let idx = u32::try_from(out.len()).unwrap_or(u32::MAX);
  out.push(node);
  idx
}

fn rebuild_rls_expr(nodes: Vec<RlsExprNodeWire>) -> Result<RlsExpr> {
  if nodes.is_empty() {
    return Err(corrupt("empty rls expr node stream"));
  }
  let mut built: Vec<Option<RlsExpr>> = Vec::with_capacity(nodes.len());
  let take = |built: &mut Vec<Option<RlsExpr>>, idx: u32| -> Result<RlsExpr> {
    let i = usize::try_from(idx).map_err(|_| corrupt("invalid rls expr index"))?;
    built
      .get_mut(i)
      .and_then(Option::take)
      .ok_or_else(|| corrupt("invalid rls expr ref"))
  };
  for node in nodes {
    let expr = match node {
      RlsExprNodeWire::True => RlsExpr::True,
      RlsExprNodeWire::False => RlsExpr::False,
      RlsExprNodeWire::Pred(n, l) => RlsExpr::Pred(RlsPred::new(n, l)),
      RlsExprNodeWire::And(idxs) => RlsExpr::And(
        idxs
          .into_iter()
          .map(|i| take(&mut built, i))
          .collect::<Result<_>>()?,
      ),
      RlsExprNodeWire::Or(idxs) => RlsExpr::Or(
        idxs
          .into_iter()
          .map(|i| take(&mut built, i))
          .collect::<Result<_>>()?,
      ),
      RlsExprNodeWire::Not(i) => RlsExpr::Not(Box::new(take(&mut built, i)?)),
    };
    built.push(Some(expr));
  }
  built
    .pop()
    .flatten()
    .ok_or_else(|| corrupt("missing root rls expr node"))
}

pub(super) fn rls_policy_to_wire(p: &RlsPolicy) -> RlsPolicyWire {
  let enc = |opt: Option<&RlsExpr>| {
    opt.map(|e| {
      let mut n = Vec::new();
      let _ = push_rls_node(&mut n, e);
      n
    })
  };
  let cmd = POLICY_CMDS
    .iter()
    .position(|c| *c == p.cmd)
    .map_or(0, |i| i as u8);
  RlsPolicyWire(
    p.id,
    p.table_id,
    cmd,
    p.is_permissive,
    p.role_li.iter().map(|r| r.get()).collect(),
    enc(p.using_expr.as_ref()),
    enc(p.with_check_expr.as_ref()),
    p.is_leakproof,
  )
}

pub(super) fn rls_policy_from_wire(w: RlsPolicyWire) -> Result<RlsPolicy> {
  Ok(RlsPolicy {
    id: w.0,
    table_id: w.1,
    cmd: POLICY_CMDS
      .get(usize::from(w.2))
      .copied()
      .ok_or_else(|| corrupt("invalid rls cmd"))?,
    is_permissive: w.3,
    role_li: w.4.into_iter().map(RoleId::new).collect(),
    using_expr: w.5.map(rebuild_rls_expr).transpose()?,
    with_check_expr: w.6.map(rebuild_rls_expr).transpose()?,
    is_leakproof: w.7,
  })
}

pub(super) fn value_kind_tag(kind: ValueKind) -> u8 {
  VALUE_KINDS
    .iter()
    .position(|k| *k == kind)
    .map_or(0, |i| i as u8)
}

pub(super) fn decode_value_kind(tag: u8) -> Result<ValueKind> {
  VALUE_KINDS
    .get(usize::from(tag))
    .copied()
    .ok_or_else(|| corrupt("invalid partition key value kind"))
}

fn pv_to_wire(pv: &PartValue) -> PartValWire {
  match pv {
    PartValue::Bool(b) => PartValWire::Bool(*b),
    PartValue::Int(i) => PartValWire::Int(*i),
    PartValue::Float(f) => PartValWire::Float(f.get().to_bits()),
    PartValue::Text(t) => PartValWire::Text(t.to_string()),
    PartValue::Bytes(b) => PartValWire::Bytes(b.to_vec()),
    PartValue::Null => PartValWire::Null,
    PartValue::Uint(u) => PartValWire::Uint(*u),
    PartValue::Decimal(d) => PartValWire::Decimal(d.mantissa(), d.scale()),
  }
}

fn pv_from_wire(w: PartValWire) -> PartValue {
  match w {
    PartValWire::Bool(b) => PartValue::Bool(b),
    PartValWire::Int(i) => PartValue::Int(i),
    PartValWire::Float(bits) => PartValue::Float(FloatKey::new(f64::from_bits(bits))),
    PartValWire::Text(t) => PartValue::Text(LocalHipStr::from(t)),
    PartValWire::Bytes(b) => PartValue::Bytes(b.into()),
    PartValWire::Null => PartValue::Null,
    PartValWire::Uint(u) => PartValue::Uint(u),
    PartValWire::Decimal(m, s) => PartValue::Decimal(DecimalKey::new(m, s)),
  }
}

pub(super) fn encode_part_child(name: &str, m: &PartitionMeta, b: &PartBound) -> PartChildWire {
  let map_b = |bv: &BoundValue| match bv {
    BoundValue::Min => BoundValWire::Min,
    BoundValue::Value(pv) => BoundValWire::Value(pv_to_wire(pv)),
    BoundValue::Max => BoundValWire::Max,
  };
  let bound = match b {
    PartBound::Range { lower, upper } => PartBoundWire::Range(
      lower.iter().map(map_b).collect(),
      upper.iter().map(map_b).collect(),
    ),
    PartBound::List { value_li } => PartBoundWire::List(
      value_li
        .iter()
        .map(|r| r.iter().map(pv_to_wire).collect())
        .collect(),
    ),
    PartBound::Hash { modulus, remainder } => PartBoundWire::Hash(*modulus, *remainder),
    PartBound::Default => PartBoundWire::Default,
  };
  let state = match m.state {
    PartitionState::Attached => (0, 0),
    PartitionState::PendingDetach { fence_ts } => (1, fence_ts),
    PartitionState::Detached => (2, 0),
  };
  let tier = m.tier_policy.map(|p| {
    (
      p.tier.as_u8(),
      p.write_policy.as_u8(),
      p.cold_after_sec,
      p.cold_watermark_ts.0,
      p.cold_epoch.get(),
    )
  });
  (
    name.to_owned(),
    m.table_id,
    m.phys_table_id,
    tier,
    state,
    bound,
  )
}

pub(super) fn decode_part_child(w: PartChildWire) -> Result<(String, PartitionMeta, PartBound)> {
  let (name, table_id, phys_table_id, tier, (st, fence), bound_w) = w;
  let tier_policy = tier
    .map(|(t, wp, sec, wm, ep)| {
      Ok::<_, crate::Error>(TierPolicy {
        tier: StorageTier::from_u8(t).ok_or_else(|| corrupt("invalid storage tier"))?,
        write_policy: TierWritePolicy::from_u8(wp)
          .ok_or_else(|| corrupt("invalid tier write policy"))?,
        cold_after_sec: sec,
        cold_watermark_ts: Tso::new(wm),
        cold_epoch: StorageEpoch::new(ep),
      })
    })
    .transpose()?;
  let mut meta = PartitionMeta::new(name.clone(), table_id, phys_table_id);
  if let Some(policy) = tier_policy {
    meta = meta.with_tier_policy(policy);
  }
  meta.state = match st {
    0 => PartitionState::Attached,
    1 => PartitionState::PendingDetach { fence_ts: fence },
    2 => PartitionState::Detached,
    _ => return Err(corrupt("invalid partition state")),
  };
  let map_b = |bv: BoundValWire| match bv {
    BoundValWire::Min => BoundValue::Min,
    BoundValWire::Value(pv) => BoundValue::Value(pv_from_wire(pv)),
    BoundValWire::Max => BoundValue::Max,
  };
  let bound = match bound_w {
    PartBoundWire::Range(l, u) => PartBound::Range {
      lower: l.into_iter().map(map_b).collect(),
      upper: u.into_iter().map(map_b).collect(),
    },
    PartBoundWire::List(rows) => PartBound::List {
      value_li: rows
        .into_iter()
        .map(|r| r.into_iter().map(pv_from_wire).collect())
        .collect(),
    },
    PartBoundWire::Hash(modulus, remainder) => PartBound::Hash { modulus, remainder },
    PartBoundWire::Default => PartBound::Default,
  };
  Ok((name, meta, bound))
}

pub(crate) fn ts_config_tag(cfg: TsConfig) -> u8 {
  TS_CONFIGS
    .iter()
    .position(|c| *c == cfg)
    .map_or(0, |i| i as u8)
}

pub(crate) fn ts_config_from_tag(tag: u8) -> Result<TsConfig> {
  TS_CONFIGS
    .get(usize::from(tag))
    .copied()
    .ok_or_else(|| corrupt("invalid TsConfig tag"))
}
