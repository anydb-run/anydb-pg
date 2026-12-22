//! Mounted trigger transition table scans.

use super::*;

/// Optional pipeline operator produced by a leaf builder.
type OptionalExec<B> = Option<Box<PhysExec<B>>>;

/// Streaming chunk source over a shared read-only transition table.
struct TransitionChunkSource {
  source: Rc<SharedTransitionSource>,
  idx_li: Vec<Option<usize>>,
  sys_col_cnt: usize,
  seg_idx: usize,
  cur_seg: Option<Rc<Vec<anydb_trigger::RowImage>>>,
  seg_pos: usize,
  ram_pos: usize,
}

impl TransitionChunkSource {
  fn project_row(&self, raw: &[OwnedDatum]) -> DataRow {
    let mut row = Vec::with_capacity(self.idx_li.len() + self.sys_col_cnt);
    for pos in &self.idx_li {
      row.push(
        pos
          .and_then(|i| raw.get(i))
          .cloned()
          .unwrap_or(OwnedDatum::Null),
      );
    }
    for _ in 0..self.sys_col_cnt {
      row.push(OwnedDatum::Null);
    }
    row
  }
}

impl RowChunkSource for TransitionChunkSource {
  fn next_chunk(&mut self) -> Result<Option<Vec<DataRow>>, ExecError> {
    let mut batch = Vec::new();
    while batch.len() < DEFAULT_CHUNK_ROW_CNT {
      if let Some(seg) = &self.cur_seg {
        if self.seg_pos < seg.len() {
          let take_cnt = (DEFAULT_CHUNK_ROW_CNT - batch.len()).min(seg.len() - self.seg_pos);
          for img in &seg[self.seg_pos..self.seg_pos + take_cnt] {
            batch.push(self.project_row(&img.val_li));
          }
          self.seg_pos += take_cnt;
          continue;
        }
        self.cur_seg = None;
        self.seg_pos = 0;
      }
      if self.seg_idx < self.source.segment_cnt() {
        let seg = self
          .source
          .read_segment(self.seg_idx)
          .map_err(|err| ExecError::Diag(Box::new(err.to_diag())))?;
        self.seg_idx += 1;
        self.cur_seg = Some(seg);
        self.seg_pos = 0;
        continue;
      }
      let ram = self.source.ram_li();
      if self.ram_pos < ram.len() {
        let take_cnt = (DEFAULT_CHUNK_ROW_CNT - batch.len()).min(ram.len() - self.ram_pos);
        for img in &ram[self.ram_pos..self.ram_pos + take_cnt] {
          batch.push(self.project_row(&img.val_li));
        }
        self.ram_pos += take_cnt;
        continue;
      }
      break;
    }
    if batch.is_empty() {
      Ok(None)
    } else {
      Ok(Some(batch))
    }
  }

  fn reset(&mut self) {
    self.seg_idx = 0;
    self.cur_seg = None;
    self.seg_pos = 0;
    self.ram_pos = 0;
  }
}

/// Executes a scan over an ephemeral mounted trigger transition table.
pub(crate) fn transition_scan_exec<B: KvStore + Clone + 'static>(
  map: &TransitionTableMap,
  plan_rc: &Rc<PlanIr>,
  param_owned: &[OwnedDatum],
  plan: &PlanRef<'_>,
  scan: &anydb_plan::ScanNode,
) -> Result<OptionalExec<B>, ExecError> {
  let Some((meta, source)) = map.get(&scan.table_id) else {
    return Ok(None);
  };
  let projection = extract_col_ref_li(plan, scan.col_li.clone())?;
  let mut out_ty: Vec<SqlType> = projection
    .iter()
    .map(|cid| {
      meta
        .column(*cid)
        .map_or(SqlType::Unknown, |col| col.pg_type)
    })
    .collect();
  for sys in &scan.sys_col_li {
    out_ty.push(sys.sql_type());
  }
  let idx_li: Vec<Option<usize>> = projection
    .iter()
    .map(|cid| {
      meta
        .column_li
        .iter()
        .position(|c| !c.dropped && c.col_id == *cid)
    })
    .collect();
  let chunk_source = TransitionChunkSource {
    source: Rc::clone(source),
    idx_li,
    sys_col_cnt: scan.sys_col_li.len(),
    seg_idx: 0,
    cur_seg: None,
    seg_pos: 0,
    ram_pos: 0,
  };
  let mut exec = PhysExec::Scan(Box::new(ScanExec::Chunk(ChunkRowsExec::new(
    out_ty.clone(),
    Box::new(chunk_source),
  ))));
  if let Some(expr) = scan.filter {
    let pred = Predicate::Bound(ScalarExpr::Bound(Box::new(anydb_exec::BoundScalar {
      plan: Rc::clone(plan_rc),
      expr,
      slot: Rc::new(SlotValue {
        param_li: param_owned.to_vec(),
        ..SlotValue::default()
      }),
    })));
    exec = PhysExec::Filter(FilterExec::new(Box::new(exec), pred, out_ty));
  }
  Ok(Some(Box::new(exec)))
}
