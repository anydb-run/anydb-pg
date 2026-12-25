//! PL/pgSQL lowering runs a routine block on the shared procedural VM.

use std::rc::Rc;

use anydb_base::OwnedDatum;
use anydb_pg_plpgsql::{CallCfg as PlCallCfg, Record, TriggerCtx, compile_create};
use anydb_sql_dialect::PgDialect;
use anydb_sql_vm::{
  CallCfg, Diagnostic, HostOp, Result, RoutineBlock, RoutineCursorSpi, RoutineExpr, RoutineHostSpi,
  RoutineOutput, RoutineStmt, RoutineVm,
};
use hio::MockRuntime;

use crate::support::{MockHost, invoke_trigger, invoke_trigger_with_ctx};

struct Cursor {
  row_li: Vec<Vec<OwnedDatum>>,
  index: usize,
}

impl RoutineCursorSpi for Cursor {
  fn col_name_li(&self) -> &[hipstr::LocalHipStr<'static>] {
    &[]
  }

  async fn next_row(&mut self) -> Result<Option<Vec<OwnedDatum>>> {
    let row = self.row_li.get(self.index).cloned();
    if row.is_some() {
      self.index += 1;
    }
    Ok(row)
  }

  fn row_count(&self) -> u64 {
    self.index as u64
  }
}

#[derive(Default)]
struct Host;

impl RoutineHostSpi for Host {
  type Cursor = Cursor;
  type Plan = ();

  async fn prepare(&mut self, _sql: &str, _arg_li: &[OwnedDatum]) -> Result<()> {
    Ok(())
  }

  async fn exec_plan(&mut self, _plan: &(), _arg_li: &[OwnedDatum]) -> Result<u64> {
    Ok(0)
  }

  async fn open_cursor_plan(&mut self, _plan: (), _arg_li: &[OwnedDatum]) -> Result<Self::Cursor> {
    Ok(Cursor {
      row_li: Vec::new(),
      index: 0,
    })
  }

  async fn exec_sql(&mut self, _sql: &str, _arg_li: &[OwnedDatum]) -> Result<u64> {
    Ok(0)
  }

  async fn open_cursor(&mut self, _sql: &str, _arg_li: &[OwnedDatum]) -> Result<Self::Cursor> {
    Ok(Cursor {
      row_li: Vec::new(),
      index: 0,
    })
  }

  async fn close_cursor(&mut self, _cursor: Self::Cursor) -> Result<()> {
    Ok(())
  }

  async fn eval_host_op(&mut self, _op: &HostOp, _arg_li: &[OwnedDatum]) -> Result<OwnedDatum> {
    Ok(OwnedDatum::Int8(5))
  }

  async fn push_savepoint(&mut self) -> Result<()> {
    Ok(())
  }

  async fn release_savepoint(&mut self) -> Result<()> {
    Ok(())
  }

  async fn rollback_savepoint(&mut self) -> Result<()> {
    Ok(())
  }

  fn savepoint_depth(&self) -> usize {
    0
  }

  async fn commit(&mut self) -> Result<()> {
    Ok(())
  }

  async fn rollback(&mut self) -> Result<()> {
    Ok(())
  }

  async fn emit_notice(&mut self, _diagnostic: Diagnostic) -> Result<()> {
    Ok(())
  }

  async fn checkpoint(&mut self) -> Result<()> {
    Ok(())
  }
}

#[test]
fn trigger_returns_new_and_old_as_typed_output() {
  let new = Record {
    col_li: Rc::new(vec![String::from("id")]),
    val_li: vec![OwnedDatum::Int8(7)],
  };
  let old = Record {
    col_li: Rc::new(vec![String::from("id")]),
    val_li: vec![OwnedDatum::Int8(9)],
  };
  let cfg = PlCallCfg {
    trigger: true,
    ..PlCallCfg::default()
  };
  let new_func = compile_create(
    "CREATE FUNCTION trg_new() RETURNS trigger LANGUAGE plpgsql AS $$
     BEGIN
       RETURN NEW;
     END;
     $$",
  )
  .expect("RETURN NEW compiles");
  let mut host = MockHost::new();
  let result =
    invoke_trigger(&new_func, &mut host, None, Some(new.clone()), cfg).expect("RETURN NEW runs");
  assert_eq!(result.record, Some(new));

  let old_func = compile_create(
    "CREATE FUNCTION trg_old() RETURNS trigger LANGUAGE plpgsql AS $$
     BEGIN
       RETURN OLD;
     END;
     $$",
  )
  .expect("RETURN OLD compiles");
  let result =
    invoke_trigger(&old_func, &mut host, Some(old.clone()), None, cfg).expect("RETURN OLD runs");
  assert_eq!(result.record, Some(old));
}

#[test]
fn routine_block_runs_on_the_shared_vm() {
  let block = RoutineBlock {
    label: None,
    decl_li: Vec::new(),
    body_li: vec![RoutineStmt::Return(Some(Box::new(RoutineExpr::Constant(
      OwnedDatum::Int8(42),
    ))))],
    handler_li: Vec::new(),
  };
  let mut vm: RoutineVm<Host, PgDialect> =
    RoutineVm::with_dialect(Host).with_call_cfg(CallCfg::default());
  let rt = MockRuntime::new().expect("mock runtime");
  assert_eq!(
    rt.block_on(vm.run(&block))
      .expect("the shared VM runs the block"),
    RoutineOutput::Scalar(OwnedDatum::Int8(42))
  );
}

#[test]
fn trigger_context_variables_bind_and_expose_tg_argv() {
  let func = compile_create(
    "CREATE FUNCTION ctx_trg() RETURNS trigger LANGUAGE plpgsql AS $$
     BEGIN
       RAISE NOTICE 'name=% when=% level=% op=% schema=% table=% nargs=% a0=% a1=% rel=%',
         TG_NAME, TG_WHEN, TG_LEVEL, TG_OP, TG_TABLE_SCHEMA, TG_TABLE_NAME,
         TG_NARGS, TG_ARGV[0], TG_ARGV[1], TG_RELID;
       RETURN NEW;
     END;
     $$",
  )
  .expect("TG variables compile");
  let ctx = TriggerCtx {
    name: String::from("trg_one"),
    when: "BEFORE",
    level: "ROW",
    op: "UPDATE",
    relid: 42,
    table_name: String::from("t"),
    table_schema: String::from("public"),
    arg_li: vec![String::from("alpha"), String::from("beta")],
  };
  let cfg = PlCallCfg {
    trigger: true,
    ..PlCallCfg::default()
  };
  let mut host = MockHost::new();
  invoke_trigger_with_ctx(&func, &mut host, &ctx, None, None, cfg).expect("ctx trigger runs");
  let notice = host
    .notice_li
    .iter()
    .map(|(_, msg)| msg.as_str())
    .collect::<Vec<_>>();
  assert_eq!(
    notice,
    vec![
      "name=trg_one when=BEFORE level=ROW op=UPDATE schema=public table=t nargs=2 a0=alpha a1=beta rel=42"
    ]
  );
}
