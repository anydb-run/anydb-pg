//! Shared advisory locks and `pg_listening_channels`.

use std::{cell::RefCell, rc::Rc};

use anydb_base::{DatabaseId, OrgId, OwnedDatum, RoleId, SqlArray, SqlType};
use anydb_pg_binder::SchemaSnapshotExt;
use anydb_pg_sysview::{AdvisoryLockState, SessionAuth, SnapshotSource, SysContext, SysFuncEval};
use anydb_plan::SchemaSnapshot;

fn setup() -> (SnapshotSource, SysContext) {
  let snapshot = SchemaSnapshot::from_ddl("CREATE TABLE public.t (id bigint);").expect("snapshot");
  let source = SnapshotSource::from_snapshot(&snapshot);
  let session = SessionAuth::database_scoped(
    OrgId::new(1),
    DatabaseId::new(1),
    RoleId::new(10),
    "anydb",
    "org_a",
    "alice",
  );
  (source, SysContext::new(session, 1_700_000_000, 4242))
}

fn int(value: i64) -> OwnedDatum {
  OwnedDatum::Int8(value)
}

#[test]
fn shared_holders_coexist_and_block_exclusive_requests() {
  let (source, ctx1) = setup();
  let (_, mut ctx2) = setup();
  ctx2.backend_pid = 4243;
  let shared = Rc::new(RefCell::new(AdvisoryLockState::new()));
  let ctx1 = ctx1.with_advisory(Rc::clone(&shared));
  let ctx2 = ctx2.with_advisory(Rc::clone(&shared));
  let mut eval1 = SysFuncEval::new(&ctx1, &source);
  let mut eval2 = SysFuncEval::new(&ctx2, &source);

  assert_eq!(
    eval1
      .eval("pg_try_advisory_lock_shared", &[int(42)])
      .expect("first shared"),
    OwnedDatum::Bool(true)
  );
  assert_eq!(
    eval2
      .eval("pg_try_advisory_lock_shared", &[int(42)])
      .expect("second shared"),
    OwnedDatum::Bool(true),
    "shared acquisitions from different sessions coexist"
  );
  assert_eq!(
    eval2
      .eval("pg_try_advisory_lock", &[int(42)])
      .expect("exclusive against shared"),
    OwnedDatum::Bool(false),
    "an exclusive request is blocked by a shared holder"
  );

  assert_eq!(
    eval1
      .eval("pg_advisory_unlock_shared", &[int(42)])
      .expect("unlock first shared"),
    OwnedDatum::Bool(true)
  );
  assert_eq!(
    eval2
      .eval("pg_advisory_unlock_shared", &[int(42)])
      .expect("unlock second shared"),
    OwnedDatum::Bool(true)
  );
  assert_eq!(
    eval1
      .eval("pg_try_advisory_lock", &[int(42)])
      .expect("exclusive after release"),
    OwnedDatum::Bool(true)
  );
}

#[test]
fn transaction_shared_lock_is_shared_and_released_at_transaction_end() {
  let (source, ctx1) = setup();
  let (_, mut ctx2) = setup();
  ctx2.backend_pid = 4243;
  let shared = Rc::new(RefCell::new(AdvisoryLockState::new()));
  let ctx1 = ctx1.with_advisory(Rc::clone(&shared));
  let ctx2 = ctx2.with_advisory(Rc::clone(&shared));
  let mut eval1 = SysFuncEval::new(&ctx1, &source);
  let mut eval2 = SysFuncEval::new(&ctx2, &source);

  assert_eq!(
    eval1
      .eval("pg_advisory_xact_lock_shared", &[int(7)])
      .expect("shared xact lock"),
    OwnedDatum::Null
  );
  assert_eq!(
    eval2
      .eval("pg_try_advisory_xact_lock_shared", &[int(7)])
      .expect("second shared xact lock"),
    OwnedDatum::Bool(true)
  );
  assert_eq!(
    eval2
      .eval("pg_try_advisory_lock", &[int(7)])
      .expect("exclusive against shared xact"),
    OwnedDatum::Bool(false)
  );

  shared.borrow_mut().release_xact(4242);
  assert_eq!(
    eval2
      .eval("pg_try_advisory_lock_shared", &[int(7)])
      .expect("after first xact release"),
    OwnedDatum::Bool(true)
  );
}

#[test]
fn listening_channels_expose_the_session_registrations() {
  let (source, ctx) = setup();
  let ctx = ctx.with_listening_channel_li(vec![String::from("alpha"), String::from("beta")]);
  let mut eval = SysFuncEval::new(&ctx, &source);
  assert_eq!(
    eval.eval("pg_listening_channels", &[]).expect("channels"),
    OwnedDatum::Array(SqlArray::from_text_slice(&["alpha", "beta"]).expect("array"))
  );

  let (source, ctx) = setup();
  let mut eval = SysFuncEval::new(&ctx, &source);
  assert_eq!(
    eval.eval("pg_listening_channels", &[]).expect("empty"),
    OwnedDatum::Array(SqlArray::empty(SqlType::Text))
  );
}
