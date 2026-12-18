//! `r4e1c` regression: sequence counter state after the hashed-key rework.
//!
//! The hot `nextval` paths resolve `(org, database, schema, name)` by name
//! hash, so replay, refill queueing and scoped invalidation must keep their
//! exact semantics without allocating owned keys.

use anydb_base::{DatabaseId, OrgId, SchemaId};
use anydb_pg_sysview::{Error, SequenceState, SetvalRequest};

const ORG: OrgId = OrgId::new(1);
const DB: DatabaseId = DatabaseId::new(1);
const SCHEMA: SchemaId = SchemaId::new(1);
const NAME: &str = "order_seq";

#[test]
fn cold_nextval_queues_a_named_request() {
  let mut state = SequenceState::new();
  match state.nextval(ORG, DB, SCHEMA, NAME) {
    Err(Error::SequenceRefill) => {}
    other => panic!("expected a refill request, got {other:?}"),
  }
  let request_li = state.take_request_li();
  assert_eq!(request_li.len(), 1);
  assert_eq!(request_li[0].org_id, ORG);
  assert_eq!(request_li[0].db_id, DB);
  assert_eq!(request_li[0].schema_id, SCHEMA);
  assert_eq!(request_li[0].name, NAME);
}

#[test]
fn queued_value_is_consumed_once_in_call_order() {
  let mut state = SequenceState::new();
  let _ = state.nextval(ORG, DB, SCHEMA, NAME);
  state.push_allocated(ORG, DB, SCHEMA, NAME, 41);
  state.push_allocated(ORG, DB, SCHEMA, NAME, 42);
  assert_eq!(
    state.nextval(ORG, DB, SCHEMA, NAME).expect("queued value"),
    41
  );
  assert_eq!(
    state.nextval(ORG, DB, SCHEMA, NAME).expect("queued value"),
    42
  );
  assert_eq!(state.last_val(ORG, DB, SCHEMA, NAME), Some(42));
  // The queue is drained: the next call asks for a refill again, and a
  // second sequence never shares the counter.
  assert!(matches!(
    state.nextval(ORG, DB, SCHEMA, NAME),
    Err(Error::SequenceRefill)
  ));
  assert!(matches!(
    state.nextval(ORG, DB, SCHEMA, "other_seq"),
    Err(Error::SequenceRefill)
  ));
}

#[test]
fn retried_expression_replays_consumed_values() {
  let mut state = SequenceState::new();
  state.push_allocated(ORG, DB, SCHEMA, NAME, 7);
  state.begin_eval();
  assert_eq!(
    state
      .nextval(ORG, DB, SCHEMA, NAME)
      .expect("replayed value"),
    7
  );
  // The refill rewind resets every cursor, so the retried expression sees the
  // value its previous attempt consumed instead of stealing the next one.
  state.reset_eval_cursor();
  assert_eq!(
    state
      .nextval(ORG, DB, SCHEMA, NAME)
      .expect("replayed value"),
    7
  );
  // Once the outermost evaluation finishes the replay buffer is dropped and
  // the drained queue asks for a refill again.
  state.finish_eval();
  assert!(matches!(
    state.nextval(ORG, DB, SCHEMA, NAME),
    Err(Error::SequenceRefill)
  ));
}

#[test]
fn sibling_eval_frames_rewind_to_their_own_baseline() {
  let mut state = SequenceState::new();
  state.push_allocated(ORG, DB, SCHEMA, NAME, 3);
  state.begin_eval();
  // The first projected expression consumes 3 and keeps it in its frame.
  state.begin_eval();
  assert_eq!(
    state
      .nextval(ORG, DB, SCHEMA, NAME)
      .expect("first expression"),
    3
  );
  state.finish_eval();
  // The sibling expression starts after 3 was handed out. Its cold refill must
  // continue with 4 instead of replaying the value of the completed sibling.
  state.begin_eval();
  assert!(matches!(
    state.nextval(ORG, DB, SCHEMA, NAME),
    Err(Error::SequenceRefill)
  ));
  state.push_allocated(ORG, DB, SCHEMA, NAME, 4);
  state.reset_eval_cursor();
  assert_eq!(
    state
      .nextval(ORG, DB, SCHEMA, NAME)
      .expect("refilled sibling value"),
    4
  );
  state.finish_eval();
  state.finish_eval();
}

#[test]
fn multi_call_expression_replays_each_consumed_value() {
  let mut state = SequenceState::new();
  state.push_allocated(ORG, DB, SCHEMA, NAME, 1);
  state.begin_eval();
  assert_eq!(state.nextval(ORG, DB, SCHEMA, NAME).expect("first call"), 1);
  // The second call in the same expression needs a refill, so the retry must
  // replay 1 and then consume the freshly reserved 2.
  assert!(matches!(
    state.nextval(ORG, DB, SCHEMA, NAME),
    Err(Error::SequenceRefill)
  ));
  state.push_allocated(ORG, DB, SCHEMA, NAME, 2);
  state.reset_eval_cursor();
  assert_eq!(
    state
      .nextval(ORG, DB, SCHEMA, NAME)
      .expect("replayed first call"),
    1
  );
  assert_eq!(
    state
      .nextval(ORG, DB, SCHEMA, NAME)
      .expect("fresh second call"),
    2
  );
  state.finish_eval();
}

#[test]
fn setval_round_trip_replays_after_refill() {
  let mut state = SequenceState::new();
  let req = SetvalRequest {
    org_id: ORG,
    db_id: DB,
    schema_id: SCHEMA,
    name: String::from(NAME),
    value: 900,
    is_called: true,
  };
  assert!(matches!(
    state.request_setval(req.clone()),
    Err(Error::SequenceRefill)
  ));
  assert_eq!(state.take_setval_li(), vec![req.clone()]);
  state.begin_eval();
  state.push_setval_done(req);
  // The completed reply replays inside the same evaluation.
  let done = SetvalRequest {
    org_id: ORG,
    db_id: DB,
    schema_id: SCHEMA,
    name: String::from(NAME),
    value: 900,
    is_called: true,
  };
  assert_eq!(state.request_setval(done).expect("replayed setval"), 900);
}

#[test]
fn scoped_invalidation_and_clear_drop_the_right_counters() {
  let mut state = SequenceState::new();
  state.push_allocated(ORG, DB, SCHEMA, NAME, 5);
  state.invalidate_seq(ORG, DB, SCHEMA, NAME);
  assert_eq!(state.last_val(ORG, DB, SCHEMA, NAME), None);

  state.push_allocated(ORG, DB, SCHEMA, NAME, 6);
  state.clear_db(ORG, DB);
  assert_eq!(state.last_val(ORG, DB, SCHEMA, NAME), None);

  state.push_allocated(ORG, DB, SCHEMA, NAME, 7);
  state.clear_all();
  assert_eq!(state.last_val(ORG, DB, SCHEMA, NAME), None);
}
