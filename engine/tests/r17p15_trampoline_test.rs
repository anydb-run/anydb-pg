//! Regression tests for r17p15: `RoutineTrampoline` drives the typed root
//! future directly without a shared nullable root result slot or `.expect`.

use core::{
  cell::{Cell, RefCell},
  future::{Future, poll_fn},
  pin::{Pin, pin},
  task::{Context, Poll, Waker},
};
use std::rc::Rc;

#[path = "../src/pl_host/trampoline.rs"]
mod trampoline;

use trampoline::RoutineTrampoline;

fn poll_once<F: Future>(fut: Pin<&mut F>) -> Poll<F::Output> {
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  fut.poll(&mut cx)
}

fn block_on_noop<F: Future>(fut: F) -> F::Output {
  let mut fut = pin!(fut);
  loop {
    if let Poll::Ready(out) = poll_once(fut.as_mut()) {
      return out;
    }
  }
}

struct DropLog {
  id: usize,
  log: Rc<RefCell<Vec<usize>>>,
}

impl Drop for DropLog {
  fn drop(&mut self) {
    self.log.borrow_mut().push(self.id);
  }
}

fn recurse_sum(
  trampoline: RoutineTrampoline,
  depth: usize,
  acc: usize,
) -> Pin<Box<dyn Future<Output = usize> + 'static>> {
  Box::pin(async move {
    if depth == 0 {
      return acc;
    }
    let next = trampoline.clone();
    trampoline
      .run_boxed(recurse_sum(next, depth - 1, acc + depth))
      .await
  })
}

type StepResultFut = Pin<Box<dyn Future<Output = Result<usize, &'static str>> + 'static>>;

fn recurse_fail(
  trampoline: RoutineTrampoline,
  depth: usize,
  fail_at: usize,
) -> StepResultFut {
  Box::pin(async move {
    if depth == fail_at {
      return Err("nested boom");
    }
    let next = trampoline.clone();
    let val = trampoline
      .run_boxed(recurse_fail(next, depth - 1, fail_at))
      .await?;
    Ok(val + 1)
  })
}

fn recurse_pending_then_ready(
  trampoline: RoutineTrampoline,
  id: usize,
  max_depth: usize,
  gate: Rc<Cell<bool>>,
  drop_log: Rc<RefCell<Vec<usize>>>,
) -> Pin<Box<dyn Future<Output = usize> + 'static>> {
  Box::pin(async move {
    let _drop_guard = DropLog {
      id,
      log: Rc::clone(&drop_log),
    };
    if id == max_depth {
      poll_fn(|_cx| {
        if gate.get() {
          Poll::Ready(())
        } else {
          Poll::Pending
        }
      })
      .await;
      return id;
    }
    let next = trampoline.clone();
    trampoline
      .run_boxed(recurse_pending_then_ready(
        next,
        id + 1,
        max_depth,
        gate,
        drop_log,
      ))
      .await
  })
}

#[test]
fn single_level_and_deep_nested_cascade_return_exact_root_output() {
  let trampoline = RoutineTrampoline::default();

  let single = block_on_noop(trampoline.run_boxed(Box::pin(async { 42usize })));
  assert_eq!(single, 42);

  let depth = 320usize;
  let deep = block_on_noop(trampoline.run_boxed(recurse_sum(trampoline.clone(), depth, 0)));
  assert_eq!(deep, depth * (depth + 1) / 2);
}

#[test]
fn nested_error_propagates_verbatim_to_root() {
  let trampoline = RoutineTrampoline::default();
  let res = block_on_noop(trampoline.run_boxed(recurse_fail(trampoline.clone(), 40, 12)));
  assert_eq!(res, Err("nested boom"));
}

#[test]
fn cancel_while_suspended_drains_stack_lifo_and_next_run_starts_fresh() {
  let trampoline = RoutineTrampoline::default();
  let gate = Rc::new(Cell::new(false));
  let drop_log = Rc::new(RefCell::new(Vec::new()));
  let max_depth = 5usize;

  {
    let mut fut = pin!(trampoline.run_boxed(recurse_pending_then_ready(
      trampoline.clone(),
      0,
      max_depth,
      Rc::clone(&gate),
      Rc::clone(&drop_log),
    )));
    assert_eq!(poll_once(fut.as_mut()), Poll::Pending);
    assert!(drop_log.borrow().is_empty());
  }

  // Child frames must drop strictly LIFO before the root frame (id 0).
  assert_eq!(*drop_log.borrow(), vec![5, 4, 3, 2, 1, 0]);

  // Next transaction on the same handle must run cleanly with its own output
  // and never observe any cancelled frame or previous result.
  gate.set(true);
  let next_drop_log = Rc::new(RefCell::new(Vec::new()));
  let next_res = block_on_noop(trampoline.run_boxed(recurse_pending_then_ready(
    trampoline.clone(),
    0,
    2,
    Rc::clone(&gate),
    Rc::clone(&next_drop_log),
  )));
  assert_eq!(next_res, 2);
  assert_eq!(*next_drop_log.borrow(), vec![2, 1, 0]);

  // Subsequent success followed by failure must never inherit the prior value.
  let ok_run = block_on_noop(trampoline.run_boxed(Box::pin(async { Ok::<_, &str>(77usize) })));
  assert_eq!(ok_run, Ok(77));
  let err_run =
    block_on_noop(trampoline.run_boxed(Box::pin(async { Err::<usize, _>("fresh err") })));
  assert_eq!(err_run, Err("fresh err"));
}
