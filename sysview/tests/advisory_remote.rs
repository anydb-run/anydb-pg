//! Remote advisory-lock replay behaviour.

use core::{
  cell::RefCell,
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::rc::Rc;

use anydb_pg_sysview::{
  AdvisoryCall, AdvisoryKey, AdvisoryOp, AdvisoryRemote, AdvisoryReply, Error,
};

/// Operations observed by the test host callback.
type SeenOpLi = Rc<RefCell<Vec<AdvisoryOp>>>;

struct RecordingCall {
  seen: SeenOpLi,
  reply: AdvisoryReply,
}

impl AdvisoryCall for RecordingCall {
  async fn call(&self, op: AdvisoryOp) -> anydb_pg_sysview::Result<AdvisoryReply> {
    self.seen.borrow_mut().push(op);
    Ok(self.reply)
  }
}

fn block_on<F: Future>(future: F) -> F::Output {
  let mut future = pin!(future);
  let mut context = Context::from_waker(Waker::noop());
  loop {
    match future.as_mut().poll(&mut context) {
      Poll::Ready(value) => return value,
      Poll::Pending => {}
    }
  }
}

fn remote(reply: AdvisoryReply) -> (AdvisoryRemote, SeenOpLi, RecordingCall) {
  let seen = Rc::new(RefCell::new(Vec::new()));
  let call = RecordingCall {
    seen: Rc::clone(&seen),
    reply,
  };
  (AdvisoryRemote::new(), seen, call)
}

#[test]
fn replays_multiple_advisory_operations_across_suspends() {
  let (remote, seen, call) = remote(AdvisoryReply::Granted);
  let first = AdvisoryOp::Acquire {
    key: AdvisoryKey::Big(1),
    xact: false,
    blocking: true,
    shared: false,
  };
  let second = AdvisoryOp::Acquire {
    key: AdvisoryKey::Big(2),
    xact: false,
    blocking: true,
    shared: true,
  };

  assert_eq!(remote.take_reply(first), None);
  let err = remote
    .request(first)
    .expect_err("unanswered remote request must defer via LockNotAvailable");
  assert!(
    matches!(err, Error::LockNotAvailable(_)),
    "expected LockNotAvailable, got {err:?}"
  );
  block_on(remote.resolve_pending(&call)).expect("first operation resolves");
  assert_eq!(seen.borrow().as_slice(), &[first]);

  remote.reset_cursor();
  assert_eq!(remote.take_reply(first), Some(AdvisoryReply::Granted));
  assert_eq!(remote.take_reply(second), None);
  let err = remote
    .request(second)
    .expect_err("second remote request must defer via LockNotAvailable");
  assert!(
    matches!(err, Error::LockNotAvailable(_)),
    "expected LockNotAvailable, got {err:?}"
  );
  block_on(remote.resolve_pending(&call)).expect("second operation resolves");
  assert_eq!(seen.borrow().as_slice(), &[first, second]);

  remote.reset_cursor();
  assert_eq!(remote.take_reply(first), Some(AdvisoryReply::Granted));
  assert_eq!(remote.take_reply(second), Some(AdvisoryReply::Granted));
  assert_eq!(remote.take_reply(second), None);

  remote.reset_eval();
  assert!(!remote.has_pending());
  assert_eq!(remote.take_reply(first), None);
}

#[test]
fn shared_acquire_and_unlock_forward_with_their_mode() {
  let (remote, seen, call) = remote(AdvisoryReply::Granted);
  let acquire = AdvisoryOp::Acquire {
    key: AdvisoryKey::Big(7),
    xact: false,
    blocking: false,
    shared: true,
  };
  let err = remote
    .request(acquire)
    .expect_err("shared acquire must defer via LockNotAvailable");
  assert!(
    matches!(err, Error::LockNotAvailable(_)),
    "expected LockNotAvailable, got {err:?}"
  );
  block_on(remote.resolve_pending(&call)).expect("shared acquisition resolves");

  let unlock = AdvisoryOp::Unlock {
    key: AdvisoryKey::Big(7),
    shared: true,
  };
  remote.reset_cursor();
  assert_eq!(remote.take_reply(acquire), Some(AdvisoryReply::Granted));
  let err = remote
    .request(unlock)
    .expect_err("shared unlock must defer via LockNotAvailable");
  assert!(
    matches!(err, Error::LockNotAvailable(_)),
    "expected LockNotAvailable, got {err:?}"
  );
  block_on(remote.resolve_pending(&call)).expect("shared unlock resolves");

  assert_eq!(seen.borrow().as_slice(), &[acquire, unlock]);
}

#[test]
fn reset_cursor_replays_the_same_reply_again() {
  let (remote, seen, call) = remote(AdvisoryReply::Denied);
  let op = AdvisoryOp::Unlock {
    key: AdvisoryKey::Pair(1, 2),
    shared: true,
  };
  let err = remote
    .request(op)
    .expect_err("unanswered unlock must defer via LockNotAvailable");
  assert!(
    matches!(err, Error::LockNotAvailable(_)),
    "expected LockNotAvailable, got {err:?}"
  );
  block_on(remote.resolve_pending(&call)).expect("operation resolves");
  remote.reset_cursor();
  assert_eq!(remote.take_reply(op), Some(AdvisoryReply::Denied));
  remote.reset_cursor();
  assert_eq!(remote.take_reply(op), Some(AdvisoryReply::Denied));
  assert_eq!(seen.borrow().len(), 1);
}
