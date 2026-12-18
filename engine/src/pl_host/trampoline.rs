//! In-poll heap-resident trampoline for nested routine and trigger execution.
//!
//! Nested trigger and PL/pgSQL invocations re-enter SQL execution, which can
//! recurse up to `DEFAULT_MAX_STACK_DEPTH = 256` levels. Boxing a `Future` alone
//! still nests `Future::poll` synchronously along the OS call stack. Driving
//! sub-frames through [`RoutineTrampoline`] keeps every nested poll at O(1)
//! native stack depth inside the caller's single `poll_fn` loop, preserving
//! `CpuMeter::track` accounting, `Waker` propagation, and `MockRuntime` /
//! `Waker::noop()` compatibility without spawning detached tasks.

use core::{
  cell::{Cell, RefCell},
  future::{Future, poll_fn},
  mem::take,
  pin::Pin,
  task::Poll,
};
use std::rc::Rc;

type TrampolineFrame = Pin<Box<dyn Future<Output = ()> + 'static>>;

struct FrameEntry {
  fut: TrampolineFrame,
  cancelled: Rc<Cell<bool>>,
}

#[derive(Default)]
struct TrampolineInner {
  frame_li: Vec<Option<FrameEntry>>,
  active: bool,
  pushed: bool,
}

impl Drop for TrampolineInner {
  fn drop(&mut self) {
    let mut stack = take(&mut self.frame_li);
    while let Some(slot) = stack.pop() {
      drop(slot);
    }
  }
}

/// Shared per-statement heap stack of boxed futures driven in a single `poll_fn` loop.
#[derive(Clone, Default)]
pub(crate) struct RoutineTrampoline {
  inner: Rc<RefCell<TrampolineInner>>,
}

impl RoutineTrampoline {
  /// Executes `fut` on this trampoline.
  ///
  /// When no driver loop is currently active on this handle, this call owns
  /// the outer `poll_fn` loop until `fut` and every nested frame it schedules
  /// complete. When called from inside an active driver loop, `fut` is pushed
  /// onto the heap frame stack and polled iteratively at O(1) native stack
  /// depth by the outer loop.
  pub(crate) async fn run_boxed<T: 'static>(
    &self,
    fut: Pin<Box<dyn Future<Output = T> + 'static>>,
  ) -> T {
    let should_drive = {
      let mut inner = self.inner.borrow_mut();
      if inner.active {
        false
      } else {
        inner.active = true;
        true
      }
    };
    if should_drive {
      self.drive(fut).await
    } else {
      self.call(fut).await
    }
  }

  async fn drive<T: 'static>(&self, fut: Pin<Box<dyn Future<Output = T> + 'static>>) -> T {
    struct ActiveGuard<'a> {
      trampoline: &'a RoutineTrampoline,
    }

    impl Drop for ActiveGuard<'_> {
      fn drop(&mut self) {
        let mut drained = {
          let mut inner = self.trampoline.inner.borrow_mut();
          inner.active = false;
          inner.pushed = false;
          take(&mut inner.frame_li)
        };
        // Pop LIFO outside the RefCell borrow to mirror stack unwind order
        // without deep recursive drop chains.
        while let Some(slot) = drained.pop() {
          drop(slot);
        }
      }
    }

    let _guard = ActiveGuard { trampoline: self };
    let result: Rc<RefCell<Option<T>>> = Rc::new(RefCell::new(None));
    let result_w = Rc::clone(&result);
    let root_fut: TrampolineFrame = Box::pin(async move {
      let out = fut.await;
      *result_w.borrow_mut() = Some(out);
    });
    {
      let mut inner = self.inner.borrow_mut();
      inner.frame_li.push(Some(FrameEntry {
        fut: root_fut,
        cancelled: Rc::new(Cell::new(false)),
      }));
      inner.pushed = false;
    }

    poll_fn(|cx| {
      loop {
        let picked = {
          let mut inner = self.inner.borrow_mut();
          let mut next = None;
          while let Some(slot) = inner.frame_li.last_mut() {
            let Some(entry) = slot.take() else {
              inner.frame_li.pop();
              continue;
            };
            if entry.cancelled.get() {
              inner.frame_li.pop();
              drop(inner);
              drop(entry);
              inner = self.inner.borrow_mut();
              continue;
            }
            let idx = inner.frame_li.len() - 1;
            inner.pushed = false;
            next = Some((idx, entry));
            break;
          }
          next
        };

        let Some((idx, mut entry)) = picked else {
          let out = result
            .borrow_mut()
            .take()
            .expect("routine trampoline root completed without output");
          return Poll::Ready(out);
        };

        match entry.fut.as_mut().poll(cx) {
          Poll::Ready(()) => {
            drop(entry);
            let mut inner = self.inner.borrow_mut();
            if inner.frame_li.get(idx).is_some_and(Option::is_none) {
              if idx + 1 == inner.frame_li.len() {
                inner.frame_li.pop();
              } else {
                inner.frame_li.remove(idx);
              }
            }
          }
          Poll::Pending => {
            let mut inner = self.inner.borrow_mut();
            if idx < inner.frame_li.len() {
              inner.frame_li[idx] = Some(entry);
            } else {
              inner.frame_li.push(Some(entry));
            }
            if !inner.pushed {
              return Poll::Pending;
            }
          }
        }
      }
    })
    .await
  }

  async fn call<T: 'static>(&self, fut: Pin<Box<dyn Future<Output = T> + 'static>>) -> T {
    struct CancelGuard {
      cancelled: Rc<Cell<bool>>,
      done: bool,
    }

    impl Drop for CancelGuard {
      fn drop(&mut self) {
        if !self.done {
          self.cancelled.set(true);
        }
      }
    }

    let result: Rc<RefCell<Option<T>>> = Rc::new(RefCell::new(None));
    let result_w = Rc::clone(&result);
    let cancelled = Rc::new(Cell::new(false));
    let mut guard = CancelGuard {
      cancelled: Rc::clone(&cancelled),
      done: false,
    };
    let wrapped: TrampolineFrame = Box::pin(async move {
      let out = fut.await;
      *result_w.borrow_mut() = Some(out);
    });
    let mut wrapped_opt = Some(wrapped);

    let out = poll_fn(|_cx| {
      if let Some(out) = result.borrow_mut().take() {
        return Poll::Ready(out);
      }
      if let Some(frame) = wrapped_opt.take() {
        let mut inner = self.inner.borrow_mut();
        inner.frame_li.push(Some(FrameEntry {
          fut: frame,
          cancelled: Rc::clone(&cancelled),
        }));
        inner.pushed = true;
      }
      Poll::Pending
    })
    .await;
    guard.done = true;
    out
  }
}

#[cfg(test)]
mod tests {
  use core::{
    future::poll_fn,
    pin::pin,
    task::{Context, Poll, Waker},
  };
  use std::thread;

  use super::*;

  async fn recurse_sum(trampoline: RoutineTrampoline, depth: usize, yield_at: usize) -> usize {
    if depth == 0 {
      return 0;
    }
    if depth == yield_at {
      let mut yielded = false;
      poll_fn(|cx| {
        if !yielded {
          yielded = true;
          cx.waker().wake_by_ref();
          Poll::Pending
        } else {
          Poll::Ready(())
        }
      })
      .await;
    }
    let next = trampoline.clone();
    let sub = trampoline
      .run_boxed(Box::pin(recurse_sum(next, depth - 1, yield_at)))
      .await;
    sub + 1
  }

  #[test]
  fn deep_trampoline_recursion_runs_on_tiny_stack_with_noop_waker() {
    let handle = thread::Builder::new()
      .stack_size(512 * 1024)
      .spawn(|| {
        let trampoline = RoutineTrampoline::default();
        let fut = trampoline.run_boxed(Box::pin(recurse_sum(trampoline.clone(), 512, 256)));
        let mut fut = pin!(fut);
        let mut cx = Context::from_waker(Waker::noop());
        assert_eq!(fut.as_mut().poll(&mut cx), Poll::Pending);
        assert_eq!(fut.as_mut().poll(&mut cx), Poll::Ready(512));
      })
      .expect("spawn tiny stack thread");
    handle.join().expect("deep trampoline must not overflow");
  }
}
