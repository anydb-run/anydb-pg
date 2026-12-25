//! In-poll heap-resident trampoline for nested routine and trigger execution.
//!
//! Nested trigger and PL/pgSQL invocations re-enter SQL execution, which can
//! recurse up to `DEFAULT_MAX_STACK_DEPTH = 256` levels. Boxing a `Future` alone
//! still nests `Future::poll` synchronously along the OS call stack. Driving
//! sub-frames through [`RoutineTrampoline`] keeps every nested poll at O(1)
//! native stack depth inside the caller's single `poll_fn` loop, preserving
//! `Waker` propagation and `MockRuntime` /
//! `Waker::noop()` compatibility without spawning detached tasks.

use core::{
  cell::{Cell, RefCell},
  future::{Future, poll_fn},
  mem::take,
  pin::Pin,
  task::{Context, Poll},
};
use std::rc::Rc;

trait TrampolineTask {
  fn poll_task(&mut self, cx: &mut Context<'_>) -> Poll<()>;
}

struct BoxedTask<T> {
  fut: Pin<Box<dyn Future<Output = T> + 'static>>,
  out: Rc<RefCell<Option<T>>>,
}

impl<T> TrampolineTask for BoxedTask<T> {
  fn poll_task(&mut self, cx: &mut Context<'_>) -> Poll<()> {
    match self.fut.as_mut().poll(cx) {
      Poll::Ready(val) => {
        *self.out.borrow_mut() = Some(val);
        Poll::Ready(())
      }
      Poll::Pending => Poll::Pending,
    }
  }
}

struct FrameEntry {
  task: Box<dyn TrampolineTask>,
  cancelled: Rc<Cell<bool>>,
}

#[derive(Default)]
struct TrampolineInner {
  frame_li: Vec<FrameEntry>,
  active: bool,
  pushed: bool,
}

impl Drop for TrampolineInner {
  fn drop(&mut self) {
    let mut stack = take(&mut self.frame_li);
    while let Some(entry) = stack.pop() {
      drop(entry);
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
        while let Some(entry) = drained.pop() {
          drop(entry);
        }
      }
    }

    // Keep the typed root future directly in the driver so its output is
    // returned straight from `poll_fn` without a shared result slot. Declare
    // `_guard` after `root_fut` so cancellation drains child frames LIFO
    // before dropping the root.
    let mut root_fut = fut;
    let _guard = ActiveGuard { trampoline: self };
    {
      let mut inner = self.inner.borrow_mut();
      inner.pushed = false;
    }

    poll_fn(|cx| {
      loop {
        let picked = {
          let mut inner = self.inner.borrow_mut();
          inner.pushed = false;
          let mut next = None;
          while let Some(entry) = inner.frame_li.pop() {
            if entry.cancelled.get() {
              drop(inner);
              drop(entry);
              inner = self.inner.borrow_mut();
              continue;
            }
            next = Some((inner.frame_li.len(), entry));
            break;
          }
          next
        };

        let Some((base_len, mut entry)) = picked else {
          match root_fut.as_mut().poll(cx) {
            Poll::Ready(out) => return Poll::Ready(out),
            Poll::Pending => {
              if !self.inner.borrow().pushed {
                return Poll::Pending;
              }
              continue;
            }
          }
        };

        match entry.task.poll_task(cx) {
          Poll::Ready(()) => drop(entry),
          Poll::Pending => {
            let mut inner = self.inner.borrow_mut();
            if base_len >= inner.frame_li.len() {
              inner.frame_li.push(entry);
            } else {
              // Restore suspended parent below any child frames pushed during poll.
              inner.frame_li.insert(base_len, entry);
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
    let cancelled = Rc::new(Cell::new(false));
    let mut guard = CancelGuard {
      cancelled: Rc::clone(&cancelled),
      done: false,
    };
    let mut pending_task = Some(Box::new(BoxedTask {
      fut,
      out: Rc::clone(&result),
    }));

    let out = poll_fn(|_cx| {
      if let Some(out) = result.borrow_mut().take() {
        return Poll::Ready(out);
      }
      if let Some(task) = pending_task.take() {
        let mut inner = self.inner.borrow_mut();
        inner.frame_li.push(FrameEntry {
          task,
          cancelled: Rc::clone(&cancelled),
        });
        inner.pushed = true;
      }
      Poll::Pending
    })
    .await;
    guard.done = true;
    out
  }
}
