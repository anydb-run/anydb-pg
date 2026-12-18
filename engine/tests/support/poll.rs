use std::{
  future::{Future, poll_fn},
  pin::Pin,
  task::Poll,
};

/// Polls one in-flight future a single time inside the owning task.
pub(super) async fn poll_once<F: Future>(mut fut: Pin<&mut F>) -> Poll<F::Output> {
  poll_fn(|cx| Poll::Ready(fut.as_mut().poll(cx))).await
}

/// Drives one in-flight future to completion after the test interleaved it.
pub(super) async fn poll_ready<F: Future>(mut fut: Pin<&mut F>) -> F::Output {
  poll_fn(|cx| fut.as_mut().poll(cx)).await
}
