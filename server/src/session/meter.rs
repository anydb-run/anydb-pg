//! Protocol-side CPU metering seam between the wire session and its executor.
//!
//! The executor owns the resolved group policy and the shared statement
//! budget. The wire session asks for a child meter per frontend frame, charges
//! frame decode, backend encoding and real write syscall CPU to it, and
//! settles the measured CPU back to the session when the frame finishes.
//! Waiting for socket readiness costs no thread CPU, so the same meter never
//! charges network or lock wait.

use core::future::Future;

use anydb_base::cpu::CpuMeter;
use anydb_pg_proto::PgResult;

/// Wire metering hooks implemented by the executor bound to the session.
pub trait WireCpuSpi {
  /// Returns a meter sharing the current request budget.
  ///
  /// An executor that keeps one statement open across frames (COPY streams
  /// and suspended portals) returns a fresh child of that retained budget.
  fn begin_wire_meter(&mut self) -> impl Future<Output = PgResult<CpuMeter>>;

  /// Settles the frame CPU and reports whether the request budget is exhausted.
  ///
  /// The executor must record the used CPU even when the connection closes or
  /// the frame failed, and must keep the parent budget alive while a COPY or
  /// suspended portal still owns it.
  fn finish_wire_meter(&mut self, meter: CpuMeter) -> bool;
}
