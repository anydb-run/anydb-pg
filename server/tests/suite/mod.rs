//! Server integration scenarios grouped into one test crate.

mod cancel;
mod cluster;
mod copy;
mod idle;
mod idle_scope;
mod issue07f3e4b_drain;
mod listen;
mod notify;
mod query;
mod r16h6_sched_group;
mod r18m3b_simple_stream;
mod repl;
mod session;
mod shutdown;
mod startup;
mod timeout;
mod tls;
mod zero_alloc;
mod zero_alloc_inline;
