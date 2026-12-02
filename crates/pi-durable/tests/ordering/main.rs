//! Upstream's ordering guarantees, checked with callers on several threads of a multi-threaded runtime. One module
//! per source; each test names the statement it checks. `.port-guarantees.md` lists them.

mod group_commit;
mod harness_support;
mod rust_port;
mod scheduler;
mod spec;
mod spec_tasks;
mod support;
