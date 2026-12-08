//! Ordering guarantees, checked with callers on several threads of a multi-threaded runtime. Each test names the
//! statement it checks.

mod group_commit;
mod harness_support;
mod scheduler;
mod spec;
mod spec_tasks;
mod support;
mod threads;
