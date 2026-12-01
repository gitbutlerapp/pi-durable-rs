//! Upstream tests, one module per upstream test file.
#![allow(dead_code)]

mod context;
mod delta;
mod delta_append_text;
mod delta_apply_immutable;
mod delta_clone;
mod delta_diff;
mod delta_op_text_retention;
mod delta_pending;
mod delta_tracker;
mod json;
mod output;
mod output_skip;
mod sqlite;
mod support;
mod watch;
