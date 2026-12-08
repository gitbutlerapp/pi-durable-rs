//! The parts of Chord that pi-durable uses: contexts, deltas, JSON copies, output buffers, SQLite and watches.
//!
//! # Features
//!
//! - `test-hooks`: unstable, and only for the tests of this workspace. It adds test hooks, such as the array item read
//!   counter in `delta::diff`, which these docs hide. It has no semver guarantee and may change or go away in any
//!   release.

pub mod context;
pub mod delta;
pub mod json;
pub mod output;
pub mod sqlite;
pub mod watch;
