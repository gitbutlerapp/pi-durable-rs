//! The parts of pi's coding agent that pi-durable uses: settings, auth storage, model configuration and runtime,
//! skills and resource loading.
//!
//! # Features
//!
//! - `test-hooks`: unstable, and only for the tests of this workspace. It adds test hooks, `stub_platform`,
//!   `stub_get_shell_config`, `stub_lock` and `stub_lock_sync`, which these docs hide. It has no semver guarantee and may
//!   change or go away in any release.

pub mod config;
pub mod core;
pub mod utils;
