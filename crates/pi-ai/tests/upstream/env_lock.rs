//! One lock on the process environment for every module of the pi_ai_upstream target. No upstream source: vitest
//! runs each test file in its own worker, so upstream's files never see each other's `process.env` changes. Here all
//! modules share one process and run in parallel.
//!
//! Hold it in every test that sets environment variables, and in every test that reads them, directly or through
//! pi-ai: `get_env_api_key`, the default auth context of `create_models`, and reqwest clients, which read the proxy
//! variables (`HTTP_PROXY`, `HTTPS_PROXY`, `NO_PROXY`, ...) when they are built and resolve host names with
//! `getaddrinfo`, which may read the C environment that `std::env::set_var` changes.
//!
//! It also guards pi-ai's process-wide session state (strict tool limits, Anthropic message threads): the cases that
//! clean every session (strict_tool_limits.rs) hold it, as do the Anthropic stream cases that rely on that state.
//!
//! The lock is a `tokio::sync::Mutex`, so async tests hold it across awaits and a failing test does not poison it.

use tokio::sync::{Mutex, MutexGuard};

static ENV_LOCK: Mutex<()> = Mutex::const_new(());

/// Takes the lock in a synchronous test (`#[test]`). Panics inside an async runtime: use [`lock_env_async`] there.
pub fn lock_env() -> MutexGuard<'static, ()> {
    ENV_LOCK.blocking_lock()
}

/// Takes the lock in an async test (`#[tokio::test]`).
pub async fn lock_env_async() -> MutexGuard<'static, ()> {
    ENV_LOCK.lock().await
}

/// Sets a variable. The caller holds the lock.
pub fn set_var(name: &str, value: &str) {
    // SAFETY: the tests of this target that read the environment, through std or through C (getaddrinfo in reqwest),
    // hold ENV_LOCK, as does the caller, so no other thread reads the variables while they change.
    unsafe { std::env::set_var(name, value) }
}

/// Removes a variable. The caller holds the lock.
pub fn remove_var(name: &str) {
    // SAFETY: as in `set_var`.
    unsafe { std::env::remove_var(name) }
}
