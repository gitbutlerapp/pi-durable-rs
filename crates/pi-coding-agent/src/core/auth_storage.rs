//! Port of packages/coding-agent/src/core/auth-storage.ts at upstream 0b251093e.
//!
//! CredentialStore implementation backed by auth.json.
//! Provider auth orchestration belongs to ModelRuntime and pi-ai Models.
//!
//! Deviations from upstream:
//! - auth.json's contents are a JSON object (`AuthStorageData`) as upstream's are, so entries this port does not
//!   model keep their fields when another entry is written. `read` and `modify` hand an entry on as the pi-ai
//!   `Credential` it stands for: an entry that is no valid credential is a `Credential::Unknown` holding it
//!   unchanged, as upstream's erased types hand the raw value on, and `list` reports its `type` as it is. A falsy
//!   entry (`null`, `false`, `0`, `""`) reads as `None`, which every caller treats as upstream treats it. An entry of
//!   type `api_key` that is no valid `ApiKeyCredential` has its `key` resolved all the same, and a `key` that is no
//!   string fails with the `TypeError` text upstream's `config.startsWith` throws.
//! - A credential written by `modify` keeps the key order of the object it stands for (pi-ai's
//!   `CredentialKeyOrder`), so auth.json gets the bytes TypeScript writes.
//! - auth.json content that is valid JSON but no object is an error (`Invalid auth.json: expected an object`), where
//!   upstream fails later on a property access or treats an array as an object.
//! - `withLock<T>` and `withLockAsync<T>` are generic, so [`AuthStorageBackend`] has object-safe forms that return
//!   only `next`, and [`AuthStorageBackendExt`] adds the generic forms on top.
//! - Upstream shares one read state between the `AuthStorage` instances of the first auth path a process opens.
//!   Rust shares one per auth path. A process that opens a single auth path, as pi does, sees no difference; tests
//!   that run in parallel with their own paths each get the sharing upstream's test process gets.
//! - `withLockAsync` of both backends and the coalesced reload run on their own tokio task, so they settle even when
//!   the caller drops the future, as a JavaScript promise does. Calling them needs a tokio runtime.
//! - proper-lockfile 4.1.2, which upstream locks auth.json with, has no task of its own. The part this file uses
//!   is ported in [`lockfile`] below: the same `<file>.lock` directory, staleness and mtime updates, so Rust and
//!   TypeScript processes exclude each other. Not ported from it: `retries` (every caller passes 0), `unlock`,
//!   `check`, custom `fs` and `lockfilePath`, and the exit hook that removes held locks; a [`lockfile::Release`]
//!   that is dropped without being called removes its lock instead. The synchronous lock has no mtime updates:
//!   upstream's never run either, since `withLock` releases the lock before the event loop runs again. Every
//!   synchronous lock probes the mtime precision, as upstream's does on the copy of `fs` it makes for each call.
//! - A synchronous `withLock` runs in [`lockfile::sync_section`], so threads of one process that take the same
//!   file's lock synchronously wait for each other instead of racing for it: Node's single thread never runs two
//!   at once, so only another process can make one fail with ELOCKED.
//! - `vi.spyOn(lockfile, "lock")` and `vi.spyOn(lockfile, "lockSync")` are [`lockfile::stub_lock`] and
//!   [`lockfile::stub_lock_sync`], which hold for the calling thread only. They exist only with the `test-hooks`
//!   feature, which pi-coding-agent's own tests turn on.
//! - Node errors with a `code` (`ELOCKED`, `EPERM`, `ENOENT`) are [`ErrnoException`]s.
//! - `Math.random()` for the lock retry jitter comes from std's randomly seeded hasher.

use std::collections::HashMap;
use std::future::Future;
use std::io;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use futures::FutureExt;
use futures::future::{BoxFuture, Shared};
use parking_lot::Mutex;
use serde_json::Value;
use tokio::sync::oneshot;

use pi_ai::auth::types::{
    AbortedError, ApiKeyCredential, AuthError, AuthOperationOptions, Credential, CredentialInfo,
    CredentialStore, CredentialType, ModifyCredentialFn, auth_error, race_with_signal,
    throw_if_aborted,
};
use pi_ai::types::ProviderEnv;
use pi_js::abort::{AbortController, AbortReason, AbortSignal, DomException};

use crate::config::get_agent_dir;
use crate::core::resolve_config_value::{
    clear_config_value_cache_entry, is_command_config_value, resolve_config_value,
};
use crate::utils::paths::{
    FileUrlToPathError, PathInputOptions, get_file_revision, native, normalize_path, platform,
};
use crate::utils::text::strip_bom;

/// `Record<string, Credential>` as auth.json stores it.
///
/// An entry nests as deep as `JSON.parse` reads, deeper than `Value`'s recursive clone and drop fit on the stack, so
/// the data copies itself with `pi_js::depth::clone_object` and drops itself with `pi_js::drop_deep`. Writing it
/// refuses such an entry, as upstream's `JSON.stringify` throws on it (`stringify_storage_data`).
#[derive(Debug, Default, PartialEq)]
pub struct AuthStorageData(serde_json::Map<String, Value>);

impl AuthStorageData {
    pub fn new() -> Self {
        Self::default()
    }

    /// The entries as a JSON object.
    pub fn into_inner(mut self) -> serde_json::Map<String, Value> {
        std::mem::take(&mut self.0)
    }
}

impl From<serde_json::Map<String, Value>> for AuthStorageData {
    fn from(entries: serde_json::Map<String, Value>) -> Self {
        Self(entries)
    }
}

impl Clone for AuthStorageData {
    fn clone(&self) -> Self {
        Self(pi_js::depth::clone_object(&self.0))
    }
}

impl std::ops::Deref for AuthStorageData {
    type Target = serde_json::Map<String, Value>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl std::ops::DerefMut for AuthStorageData {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

impl Drop for AuthStorageData {
    fn drop(&mut self) {
        pi_js::drop_deep(Value::Object(std::mem::take(&mut self.0)));
    }
}

// On Windows, a just-removed lock directory can stay "delete pending" while another process
// (antivirus, indexer, another pi checking the lock) still has it open. mkdir then fails with
// EPERM until that handle closes. Retry this briefly so real permission errors still fail fast.
const MAX_EPERM_RETRIES: u32 = 5;

fn get_retryable_lock_error_code(error: &ErrnoException) -> Option<&'static str> {
    match error.code.as_deref() {
        Some("ELOCKED") => Some("ELOCKED"),
        Some("EPERM") if platform() == "win32" => Some("EPERM"),
        _ => None,
    }
}

/// What a `withLock` callback returns: its result, and the new file content, if any.
pub struct LockResult<T> {
    pub result: T,
    pub next: Option<String>,
}

// The mode applies only on creation so administrator-managed modes and ACLs remain intact.
const AUTH_FILE_MODE: u32 = 0o600;

/// A Node error with a `code`, as `fs` and proper-lockfile throw: `Object.assign(new Error(message), { code })`.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct ErrnoException {
    pub code: Option<String>,
    pub message: String,
}

impl ErrnoException {
    pub fn new(message: impl Into<String>, code: Option<&str>) -> Self {
        Self {
            code: code.map(str::to_owned),
            message: message.into(),
        }
    }

    /// The error Node's `fs.<syscall>(path)` throws for `error`: `ENOENT: no such file or directory, open '<path>'`.
    pub fn from_io(error: &io::Error, syscall: &str, path: &str) -> Self {
        match errno_name(error) {
            Some((code, description)) => Self::new(
                format!("{code}: {description}, {syscall} '{path}'"),
                Some(code),
            ),
            None => Self::new(error.to_string(), None),
        }
    }

    /// The error a Node `fs` call throws for `error` from a syscall on an open file descriptor, which names no path:
    /// `EISDIR: illegal operation on a directory, read`.
    pub fn from_io_syscall(error: &io::Error, syscall: &str) -> Self {
        match errno_name(error) {
            Some((code, description)) => {
                Self::new(format!("{code}: {description}, {syscall}"), Some(code))
            }
            None => Self::new(error.to_string(), None),
        }
    }
}

fn errno_name(error: &io::Error) -> Option<(&'static str, &'static str)> {
    #[cfg(unix)]
    if let Some(errno) = error.raw_os_error() {
        let name = match errno {
            libc::ENOENT => ("ENOENT", "no such file or directory"),
            libc::EEXIST => ("EEXIST", "file already exists"),
            libc::EPERM => ("EPERM", "operation not permitted"),
            libc::EACCES => ("EACCES", "permission denied"),
            libc::ENOTDIR => ("ENOTDIR", "not a directory"),
            libc::EISDIR => ("EISDIR", "illegal operation on a directory"),
            libc::ENOTEMPTY => ("ENOTEMPTY", "directory not empty"),
            libc::EBUSY => ("EBUSY", "resource busy or locked"),
            libc::EROFS => ("EROFS", "read-only file system"),
            libc::ELOOP => ("ELOOP", "too many symbolic links encountered"),
            libc::ENAMETOOLONG => ("ENAMETOOLONG", "name too long"),
            libc::ENOSPC => ("ENOSPC", "no space left on device"),
            _ => return None,
        };
        return Some(name);
    }
    match error.kind() {
        io::ErrorKind::NotFound => Some(("ENOENT", "no such file or directory")),
        io::ErrorKind::AlreadyExists => Some(("EEXIST", "file already exists")),
        io::ErrorKind::PermissionDenied => Some(("EACCES", "permission denied")),
        _ => None,
    }
}

fn fs_error(error: &io::Error, syscall: &str, path: &str) -> AuthError {
    Box::new(ErrnoException::from_io(error, syscall, path))
}

/// `Date.now()`.
fn date_now() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0.0, |duration| duration.as_millis() as f64)
}

/// `Math.random()`: a number in `[0, 1)`.
fn math_random() -> f64 {
    use std::hash::BuildHasher;
    let bits = std::collections::hash_map::RandomState::new().hash_one(std::time::Instant::now());
    (bits >> 11) as f64 / (1u64 << 53) as f64
}

/// `readFileSync(path, "utf-8")`: invalid UTF-8 becomes U+FFFD, as Node's decoder does.
fn read_file_utf8(path: &str) -> io::Result<String> {
    let bytes = std::fs::read(path)?;
    Ok(match String::from_utf8(bytes) {
        Ok(text) => text,
        Err(error) => String::from_utf8_lossy(error.as_bytes()).into_owned(),
    })
}

/// `writeFileSync(path, content, { encoding: "utf-8", mode: 0o600 })`.
fn write_auth_file(path: &str, content: &str) -> Result<(), AuthError> {
    use std::io::Write;
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(AUTH_FILE_MODE);
    }
    let mut file = options
        .open(path)
        .map_err(|error| fs_error(&error, "open", path))?;
    file.write_all(content.as_bytes())
        .map_err(|error| fs_error(&error, "write", path))
}

/// `await sleep(delayMs, undefined, { signal })` from `timers/promises`: rejects with an `AbortError` when the
/// signal aborts.
async fn sleep(delay_ms: f64, signal: Option<&AbortSignal>) -> Result<(), AuthError> {
    let sleep = tokio::time::sleep(Duration::from_millis(delay_ms.max(0.0) as u64));
    let Some(signal) = signal else {
        sleep.await;
        return Ok(());
    };
    let abort_error = || {
        Box::new(AbortedError(AbortReason::error(DomException::new(
            "The operation was aborted",
            "AbortError",
        )))) as AuthError
    };
    if signal.aborted() {
        return Err(abort_error());
    }
    tokio::select! {
        () = sleep => Ok(()),
        () = signal.wait() => Err(abort_error()),
    }
}

/// An error several readers of one coalesced reload receive.
#[derive(Clone, Debug)]
struct SharedAuthError(Arc<AuthError>);

impl std::fmt::Display for SharedAuthError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.0, f)
    }
}

impl std::error::Error for SharedAuthError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.0.source()
    }
}

type ReloadPromise = Shared<BoxFuture<'static, Result<Arc<AuthStorageData>, SharedAuthError>>>;

struct AuthFileReload {
    id: u64,
    controller: AbortController,
    promise: ReloadPromise,
    readers: usize,
}

#[derive(Default)]
struct AuthFileReadState {
    data: Arc<AuthStorageData>,
    revision: Option<String>,
    reload: Option<AuthFileReload>,
}

static SHARED_AUTH_FILE_READ_STATES: LazyLock<
    Mutex<HashMap<String, Arc<Mutex<AuthFileReadState>>>>,
> = LazyLock::new(|| Mutex::new(HashMap::new()));

static NEXT_RELOAD_ID: AtomicU64 = AtomicU64::new(0);

/// The callback of [`AuthStorageBackend::with_lock_dyn`]: sees the current content and returns the next, if any.
pub type SyncLockFn<'a> = Box<dyn FnOnce(Option<String>) -> Result<Option<String>, AuthError> + 'a>;

/// The callback of [`AuthStorageBackend::with_lock_async_dyn`].
pub type AsyncLockFn =
    Box<dyn FnOnce(Option<String>) -> BoxFuture<'static, Result<Option<String>, AuthError>> + Send>;

pub trait AuthStorageBackend: Send + Sync {
    /// `withLock(fn)`, with `fn` returning only `next`.
    fn with_lock_dyn(&self, f: SyncLockFn<'_>) -> Result<(), AuthError>;

    /// `withLockAsync(fn, options)`, with `fn` returning only `next`.
    fn with_lock_async_dyn(
        &self,
        f: AsyncLockFn,
        options: AuthOperationOptions,
    ) -> BoxFuture<'static, Result<(), AuthError>>;
}

/// `withLock<T>` and `withLockAsync<T>` of an [`AuthStorageBackend`].
pub trait AuthStorageBackendExt: AuthStorageBackend {
    fn with_lock<T>(
        &self,
        f: impl FnOnce(Option<String>) -> Result<LockResult<T>, AuthError>,
    ) -> Result<T, AuthError> {
        let mut result = None;
        self.with_lock_dyn(Box::new(|current| {
            let LockResult {
                result: value,
                next,
            } = f(current)?;
            result = Some(value);
            Ok(next)
        }))?;
        result.ok_or_else(|| auth_error("Auth storage lock callback did not run"))
    }

    fn with_lock_async<T, F, Fut>(
        &self,
        f: F,
        options: AuthOperationOptions,
    ) -> BoxFuture<'static, Result<T, AuthError>>
    where
        T: Send + 'static,
        F: FnOnce(Option<String>) -> Fut + Send + 'static,
        Fut: Future<Output = Result<LockResult<T>, AuthError>> + Send + 'static,
    {
        let slot: Arc<Mutex<Option<T>>> = Arc::new(Mutex::new(None));
        let result_slot = slot.clone();
        let operation = self.with_lock_async_dyn(
            Box::new(move |current| {
                async move {
                    let LockResult { result, next } = f(current).await?;
                    *result_slot.lock() = Some(result);
                    Ok(next)
                }
                .boxed()
            }),
            options,
        );
        async move {
            operation.await?;
            let result = slot.lock().take();
            result.ok_or_else(|| auth_error("Auth storage lock callback did not run"))
        }
        .boxed()
    }
}

impl<B: AuthStorageBackend + ?Sized> AuthStorageBackendExt for B {}

/// `join(getAgentDir(), "auth.json")`, normalized.
fn default_auth_path(auth_path: Option<&str>) -> Result<String, FileUrlToPathError> {
    let auth_path = match auth_path {
        Some(auth_path) => auth_path.to_owned(),
        None => native::join(&[&get_agent_dir()?, "auth.json"]),
    };
    normalize_path(&auth_path, &PathInputOptions::default())
}

pub struct FileAuthStorageBackend {
    auth_path: String,
}

impl FileAuthStorageBackend {
    /// `authPath` defaults to `join(getAgentDir(), "auth.json")`.
    pub fn new(auth_path: Option<&str>) -> Result<Self, FileUrlToPathError> {
        Ok(Self {
            auth_path: default_auth_path(auth_path)?,
        })
    }

    fn ensure_parent_dir(auth_path: &str) -> Result<(), AuthError> {
        let Some(dir) = Path::new(auth_path).parent() else {
            return Ok(());
        };
        if !dir.exists() {
            let mut builder = std::fs::DirBuilder::new();
            builder.recursive(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::DirBuilderExt;
                builder.mode(0o700);
            }
            builder
                .create(dir)
                .map_err(|error| fs_error(&error, "mkdir", &dir.to_string_lossy()))?;
        }
        Ok(())
    }

    fn ensure_file_exists(auth_path: &str) -> Result<(), AuthError> {
        if !Path::new(auth_path).exists() {
            write_auth_file(auth_path, "{}")?;
        }
        Ok(())
    }

    fn acquire_lock_sync_with_retry(path: &str) -> Result<lockfile::ReleaseSync, ErrnoException> {
        let max_attempts = 10;
        let delay = Duration::from_millis(20);
        let mut attempt = 1;
        loop {
            // Lock the resolved file so symlinked aliases of auth.json share one lock (#11655).
            match lockfile::lock_sync(path, lockfile::LockOptions::default()) {
                Ok(release) => return Ok(release),
                Err(error) => {
                    if get_retryable_lock_error_code(&error).is_none() || attempt == max_attempts {
                        return Err(error);
                    }
                    // Sleep synchronously to avoid changing callers to async.
                    std::thread::sleep(delay);
                }
            }
            attempt += 1;
        }
    }

    async fn acquire_lock_async(
        auth_path: &str,
        signal: Option<&AbortSignal>,
        on_compromised: lockfile::OnCompromised,
    ) -> Result<lockfile::Release, AuthError> {
        let stale_ms = 30_000.0;
        let max_delay_ms = 2_000.0;
        let deadline = date_now() + stale_ms;
        let mut retry = 0;
        let mut eperm_retries = 0;
        loop {
            if let Some(signal) = signal {
                throw_if_aborted(signal)?;
            }
            // Lock the resolved file so symlinked aliases of auth.json share one lock (#11655).
            let locked = lockfile::lock(
                auth_path,
                lockfile::LockOptions {
                    stale: Some(stale_ms),
                    on_compromised: Some(on_compromised.clone()),
                    ..lockfile::LockOptions::default()
                },
            )
            .await;
            let release = match locked {
                Ok(release) => release,
                Err(error) => {
                    if let Some(signal) = signal {
                        throw_if_aborted(signal)?;
                    }
                    let code = get_retryable_lock_error_code(&error);
                    let remaining_ms = deadline - date_now();
                    let Some(code) = code.filter(|_| remaining_ms > 0.0) else {
                        return Err(Box::new(error));
                    };
                    // The 30s deadline is for waiting on another holder; cap EPERM retries separately.
                    if code == "EPERM" {
                        eperm_retries += 1;
                        if eperm_retries > MAX_EPERM_RETRIES {
                            return Err(Box::new(error));
                        }
                    }
                    let base_delay_ms = (10.0 * 2f64.powi(retry)).min(max_delay_ms / 2.0);
                    retry += 1;
                    let delay_ms = (base_delay_ms * (1.0 + math_random()))
                        .round()
                        .min(remaining_ms);
                    sleep(delay_ms, signal).await?;
                    continue;
                }
            };
            if let Some(signal) = signal
                && let Err(aborted) = throw_if_aborted(signal)
            {
                release()
                    .await
                    .map_err(|error| Box::new(error) as AuthError)?;
                return Err(aborted);
            }
            return Ok(release);
        }
    }

    async fn with_lock_async_inner(
        auth_path: String,
        f: AsyncLockFn,
        options: AuthOperationOptions,
    ) -> Result<(), AuthError> {
        let signal = options.signal;
        if let Some(signal) = &signal {
            throw_if_aborted(signal)?;
        }
        Self::ensure_parent_dir(&auth_path)?;
        Self::ensure_file_exists(&auth_path)?;

        let lock_compromised: Arc<Mutex<Option<ErrnoException>>> = Arc::default();
        let throw_if_compromised = || -> Result<(), AuthError> {
            match lock_compromised.lock().clone() {
                Some(error) => Err(Box::new(error)),
                None => Ok(()),
            }
        };

        let compromised = lock_compromised.clone();
        let release = Self::acquire_lock_async(
            &auth_path,
            signal.as_ref(),
            Arc::new(move |error| {
                *compromised.lock() = Some(error);
            }),
        )
        .await?;

        let result = async {
            throw_if_compromised()?;
            if let Some(signal) = &signal {
                throw_if_aborted(signal)?;
            }
            let current = if Path::new(&auth_path).exists() {
                Some(
                    read_file_utf8(&auth_path)
                        .map_err(|error| fs_error(&error, "open", &auth_path))?,
                )
            } else {
                None
            };
            let next = f(current).await?;
            throw_if_compromised()?;
            if let Some(signal) = &signal {
                throw_if_aborted(signal)?;
            }
            if let Some(next) = next {
                write_auth_file(&auth_path, &next)?;
            }
            throw_if_compromised()?;
            Ok(())
        }
        .await;
        // Ignore unlock errors when lock is compromised.
        let _ = release().await;
        result
    }
}

impl AuthStorageBackend for FileAuthStorageBackend {
    fn with_lock_dyn(&self, f: SyncLockFn<'_>) -> Result<(), AuthError> {
        // Node runs this whole method without yielding; other threads of this process wait (`sync_section`).
        lockfile::sync_section(&self.auth_path, || {
            Self::ensure_parent_dir(&self.auth_path)?;
            Self::ensure_file_exists(&self.auth_path)?;

            let release = Self::acquire_lock_sync_with_retry(&self.auth_path)
                .map_err(|error| Box::new(error) as AuthError)?;
            let result = (|| {
                let current = if Path::new(&self.auth_path).exists() {
                    Some(
                        read_file_utf8(&self.auth_path)
                            .map_err(|error| fs_error(&error, "open", &self.auth_path))?,
                    )
                } else {
                    None
                };
                if let Some(next) = f(current)? {
                    write_auth_file(&self.auth_path, &next)?;
                }
                Ok(())
            })();
            // An error of `release()` in `finally` replaces the result.
            release().map_err(|error| Box::new(error) as AuthError)?;
            result
        })
    }

    fn with_lock_async_dyn(
        &self,
        f: AsyncLockFn,
        options: AuthOperationOptions,
    ) -> BoxFuture<'static, Result<(), AuthError>> {
        let task = tokio::spawn(Self::with_lock_async_inner(
            self.auth_path.clone(),
            f,
            options,
        ));
        async move {
            task.await
                .map_err(|error| auth_error(format!("Auth storage task failed: {error}")))?
        }
        .boxed()
    }
}

fn invalid_credential(provider_id: &str) -> AuthError {
    auth_error(format!(
        "Invalid auth.json credential for provider \"{provider_id}\""
    ))
}

/// JavaScript's truthiness of a JSON value.
fn is_truthy(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Bool(value) => *value,
        Value::Number(number) => number.as_f64().is_some_and(|number| number != 0.0),
        Value::String(text) => !text.is_empty(),
        Value::Array(_) | Value::Object(_) => true,
    }
}

/// `String(value)` for a JSON value.
fn js_to_string(value: &Value) -> String {
    match value {
        Value::Null => "null".into(),
        Value::Bool(value) => value.to_string(),
        Value::Number(number) => pi_js::number_to_string(number.as_f64().unwrap_or(f64::NAN)),
        Value::String(text) => text.clone(),
        Value::Array(items) => items
            .iter()
            .map(|item| match item {
                Value::Null => String::new(),
                item => js_to_string(item),
            })
            .collect::<Vec<_>>()
            .join(","),
        Value::Object(_) => "[object Object]".into(),
    }
}

/// `data[providerId]` as the `Credential` it stands for, `None` for a falsy entry: `null`, `false`, `0` or `""`.
/// Every caller tests a stored credential with `if (credential)` or `credential?.type`, which treat those as
/// `undefined`.
fn stored_credential(value: &Value) -> Option<Credential> {
    is_truthy(value).then(|| Credential::from_json(pi_js::depth::clone_value(value)))
}

/// `{ ...credential, key: resolveConfigValue(credential.key, credential.env) }` for an entry of type `api_key` that
/// is no valid `ApiKeyCredential`, which upstream's erased types resolve all the same. An entry without a `key` is
/// returned as it is.
fn resolve_unknown_api_key(object: serde_json::Map<String, Value>) -> Result<Value, AuthError> {
    // The entry may nest as deep as `JSON.parse` reads; dropped without recursion when the key fails.
    let mut object = pi_js::DropDeep(Value::Object(object));
    let Value::Object(object) = &mut *object else {
        unreachable!("an object")
    };
    let key = match object.get("key") {
        None => return Ok(Value::Object(std::mem::take(object))),
        Some(Value::String(key)) => key.clone(),
        // `config.startsWith(...)` on a key that is no string.
        Some(Value::Null) => {
            return Err(auth_error(
                "Cannot read properties of null (reading 'startsWith')",
            ));
        }
        Some(_) => return Err(auth_error("config.startsWith is not a function")),
    };
    // `env?.[name] || process.env[name]`, and `resolved += value`: a truthy value of another type than string
    // joins the key as JavaScript converts it to a string. An env that is no object has no names to look up.
    let env: Option<ProviderEnv> = match object.get("env") {
        Some(Value::Object(env)) => Some(
            env.iter()
                .filter(|(_, value)| is_truthy(value))
                .map(|(name, value)| (name.clone(), js_to_string(value)))
                .collect(),
        ),
        _ => None,
    };
    match resolve_config_value(&key, env.as_ref()) {
        Some(resolved) => object.insert("key".into(), Value::String(resolved)),
        None => object.shift_remove("key"),
    };
    Ok(Value::Object(std::mem::take(object)))
}

/// `credential.type` of a stored entry, as `list` reports it.
fn stored_credential_type(credential: &Value) -> Result<CredentialType, AuthError> {
    match credential {
        Value::Null => Err(auth_error(
            "Cannot read properties of null (reading 'type')",
        )),
        credential => Ok(Credential::from_json(pi_js::depth::clone_value(credential)).type_()),
    }
}

fn credential_infos(data: &AuthStorageData) -> Result<Vec<CredentialInfo>, AuthError> {
    data.iter()
        .map(|(provider_id, credential)| {
            Ok(CredentialInfo {
                provider_id: provider_id.clone(),
                type_: stored_credential_type(credential)?,
            })
        })
        .collect()
}

pub struct ReadOnlyAuthStorage {
    auth_path: String,
    data: Mutex<Option<Arc<AuthStorageData>>>,
}

impl ReadOnlyAuthStorage {
    /// `authPath` defaults to `join(getAgentDir(), "auth.json")`.
    pub fn new(auth_path: Option<&str>) -> Result<Self, FileUrlToPathError> {
        Ok(Self {
            auth_path: default_auth_path(auth_path)?,
            data: Mutex::new(None),
        })
    }

    fn load(&self) -> Result<Arc<AuthStorageData>, AuthError> {
        if let Some(data) = self.data.lock().clone() {
            return Ok(data);
        }

        let parsed = match read_file_utf8(&self.auth_path) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                let data = Arc::new(AuthStorageData::new());
                *self.data.lock() = Some(data.clone());
                return Ok(data);
            }
            Err(error) => Err(ErrnoException::from_io(&error, "open", &self.auth_path).message),
            Ok(content) => pi_js::json_parse(strip_bom(&content)).map_err(|error| error.message),
        };
        let parsed =
            parsed.map_err(|message| auth_error(format!("Failed to read auth.json: {message}")))?;

        let parsed = match parsed {
            Value::Object(parsed) => AuthStorageData::from(parsed),
            other => {
                pi_js::drop_deep(other);
                return Err(auth_error("Invalid auth.json: expected an object"));
            }
        };
        for (provider_id, credential) in parsed.iter() {
            let Value::Object(value) = credential else {
                return Err(invalid_credential(provider_id));
            };
            let type_ = value.get("type").and_then(Value::as_str);
            if type_ == Some("api_key") {
                let valid_key = value.get("key").is_none_or(Value::is_string);
                let valid_env = match value.get("env") {
                    None => true,
                    Some(Value::Object(env)) => env.values().all(Value::is_string),
                    Some(_) => false,
                };
                if valid_key && valid_env {
                    continue;
                }
            } else if type_ == Some("oauth")
                && value.get("access").is_some_and(Value::is_string)
                && value.get("refresh").is_some_and(Value::is_string)
                && value
                    .get("expires")
                    .and_then(Value::as_f64)
                    .is_some_and(f64::is_finite)
            {
                continue;
            }
            return Err(invalid_credential(provider_id));
        }

        let data = Arc::new(parsed);
        *self.data.lock() = Some(data.clone());
        Ok(data)
    }
}

#[async_trait::async_trait]
impl CredentialStore for ReadOnlyAuthStorage {
    async fn read(
        &self,
        provider_id: &str,
        options: AuthOperationOptions,
    ) -> Result<Option<Credential>, AuthError> {
        if let Some(signal) = &options.signal {
            throw_if_aborted(signal)?;
        }
        let data = self.load()?;
        if let Some(signal) = &options.signal {
            throw_if_aborted(signal)?;
        }
        let Some(credential) = data.get(provider_id) else {
            return Ok(None);
        };
        // `load` checked that every entry is a valid credential.
        match stored_credential(credential) {
            Some(Credential::ApiKey(credential)) => match &credential.key {
                Some(key) if !key.is_empty() && !is_command_config_value(key) => {
                    Ok(Some(Credential::ApiKey(ApiKeyCredential {
                        key: resolve_config_value(key, credential.env.as_ref()),
                        ..credential
                    })))
                }
                _ => Ok(Some(Credential::ApiKey(credential))),
            },
            credential => Ok(credential),
        }
    }

    async fn list(&self, options: AuthOperationOptions) -> Result<Vec<CredentialInfo>, AuthError> {
        if let Some(signal) = &options.signal {
            throw_if_aborted(signal)?;
        }
        let credentials = credential_infos(&*self.load()?)?;
        if let Some(signal) = &options.signal {
            throw_if_aborted(signal)?;
        }
        Ok(credentials)
    }

    fn modify(
        &self,
        _provider_id: &str,
        _f: ModifyCredentialFn,
        _options: AuthOperationOptions,
    ) -> BoxFuture<'static, Result<Option<Credential>, AuthError>> {
        async {
            Err(auth_error(
                "Read-only credential storage cannot modify auth.json",
            ))
        }
        .boxed()
    }

    fn delete(
        &self,
        _provider_id: &str,
        _options: AuthOperationOptions,
    ) -> BoxFuture<'static, Result<(), AuthError>> {
        async {
            Err(auth_error(
                "Read-only credential storage cannot modify auth.json",
            ))
        }
        .boxed()
    }
}

type AsyncChain = Shared<BoxFuture<'static, ()>>;

pub struct InMemoryAuthStorageBackend {
    value: Arc<Mutex<Option<String>>>,
    async_chain: Mutex<AsyncChain>,
}

impl Default for InMemoryAuthStorageBackend {
    fn default() -> Self {
        Self {
            value: Arc::default(),
            async_chain: Mutex::new(futures::future::ready(()).boxed().shared()),
        }
    }
}

impl InMemoryAuthStorageBackend {
    pub fn new() -> Self {
        Self::default()
    }
}

impl AuthStorageBackend for InMemoryAuthStorageBackend {
    fn with_lock_dyn(&self, f: SyncLockFn<'_>) -> Result<(), AuthError> {
        let current = self.value.lock().clone();
        if let Some(next) = f(current)? {
            *self.value.lock() = Some(next);
        }
        Ok(())
    }

    fn with_lock_async_dyn(
        &self,
        f: AsyncLockFn,
        options: AuthOperationOptions,
    ) -> BoxFuture<'static, Result<(), AuthError>> {
        let (settled, settled_rx) = oneshot::channel::<()>();
        let tail: AsyncChain = async move {
            let _ = settled_rx.await;
        }
        .boxed()
        .shared();
        let previous = std::mem::replace(&mut *self.async_chain.lock(), tail);
        let value = self.value.clone();
        let signal = options.signal.clone();
        let operation = tokio::spawn(async move {
            previous.await;
            let result = async {
                if let Some(signal) = &signal {
                    throw_if_aborted(signal)?;
                }
                let current = value.lock().clone();
                let next = f(current).await?;
                if let Some(signal) = &signal {
                    throw_if_aborted(signal)?;
                }
                if let Some(next) = next {
                    *value.lock() = Some(next);
                }
                Ok(())
            }
            .await;
            drop(settled);
            result
        });
        let operation = async move {
            operation
                .await
                .map_err(|error| auth_error(format!("Auth storage task failed: {error}")))?
        };
        match options.signal {
            Some(signal) => async move { race_with_signal(operation, &signal).await }.boxed(),
            None => operation.boxed(),
        }
    }
}

fn parse_storage_data(content: Option<&str>) -> Result<AuthStorageData, AuthError> {
    let Some(content) = content.filter(|content| !content.is_empty()) else {
        return Ok(AuthStorageData::new());
    };
    match pi_js::json_parse(strip_bom(content)) {
        Ok(Value::Object(data)) => Ok(data.into()),
        Ok(other) => {
            pi_js::drop_deep(other);
            Err(auth_error("Invalid auth.json: expected an object"))
        }
        Err(error) => Err(Box::new(error)),
    }
}

fn update_read_state(
    read_state: &Mutex<AuthFileReadState>,
    data: Arc<AuthStorageData>,
    revision: Option<String>,
) {
    let mut read_state = read_state.lock();
    read_state.data = data;
    read_state.revision = revision;
}

/// `JSON.stringify(data, null, 2)`, or the `RangeError` it throws for an entry nested deeper than the stack holds,
/// which fails the write before anything is written.
fn stringify_storage_data(data: &AuthStorageData) -> Result<String, AuthError> {
    if data
        .values()
        .any(|entry| pi_js::depth::deeper_than(entry, pi_js::MAX_DEPTH - 1))
    {
        return Err(Box::new(pi_js::StackOverflow));
    }
    Ok(pi_js::stringify_pretty(
        &Value::Object(pi_js::depth::clone_object(data)),
        2,
    ))
}

/// The `finally` of `readLatestData`: the reader leaves, and the last one aborts a reload nobody waits for.
struct ReloadReader {
    read_state: Arc<Mutex<AuthFileReadState>>,
    id: u64,
}

impl Drop for ReloadReader {
    fn drop(&mut self) {
        let controller = {
            let mut read_state = self.read_state.lock();
            let Some(reload) = read_state
                .reload
                .as_mut()
                .filter(|reload| reload.id == self.id)
            else {
                return;
            };
            reload.readers -= 1;
            if reload.readers > 0 {
                return;
            }
            read_state.reload.take().map(|reload| reload.controller)
        };
        if let Some(controller) = controller {
            controller.abort(None);
        }
    }
}

/// Credential storage backed by a JSON file.
#[derive(Clone)]
pub struct AuthStorage {
    storage: Arc<dyn AuthStorageBackend>,
    auth_path: Option<String>,
    read_state: Arc<Mutex<AuthFileReadState>>,
}

impl AuthStorage {
    fn new(storage: Arc<dyn AuthStorageBackend>, auth_path: Option<String>) -> Self {
        let read_state = match &auth_path {
            Some(auth_path) => SHARED_AUTH_FILE_READ_STATES
                .lock()
                .entry(auth_path.clone())
                .or_default()
                .clone(),
            None => Arc::default(),
        };
        let auth_storage = Self {
            storage,
            auth_path,
            read_state,
        };
        if let Some(auth_path) = &auth_storage.auth_path {
            let revision = get_file_revision(auth_path);
            if revision.is_some() && revision == auth_storage.read_state.lock().revision {
                return auth_storage;
            }
        }
        auth_storage.reload();
        auth_storage
    }

    /// `authPath` defaults to `join(getAgentDir(), "auth.json")`.
    pub fn create(auth_path: Option<&str>) -> Result<Self, FileUrlToPathError> {
        let normalized_auth_path = default_auth_path(auth_path)?;
        Ok(Self::new(
            Arc::new(FileAuthStorageBackend {
                auth_path: normalized_auth_path.clone(),
            }),
            Some(normalized_auth_path),
        ))
    }

    pub fn from_storage(storage: Arc<dyn AuthStorageBackend>) -> Self {
        Self::new(storage, None)
    }

    /// `data` defaults to `{}`.
    pub fn in_memory(data: Option<AuthStorageData>) -> Self {
        let storage = InMemoryAuthStorageBackend::new();
        let data = data.unwrap_or_default();
        let _ = storage.with_lock(|_| {
            Ok(LockResult {
                result: (),
                next: Some(stringify_storage_data(&data)?),
            })
        });
        Self::from_storage(Arc::new(storage))
    }

    /// Reload credentials from storage.
    pub fn reload(&self) {
        let mut content: Option<String> = None;
        let mut revision: Option<String> = None;
        let locked = self.storage.with_lock(|current| {
            content = current;
            revision = self.auth_path.as_deref().and_then(get_file_revision);
            Ok(LockResult {
                result: (),
                next: None,
            })
        });
        // Preserve the last valid in-memory snapshot.
        if locked.is_ok()
            && let Ok(data) = parse_storage_data(content.as_deref())
        {
            update_read_state(&self.read_state, Arc::new(data), revision);
        }
    }

    fn reload_from_storage_async(
        &self,
        options: AuthOperationOptions,
    ) -> BoxFuture<'static, Result<Arc<AuthStorageData>, AuthError>> {
        let read_state = self.read_state.clone();
        let auth_path = self.auth_path.clone();
        self.storage.with_lock_async(
            move |content| async move {
                let current_data = Arc::new(parse_storage_data(content.as_deref())?);
                let revision = auth_path.as_deref().and_then(get_file_revision);
                update_read_state(&read_state, current_data.clone(), revision);
                Ok(LockResult {
                    result: current_data,
                    next: None,
                })
            },
            options,
        )
    }

    async fn read_latest_data(
        &self,
        options: &AuthOperationOptions,
    ) -> Result<Arc<AuthStorageData>, AuthError> {
        let signal = options.signal.as_ref();
        if let Some(signal) = signal {
            throw_if_aborted(signal)?;
        }
        let Some(auth_path) = &self.auth_path else {
            let reload = self.reload_from_storage_async(options.clone());
            return match signal {
                Some(_) => reload.await,
                None => Ok(match reload.await {
                    Ok(data) => data,
                    Err(_) => self.read_state.lock().data.clone(),
                }),
            };
        };
        let revision = get_file_revision(auth_path);
        let (promise, reader) = {
            let mut read_state = self.read_state.lock();
            if revision.is_some() && revision == read_state.revision {
                return Ok(read_state.data.clone());
            }
            if read_state.reload.is_none() {
                let controller = AbortController::new();
                let id = NEXT_RELOAD_ID.fetch_add(1, Ordering::Relaxed);
                let reload = self.reload_from_storage_async(AuthOperationOptions {
                    signal: Some(controller.signal().clone()),
                });
                let settled_state = self.read_state.clone();
                let task = tokio::spawn(async move {
                    let result = reload.await;
                    let mut read_state = settled_state.lock();
                    if read_state
                        .reload
                        .as_ref()
                        .is_some_and(|reload| reload.id == id)
                    {
                        read_state.reload = None;
                    }
                    result.map_err(|error| SharedAuthError(Arc::new(error)))
                });
                let promise: ReloadPromise = async move {
                    task.await.unwrap_or_else(|error| {
                        Err(SharedAuthError(Arc::new(auth_error(format!(
                            "Auth storage reload failed: {error}"
                        )))))
                    })
                }
                .boxed()
                .shared();
                read_state.reload = Some(AuthFileReload {
                    id,
                    controller,
                    promise,
                    readers: 0,
                });
            }

            let reload = read_state.reload.as_mut().expect("a reload was just set");
            reload.readers += 1;
            (
                reload.promise.clone(),
                ReloadReader {
                    read_state: self.read_state.clone(),
                    id: reload.id,
                },
            )
        };

        let promise = async move { promise.await.map_err(|error| Box::new(error) as AuthError) };
        let result = match signal {
            Some(signal) => race_with_signal(promise, signal).await,
            None => Ok(match promise.await {
                Ok(data) => data,
                Err(_) => self.read_state.lock().data.clone(),
            }),
        };
        drop(reader);
        result
    }

    async fn read_credential(
        &self,
        provider: &str,
        options: AuthOperationOptions,
    ) -> Result<Option<Credential>, AuthError> {
        let data = self.read_latest_data(&options).await?;
        if let Some(signal) = &options.signal {
            throw_if_aborted(signal)?;
        }
        let Some(credential) = data.get(provider) else {
            return Ok(None);
        };
        match stored_credential(credential) {
            Some(Credential::ApiKey(credential)) => match &credential.key {
                None => Ok(Some(Credential::ApiKey(credential))),
                Some(key) => Ok(Some(Credential::ApiKey(ApiKeyCredential {
                    key: resolve_config_value(key, credential.env.as_ref()),
                    ..credential
                }))),
            },
            Some(Credential::Unknown(value))
                if value.get("type").and_then(Value::as_str) == Some("api_key") =>
            {
                let Value::Object(object) = value.into_inner() else {
                    unreachable!("an entry with a type is an object")
                };
                Ok(Some(Credential::Unknown(pi_js::DropDeep(
                    resolve_unknown_api_key(object)?,
                ))))
            }
            credential => Ok(credential),
        }
    }

    fn modify_credential(
        &self,
        provider: &str,
        f: ModifyCredentialFn,
        options: AuthOperationOptions,
    ) -> BoxFuture<'static, Result<Option<Credential>, AuthError>> {
        struct Outcome {
            latest_data: Arc<AuthStorageData>,
            revision: Option<String>,
            written: Option<Credential>,
        }
        let outcome = Arc::new(Mutex::new(Outcome {
            latest_data: self.read_state.lock().data.clone(),
            revision: None,
            written: None,
        }));
        let provider = provider.to_owned();
        let auth_path = self.auth_path.clone();
        let locked_outcome = outcome.clone();
        let operation = self.storage.with_lock_async(
            move |content| async move {
                let mut current_data = parse_storage_data(content.as_deref())?;
                let current = current_data.get(&provider).and_then(stored_credential);
                let Some(next) = f(current.clone()).await? else {
                    let mut outcome = locked_outcome.lock();
                    outcome.latest_data = Arc::new(current_data);
                    outcome.revision = auth_path.as_deref().and_then(get_file_revision);
                    return Ok(LockResult {
                        result: current,
                        next: None,
                    });
                };

                // The entry it replaces may nest as deep as `JSON.parse` reads.
                if let Some(replaced) = current_data.insert(provider, next.to_json()) {
                    pi_js::drop_deep(replaced);
                }
                let content = stringify_storage_data(&current_data)?;
                let mut outcome = locked_outcome.lock();
                outcome.latest_data = Arc::new(current_data);
                outcome.written = Some(next.clone());
                Ok(LockResult {
                    result: Some(next),
                    next: Some(content),
                })
            },
            options,
        );
        let read_state = self.read_state.clone();
        async move {
            let result = operation.await?;
            let (latest_data, revision, written) = {
                let mut outcome = outcome.lock();
                (
                    outcome.latest_data.clone(),
                    outcome.revision.take(),
                    outcome.written.take(),
                )
            };
            update_read_state(&read_state, latest_data, revision);
            // Command results are cached for the process. Saving a `!command` key, even the same one, runs it
            // again, so signing in to a secrets manager and saving the key again recovers from a failure.
            let written_key = match &written {
                Some(Credential::ApiKey(credential)) => credential.key.as_deref(),
                Some(Credential::Unknown(value))
                    if value.get("type").and_then(Value::as_str) == Some("api_key") =>
                {
                    value.get("key").and_then(Value::as_str)
                }
                _ => None,
            };
            if let Some(key) = written_key.filter(|key| !key.is_empty()) {
                clear_config_value_cache_entry(key);
            }
            Ok(result)
        }
        .boxed()
    }

    fn delete_credential(
        &self,
        provider: &str,
        options: AuthOperationOptions,
    ) -> BoxFuture<'static, Result<(), AuthError>> {
        let latest_data = Arc::new(Mutex::new(self.read_state.lock().data.clone()));
        let provider = provider.to_owned();
        let locked_latest_data = latest_data.clone();
        let operation = self.storage.with_lock_async(
            move |content| async move {
                let mut current_data = parse_storage_data(content.as_deref())?;
                if let Some(removed) = current_data.shift_remove(&provider) {
                    pi_js::drop_deep(removed);
                }
                let content = stringify_storage_data(&current_data)?;
                *locked_latest_data.lock() = Arc::new(current_data);
                Ok(LockResult {
                    result: (),
                    next: Some(content),
                })
            },
            options,
        );
        let read_state = self.read_state.clone();
        async move {
            operation.await?;
            let latest_data = latest_data.lock().clone();
            update_read_state(&read_state, latest_data, None);
            Ok(())
        }
        .boxed()
    }

    /// List credential metadata without resolving configured key values.
    async fn list_credentials(
        &self,
        options: AuthOperationOptions,
    ) -> Result<Vec<CredentialInfo>, AuthError> {
        let data = self.read_latest_data(&options).await?;
        if let Some(signal) = &options.signal {
            throw_if_aborted(signal)?;
        }
        credential_infos(&data)
    }
}

#[async_trait::async_trait]
impl CredentialStore for AuthStorage {
    async fn read(
        &self,
        provider_id: &str,
        options: AuthOperationOptions,
    ) -> Result<Option<Credential>, AuthError> {
        self.read_credential(provider_id, options).await
    }

    async fn list(&self, options: AuthOperationOptions) -> Result<Vec<CredentialInfo>, AuthError> {
        self.list_credentials(options).await
    }

    fn modify(
        &self,
        provider_id: &str,
        f: ModifyCredentialFn,
        options: AuthOperationOptions,
    ) -> BoxFuture<'static, Result<Option<Credential>, AuthError>> {
        self.modify_credential(provider_id, f, options)
    }

    fn delete(
        &self,
        provider_id: &str,
        options: AuthOperationOptions,
    ) -> BoxFuture<'static, Result<(), AuthError>> {
        self.delete_credential(provider_id, options)
    }
}

/// One-off synchronous read of a stored credential from an auth.json file,
/// without instantiating a store or resolving configured key values.
/// `authPath` defaults to `join(getAgentDir(), "auth.json")`.
pub fn read_stored_credential(provider_id: &str, auth_path: Option<&str>) -> Option<Credential> {
    let auth_path = default_auth_path(auth_path).ok()?;
    let content = read_file_utf8(&auth_path).ok()?;
    let data = pi_js::json_parse(strip_bom(&content)).ok()?;
    let credential = data.get(provider_id).and_then(stored_credential);
    // auth.json may nest deeper than `Value`'s recursive drop fits on the stack.
    pi_js::drop_deep(data);
    credential
}

/// The part of proper-lockfile 4.1.2 that auth storage uses: `lock` and `lockSync` with `retries: 0`.
///
/// A lock is the directory `<file>.lock`, made with `mkdir`, which is atomic. A holder of an async lock touches
/// the directory's mtime every `update` milliseconds; a lock whose mtime is older than `stale` milliseconds is
/// taken over. Locks of one process exclude each other too.
pub mod lockfile {
    #[cfg(feature = "test-hooks")]
    use std::cell::RefCell;
    use std::collections::HashMap;
    use std::io;
    use std::sync::{Arc, LazyLock, OnceLock};
    use std::time::{Duration, UNIX_EPOCH};

    use futures::FutureExt;
    use futures::future::BoxFuture;
    use parking_lot::{Mutex, ReentrantMutex};

    use super::{ErrnoException, date_now};
    use crate::utils::paths::native;

    /// `options.onCompromised`.
    pub type OnCompromised = Arc<dyn Fn(ErrnoException) + Send + Sync>;
    /// The `release` an async lock resolves with.
    pub type Release = Box<dyn FnOnce() -> BoxFuture<'static, Result<(), ErrnoException>> + Send>;
    /// The `release` `lockSync` returns.
    pub type ReleaseSync = Box<dyn FnOnce() -> Result<(), ErrnoException> + Send>;
    /// A replacement for [`lock`].
    pub type LockFn = Arc<
        dyn Fn(&str, LockOptions) -> BoxFuture<'static, Result<Release, ErrnoException>>
            + Send
            + Sync,
    >;
    /// A replacement for [`lock_sync`].
    pub type LockSyncFn =
        Arc<dyn Fn(&str, LockOptions) -> Result<ReleaseSync, ErrnoException> + Send + Sync>;

    /// proper-lockfile's options, as far as auth storage and its tests pass them.
    #[derive(Clone, Default)]
    pub struct LockOptions {
        /// Milliseconds after which a lock that was not updated is stale. Defaults to 10000, at least 2000.
        pub stale: Option<f64>,
        /// Milliseconds between mtime updates. Defaults to half of `stale`, between 1000 and half of `stale`.
        pub update: Option<f64>,
        /// Lock the file symlinks resolve to. Defaults to true.
        pub realpath: Option<bool>,
        /// Called when the lock could not be kept. Without it the error is dropped, where Node would crash.
        pub on_compromised: Option<OnCompromised>,
    }

    #[cfg(feature = "test-hooks")]
    thread_local! {
        static LOCK_STUB: RefCell<Option<LockFn>> = const { RefCell::new(None) };
        static LOCK_SYNC_STUB: RefCell<Option<LockSyncFn>> = const { RefCell::new(None) };
    }

    /// Replaces [`lock`] for the calling thread, as upstream's tests do with `vi.spyOn(lockfile, "lock")`; `None`
    /// restores it. [`original_lock`] stays the real one.
    #[cfg(feature = "test-hooks")]
    #[doc(hidden)]
    pub fn stub_lock(stub: Option<LockFn>) {
        LOCK_STUB.with(|slot| *slot.borrow_mut() = stub);
    }

    /// Replaces [`lock_sync`] for the calling thread; `None` restores it.
    #[cfg(feature = "test-hooks")]
    #[doc(hidden)]
    pub fn stub_lock_sync(stub: Option<LockSyncFn>) {
        LOCK_SYNC_STUB.with(|slot| *slot.borrow_mut() = stub);
    }

    /// `lockfile.lock(file, options)`.
    pub fn lock(
        file: &str,
        options: LockOptions,
    ) -> BoxFuture<'static, Result<Release, ErrnoException>> {
        #[cfg(feature = "test-hooks")]
        if let Some(stub) = LOCK_STUB.with(|slot| slot.borrow().clone()) {
            return stub(file, options);
        }
        original_lock(file, options)
    }

    /// One mutex per locked file for [`sync_section`]. Entries stay for the life of the process: a process locks few
    /// files (auth.json and the settings files).
    static SYNC_SECTIONS: LazyLock<Mutex<HashMap<String, Arc<ReentrantMutex<()>>>>> =
        LazyLock::new(Mutex::default);

    /// Runs `f`, a synchronous section that takes the lock of `file` with [`lock_sync`] and releases it, while no
    /// other thread of this process runs a section for the same file.
    ///
    /// Node runs JavaScript on one thread, so a `withLock` that locks, reads, writes and releases without awaiting
    /// never overlaps another one of the same process: only another process can make its `lockSync` fail with
    /// ELOCKED. Rust threads run such sections at once, and without this the losers of the `mkdir` race would sleep,
    /// retry and give up with ELOCKED where Node never does. The mutex is reentrant, so a section nested in another
    /// one on the same thread reaches `lockSync` and fails with ELOCKED as it does in Node, instead of deadlocking.
    /// The section covers what the caller does before locking too, such as creating a missing auth.json, which Node
    /// also runs without yielding.
    ///
    /// Sections are told apart by the absolute path of `file`, without resolving symlinks: the file may not exist
    /// yet, and the key must not change once it does. Two symlinked aliases of one file get two mutexes and still
    /// exclude each other through the lock directory, as two processes do.
    pub fn sync_section<T>(file: &str, f: impl FnOnce() -> T) -> T {
        let key = native::resolve(&[file]);
        let mutex = SYNC_SECTIONS.lock().entry(key).or_default().clone();
        let _section = mutex.lock();
        f()
    }

    /// `lockfile.lockSync(file, options)`.
    pub fn lock_sync(file: &str, options: LockOptions) -> Result<ReleaseSync, ErrnoException> {
        #[cfg(feature = "test-hooks")]
        if let Some(stub) = LOCK_SYNC_STUB.with(|slot| slot.borrow().clone()) {
            return stub(file, options);
        }
        original_lock_sync(file, options)
    }

    struct ResolvedOptions {
        stale: f64,
        update: f64,
        realpath: bool,
    }

    fn resolve_options(options: &LockOptions) -> ResolvedOptions {
        let stale = options.stale.unwrap_or(10000.0).max(2000.0);
        let update = options.update.unwrap_or(stale / 2.0);
        ResolvedOptions {
            stale,
            update: update.min(stale / 2.0).max(1000.0),
            realpath: options.realpath.unwrap_or(true),
        }
    }

    fn get_lock_file(file: &str) -> String {
        format!("{file}.lock")
    }

    fn resolve_canonical_path(file: &str, realpath: bool) -> Result<String, ErrnoException> {
        if !realpath {
            return Ok(native::resolve(&[file]));
        }
        // Use realpath to resolve symlinks
        // It also resolves relative paths
        std::fs::canonicalize(file)
            .map(|path| path.to_string_lossy().into_owned())
            .map_err(|error| ErrnoException::from_io(&error, "realpath", file))
    }

    /// Upstream's error also carries the `file`, which nothing reads.
    fn elocked() -> ErrnoException {
        ErrnoException::new("Lock file is already being held", Some("ELOCKED"))
    }

    fn mtime_ms(metadata: &std::fs::Metadata) -> f64 {
        metadata
            .modified()
            .ok()
            .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
            .map_or(0.0, |duration| duration.as_millis() as f64)
    }

    fn stat(path: &str) -> Result<std::fs::Metadata, (io::Error, ErrnoException)> {
        std::fs::metadata(path).map_err(|error| {
            let errno = ErrnoException::from_io(&error, "stat", path);
            (error, errno)
        })
    }

    /// `fs.utimes(path, mtime, mtime)` with a time in milliseconds.
    fn utimes(path: &str, time_ms: f64) -> Result<(), (io::Error, ErrnoException)> {
        let time = UNIX_EPOCH + Duration::from_millis(time_ms as u64);
        std::fs::File::open(path)
            .and_then(|file| {
                file.set_times(
                    std::fs::FileTimes::new()
                        .set_accessed(time)
                        .set_modified(time),
                )
            })
            .map_err(|error| {
                let errno = ErrnoException::from_io(&error, "utime", path);
                (error, errno)
            })
    }

    /// Whether the file system keeps mtimes in seconds or milliseconds, probed on the first lock.
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Precision {
        Seconds,
        Milliseconds,
    }

    static PRECISION: OnceLock<Precision> = OnceLock::new();

    /// Which `fs` a lock runs on, as far as `probe` tells them apart: `lock` uses the module's own `fs`, which keeps
    /// the probed precision for the next lock, and `lockSync` a copy of `fs` made for that one call
    /// (`createSyncFs`), so every synchronous lock probes again and keeps nothing.
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Fs {
        Shared,
        SyncCopy,
    }

    fn probe(file: &str, fs: Fs) -> Result<(f64, Precision), ErrnoException> {
        let cached = match fs {
            Fs::Shared => PRECISION.get(),
            Fs::SyncCopy => None,
        };
        if let Some(precision) = cached {
            let metadata = stat(file).map_err(|(_, error)| error)?;
            return Ok((mtime_ms(&metadata), *precision));
        }

        // Set mtime by ceiling Date.now() to seconds + 5ms so that it's "not on the second"
        let mtime = (date_now() / 1000.0).ceil() * 1000.0 + 5.0;
        utimes(file, mtime).map_err(|(_, error)| error)?;
        let metadata = stat(file).map_err(|(_, error)| error)?;
        let mtime = mtime_ms(&metadata);
        let precision = if mtime % 1000.0 == 0.0 {
            Precision::Seconds
        } else {
            Precision::Milliseconds
        };
        // Cache the precision in a non-enumerable way
        if fs == Fs::Shared {
            let _ = PRECISION.set(precision);
        }
        Ok((mtime, precision))
    }

    fn get_mtime(precision: Precision) -> f64 {
        let now = date_now();
        match precision {
            Precision::Seconds => (now / 1000.0).ceil() * 1000.0,
            Precision::Milliseconds => now,
        }
    }

    fn acquire_lock(file: &str, stale: f64, fs: Fs) -> Result<(f64, Precision), ErrnoException> {
        let lockfile_path = get_lock_file(file);

        // Use mkdir to create the lockfile (atomic operation)
        match std::fs::create_dir(&lockfile_path) {
            Ok(()) => {
                // At this point, we acquired the lock!
                // Probe the mtime precision
                return probe(&lockfile_path, fs).inspect_err(|_| {
                    // If it failed, try to remove the lock..
                    let _ = std::fs::remove_dir(&lockfile_path);
                });
            }
            // If error is not EEXIST then some other error occurred while locking
            Err(error) if error.kind() != io::ErrorKind::AlreadyExists => {
                return Err(ErrnoException::from_io(&error, "mkdir", &lockfile_path));
            }
            Err(_) => {}
        }

        // Otherwise, check if lock is stale by analyzing the file mtime
        if stale <= 0.0 {
            return Err(elocked());
        }

        match stat(&lockfile_path) {
            // Retry if the lockfile has been removed (meanwhile)
            // Skip stale check to avoid recursiveness
            Err((error, _)) if error.kind() == io::ErrorKind::NotFound => {
                acquire_lock(file, 0.0, fs)
            }
            Err((_, error)) => Err(error),
            Ok(metadata) => {
                if !is_lock_stale(&metadata, stale) {
                    return Err(elocked());
                }
                // If it's stale, remove it and try again!
                // Skip stale check to avoid recursiveness
                remove_lock(file)?;
                acquire_lock(file, 0.0, fs)
            }
        }
    }

    fn is_lock_stale(metadata: &std::fs::Metadata, stale: f64) -> bool {
        mtime_ms(metadata) < date_now() - stale
    }

    fn remove_lock(file: &str) -> Result<(), ErrnoException> {
        // Remove lockfile, ignoring ENOENT errors
        let lockfile_path = get_lock_file(file);
        match std::fs::remove_dir(&lockfile_path) {
            Err(error) if error.kind() != io::ErrorKind::NotFound => {
                Err(ErrnoException::from_io(&error, "rmdir", &lockfile_path))
            }
            _ => Ok(()),
        }
    }

    struct LockState {
        mtime: f64,
        last_update: f64,
        released: bool,
        update_task: Option<tokio::task::AbortHandle>,
    }

    /// A held lock. Dropping it without releasing removes the lock, as proper-lockfile's exit hook does when the
    /// process ends.
    struct HeldLock {
        file: String,
        state: Arc<Mutex<LockState>>,
    }

    impl HeldLock {
        fn release(&self) -> Result<(), ErrnoException> {
            {
                let mut state = self.state.lock();
                if state.released {
                    return Err(ErrnoException::new(
                        "Lock is already released",
                        Some("ERELEASED"),
                    ));
                }
                // Cancel lock mtime update
                if let Some(update_task) = state.update_task.take() {
                    update_task.abort();
                }
                // Signal the lock has been released
                state.released = true;
            }
            remove_lock(&self.file)
        }
    }

    impl Drop for HeldLock {
        fn drop(&mut self) {
            if !self.state.lock().released {
                let _ = self.release();
            }
        }
    }

    fn set_lock_as_compromised(
        state: &Mutex<LockState>,
        on_compromised: Option<&OnCompromised>,
        error: ErrnoException,
    ) {
        // Signal the lock has been released
        state.lock().released = true;
        if let Some(on_compromised) = on_compromised {
            on_compromised(error);
        }
    }

    fn compromised(error: ErrnoException) -> ErrnoException {
        ErrnoException {
            code: Some("ECOMPROMISED".to_owned()),
            message: error.message,
        }
    }

    async fn update_lock(
        lockfile_path: String,
        state: Arc<Mutex<LockState>>,
        options: ResolvedOptions,
        on_compromised: Option<OnCompromised>,
    ) {
        let mut update_delay = options.update;
        loop {
            tokio::time::sleep(Duration::from_millis(update_delay as u64)).await;

            // Stat the file to check if mtime is still ours
            // If it is, we can still recover from a system sleep or a busy event loop
            let stat_result = stat(&lockfile_path);
            let (last_update, mtime) = {
                let state = state.lock();
                if state.released {
                    return;
                }
                (state.last_update, state.mtime)
            };
            let is_over_threshold = last_update + options.stale < date_now();

            match stat_result {
                // If it failed to update the lockfile, keep trying unless
                // the lockfile was deleted or we are over the threshold
                Err((error, errno)) => {
                    if error.kind() == io::ErrorKind::NotFound || is_over_threshold {
                        return set_lock_as_compromised(
                            &state,
                            on_compromised.as_ref(),
                            compromised(errno),
                        );
                    }
                    update_delay = 1000.0;
                    continue;
                }
                Ok(metadata) => {
                    if mtime != mtime_ms(&metadata) {
                        return set_lock_as_compromised(
                            &state,
                            on_compromised.as_ref(),
                            ErrnoException::new(
                                "Unable to update lock within the stale threshold",
                                Some("ECOMPROMISED"),
                            ),
                        );
                    }
                }
            }

            let precision = *PRECISION.get().unwrap_or(&Precision::Milliseconds);
            let mtime = get_mtime(precision);
            let updated = utimes(&lockfile_path, mtime);
            let is_over_threshold = last_update + options.stale < date_now();

            // Ignore if the lock was released
            if state.lock().released {
                return;
            }

            match updated {
                // If it failed to update the lockfile, keep trying unless
                // the lockfile was deleted or we are over the threshold
                Err((error, errno)) => {
                    if error.kind() == io::ErrorKind::NotFound || is_over_threshold {
                        return set_lock_as_compromised(
                            &state,
                            on_compromised.as_ref(),
                            compromised(errno),
                        );
                    }
                    update_delay = 1000.0;
                }
                Ok(()) => {
                    // All ok, keep updating..
                    let mut state = state.lock();
                    state.mtime = mtime;
                    state.last_update = date_now();
                    update_delay = options.update;
                }
            }
        }
    }

    /// proper-lockfile's own `lock`, which [`lock`] calls unless a test replaced it.
    pub fn original_lock(
        file: &str,
        options: LockOptions,
    ) -> BoxFuture<'static, Result<Release, ErrnoException>> {
        let file = file.to_owned();
        async move {
            let resolved = resolve_options(&options);
            // Resolve to a canonical file path
            let file = resolve_canonical_path(&file, resolved.realpath)?;
            let (mtime, _precision) = acquire_lock(&file, resolved.stale, Fs::Shared)?;

            // We now own the lock
            let state = Arc::new(Mutex::new(LockState {
                mtime,
                last_update: date_now(),
                released: false,
                update_task: None,
            }));
            // We must keep the lock fresh to avoid staleness
            let update_task = tokio::spawn(update_lock(
                get_lock_file(&file),
                state.clone(),
                resolved,
                options.on_compromised.clone(),
            ));
            state.lock().update_task = Some(update_task.abort_handle());

            let held = HeldLock { file, state };
            let release: Release = Box::new(move || {
                let result = held.release();
                async move { result }.boxed()
            });
            Ok(release)
        }
        .boxed()
    }

    /// proper-lockfile's own `lockSync`, which [`lock_sync`] calls unless a test replaced it.
    pub fn original_lock_sync(
        file: &str,
        options: LockOptions,
    ) -> Result<ReleaseSync, ErrnoException> {
        let resolved = resolve_options(&options);
        let file = resolve_canonical_path(file, resolved.realpath)?;
        let (mtime, _precision) = acquire_lock(&file, resolved.stale, Fs::SyncCopy)?;
        let held = HeldLock {
            file,
            state: Arc::new(Mutex::new(LockState {
                mtime,
                last_update: date_now(),
                released: false,
                update_task: None,
            })),
        };
        Ok(Box::new(move || held.release()))
    }
}

#[cfg(test)]
mod tests {
    //! What auth.json and the store's callers get from entries TypeScript writes. The expected text is the output of
    //! upstream's `AuthStorage`, `RuntimeCredentials` and `resolveProviderAuth` at the pin, run under Node on the
    //! same entries.

    use std::time::{SystemTime, UNIX_EPOCH};

    use pi_ai::auth::context::default_provider_auth_context;
    use pi_ai::auth::oauth::anthropic::anthropic_oauth;
    use pi_ai::auth::oauth::openai_codex::openai_codex_oauth;
    use pi_ai::auth::resolve::{
        AuthProvider, refresh_stored_oauth_credential, resolve_provider_auth,
    };
    use pi_ai::auth::types::{ApiKeyAuth, AuthResult, ProviderAuth};
    use pi_ai::types::stub_global_fetch;
    use serde_json::json;

    use super::*;
    use crate::core::runtime_credentials::RuntimeCredentials;

    /// A JWT whose payload carries `chatgpt_account_id: "acct"`, as the OpenAI Codex flow needs.
    const CODEX_ACCESS: &str = "eyJhbGciOiJub25lIn0=.eyJodHRwczovL2FwaS5vcGVuYWkuY29tL2F1dGgiOnsiY2hhdGdwdF9hY2NvdW50X2lkIjoiYWNjdCJ9fQ==.signature";

    fn date_now() -> f64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as f64
    }

    fn json_response(body: Value) -> reqwest::Response {
        http::Response::builder()
            .status(200)
            .header("Content-Type", "application/json")
            .body(pi_js::stringify(&body))
            .unwrap()
            .into()
    }

    fn text<T: serde::Serialize>(value: &T) -> String {
        pi_js::stringify(&serde_json::to_value(value).unwrap())
    }

    fn none() -> AuthOperationOptions {
        AuthOperationOptions::default()
    }

    #[tokio::test]
    async fn writes_refreshed_oauth_credentials_with_the_key_order_typescript_writes() {
        let _stub = stub_global_fetch(Arc::new(|request: reqwest::Request| {
            let body = if request.url().as_str().contains("openai") {
                json!({ "access_token": CODEX_ACCESS, "refresh_token": "codex-refresh-2", "expires_in": 3600 })
            } else {
                json!({
                    "access_token": "anthropic-access-2",
                    "refresh_token": "anthropic-refresh-2",
                    "expires_in": 3600,
                })
            };
            async move { Ok(json_response(body)) }.boxed()
        }));
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("auth.json");
        let path = path.to_str().unwrap();
        std::fs::write(
            path,
            r#"{"other":{"type":"foo","x":1},"anthropic":{"type":"oauth","access":"a","refresh":"r","expires":0},"openai-codex":{"type":"oauth","refresh":"r","access":"a","expires":0,"accountId":"old"}}"#,
        )
        .unwrap();
        let storage = AuthStorage::create(Some(path)).unwrap();
        let signal = AbortController::new().signal().clone();
        let before = date_now();
        for (provider_id, oauth) in [
            ("anthropic", anthropic_oauth()),
            ("openai-codex", openai_codex_oauth()),
        ] {
            refresh_stored_oauth_credential(
                &storage,
                provider_id,
                &oauth,
                Arc::new(|_| true),
                &signal,
            )
            .await
            .unwrap()
            .unwrap();
        }
        let after = date_now();

        let written = std::fs::read_to_string(path).unwrap();
        let data: Value = serde_json::from_str(&written).unwrap();
        let expires = |provider_id: &str, lifetime_ms: f64| {
            let expires = data[provider_id]["expires"].as_f64().unwrap();
            assert!(
                (before + lifetime_ms..=after + lifetime_ms).contains(&expires),
                "{provider_id}: {expires}"
            );
            pi_js::number_to_string(expires)
        };
        let anthropic_expires = expires("anthropic", 3_300_000.0);
        let codex_expires = expires("openai-codex", 3_600_000.0);
        // TypeScript's file, with `Date.now()` at 1700000000000: `expires` 1700003300000 and 1700003600000.
        let expected = format!(
            r#"{{
  "other": {{
    "type": "foo",
    "x": 1
  }},
  "anthropic": {{
    "type": "oauth",
    "refresh": "anthropic-refresh-2",
    "access": "anthropic-access-2",
    "expires": {anthropic_expires}
  }},
  "openai-codex": {{
    "type": "oauth",
    "access": "{CODEX_ACCESS}",
    "refresh": "codex-refresh-2",
    "expires": {codex_expires},
    "accountId": "acct"
  }}
}}"#
        );
        assert_eq!(written, expected);
    }

    fn erased_entries() -> Value {
        json!({
            "unknown": { "type": "foo", "x": 1 },
            "untyped": { "x": 1 },
            "numtype": { "type": 7 },
            "oauthMissing": { "type": "oauth", "access": "a" },
            "oauthExtra": { "access": "a", "type": "oauth", "expires": 5, "refresh": "r", "enterpriseUrl": "e" },
            "apiExtra": { "label": "L", "type": "api_key", "key": "$PI_TEST_AUTH_STORAGE_ERASED_KEY" },
            "apiNull": { "type": "api_key", "key": null },
            "apiNum": { "type": "api_key", "key": 5 },
            "apiEnv": { "type": "api_key", "key": "$A-$B-$C", "env": { "A": "x", "B": 5, "C": [1, null, 2] } },
            "apiEnvStr": { "env": "nope", "type": "api_key", "key": "$PI_TEST_AUTH_STORAGE_ERASED_KEY" },
            "apiNoKey": { "type": "api_key", "env": 3 },
            "str": "text",
            "arr": [1],
            "f": false,
            "zero": 0,
        })
    }

    fn erased_storage() -> AuthStorage {
        // SAFETY: no other test reads or writes this variable.
        unsafe { std::env::set_var("PI_TEST_AUTH_STORAGE_ERASED_KEY", "env-key") };
        AuthStorage::in_memory(Some(erased_entries().as_object().unwrap().clone().into()))
    }

    #[tokio::test]
    async fn reads_entries_that_are_no_valid_credential_as_typescript_does() {
        let storage = erased_storage();
        let expected = [
            ("unknown", r#"{"type":"foo","x":1}"#),
            ("untyped", r#"{"x":1}"#),
            ("numtype", r#"{"type":7}"#),
            ("oauthMissing", r#"{"type":"oauth","access":"a"}"#),
            (
                "oauthExtra",
                r#"{"access":"a","type":"oauth","expires":5,"refresh":"r","enterpriseUrl":"e"}"#,
            ),
            (
                "apiExtra",
                r#"{"label":"L","type":"api_key","key":"env-key"}"#,
            ),
            (
                "apiNull",
                "ERR Cannot read properties of null (reading 'startsWith')",
            ),
            ("apiNum", "ERR config.startsWith is not a function"),
            (
                "apiEnv",
                r#"{"type":"api_key","key":"x-5-1,,2","env":{"A":"x","B":5,"C":[1,null,2]}}"#,
            ),
            (
                "apiEnvStr",
                r#"{"env":"nope","type":"api_key","key":"env-key"}"#,
            ),
            ("apiNoKey", r#"{"type":"api_key","env":3}"#),
            ("str", r#""text""#),
            ("arr", "[1]"),
            // TypeScript reads `false` and `0`, which every caller treats as `undefined`.
            ("f", "undefined"),
            ("zero", "undefined"),
        ];
        for (provider_id, expected) in expected {
            let read = match storage.read(provider_id, none()).await {
                Ok(Some(credential)) => text(&credential),
                Ok(None) => "undefined".to_owned(),
                Err(error) => format!("ERR {error}"),
            };
            assert_eq!(read, expected, "{provider_id}");
        }
    }

    #[tokio::test]
    async fn lists_and_modifies_entries_that_are_no_valid_credential_as_typescript_does() {
        let storage = erased_storage();
        let listed = r#"[{"providerId":"unknown","type":"foo"},{"providerId":"untyped"},{"providerId":"numtype","type":7},{"providerId":"oauthMissing","type":"oauth"},{"providerId":"oauthExtra","type":"oauth"},{"providerId":"apiExtra","type":"api_key"},{"providerId":"apiNull","type":"api_key"},{"providerId":"apiNum","type":"api_key"},{"providerId":"apiEnv","type":"api_key"},{"providerId":"apiEnvStr","type":"api_key"},{"providerId":"apiNoKey","type":"api_key"},{"providerId":"str"},{"providerId":"arr"},{"providerId":"f"},{"providerId":"zero"}]"#;
        assert_eq!(text(&storage.list(none()).await.unwrap()), listed);

        let storage = Arc::new(storage);
        let runtime = RuntimeCredentials::new(storage.clone());
        runtime.set_runtime_api_key("unknown", "over");
        assert_eq!(
            text(&runtime.list(none()).await.unwrap()),
            listed.replacen(r#""type":"foo""#, r#""type":"api_key""#, 1)
        );
        assert_eq!(
            text(&runtime.read("untyped", none()).await.unwrap()),
            r#"{"x":1}"#
        );

        let with_null = AuthStorage::in_memory(Some(
            json!({ "a": { "type": "api_key", "key": "k" }, "n": null })
                .as_object()
                .unwrap()
                .clone()
                .into(),
        ));
        assert_eq!(
            with_null.list(none()).await.unwrap_err().to_string(),
            "Cannot read properties of null (reading 'type')"
        );

        let seen = Arc::new(Mutex::new(None));
        let seen_by_fn = seen.clone();
        let result = storage
            .modify(
                "unknown",
                Box::new(move |current| {
                    *seen_by_fn.lock() = current;
                    async { Ok(None) }.boxed()
                }),
                none(),
            )
            .await
            .unwrap();
        assert_eq!(text(&*seen.lock()), r#"{"type":"foo","x":1}"#);
        assert_eq!(text(&result), r#"{"type":"foo","x":1}"#);

        let seen_by_fn = seen.clone();
        let result = storage
            .modify(
                "oauthMissing",
                Box::new(move |current| {
                    *seen_by_fn.lock() = current;
                    async {
                        Ok(Some(Credential::ApiKey(ApiKeyCredential {
                            key: Some("new".into()),
                            ..ApiKeyCredential::default()
                        })))
                    }
                    .boxed()
                }),
                none(),
            )
            .await
            .unwrap();
        assert_eq!(text(&*seen.lock()), r#"{"type":"oauth","access":"a"}"#);
        assert_eq!(text(&result), r#"{"type":"api_key","key":"new"}"#);

        storage
            .modify(
                "other",
                Box::new(|_| {
                    async {
                        Ok(Some(Credential::from_json(
                            json!({ "type": "bar", "y": [1] }),
                        )))
                    }
                    .boxed()
                }),
                none(),
            )
            .await
            .unwrap();
        assert_eq!(
            text(&storage.read("other", none()).await.unwrap()),
            r#"{"type":"bar","y":[1]}"#
        );
    }

    #[tokio::test]
    async fn resolves_auth_from_entries_that_are_no_valid_credential_as_typescript_does() {
        let storage = erased_storage();
        let auth = ProviderAuth {
            api_key: Some(ApiKeyAuth {
                name: "k".into(),
                login: None,
                check: None,
                resolve: Arc::new(|input| {
                    async move {
                        let stored = input.credential.is_some();
                        let api_key = input
                            .credential
                            .and_then(|credential| credential.key)
                            .unwrap_or_else(|| "ambient".into());
                        Ok(Some(AuthResult {
                            auth: pi_ai::auth::types::ModelAuth {
                                api_key: Some(api_key),
                                ..Default::default()
                            },
                            env: None,
                            source: Some(if stored { "stored" } else { "ambient" }.into()),
                        }))
                    }
                    .boxed()
                }),
            }),
            oauth: None,
        };
        let ambient = r#"{"auth":{"apiKey":"ambient"},"source":"ambient"}"#;
        let expected = [
            ("unknown", "undefined"),
            ("untyped", "undefined"),
            ("f", ambient),
            ("zero", ambient),
            ("str", "undefined"),
            (
                "apiExtra",
                r#"{"auth":{"apiKey":"env-key"},"source":"stored"}"#,
            ),
            ("missing", ambient),
        ];
        let context = default_provider_auth_context();
        for (provider_id, expected) in expected {
            let resolved = resolve_provider_auth(
                AuthProvider {
                    id: provider_id,
                    auth: &auth,
                },
                &storage,
                &context,
                None,
            )
            .await
            .unwrap();
            let resolved = match resolved {
                Some(result) => text(&result),
                None => "undefined".to_owned(),
            };
            assert_eq!(resolved, expected, "{provider_id}");
        }
    }

    /// How many arrays and objects `value` nests inside one another, found without recursion.
    fn depth_of(value: &Value) -> usize {
        let mut deepest = 0;
        let mut stack = vec![(value, 1)];
        while let Some((value, level)) = stack.pop() {
            let children: Vec<&Value> = match value {
                Value::Array(items) => items.iter().collect(),
                Value::Object(members) => members.values().collect(),
                _ => continue,
            };
            deepest = deepest.max(level);
            stack.extend(children.into_iter().map(|child| (child, level + 1)));
        }
        deepest
    }

    #[test]
    fn reads_auth_json_nested_1_000_and_100_000_levels_deep_as_upstream() {
        let dir = tempfile::tempdir().unwrap();
        for depth in [1_000, 100_000] {
            let deep = format!("{}{}", "[".repeat(depth), "]".repeat(depth));
            let path = dir.path().join(format!("auth-{depth}.json"));
            std::fs::write(
                &path,
                format!(
                    r#"{{"anthropic":{{"type":"api_key","key":"sk","deep":{deep}}},"other":{deep},"broken":{{"type":"oauth","deep":{deep}}}}}"#
                ),
            )
            .unwrap();
            let malformed = dir.path().join(format!("malformed-{depth}.json"));
            std::fs::write(&malformed, format!(r#"{{"anthropic":{deep},"#)).unwrap();
            let path = path.to_str().unwrap();
            let malformed = malformed.to_str().unwrap();
            for (provider_id, auth_path) in [
                ("anthropic", path),
                ("other", path),
                ("broken", path),
                ("missing", path),
                ("anthropic", malformed),
            ] {
                let actual = match read_stored_credential(provider_id, Some(auth_path)) {
                    None => Value::Null,
                    Some(credential) => {
                        let (type_, key, deep) = match credential {
                            Credential::ApiKey(mut credential) => (
                                json!("api_key"),
                                json!(credential.key),
                                credential.extra.shift_remove("deep"),
                            ),
                            Credential::OAuth(_) => unreachable!("no valid OAuth entry here"),
                            Credential::Unknown(mut value) => {
                                let type_ = value.get("type").cloned().unwrap_or(Value::Null);
                                let deep = match &mut *value {
                                    Value::Object(object) => object.shift_remove("deep"),
                                    _ => None,
                                };
                                drop(value);
                                (type_, Value::Null, deep)
                            }
                        };
                        let deep = deep.unwrap_or(Value::Null);
                        let report = json!({ "type": type_, "key": key, "depth": depth_of(&deep) });
                        pi_js::drop_deep(deep);
                        report
                    }
                };
                let expected = pi_oracle::Oracle::shared()
                    .call(
                        "./adapters/json-depth.mjs",
                        "readStoredCredential",
                        &[json!(provider_id), json!(auth_path)],
                    )
                    .unwrap();
                assert_eq!(actual, expected, "{depth} {provider_id} {auth_path}");
            }
        }
    }

    /// `credential.type` as JSON, `null` for `undefined`.
    fn type_json(type_: CredentialType) -> Value {
        match type_ {
            CredentialType::ApiKey => json!("api_key"),
            CredentialType::OAuth => json!("oauth"),
            CredentialType::Other(value) => value.unwrap_or(Value::Null),
        }
    }

    /// `credentialReport` of oracle/adapters/json-depth.mjs: `{type, key, depth of its deep member}`.
    fn credential_report(credential: Option<Credential>) -> Value {
        let Some(credential) = credential else {
            return Value::Null;
        };
        let type_ = type_json(credential.type_());
        let (key, depth) = match &credential {
            Credential::ApiKey(credential) => (
                json!(credential.key),
                credential
                    .extra
                    .get("deep")
                    .map_or(0, pi_js::depth::depth_of),
            ),
            Credential::OAuth(credential) => (
                Value::Null,
                credential
                    .extra
                    .get("deep")
                    .map_or(0, pi_js::depth::depth_of),
            ),
            Credential::Unknown(value) => (
                value
                    .get("key")
                    .map_or(Value::Null, pi_js::depth::clone_value),
                value.get("deep").map_or(0, pi_js::depth::depth_of),
            ),
        };
        json!({ "type": type_, "key": key, "depth": depth })
    }

    /// What `authStorage` of oracle/adapters/json-depth.mjs reports for `steps`, from the Rust `AuthStorage`.
    async fn auth_storage_report(auth_path: &str, steps: &[Value]) -> Value {
        let storage = AuthStorage::create(Some(auth_path)).unwrap();
        let mut reports = Vec::new();
        for step in steps {
            let provider = step[1].as_str().unwrap_or_default();
            let options = AuthOperationOptions::default;
            let result: Result<Value, AuthError> = match step[0].as_str().unwrap() {
                "read" => storage
                    .read(provider, options())
                    .await
                    .map(credential_report),
                "list" => storage.list(options()).await.map(|infos| {
                    infos
                        .into_iter()
                        .map(|info| json!([info.provider_id, type_json(info.type_)]))
                        .collect()
                }),
                "modify" => {
                    let key = step[2].as_str().unwrap().to_owned();
                    storage
                        .modify(
                            provider,
                            Box::new(move |current| {
                                Box::pin(async move {
                                    Ok(Some(match current {
                                        Some(Credential::ApiKey(credential)) => {
                                            Credential::ApiKey(ApiKeyCredential {
                                                key: Some(key),
                                                ..credential
                                            })
                                        }
                                        Some(_) => {
                                            unreachable!("only api_key entries are modified")
                                        }
                                        None => Credential::ApiKey(ApiKeyCredential {
                                            key: Some(key),
                                            ..ApiKeyCredential::default()
                                        }),
                                    }))
                                })
                            }),
                            options(),
                        )
                        .await
                        .map(credential_report)
                }
                "delete" => storage
                    .delete(provider, options())
                    .await
                    .map(|()| Value::Null),
                "file" => Ok(json!(std::fs::read_to_string(auth_path).unwrap())),
                other => unreachable!("{other}"),
            };
            reports.push(match result {
                Ok(report) => json!({ "ok": report }),
                Err(error) => {
                    let name = if error.downcast_ref::<pi_js::StackOverflow>().is_some() {
                        "RangeError"
                    } else {
                        "Error"
                    };
                    json!({ "error": { "name": name, "message": error.to_string() } })
                }
            });
        }
        Value::Array(reports)
    }

    /// `AuthStorage` reading and writing auth.json files whose entries nest 100,000 levels deep, on a thread with a
    /// 2 MiB stack: reads and lists keep the entries as upstream does, and a write fails with the `RangeError`
    /// upstream's `JSON.stringify` throws, leaving the file as it was, until the deep entry is deleted.
    #[test]
    fn reads_and_writes_auth_json_nested_100_000_levels_deep_as_upstream() {
        let dir = tempfile::tempdir().unwrap();
        let deep = format!("{}{}", "[".repeat(100_000), "]".repeat(100_000));
        let cases = [
            (
                format!(
                    r#"{{"anthropic":{{"type":"api_key","key":"sk","deep":{deep}}},"openai":{{"type":"api_key","key":"o"}}}}"#
                ),
                json!([
                    ["read", "anthropic"],
                    ["list"],
                    ["modify", "openai", "o2"],
                    ["modify", "anthropic", "sk2"],
                    ["modify", "new", "n"],
                    ["read", "openai"],
                    ["delete", "anthropic"],
                    ["file"],
                    ["read", "anthropic"],
                    ["modify", "openai", "o3"],
                    ["file"],
                ]),
            ),
            (
                format!(
                    r#"{{"broken":{{"type":"oauth","deep":{deep}}},"other":{{"type":"x","deep":{deep}}}}}"#
                ),
                json!([
                    ["read", "broken"],
                    ["read", "other"],
                    ["list"],
                    ["delete", "broken"],
                    ["file"]
                ]),
            ),
        ];
        for (index, (content, steps)) in cases.into_iter().enumerate() {
            let steps = steps.as_array().unwrap().clone();
            let rust_path = dir.path().join(format!("rust-{index}.json"));
            let upstream_path = dir.path().join(format!("upstream-{index}.json"));
            std::fs::write(&rust_path, &content).unwrap();
            std::fs::write(&upstream_path, &content).unwrap();
            let expected = pi_oracle::Oracle::shared()
                .call(
                    "./adapters/json-depth.mjs",
                    "authStorage",
                    &[
                        json!(upstream_path.to_str().unwrap()),
                        Value::Array(steps.clone()),
                    ],
                )
                .unwrap();
            let rust_path = rust_path.to_str().unwrap().to_owned();
            let actual = std::thread::Builder::new()
                .stack_size(2 * 1024 * 1024)
                .spawn(move || {
                    tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .unwrap()
                        .block_on(auth_storage_report(&rust_path, &steps))
                })
                .unwrap()
                .join()
                .unwrap();
            assert_eq!(actual, expected, "case {index}");
        }
    }

    /// Node runs a synchronous `withLock` without yielding, so two of one process never race for the lock. 16 threads
    /// that each count up 20 times in a missing auth.json under the synchronous lock lose no count and get no ELOCKED.
    #[test]
    fn threads_taking_the_sync_auth_lock_at_once_wait_for_each_other() {
        let dir = tempfile::tempdir().unwrap();
        let auth_path = dir.path().join("agent/auth.json");
        let backend = FileAuthStorageBackend::new(Some(auth_path.to_str().unwrap())).unwrap();
        let barrier = std::sync::Barrier::new(16);
        std::thread::scope(|scope| {
            for _ in 0..16 {
                scope.spawn(|| {
                    barrier.wait();
                    for _ in 0..20 {
                        backend
                            .with_lock(|current| {
                                let current: Value =
                                    serde_json::from_str(&current.unwrap()).unwrap();
                                let count = current["count"].as_u64().unwrap_or(0);
                                Ok(LockResult {
                                    result: (),
                                    next: Some(json!({ "count": count + 1 }).to_string()),
                                })
                            })
                            .unwrap();
                    }
                });
            }
        });
        let content: Value =
            serde_json::from_str(&std::fs::read_to_string(&auth_path).unwrap()).unwrap();
        assert_eq!(content, json!({ "count": 320 }));
        assert!(!dir.path().join("agent/auth.json.lock").exists());
    }
}
