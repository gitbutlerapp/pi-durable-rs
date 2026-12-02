//! Port of packages/coding-agent/src/core/models-store.ts at upstream 0b251093e.
//!
//! Deviations:
//! - The file's contents are a JSON object of raw entries, as upstream's are, so an entry this version cannot read
//!   (a model of a type it does not know) is written back unchanged when another provider's entry changes. `read`
//!   turns an entry into a `ModelsStoreEntry`, which drops models of unknown types as pi-ai's store does; an entry
//!   that is no valid `ModelsStoreEntry` fails the read with a store error.
//! - Content that is valid JSON but no object is an error (`Invalid models-store.json: expected an object`).
//! - A rejection is a `ModelsStoreError`: `Aborted` with the signal's reason, or `Store` with the error of the
//!   locked file backend.
//! - The coalesced reload runs on its own tokio task, so it settles even when every reader stops waiting, as a
//!   JavaScript promise does. Using the file store needs a tokio runtime.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};

use async_trait::async_trait;
use futures::FutureExt;
use futures::future::{BoxFuture, Shared};
use parking_lot::Mutex;
use pi_ai::auth::types::{AbortedError, AuthError, AuthOperationOptions, auth_error};
use pi_ai::models_store::{
    ModelsStore, ModelsStoreEntry, ModelsStoreError, ModelsStoreOperationOptions,
};
use pi_js::abort::{AbortController, AbortSignal};
use serde_json::Value;

use crate::config::get_agent_dir;
use crate::core::auth_storage::{
    AuthStorageBackend, AuthStorageBackendExt, FileAuthStorageBackend, LockResult,
};
use crate::utils::abort::race_with_abort_signal;
use crate::utils::paths::{
    FileUrlToPathError, PathInputOptions, get_file_revision, native, normalize_path,
};
use crate::utils::text::strip_bom;

type StoredModels = serde_json::Map<String, Value>;

/// An error several readers of one coalesced reload receive.
#[derive(Clone, Debug)]
struct SharedStoreError(Arc<AuthError>);

impl std::fmt::Display for SharedStoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.0, f)
    }
}

impl std::error::Error for SharedStoreError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.0.source()
    }
}

type ReloadPromise = Shared<BoxFuture<'static, Result<Arc<StoredModels>, SharedStoreError>>>;

struct ModelsFileReload {
    id: u64,
    controller: AbortController,
    promise: ReloadPromise,
    readers: usize,
}

#[derive(Default)]
struct ModelsFileReadState {
    data: Arc<StoredModels>,
    revision: Option<String>,
    reload: Option<ModelsFileReload>,
}

static NEXT_RELOAD_ID: AtomicU64 = AtomicU64::new(0);

/// The read state of one models file path, shared by every store of that path.
type SharedModelsFileReadState = (String, Arc<Mutex<ModelsFileReadState>>);

// Optimize the common path without retaining an unbounded set of custom paths.
static SHARED_MODELS_FILE_READ_STATE: LazyLock<Mutex<Option<SharedModelsFileReadState>>> =
    LazyLock::new(|| Mutex::new(None));

fn signal_of(options: Option<&ModelsStoreOperationOptions>) -> Option<&AbortSignal> {
    options.and_then(|options| options.signal.as_ref())
}

fn throw_if_aborted(options: Option<&ModelsStoreOperationOptions>) -> Result<(), ModelsStoreError> {
    if let Some(signal) = signal_of(options) {
        signal.throw_if_aborted()?;
    }
    Ok(())
}

/// A rejection of the file backend as a store error: an aborted signal stays an abort.
fn store_error(error: AuthError) -> ModelsStoreError {
    match error.downcast::<AbortedError>() {
        Ok(aborted) => ModelsStoreError::Aborted(aborted.0),
        Err(error) => ModelsStoreError::Store(error),
    }
}

/// `structuredClone(entry)` of a stored entry, read as a `ModelsStoreEntry`.
fn read_entry(entry: Option<&Value>) -> Result<Option<ModelsStoreEntry>, ModelsStoreError> {
    match entry {
        None | Some(Value::Null | Value::Bool(false)) => Ok(None),
        Some(entry) => serde_json::from_value(entry.clone())
            .map(Some)
            .map_err(|error| ModelsStoreError::Store(Box::new(error))),
    }
}

#[derive(Debug, Default)]
pub struct InMemoryCodingAgentModelsStore {
    entries: Mutex<HashMap<String, ModelsStoreEntry>>,
}

impl InMemoryCodingAgentModelsStore {
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl ModelsStore for InMemoryCodingAgentModelsStore {
    async fn read(
        &self,
        provider_id: &str,
        options: Option<&ModelsStoreOperationOptions>,
    ) -> Result<Option<ModelsStoreEntry>, ModelsStoreError> {
        throw_if_aborted(options)?;
        Ok(self.entries.lock().get(provider_id).cloned())
    }

    async fn write(
        &self,
        provider_id: &str,
        entry: &ModelsStoreEntry,
        options: Option<&ModelsStoreOperationOptions>,
    ) -> Result<(), ModelsStoreError> {
        throw_if_aborted(options)?;
        self.entries
            .lock()
            .insert(provider_id.to_owned(), entry.clone());
        Ok(())
    }

    async fn delete(
        &self,
        provider_id: &str,
        options: Option<&ModelsStoreOperationOptions>,
    ) -> Result<(), ModelsStoreError> {
        throw_if_aborted(options)?;
        self.entries.lock().remove(provider_id);
        Ok(())
    }
}

/// The `finally` of `readLatest`: the reader leaves, and the last one aborts a reload nobody waits for.
struct ReloadReader {
    read_state: Arc<Mutex<ModelsFileReadState>>,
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

/// Locked JSON-backed storage for dynamically refreshed provider catalogs.
pub struct FileModelsStore {
    storage: Arc<dyn AuthStorageBackend>,
    path: String,
    read_state: Arc<Mutex<ModelsFileReadState>>,
}

impl FileModelsStore {
    /// `path` defaults to `join(getAgentDir(), "models-store.json")`.
    pub fn new(path: Option<&str>) -> Result<Self, FileUrlToPathError> {
        let path = match path {
            Some(path) => path.to_owned(),
            None => native::join(&[&get_agent_dir()?, "models-store.json"]),
        };
        let path = normalize_path(&path, &PathInputOptions::default())?;
        let storage: Arc<dyn AuthStorageBackend> =
            Arc::new(FileAuthStorageBackend::new(Some(&path))?);
        let mut shared = SHARED_MODELS_FILE_READ_STATE.lock();
        let read_state = match &*shared {
            Some((shared_path, read_state)) if *shared_path == path => read_state.clone(),
            _ => Arc::default(),
        };
        if shared.is_none() {
            *shared = Some((path.clone(), read_state.clone()));
        }
        Ok(Self {
            storage,
            path,
            read_state,
        })
    }

    fn parse(content: Option<&str>) -> Result<StoredModels, AuthError> {
        let Some(content) = content.filter(|content| !content.is_empty()) else {
            return Ok(StoredModels::new());
        };
        match pi_js::json_parse(strip_bom(content)) {
            Ok(Value::Object(data)) => Ok(data),
            Ok(_) => Err(auth_error("Invalid models-store.json: expected an object")),
            Err(error) => Err(Box::new(error)),
        }
    }

    fn update_read_state(
        read_state: &Mutex<ModelsFileReadState>,
        data: Arc<StoredModels>,
        revision: Option<String>,
    ) {
        let mut read_state = read_state.lock();
        read_state.data = data;
        read_state.revision = revision;
    }

    fn reload_from_storage(
        &self,
        options: AuthOperationOptions,
    ) -> BoxFuture<'static, Result<Arc<StoredModels>, AuthError>> {
        let read_state = self.read_state.clone();
        let path = self.path.clone();
        self.storage.with_lock_async(
            move |content| async move {
                let data = Arc::new(Self::parse(content.as_deref())?);
                Self::update_read_state(&read_state, data.clone(), get_file_revision(&path));
                Ok(LockResult {
                    result: data,
                    next: None,
                })
            },
            options,
        )
    }

    async fn read_latest(
        &self,
        options: Option<&ModelsStoreOperationOptions>,
    ) -> Result<Arc<StoredModels>, ModelsStoreError> {
        throw_if_aborted(options)?;
        let revision = get_file_revision(&self.path);
        let (promise, reader) = {
            let mut read_state = self.read_state.lock();
            if revision.is_some() && revision == read_state.revision {
                return Ok(read_state.data.clone());
            }
            if read_state.reload.is_none() {
                let controller = AbortController::new();
                let id = NEXT_RELOAD_ID.fetch_add(1, Ordering::Relaxed);
                let reload = self.reload_from_storage(AuthOperationOptions {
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
                    result.map_err(|error| SharedStoreError(Arc::new(error)))
                });
                let promise: ReloadPromise = async move {
                    task.await.unwrap_or_else(|error| {
                        Err(SharedStoreError(Arc::new(auth_error(format!(
                            "Models store reload failed: {error}"
                        )))))
                    })
                }
                .boxed()
                .shared();
                read_state.reload = Some(ModelsFileReload {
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

        let promise = async move {
            promise.await.map_err(|error| {
                // The reload's own abort reaches readers as an abort.
                match error.0.downcast_ref::<AbortedError>() {
                    Some(aborted) => ModelsStoreError::Aborted(aborted.0.clone()),
                    None => ModelsStoreError::Store(Box::new(error)),
                }
            })
        };
        let result = race_with_abort_signal(promise, signal_of(options)).await;
        drop(reader);
        result
    }

    fn mutate(
        &self,
        options: Option<&ModelsStoreOperationOptions>,
        change: impl FnOnce(&mut StoredModels) + Send + 'static,
    ) -> BoxFuture<'static, Result<(), ModelsStoreError>> {
        let latest: Arc<Mutex<Option<StoredModels>>> = Arc::default();
        let latest_slot = latest.clone();
        let operation = self.storage.with_lock_async(
            move |content| async move {
                let mut current = Self::parse(content.as_deref())?;
                change(&mut current);
                let next = pi_js::stringify_pretty(&Value::Object(current.clone()), 2);
                *latest_slot.lock() = Some(current);
                Ok(LockResult {
                    result: (),
                    next: Some(next),
                })
            },
            AuthOperationOptions {
                signal: signal_of(options).cloned(),
            },
        );
        let read_state = self.read_state.clone();
        async move {
            operation.await.map_err(store_error)?;
            if let Some(latest) = latest.lock().take() {
                Self::update_read_state(&read_state, Arc::new(latest), None);
            }
            Ok(())
        }
        .boxed()
    }
}

#[async_trait]
impl ModelsStore for FileModelsStore {
    async fn read(
        &self,
        provider_id: &str,
        options: Option<&ModelsStoreOperationOptions>,
    ) -> Result<Option<ModelsStoreEntry>, ModelsStoreError> {
        let data = self.read_latest(options).await?;
        throw_if_aborted(options)?;
        read_entry(data.get(provider_id))
    }

    async fn write(
        &self,
        provider_id: &str,
        entry: &ModelsStoreEntry,
        options: Option<&ModelsStoreOperationOptions>,
    ) -> Result<(), ModelsStoreError> {
        let entry = serde_json::to_value(entry)
            .map_err(|error| ModelsStoreError::Store(Box::new(error)))?;
        let provider_id = provider_id.to_owned();
        self.mutate(options, move |current| {
            current.insert(provider_id, entry);
        })
        .await
    }

    async fn delete(
        &self,
        provider_id: &str,
        options: Option<&ModelsStoreOperationOptions>,
    ) -> Result<(), ModelsStoreError> {
        let provider_id = provider_id.to_owned();
        self.mutate(options, move |current| {
            current.shift_remove(&provider_id);
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pi_ai::types::AnyModel;
    use serde_json::json;

    fn entry(etag: &str) -> ModelsStoreEntry {
        ModelsStoreEntry {
            models: vec![
                serde_json::from_value::<AnyModel>(json!({
                    "id": "m", "name": "M", "api": "openai-completions", "provider": "p",
                    "baseUrl": "https://example.com", "input": ["text"],
                    "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0 },
                    "reasoning": false, "contextWindow": 1, "maxTokens": 1
                }))
                .unwrap(),
            ],
            etag: Some(etag.to_owned()),
            ..ModelsStoreEntry::default()
        }
    }

    #[tokio::test]
    async fn in_memory_store_keeps_copies() {
        let store = InMemoryCodingAgentModelsStore::new();
        store.write("p", &entry("a"), None).await.unwrap();
        assert_eq!(store.read("p", None).await.unwrap(), Some(entry("a")));
        store.delete("p", None).await.unwrap();
        assert_eq!(store.read("p", None).await.unwrap(), None);
        let controller = AbortController::new();
        controller.abort(None);
        let options = ModelsStoreOperationOptions {
            signal: Some(controller.signal().clone()),
        };
        assert!(matches!(
            store.read("p", Some(&options)).await,
            Err(ModelsStoreError::Aborted(_))
        ));
    }

    #[tokio::test]
    async fn file_store_writes_reads_and_sees_other_writers() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("models-store.json");
        let path = path.to_str().unwrap();
        let store = FileModelsStore::new(Some(path)).unwrap();
        assert_eq!(store.read("p", None).await.unwrap(), None);
        store.write("p", &entry("a"), None).await.unwrap();
        store.write("q", &entry("b"), None).await.unwrap();
        assert_eq!(store.read("p", None).await.unwrap(), Some(entry("a")));

        let text = std::fs::read_to_string(path).unwrap();
        let parsed: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(
            parsed.as_object().unwrap().keys().collect::<Vec<_>>(),
            ["p", "q"]
        );
        assert!(text.starts_with("{\n  \"p\": {\n"));

        // Another process rewrites the file: the next read sees it.
        let other = FileModelsStore::new(Some(path)).unwrap();
        other.delete("p", None).await.unwrap();
        assert_eq!(store.read("p", None).await.unwrap(), None);
        assert_eq!(store.read("q", None).await.unwrap(), Some(entry("b")));
    }
}
