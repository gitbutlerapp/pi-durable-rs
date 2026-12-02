//! Port of packages/coding-agent/src/core/runtime-credentials.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - The persistent store is an `Arc<dyn CredentialStore>`, and the overrides and pending modifications are shared
//!   with the futures `modify` and `delete` return, which outlive the call.
//! - `modify` runs the store's modification on its own tokio task, so it settles even when the caller drops the
//!   returned future, as a JavaScript promise does. Calling it needs a tokio runtime.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use futures::FutureExt;
use futures::future::{BoxFuture, Shared};
use indexmap::IndexMap;
use parking_lot::Mutex;
use tokio::sync::oneshot;

use pi_ai::auth::types::{
    ApiKeyCredential, AuthError, AuthOperationOptions, Credential, CredentialInfo, CredentialStore,
    CredentialType, ModifyCredentialFn, auth_error, throw_if_aborted,
};

type PendingModification = Shared<BoxFuture<'static, ()>>;

/// Async credential store overlay for non-persistent runtime API keys.
pub struct RuntimeCredentials {
    store: Arc<dyn CredentialStore>,
    overrides: Arc<Mutex<IndexMap<String, String>>>,
    /// Modifications not yet written or failed, for example an OAuth refresh.
    pending_modifications: Arc<Mutex<HashMap<u64, PendingModification>>>,
    next_modification_id: AtomicU64,
}

impl RuntimeCredentials {
    pub fn new(store: Arc<dyn CredentialStore>) -> Self {
        Self {
            store,
            overrides: Arc::default(),
            pending_modifications: Arc::default(),
            next_modification_id: AtomicU64::new(0),
        }
    }

    pub fn set_runtime_api_key(&self, provider_id: &str, api_key: &str) {
        self.overrides
            .lock()
            .insert(provider_id.to_owned(), api_key.to_owned());
    }

    pub fn remove_runtime_api_key(&self, provider_id: &str) {
        self.overrides.lock().shift_remove(provider_id);
    }

    pub fn has_runtime_api_key(&self, provider_id: &str) -> bool {
        self.overrides.lock().contains_key(provider_id)
    }

    /// Resolves when every modification started so far is written or failed. An OAuth refresh may
    /// already have spent the single-use refresh token, so exiting before its result is written would
    /// leave only the spent token in auth.json.
    pub async fn settled(&self) {
        let pending: Vec<PendingModification> = self
            .pending_modifications
            .lock()
            .values()
            .cloned()
            .collect();
        futures::future::join_all(pending).await;
    }
}

#[async_trait::async_trait]
impl CredentialStore for RuntimeCredentials {
    async fn read(
        &self,
        provider_id: &str,
        options: AuthOperationOptions,
    ) -> Result<Option<Credential>, AuthError> {
        if let Some(signal) = &options.signal {
            throw_if_aborted(signal)?;
        }
        let override_ = self
            .overrides
            .lock()
            .get(provider_id)
            .filter(|key| !key.is_empty())
            .cloned();
        match override_ {
            Some(key) => Ok(Some(Credential::ApiKey(ApiKeyCredential {
                key: Some(key),
                ..ApiKeyCredential::default()
            }))),
            None => self.store.read(provider_id, options).await,
        }
    }

    async fn list(&self, options: AuthOperationOptions) -> Result<Vec<CredentialInfo>, AuthError> {
        let signal = options.signal.clone();
        let mut entries: IndexMap<String, CredentialInfo> = self
            .store
            .list(options)
            .await?
            .into_iter()
            .map(|entry| (entry.provider_id.clone(), entry))
            .collect();
        if let Some(signal) = &signal {
            throw_if_aborted(signal)?;
        }
        for provider_id in self.overrides.lock().keys() {
            entries.insert(
                provider_id.clone(),
                CredentialInfo {
                    provider_id: provider_id.clone(),
                    type_: CredentialType::ApiKey,
                },
            );
        }
        Ok(entries.into_values().collect())
    }

    fn modify(
        &self,
        provider_id: &str,
        f: ModifyCredentialFn,
        options: AuthOperationOptions,
    ) -> BoxFuture<'static, Result<Option<Credential>, AuthError>> {
        let modification = self.store.modify(provider_id, f, options);
        let id = self.next_modification_id.fetch_add(1, Ordering::Relaxed);
        let (settled, settled_rx) = oneshot::channel::<()>();
        let pending: PendingModification = async move {
            let _ = settled_rx.await;
        }
        .boxed()
        .shared();
        self.pending_modifications.lock().insert(id, pending);
        let pending_modifications = self.pending_modifications.clone();
        let task = tokio::spawn(async move {
            let result = modification.await;
            pending_modifications.lock().remove(&id);
            drop(settled);
            result
        });
        async move {
            task.await
                .map_err(|error| auth_error(format!("credential modification failed: {error}")))?
        }
        .boxed()
    }

    fn delete(
        &self,
        provider_id: &str,
        options: AuthOperationOptions,
    ) -> BoxFuture<'static, Result<(), AuthError>> {
        if let Some(signal) = &options.signal
            && let Err(error) = throw_if_aborted(signal)
        {
            return async move { Err(error) }.boxed();
        }
        let deletion = self.store.delete(provider_id, options);
        let overrides = self.overrides.clone();
        let provider_id = provider_id.to_owned();
        async move {
            deletion.await?;
            overrides.lock().shift_remove(&provider_id);
            Ok(())
        }
        .boxed()
    }
}
