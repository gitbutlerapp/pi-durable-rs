//! Port of packages/ai/src/auth/credential-store.ts at upstream 0b251093e.
//!
//! Upstream chains promises per provider. Here each queued task runs on its own tokio task that first waits for the
//! previous task of the same provider, so a caller that stops waiting (abort, or a dropped future) leaves the task
//! running and the chain held until it settles, as upstream's `raceWithAbortSignal` does. Tasks queue when
//! `modify`/`delete` is called, not when their future is first polled. Calling them needs a tokio runtime.

use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;

use futures::FutureExt;
use futures::future::{BoxFuture, Shared};
use indexmap::IndexMap;
use parking_lot::Mutex;
use tokio::sync::oneshot;

use crate::auth::types::{
    AuthError, AuthOperationOptions, Credential, CredentialInfo, CredentialStore,
    ModifyCredentialFn, auth_error, race_with_signal, throw_if_aborted,
};
use crate::utils::abort::operation_signal;

type Chain = Shared<BoxFuture<'static, ()>>;

#[derive(Default)]
struct Inner {
    credentials: Mutex<IndexMap<String, Credential>>,
    chains: Mutex<HashMap<String, Chain>>,
}

/// Default in-memory credential store. Apps inject persistent stores.
/// Keyed by `Provider.id`, one credential per provider; see `CredentialStore`.
/// Writes are serialized per provider through a promise chain.
#[derive(Clone, Default)]
pub struct InMemoryCredentialStore {
    inner: Arc<Inner>,
}

impl InMemoryCredentialStore {
    pub fn new() -> Self {
        Self::default()
    }

    /// Serialize tasks per provider id without releasing the chain before active work settles.
    fn enqueue<T, F, Fut>(
        &self,
        provider_id: &str,
        task: F,
        options: AuthOperationOptions,
    ) -> BoxFuture<'static, Result<T, AuthError>>
    where
        T: Send + 'static,
        F: FnOnce(Arc<Inner>) -> Fut + Send + 'static,
        Fut: Future<Output = Result<T, AuthError>> + Send + 'static,
    {
        let signal = operation_signal(options.signal.as_ref());
        let (done, settled) = oneshot::channel::<()>();
        let tail: Chain = async move {
            let _ = settled.await;
        }
        .boxed()
        .shared();
        let previous = self
            .inner
            .chains
            .lock()
            .insert(provider_id.to_owned(), tail.clone());
        let inner = self.inner.clone();
        let provider_id = provider_id.to_owned();
        let task_signal = signal.clone();
        let queued = tokio::spawn(async move {
            if let Some(previous) = previous {
                previous.await;
            }
            let result = match throw_if_aborted(&task_signal) {
                Ok(()) => task(inner.clone()).await,
                Err(error) => Err(error),
            };
            drop(done);
            let mut chains = inner.chains.lock();
            if chains
                .get(&provider_id)
                .is_some_and(|chain| chain.ptr_eq(&tail))
            {
                chains.remove(&provider_id);
            }
            result
        });
        async move {
            race_with_signal(
                async move {
                    queued.await.map_err(|error| {
                        auth_error(format!("credential store task failed: {error}"))
                    })?
                },
                &signal,
            )
            .await
        }
        .boxed()
    }
}

#[async_trait::async_trait]
impl CredentialStore for InMemoryCredentialStore {
    async fn read(
        &self,
        provider_id: &str,
        options: AuthOperationOptions,
    ) -> Result<Option<Credential>, AuthError> {
        if let Some(signal) = &options.signal {
            throw_if_aborted(signal)?;
        }
        Ok(self.inner.credentials.lock().get(provider_id).cloned())
    }

    async fn list(&self, options: AuthOperationOptions) -> Result<Vec<CredentialInfo>, AuthError> {
        if let Some(signal) = &options.signal {
            throw_if_aborted(signal)?;
        }
        Ok(self
            .inner
            .credentials
            .lock()
            .iter()
            .map(|(provider_id, credential)| CredentialInfo {
                provider_id: provider_id.clone(),
                type_: credential.type_(),
            })
            .collect())
    }

    fn modify(
        &self,
        provider_id: &str,
        f: ModifyCredentialFn,
        options: AuthOperationOptions,
    ) -> BoxFuture<'static, Result<Option<Credential>, AuthError>> {
        let id = provider_id.to_owned();
        let signal = options.signal.clone();
        self.enqueue(
            provider_id,
            move |inner| async move {
                let current = inner.credentials.lock().get(&id).cloned();
                let next = f(current.clone()).await?;
                if let Some(signal) = &signal {
                    throw_if_aborted(signal)?;
                }
                if let Some(next) = &next {
                    inner.credentials.lock().insert(id, next.clone());
                }
                Ok(next.or(current))
            },
            options,
        )
    }

    fn delete(
        &self,
        provider_id: &str,
        options: AuthOperationOptions,
    ) -> BoxFuture<'static, Result<(), AuthError>> {
        let id = provider_id.to_owned();
        self.enqueue(
            provider_id,
            move |inner| async move {
                inner.credentials.lock().shift_remove(&id);
                Ok(())
            },
            options,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::types::{ApiKeyCredential, CredentialType};
    use pi_js::abort::AbortController;

    fn key(value: &str) -> Credential {
        Credential::ApiKey(ApiKeyCredential {
            key: Some(value.into()),
            ..ApiKeyCredential::default()
        })
    }

    #[tokio::test]
    async fn serializes_writes_per_provider_and_lists_metadata() {
        let store = InMemoryCredentialStore::new();
        let (release, held) = oneshot::channel::<()>();
        let first = store.modify(
            "p",
            Box::new(move |_| {
                async move {
                    let _ = held.await;
                    Ok(Some(key("first")))
                }
                .boxed()
            }),
            AuthOperationOptions::default(),
        );
        let second = store.modify(
            "p",
            Box::new(|current| {
                async move {
                    assert_eq!(current, Some(key("first")));
                    Ok(None)
                }
                .boxed()
            }),
            AuthOperationOptions::default(),
        );
        release.send(()).unwrap();
        assert_eq!(first.await.unwrap(), Some(key("first")));
        assert_eq!(second.await.unwrap(), Some(key("first")));
        let listed = store.list(AuthOperationOptions::default()).await.unwrap();
        assert_eq!(
            listed,
            vec![CredentialInfo {
                provider_id: "p".into(),
                type_: CredentialType::ApiKey
            }]
        );
        store
            .delete("p", AuthOperationOptions::default())
            .await
            .unwrap();
        assert_eq!(
            store
                .read("p", AuthOperationOptions::default())
                .await
                .unwrap(),
            None
        );
        assert!(store.inner.chains.lock().is_empty());
    }

    #[tokio::test]
    async fn an_aborted_wait_rejects_without_writing() {
        let store = InMemoryCredentialStore::new();
        let controller = AbortController::new();
        controller.abort(None);
        let result = store
            .modify(
                "p",
                Box::new(|_| async { Ok(Some(key("never"))) }.boxed()),
                AuthOperationOptions {
                    signal: Some(controller.signal().clone()),
                },
            )
            .await;
        assert_eq!(
            result.unwrap_err().to_string(),
            "This operation was aborted"
        );
        tokio::task::yield_now().await;
        assert_eq!(
            store
                .read("p", AuthOperationOptions::default())
                .await
                .unwrap(),
            None
        );
    }
}
