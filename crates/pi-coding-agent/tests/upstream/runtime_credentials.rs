//! Port of packages/coding-agent/test/runtime-credentials.test.ts at upstream 0b251093e.
//!
//! `vi.spyOn(storage, "delete").mockRejectedValueOnce(error)` is a store that wraps the in-memory `AuthStorage` and
//! rejects its first `delete`.

mod runtimecredentials {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::Duration;

    use futures::FutureExt;
    use futures::future::BoxFuture;
    use parking_lot::Mutex;
    use serde_json::{Value, json};
    use tokio::sync::oneshot;

    use pi_ai::auth::types::{
        ApiKeyCredential, AuthError, AuthOperationOptions, Credential, CredentialInfo,
        CredentialStore, CredentialType, ModifyCredentialFn, auth_error,
    };
    use pi_coding_agent::core::auth_storage::{AuthStorage, AuthStorageData};
    use pi_coding_agent::core::runtime_credentials::RuntimeCredentials;
    use pi_js::abort::{AbortController, AbortSignal};

    fn data(value: Value) -> Option<AuthStorageData> {
        Some(value.as_object().unwrap().clone().into())
    }

    fn api_key(key: &str) -> Credential {
        Credential::ApiKey(ApiKeyCredential {
            key: Some(key.to_owned()),
            ..ApiKeyCredential::default()
        })
    }

    fn date_now() -> f64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as f64
    }

    fn none() -> AuthOperationOptions {
        AuthOperationOptions::default()
    }

    fn with_signal(signal: &AbortSignal) -> AuthOperationOptions {
        AuthOperationOptions {
            signal: Some(signal.clone()),
        }
    }

    fn modify_fn<F>(f: F) -> ModifyCredentialFn
    where
        F: std::future::Future<Output = Result<Option<Credential>, AuthError>> + Send + 'static,
    {
        Box::new(move |_| f.boxed())
    }

    #[tokio::test]
    async fn runtime_overrides_mask_stored_credentials_without_persisting() {
        let storage = Arc::new(AuthStorage::in_memory(data(
            json!({ "anthropic": { "type": "api_key", "key": "stored-key" } }),
        )));
        let credentials = RuntimeCredentials::new(storage.clone());

        credentials.set_runtime_api_key("anthropic", "runtime-key");
        assert_eq!(
            credentials.read("anthropic", none()).await.unwrap(),
            Some(api_key("runtime-key"))
        );
        assert_eq!(
            storage.read("anthropic", none()).await.unwrap(),
            Some(api_key("stored-key"))
        );

        credentials.remove_runtime_api_key("anthropic");
        assert_eq!(
            credentials.read("anthropic", none()).await.unwrap(),
            Some(api_key("stored-key"))
        );
    }

    #[tokio::test]
    async fn enumeration_merges_overrides_without_exposing_keys() {
        let storage = Arc::new(AuthStorage::in_memory(data(json!({
            "anthropic": { "type": "oauth", "access": "access", "refresh": "refresh", "expires": date_now() + 60_000.0 },
        }))));
        let credentials = RuntimeCredentials::new(storage);
        credentials.set_runtime_api_key("anthropic", "runtime-key");
        credentials.set_runtime_api_key("openai", "other-runtime-key");

        assert_eq!(
            credentials.list(none()).await.unwrap(),
            vec![
                CredentialInfo {
                    provider_id: "anthropic".into(),
                    type_: CredentialType::ApiKey
                },
                CredentialInfo {
                    provider_id: "openai".into(),
                    type_: CredentialType::ApiKey
                },
            ]
        );
    }

    /// The store of "forwards operation signals to the persistent store": records the signal of every call.
    #[derive(Default)]
    struct RecordingStore {
        received: Mutex<Vec<Option<AbortSignal>>>,
    }

    #[async_trait::async_trait]
    impl CredentialStore for RecordingStore {
        async fn read(
            &self,
            _provider_id: &str,
            options: AuthOperationOptions,
        ) -> Result<Option<Credential>, AuthError> {
            self.received.lock().push(options.signal);
            Ok(None)
        }

        async fn list(
            &self,
            options: AuthOperationOptions,
        ) -> Result<Vec<CredentialInfo>, AuthError> {
            self.received.lock().push(options.signal);
            Ok(Vec::new())
        }

        fn modify(
            &self,
            _provider_id: &str,
            _f: ModifyCredentialFn,
            options: AuthOperationOptions,
        ) -> BoxFuture<'static, Result<Option<Credential>, AuthError>> {
            self.received.lock().push(options.signal);
            async { Ok(None) }.boxed()
        }

        fn delete(
            &self,
            _provider_id: &str,
            options: AuthOperationOptions,
        ) -> BoxFuture<'static, Result<(), AuthError>> {
            self.received.lock().push(options.signal);
            async { Ok(()) }.boxed()
        }
    }

    #[tokio::test]
    async fn forwards_operation_signals_to_the_persistent_store() {
        let controller = AbortController::new();
        let storage = Arc::new(RecordingStore::default());
        let credentials = RuntimeCredentials::new(storage.clone());

        credentials
            .read("anthropic", with_signal(controller.signal()))
            .await
            .unwrap();
        credentials
            .list(with_signal(controller.signal()))
            .await
            .unwrap();
        credentials
            .modify(
                "anthropic",
                modify_fn(async { Ok(None) }),
                with_signal(controller.signal()),
            )
            .await
            .unwrap();
        credentials
            .delete("anthropic", with_signal(controller.signal()))
            .await
            .unwrap();

        let received = storage.received.lock();
        assert_eq!(received.len(), 4);
        for signal in received.iter() {
            assert!(signal.as_ref().unwrap().ptr_eq(controller.signal()));
        }
    }

    /// `vi.spyOn(storage, "delete").mockRejectedValueOnce(aborted)`.
    struct DeleteRejectsOnce {
        storage: AuthStorage,
        reject_next: AtomicBool,
        delete_calls: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl CredentialStore for DeleteRejectsOnce {
        async fn read(
            &self,
            provider_id: &str,
            options: AuthOperationOptions,
        ) -> Result<Option<Credential>, AuthError> {
            self.storage.read(provider_id, options).await
        }

        async fn list(
            &self,
            options: AuthOperationOptions,
        ) -> Result<Vec<CredentialInfo>, AuthError> {
            self.storage.list(options).await
        }

        fn modify(
            &self,
            provider_id: &str,
            f: ModifyCredentialFn,
            options: AuthOperationOptions,
        ) -> BoxFuture<'static, Result<Option<Credential>, AuthError>> {
            self.storage.modify(provider_id, f, options)
        }

        fn delete(
            &self,
            provider_id: &str,
            options: AuthOperationOptions,
        ) -> BoxFuture<'static, Result<(), AuthError>> {
            self.delete_calls.fetch_add(1, Ordering::SeqCst);
            if self.reject_next.swap(false, Ordering::SeqCst) {
                return async { Err(auth_error("cancelled")) }.boxed();
            }
            self.storage.delete(provider_id, options)
        }
    }

    #[tokio::test]
    async fn keeps_a_runtime_override_when_persistent_deletion_is_cancelled() {
        let storage = Arc::new(DeleteRejectsOnce {
            storage: AuthStorage::in_memory(data(
                json!({ "anthropic": { "type": "api_key", "key": "stored-key" } }),
            )),
            reject_next: AtomicBool::new(true),
            delete_calls: AtomicUsize::new(0),
        });
        let credentials = RuntimeCredentials::new(storage.clone());
        credentials.set_runtime_api_key("anthropic", "runtime-key");

        let controller = AbortController::new();
        let error = credentials
            .delete("anthropic", with_signal(controller.signal()))
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), "cancelled");
        assert_eq!(storage.delete_calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            credentials.read("anthropic", none()).await.unwrap(),
            Some(api_key("runtime-key"))
        );
    }

    // #11692: shutdown waits for an OAuth refresh in progress so the rotated token is not lost.
    #[tokio::test]
    async fn settled_waits_until_pending_modifications_are_written() {
        let storage = Arc::new(AuthStorage::in_memory(data(
            json!({ "anthropic": { "type": "api_key", "key": "old" } }),
        )));
        let credentials = Arc::new(RuntimeCredentials::new(storage.clone()));
        let (respond, response) = oneshot::channel::<()>();
        let modification = credentials.modify(
            "anthropic",
            modify_fn(async move {
                let _ = response.await;
                Ok(Some(api_key("rotated")))
            }),
            none(),
        );

        let settled = Arc::new(AtomicBool::new(false));
        let settling = {
            let credentials = credentials.clone();
            let settled = settled.clone();
            tokio::spawn(async move {
                credentials.settled().await;
                settled.store(true, Ordering::SeqCst);
            })
        };
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(!settled.load(Ordering::SeqCst));

        respond.send(()).unwrap();
        settling.await.unwrap();
        assert_eq!(
            storage.read("anthropic", none()).await.unwrap(),
            Some(api_key("rotated"))
        );
        modification.await.unwrap();
    }

    #[tokio::test]
    async fn settled_resolves_after_a_pending_modification_fails() {
        let credentials = RuntimeCredentials::new(Arc::new(AuthStorage::in_memory(None)));
        let failed = credentials.modify(
            "anthropic",
            modify_fn(async { Err(auth_error("invalid_grant")) }),
            none(),
        );

        credentials.settled().await;
        assert!(
            failed
                .await
                .unwrap_err()
                .to_string()
                .contains("invalid_grant")
        );
    }

    #[tokio::test]
    async fn delete_clears_both_the_override_and_persisted_credential() {
        let storage = Arc::new(AuthStorage::in_memory(data(
            json!({ "anthropic": { "type": "api_key", "key": "stored-key" } }),
        )));
        let credentials = RuntimeCredentials::new(storage);
        credentials.set_runtime_api_key("anthropic", "runtime-key");

        credentials.delete("anthropic", none()).await.unwrap();

        assert_eq!(credentials.read("anthropic", none()).await.unwrap(), None);
        assert_eq!(credentials.list(none()).await.unwrap(), Vec::new());
    }
}
