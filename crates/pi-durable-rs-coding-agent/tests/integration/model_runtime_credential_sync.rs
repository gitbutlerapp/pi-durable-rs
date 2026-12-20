//! The tests start a login, logout or refresh on a tokio task and await it later, since a Rust future does nothing
//! until polled. A promise that never resolves is `std::future::pending()`.

mod modelruntime_credential_synchronization {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::Duration;

    use futures::FutureExt;
    use futures::future::{BoxFuture, Shared};
    use parking_lot::Mutex;
    use tokio::sync::oneshot;

    use pi_durable_rs_ai::auth::types::{
        ApiKeyAuth, ApiKeyCredential, AuthCheck, AuthError, AuthInteraction, AuthOperationOptions,
        AuthResult, AuthType, Credential, CredentialInfo, CredentialStore, CredentialType,
        ModelAuth, ModifyCredentialFn, ProviderAuth,
    };
    use pi_durable_rs_ai::models::{
        Models, ModelsPublication, ModelsRefreshOptions, Provider, RefreshModelsFn,
    };
    use pi_durable_rs_ai::types::{Model, ModelInputModality};
    use pi_durable_rs_coding_agent::core::auth_storage::AuthStorage;
    use pi_durable_rs_coding_agent::core::model_runtime::{
        CreateModelRuntimeOptions, CredentialSynchronizationError,
        CredentialSynchronizationOperation, ModelRuntime,
    };
    use pi_durable_rs_js::abort::{AbortController, AbortSignal};

    /// The hang guard of each wait.
    const TEST_TIMEOUT: Duration = Duration::from_secs(120);

    type LoginFn =
        Arc<dyn Fn() -> BoxFuture<'static, Result<ApiKeyCredential, AuthError>> + Send + Sync>;

    fn model(provider: &str) -> Model {
        Model {
            id: "dynamic".into(),
            name: "Dynamic".into(),
            api: "openai-completions".into(),
            provider: provider.into(),
            base_url: "https://example.test/v1".into(),
            reasoning: false,
            input: vec![ModelInputModality::Text],
            context_window: 1000.0,
            max_tokens: 100.0,
            ..Model::default()
        }
    }

    fn api_key(key: &str) -> ApiKeyCredential {
        ApiKeyCredential {
            key: Some(key.to_owned()),
            ..ApiKeyCredential::default()
        }
    }

    #[derive(Default)]
    struct ProviderOptions {
        login: Option<LoginFn>,
        refresh_models: Option<RefreshModelsFn>,
    }

    fn provider(id: &str, options: ProviderOptions) -> Provider {
        let provider_model = model(id);
        let key = format!("{id}-key");
        let login = options.login;
        Provider {
            id: id.into(),
            name: id.into(),
            auth: ProviderAuth {
                api_key: Some(ApiKeyAuth {
                    name: "API key".into(),
                    login: Some(Arc::new(move |_| match &login {
                        Some(login) => login(),
                        None => {
                            let key = key.clone();
                            async move { Ok(api_key(&key)) }.boxed()
                        }
                    })),
                    check: Some(Arc::new(|input| {
                        async move {
                            Ok(input.credential.map(|_| AuthCheck {
                                type_: AuthType::ApiKey,
                                source: Some("stored".into()),
                            }))
                        }
                        .boxed()
                    })),
                    resolve: Arc::new(|input| {
                        async move {
                            Ok(input.credential.map(|credential| AuthResult {
                                auth: ModelAuth {
                                    api_key: credential.key,
                                    ..ModelAuth::default()
                                },
                                source: Some("stored".into()),
                                ..AuthResult::default()
                            }))
                        }
                        .boxed()
                    }),
                }),
                oauth: None,
            },
            get_models: Arc::new(move || Ok(vec![provider_model.clone()])),
            refresh_models: options.refresh_models,
            // `stream` and `streamSimple` throw "unused": the default provider's streams fail too.
            ..Provider::default()
        }
    }

    async fn runtime_with_provider(
        registered: Provider,
        credentials: Option<Arc<AuthStorage>>,
    ) -> ModelRuntime {
        let credentials = credentials.unwrap_or_else(|| Arc::new(AuthStorage::in_memory(None)));
        let runtime = ModelRuntime::create(CreateModelRuntimeOptions {
            credentials: Some(credentials),
            models_path: Some(None),
            allow_model_network: Some(false),
            ..CreateModelRuntimeOptions::default()
        })
        .await
        .unwrap();
        let id = registered.id.clone();
        runtime.register_native_provider(registered).unwrap();
        runtime
            .refresh(ModelsRefreshOptions {
                allow_network: Some(false),
                providers: Some(vec![id]),
                ..ModelsRefreshOptions::default()
            })
            .await;
        runtime
    }

    async fn create_runtime(credentials: Arc<dyn CredentialStore>) -> ModelRuntime {
        ModelRuntime::create(CreateModelRuntimeOptions {
            credentials: Some(credentials),
            models_path: Some(None),
            ..CreateModelRuntimeOptions::default()
        })
        .await
        .unwrap()
    }

    fn interaction(signal: Option<AbortSignal>) -> AuthInteraction {
        AuthInteraction {
            signal,
            prompt: Arc::new(|_| async { Ok("unused".to_owned()) }.boxed()),
            notify: Arc::new(|_| {}),
            catch_redirect: None,
        }
    }

    fn none() -> AuthOperationOptions {
        AuthOperationOptions::default()
    }

    fn refresh_options(allow_network: bool, providers: &[&str]) -> ModelsRefreshOptions {
        ModelsRefreshOptions {
            allow_network: Some(allow_network),
            providers: Some(providers.iter().map(|id| (*id).to_owned()).collect()),
            ..ModelsRefreshOptions::default()
        }
    }

    fn spawn_login(
        runtime: &ModelRuntime,
        provider_id: &str,
        signal: Option<AbortSignal>,
    ) -> tokio::task::JoinHandle<Result<Credential, AuthError>> {
        let runtime = runtime.clone();
        let provider_id = provider_id.to_owned();
        tokio::spawn(async move {
            runtime
                .login(&provider_id, AuthType::ApiKey, interaction(signal), None)
                .await
        })
    }

    /// The `resolve` of a promise, callable once from any clone.
    type Resolve = Arc<Mutex<Option<oneshot::Sender<()>>>>;
    type Promise = Shared<BoxFuture<'static, ()>>;

    /// `new Promise<void>((resolve) => { mark = resolve; })`: a sender that resolves a shared promise once.
    fn deferred() -> (Resolve, Promise) {
        let (sender, receiver) = oneshot::channel::<()>();
        let promise = async move {
            let _ = receiver.await;
        }
        .boxed()
        .shared();
        (Arc::new(Mutex::new(Some(sender))), promise)
    }

    fn resolve(sender: &Resolve) {
        if let Some(sender) = sender.lock().take() {
            let _ = sender.send(());
        }
    }

    /// `new Promise((resolve) => setTimeout(resolve, 0))`.
    async fn next_macrotask() {
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
    }

    /// `rejects.toMatchObject({ name: "CredentialSynchronizationError", ... })`.
    fn assert_synchronization_error(
        error: &AuthError,
        provider_id: Option<&str>,
        operation: Option<CredentialSynchronizationOperation>,
        key: &str,
    ) {
        let Some(error) = error.downcast_ref::<CredentialSynchronizationError>() else {
            panic!(
                "expected a {}, got {error}",
                CredentialSynchronizationError::NAME
            );
        };
        if let Some(provider_id) = provider_id {
            assert_eq!(error.provider_id, provider_id);
        }
        if let Some(operation) = operation {
            assert_eq!(error.operation, operation);
        }
        assert_eq!(error.credential, Some(Credential::ApiKey(api_key(key))));
    }

    #[tokio::test]
    async fn publishes_locally_consistent_availability_before_login_and_logout_resolve() {
        let credentials = Arc::new(AuthStorage::in_memory(None));
        let runtime = runtime_with_provider(
            provider("dynamic", Default::default()),
            Some(credentials.clone()),
        )
        .await;

        runtime
            .login("dynamic", AuthType::ApiKey, interaction(None), None)
            .await
            .unwrap();
        assert!(runtime.has_configured_auth("dynamic"));
        assert!(
            runtime
                .get_available_snapshot()
                .iter()
                .any(|entry| entry.id == "dynamic")
        );
        assert_eq!(
            credentials.read("dynamic", none()).await.unwrap(),
            Some(Credential::ApiKey(api_key("dynamic-key")))
        );

        runtime.logout("dynamic", none()).await.unwrap();
        assert!(!runtime.has_configured_auth("dynamic"));
        assert!(
            !runtime
                .get_available_snapshot()
                .iter()
                .any(|entry| entry.provider == "dynamic")
        );
        assert_eq!(credentials.read("dynamic", none()).await.unwrap(), None);
    }

    #[tokio::test]
    async fn orders_same_provider_credential_operations_through_local_synchronization() {
        let (mark_login_started, login_started) = deferred();
        let (finish_login, blocked_login) = deferred();
        let credentials = Arc::new(AuthStorage::in_memory(None));
        let runtime = runtime_with_provider(
            provider(
                "ordered",
                ProviderOptions {
                    login: Some(Arc::new(move || {
                        let mark_login_started = mark_login_started.clone();
                        let blocked_login = blocked_login.clone();
                        async move {
                            resolve(&mark_login_started);
                            blocked_login.await;
                            Ok(api_key("ordered-key"))
                        }
                        .boxed()
                    })),
                    ..Default::default()
                },
            ),
            Some(credentials.clone()),
        )
        .await;

        let login = spawn_login(&runtime, "ordered", None);
        login_started.await;
        let logout = tokio::spawn({
            let runtime = runtime.clone();
            async move { runtime.logout("ordered", none()).await }
        });
        next_macrotask().await;
        assert_eq!(credentials.read("ordered", none()).await.unwrap(), None);

        resolve(&finish_login);
        login.await.unwrap().unwrap();
        logout.await.unwrap().unwrap();
        assert_eq!(credentials.read("ordered", none()).await.unwrap(), None);
        assert!(!runtime.has_configured_auth("ordered"));
    }

    #[tokio::test]
    async fn allows_different_providers_to_run_credential_flows_concurrently() {
        let (first_started, first) = deferred();
        let (second_started, second) = deferred();
        let (finish, blocked) = deferred();
        let runtime = create_runtime(Arc::new(AuthStorage::in_memory(None))).await;
        let blocking_login = |started: Resolve, key: &'static str| {
            let blocked = blocked.clone();
            let login: LoginFn = Arc::new(move || {
                let started = started.clone();
                let blocked = blocked.clone();
                async move {
                    resolve(&started);
                    blocked.await;
                    Ok(api_key(key))
                }
                .boxed()
            });
            login
        };
        runtime
            .register_native_provider(provider(
                "one",
                ProviderOptions {
                    login: Some(blocking_login(first_started, "one")),
                    ..Default::default()
                },
            ))
            .unwrap();
        runtime
            .register_native_provider(provider(
                "two",
                ProviderOptions {
                    login: Some(blocking_login(second_started, "two")),
                    ..Default::default()
                },
            ))
            .unwrap();
        runtime
            .refresh(refresh_options(false, &["one", "two"]))
            .await;

        let one = spawn_login(&runtime, "one", None);
        let two = spawn_login(&runtime, "two", None);
        futures::join!(first, second);
        resolve(&finish);
        one.await.unwrap().unwrap();
        two.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn does_not_wait_for_unrelated_provider_availability_during_local_synchronization() {
        let stall_unrelated = Arc::new(AtomicBool::new(false));
        let runtime = create_runtime(Arc::new(AuthStorage::in_memory(None))).await;
        runtime
            .register_native_provider(provider("target", Default::default()))
            .unwrap();
        let mut unrelated = provider("unrelated", Default::default());
        if let Some(api_key) = &mut unrelated.auth.api_key {
            let stall_unrelated = stall_unrelated.clone();
            api_key.check = Some(Arc::new(move |_| {
                let stall = stall_unrelated.load(Ordering::SeqCst);
                async move {
                    if stall {
                        std::future::pending::<()>().await;
                    }
                    Ok(None)
                }
                .boxed()
            }));
        }
        runtime.register_native_provider(unrelated).unwrap();
        runtime
            .refresh(refresh_options(false, &["target", "unrelated"]))
            .await;
        stall_unrelated.store(true, Ordering::SeqCst);

        runtime
            .login("target", AuthType::ApiKey, interaction(None), None)
            .await
            .unwrap();
        assert!(runtime.has_configured_auth("target"));
        let result = runtime.refresh(refresh_options(false, &["target"])).await;
        assert!(!result.aborted);
    }

    /// How the target provider's credential state changes while another provider's credential filters its models.
    #[derive(Clone, Copy, PartialEq)]
    enum ScopedOperation {
        Refresh,
        Cancel,
        Login,
    }

    /// The models of `restricted` in the available snapshot.
    fn visible_restricted_ids(runtime: &ModelRuntime) -> Vec<String> {
        runtime
            .get_available_snapshot()
            .into_iter()
            .filter(|model| model.provider == "restricted")
            .map(|model| model.id)
            .collect()
    }

    /// A scoped refresh or login of `target` keeps `restricted`'s credential filter in the available snapshot,
    /// during the refresh and after it.
    async fn preserves_another_credentials_model_filter(operation: ScopedOperation) {
        let credentials = Arc::new(AuthStorage::in_memory(Some(
            serde_json::json!({
                "target": { "type": "api_key", "key": "target-key" },
                "restricted": { "type": "api_key", "key": "limited" },
            })
            .as_object()
            .unwrap()
            .clone()
            .into(),
        )));
        let runtime = ModelRuntime::create(CreateModelRuntimeOptions {
            credentials: Some(credentials),
            models_path: Some(None),
            ..CreateModelRuntimeOptions::default()
        })
        .await
        .unwrap();
        // The target's refresh reads the runtime that holds it; the slot is emptied at the end to drop that cycle.
        let observed: Arc<Mutex<Option<ModelRuntime>>> =
            Arc::new(Mutex::new(Some(runtime.clone())));
        let during_refresh: Arc<Mutex<Option<Vec<String>>>> = Arc::default();
        let controller = AbortController::new();

        let restricted_model = model("restricted");
        let excluded = Model {
            id: "excluded".into(),
            ..model("restricted")
        };
        runtime
            .register_native_provider(Provider {
                get_models: Arc::new(move || Ok(vec![restricted_model.clone(), excluded.clone()])),
                filter_models: Some(Arc::new(|models, credential| match credential {
                    Some(Credential::ApiKey(ApiKeyCredential { key: Some(key), .. }))
                        if key == "limited" =>
                    {
                        models[..1].to_vec()
                    }
                    _ => models.to_vec(),
                })),
                ..provider("restricted", Default::default())
            })
            .unwrap();
        runtime
            .register_native_provider(provider(
                "target",
                ProviderOptions {
                    refresh_models: Some({
                        let observed = observed.clone();
                        let during_refresh = during_refresh.clone();
                        let controller = controller.clone();
                        Arc::new(move |context| {
                            if context.allow_network {
                                if let Some(runtime) = observed.lock().as_ref() {
                                    *during_refresh.lock() = Some(visible_restricted_ids(runtime));
                                }
                                if operation == ScopedOperation::Cancel {
                                    controller.abort(None);
                                }
                            }
                            async { Ok(()) }.boxed()
                        })
                    }),
                    ..Default::default()
                },
            ))
            .unwrap();
        runtime
            .refresh(ModelsRefreshOptions {
                allow_network: Some(false),
                ..ModelsRefreshOptions::default()
            })
            .await;
        assert_eq!(visible_restricted_ids(&runtime), ["dynamic"]);

        match operation {
            ScopedOperation::Login => {
                runtime
                    .login("target", AuthType::ApiKey, interaction(None), None)
                    .await
                    .unwrap();
            }
            ScopedOperation::Refresh | ScopedOperation::Cancel => {
                let result = runtime
                    .refresh(ModelsRefreshOptions {
                        signal: Some(controller.signal().clone()),
                        ..refresh_options(true, &["target"])
                    })
                    .await;
                assert_eq!(result.aborted, operation == ScopedOperation::Cancel);
                assert_eq!(
                    during_refresh.lock().clone(),
                    Some(vec!["dynamic".to_owned()])
                );
            }
        }
        assert_eq!(visible_restricted_ids(&runtime), ["dynamic"]);
        observed.lock().take();
    }

    #[tokio::test]
    async fn preserves_another_credentials_model_filter_during_refresh() {
        preserves_another_credentials_model_filter(ScopedOperation::Refresh).await;
    }

    #[tokio::test]
    async fn preserves_another_credentials_model_filter_during_cancel() {
        preserves_another_credentials_model_filter(ScopedOperation::Cancel).await;
    }

    #[tokio::test]
    async fn preserves_another_credentials_model_filter_during_login() {
        preserves_another_credentials_model_filter(ScopedOperation::Login).await;
    }

    #[tokio::test]
    async fn reports_cancellation_that_occurs_during_provider_scoped_availability() {
        let block_availability = Arc::new(AtomicBool::new(false));
        let (mark_started, started) = deferred();
        let id = "cancelled-availability";
        let catalog = Arc::new(Mutex::new(vec![
            model(id),
            Model {
                id: "removed".into(),
                ..model(id)
            },
        ]));
        let mut registered = provider(
            id,
            ProviderOptions {
                refresh_models: Some({
                    let block_availability = block_availability.clone();
                    let catalog = catalog.clone();
                    Arc::new(move |context| {
                        let block = block_availability.load(Ordering::SeqCst);
                        let catalog = catalog.clone();
                        async move {
                            if !block {
                                return Ok(());
                            }
                            context
                                .publish(ModelsPublication {
                                    update: Some(Box::new(move || {
                                        *catalog.lock() = vec![
                                            Model {
                                                context_window: 2000.0,
                                                ..model(id)
                                            },
                                            Model {
                                                id: "added".into(),
                                                ..model(id)
                                            },
                                        ];
                                    })),
                                    ..ModelsPublication::default()
                                })
                                .await?;
                            Ok(())
                        }
                        .boxed()
                    })
                }),
                ..Default::default()
            },
        );
        registered.get_models = {
            let catalog = catalog.clone();
            Arc::new(move || Ok(catalog.lock().clone()))
        };
        if let Some(api_key) = &mut registered.auth.api_key {
            let block_availability = block_availability.clone();
            api_key.check = Some(Arc::new(move |input| {
                let block = block_availability.load(Ordering::SeqCst);
                let mark_started = mark_started.clone();
                async move {
                    if block {
                        resolve(&mark_started);
                        std::future::pending::<()>().await;
                    }
                    Ok(input.credential.map(|_| AuthCheck {
                        type_: AuthType::ApiKey,
                        source: Some("stored".into()),
                    }))
                }
                .boxed()
            }));
        }
        let runtime = runtime_with_provider(registered, None).await;
        runtime
            .set_runtime_api_key(id, "key", none())
            .await
            .unwrap();
        let visible = || -> Vec<(String, f64)> {
            runtime
                .get_available_snapshot()
                .into_iter()
                .filter(|entry| entry.provider == id)
                .map(|entry| (entry.id, entry.context_window))
                .collect()
        };
        assert_eq!(
            visible(),
            [
                ("dynamic".to_owned(), 1000.0),
                ("removed".to_owned(), 1000.0)
            ]
        );
        block_availability.store(true, Ordering::SeqCst);
        let controller = AbortController::new();
        let refresh = tokio::spawn({
            let runtime = runtime.clone();
            let signal = controller.signal().clone();
            async move {
                runtime
                    .refresh(ModelsRefreshOptions {
                        signal: Some(signal),
                        ..refresh_options(false, &[id])
                    })
                    .await
            }
        });
        tokio::time::timeout(TEST_TIMEOUT, started)
            .await
            .expect("the availability check starts");
        assert_eq!(visible(), [("dynamic".to_owned(), 2000.0)]);
        controller.abort(None);

        let refresh = tokio::time::timeout(TEST_TIMEOUT, refresh)
            .await
            .expect("the refresh ends");
        assert!(refresh.unwrap().aborted);
        assert_eq!(visible(), [("dynamic".to_owned(), 2000.0)]);
    }

    #[tokio::test]
    async fn does_not_run_network_refresh_inside_the_credential_operation_chain() {
        let network_refresh = Arc::new(AtomicUsize::new(0));
        let runtime = runtime_with_provider(
            provider(
                "local-only",
                ProviderOptions {
                    refresh_models: Some({
                        let network_refresh = network_refresh.clone();
                        Arc::new(move |context| {
                            let network_refresh = network_refresh.clone();
                            async move {
                                if context.allow_network {
                                    network_refresh.fetch_add(1, Ordering::SeqCst);
                                    std::future::pending::<()>().await;
                                }
                                Ok(())
                            }
                            .boxed()
                        })
                    }),
                    ..Default::default()
                },
            ),
            None,
        )
        .await;

        runtime
            .login("local-only", AuthType::ApiKey, interaction(None), None)
            .await
            .unwrap();
        assert_eq!(network_refresh.load(Ordering::SeqCst), 0);
        assert!(runtime.has_configured_auth("local-only"));
    }

    #[tokio::test]
    async fn keeps_provider_scoped_refreshes_from_superseding_unrelated_providers() {
        let (mark_started, started) = deferred();
        let (finish, blocked) = deferred();
        let first_signal: Arc<Mutex<Option<AbortSignal>>> = Arc::default();
        let runtime = create_runtime(Arc::new(AuthStorage::in_memory(None))).await;
        runtime
            .register_native_provider(provider(
                "one",
                ProviderOptions {
                    refresh_models: Some({
                        let first_signal = first_signal.clone();
                        Arc::new(move |context| {
                            let first_signal = first_signal.clone();
                            let mark_started = mark_started.clone();
                            let blocked = blocked.clone();
                            async move {
                                if !context.allow_network {
                                    return Ok(());
                                }
                                *first_signal.lock() = Some(context.signal.clone());
                                resolve(&mark_started);
                                blocked.await;
                                Ok(())
                            }
                            .boxed()
                        })
                    }),
                    ..Default::default()
                },
            ))
            .unwrap();
        runtime
            .register_native_provider(provider("two", Default::default()))
            .unwrap();
        runtime
            .refresh(refresh_options(false, &["one", "two"]))
            .await;
        runtime
            .set_runtime_api_key("one", "one-key", none())
            .await
            .unwrap();
        runtime
            .set_runtime_api_key("two", "two-key", none())
            .await
            .unwrap();

        let first = tokio::spawn({
            let runtime = runtime.clone();
            async move { runtime.refresh(refresh_options(true, &["one"])).await }
        });
        started.await;
        runtime.refresh(refresh_options(true, &["two"])).await;
        assert_eq!(
            first_signal.lock().as_ref().map(AbortSignal::aborted),
            Some(false)
        );

        resolve(&finish);
        first.await.unwrap();
    }

    /// The object literal store of "waits for a committed credential mutation to settle before reporting
    /// cancellation".
    struct DelayedCommitStore {
        stored: Arc<Mutex<Option<Credential>>>,
        mark_committed: Resolve,
        mutation_finished: Promise,
    }

    #[async_trait::async_trait]
    impl CredentialStore for DelayedCommitStore {
        async fn read(
            &self,
            _provider_id: &str,
            _options: AuthOperationOptions,
        ) -> Result<Option<Credential>, AuthError> {
            Ok(self.stored.lock().clone())
        }

        async fn list(
            &self,
            _options: AuthOperationOptions,
        ) -> Result<Vec<CredentialInfo>, AuthError> {
            Ok(match &*self.stored.lock() {
                Some(stored) => vec![CredentialInfo {
                    provider_id: "delayed-commit".into(),
                    type_: credential_type(stored),
                }],
                None => Vec::new(),
            })
        }

        fn modify(
            &self,
            _provider_id: &str,
            update: ModifyCredentialFn,
            _options: AuthOperationOptions,
        ) -> BoxFuture<'static, Result<Option<Credential>, AuthError>> {
            let stored = self.stored.clone();
            let mark_committed = self.mark_committed.clone();
            let mutation_finished = self.mutation_finished.clone();
            async move {
                let current = stored.lock().clone();
                let next = update(current).await?;
                if let Some(next) = next {
                    *stored.lock() = Some(next);
                }
                resolve(&mark_committed);
                mutation_finished.await;
                Ok(stored.lock().clone())
            }
            .boxed()
        }

        fn delete(
            &self,
            _provider_id: &str,
            _options: AuthOperationOptions,
        ) -> BoxFuture<'static, Result<(), AuthError>> {
            let stored = self.stored.clone();
            async move {
                *stored.lock() = None;
                Ok(())
            }
            .boxed()
        }
    }

    fn credential_type(credential: &Credential) -> CredentialType {
        credential.type_()
    }

    #[tokio::test]
    async fn waits_for_a_committed_credential_mutation_to_settle_before_reporting_cancellation() {
        let stored: Arc<Mutex<Option<Credential>>> = Arc::default();
        let (mark_committed, committed) = deferred();
        let (finish_mutation, mutation_finished) = deferred();
        let credentials = DelayedCommitStore {
            stored: stored.clone(),
            mark_committed,
            mutation_finished,
        };
        let runtime = create_runtime(Arc::new(credentials)).await;
        runtime
            .register_native_provider(provider("delayed-commit", Default::default()))
            .unwrap();
        runtime
            .refresh(refresh_options(false, &["delayed-commit"]))
            .await;
        let controller = AbortController::new();
        let settled = Arc::new(AtomicBool::new(false));
        let login = spawn_login(
            &runtime,
            "delayed-commit",
            Some(controller.signal().clone()),
        );
        let outcome = tokio::spawn({
            let settled = settled.clone();
            async move {
                let result = login.await.unwrap();
                settled.store(true, Ordering::SeqCst);
                result.err()
            }
        });
        committed.await;
        controller.abort(None);
        next_macrotask().await;
        assert!(!settled.load(Ordering::SeqCst));

        resolve(&finish_mutation);
        let error = outcome.await.unwrap().expect("login rejects");
        assert_synchronization_error(&error, None, None, "delayed-commit-key");
        assert_eq!(
            stored.lock().clone(),
            Some(Credential::ApiKey(api_key("delayed-commit-key")))
        );
    }

    #[tokio::test]
    async fn reports_a_typed_error_when_cancellation_interrupts_post_commit_synchronization() {
        let block_cache_refresh = Arc::new(AtomicBool::new(false));
        let (mark_cache_refresh_started, cache_refresh_started) = deferred();
        let credentials = Arc::new(AuthStorage::in_memory(None));
        let runtime = runtime_with_provider(
            provider(
                "cancelled-sync",
                ProviderOptions {
                    refresh_models: Some({
                        let block_cache_refresh = block_cache_refresh.clone();
                        Arc::new(move |context| {
                            let block = block_cache_refresh.load(Ordering::SeqCst);
                            let mark_cache_refresh_started = mark_cache_refresh_started.clone();
                            async move {
                                if !context.allow_network && block {
                                    resolve(&mark_cache_refresh_started);
                                    std::future::pending::<()>().await;
                                }
                                Ok(())
                            }
                            .boxed()
                        })
                    }),
                    ..Default::default()
                },
            ),
            Some(credentials.clone()),
        )
        .await;
        block_cache_refresh.store(true, Ordering::SeqCst);
        let controller = AbortController::new();
        let login = spawn_login(
            &runtime,
            "cancelled-sync",
            Some(controller.signal().clone()),
        );
        cache_refresh_started.await;
        controller.abort(None);

        let error = login.await.unwrap().expect_err("login rejects");
        assert_synchronization_error(
            &error,
            Some("cancelled-sync"),
            Some(CredentialSynchronizationOperation::Login),
            "cancelled-sync-key",
        );
        assert_eq!(
            credentials.read("cancelled-sync", none()).await.unwrap(),
            Some(Credential::ApiKey(api_key("cancelled-sync-key")))
        );
    }

    #[tokio::test]
    async fn reports_committed_credentials_when_local_synchronization_fails() {
        let fail_cache_refresh = Arc::new(AtomicBool::new(false));
        let credentials = Arc::new(AuthStorage::in_memory(None));
        let runtime = runtime_with_provider(
            provider(
                "broken-sync",
                ProviderOptions {
                    refresh_models: Some({
                        let fail_cache_refresh = fail_cache_refresh.clone();
                        Arc::new(move |context| {
                            let fail = fail_cache_refresh.load(Ordering::SeqCst);
                            async move {
                                if !context.allow_network && fail {
                                    return Err("cache restore failed".into());
                                }
                                Ok(())
                            }
                            .boxed()
                        })
                    }),
                    ..Default::default()
                },
            ),
            Some(credentials.clone()),
        )
        .await;
        fail_cache_refresh.store(true, Ordering::SeqCst);

        let error = runtime
            .login("broken-sync", AuthType::ApiKey, interaction(None), None)
            .await
            .expect_err("login rejects");
        assert_synchronization_error(
            &error,
            Some("broken-sync"),
            Some(CredentialSynchronizationOperation::Login),
            "broken-sync-key",
        );
        // `rejects.toBeInstanceOf(CredentialSynchronizationError)`: the downcast above.
        assert!(error.is::<CredentialSynchronizationError>());
        assert_eq!(
            credentials.read("broken-sync", none()).await.unwrap(),
            Some(Credential::ApiKey(api_key("broken-sync-key")))
        );
    }
}
