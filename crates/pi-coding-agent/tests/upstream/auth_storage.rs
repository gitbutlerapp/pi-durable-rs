//! Port of packages/coding-agent/test/auth-storage.test.ts at upstream 0b251093e.
//!
//! `vi.spyOn(lockfile, "lock")` and `vi.spyOn(lockfile, "lockSync")` are [`LockSpy`] and [`LockSyncSpy`] over
//! `lockfile::stub_lock` and `lockfile::stub_lock_sync`, which hold for the test's thread. The cases run on
//! current-thread runtimes, so the tasks auth storage spawns see the stubs too. `Math.random` is not mocked: the
//! retry delays are then up to twice as long, which none of the cases depends on. Each case has a temporary
//! directory of its own, where upstream reuses one path for the whole file.

mod authstorage {
    use std::collections::VecDeque;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use futures::FutureExt;
    use futures::future::{BoxFuture, Shared};
    use parking_lot::Mutex;
    use serde_json::{Value, json};
    use tokio::sync::oneshot;

    use pi_ai::auth::types::{
        AbortedError, ApiKeyCredential, AuthError, AuthOperationOptions, AuthType, Credential,
        CredentialInfo, CredentialStore, ModelAuth, ModifyCredentialFn, OAuthAuth, ProviderAuth,
        auth_error,
    };
    use pi_ai::models::{
        AuthTarget, CreateModelsOptions, ModelsError, ModelsErrorCode, Provider, create_models,
    };
    use pi_coding_agent::core::auth_storage::lockfile::{
        self, LockFn, LockOptions, LockSyncFn, Release, ReleaseSync,
    };
    use pi_coding_agent::core::auth_storage::{
        AuthStorage, AuthStorageBackendExt, AuthStorageData, ErrnoException,
        FileAuthStorageBackend, LockResult,
    };
    use pi_coding_agent::utils::paths::stub_platform;
    use pi_js::abort::{AbortController, DomException};

    /// `beforeEach` and `afterEach`: a fresh directory, and the mocks restored.
    pub(super) struct Fixture {
        temp_dir: tempfile::TempDir,
        auth_json_path: String,
    }

    impl Fixture {
        fn new() -> Self {
            let temp_dir = tempfile::Builder::new()
                .prefix("pi-test-auth-storage-")
                .tempdir()
                .unwrap();
            let auth_json_path = temp_dir
                .path()
                .join("auth.json")
                .to_string_lossy()
                .into_owned();
            Self {
                temp_dir,
                auth_json_path,
            }
        }

        fn path(&self, name: &str) -> String {
            self.temp_dir
                .path()
                .join(name)
                .to_string_lossy()
                .into_owned()
        }

        fn write_auth_json(&self, data: Value) {
            std::fs::write(&self.auth_json_path, pi_js::stringify(&data)).unwrap();
        }

        fn read_auth_json(&self) -> Value {
            serde_json::from_str(&std::fs::read_to_string(&self.auth_json_path).unwrap()).unwrap()
        }

        fn create(&self) -> AuthStorage {
            AuthStorage::create(Some(&self.auth_json_path)).unwrap()
        }

        fn backend(&self) -> FileAuthStorageBackend {
            FileAuthStorageBackend::new(Some(&self.auth_json_path)).unwrap()
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            lockfile::stub_lock(None);
            lockfile::stub_lock_sync(None);
            stub_platform(None);
        }
    }

    fn api_key(key: &str) -> Credential {
        Credential::ApiKey(ApiKeyCredential {
            key: Some(key.to_owned()),
            ..ApiKeyCredential::default()
        })
    }

    fn credential(value: Value) -> Credential {
        serde_json::from_value(value).unwrap()
    }

    fn data(value: Value) -> Option<AuthStorageData> {
        Some(value.as_object().unwrap().clone().into())
    }

    fn info(provider_id: &str, type_: AuthType) -> CredentialInfo {
        CredentialInfo {
            provider_id: provider_id.to_owned(),
            type_: type_.into(),
        }
    }

    fn none() -> AuthOperationOptions {
        AuthOperationOptions::default()
    }

    fn with_signal(controller: &AbortController) -> AuthOperationOptions {
        AuthOperationOptions {
            signal: Some(controller.signal().clone()),
        }
    }

    fn date_now() -> f64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as f64
    }

    async fn sleep_ms(ms: u64) {
        tokio::time::sleep(Duration::from_millis(ms)).await;
    }

    /// `toMatchObject({ name: "AbortError" })`.
    fn is_abort_error(error: &AuthError) -> bool {
        error
            .downcast_ref::<AbortedError>()
            .and_then(|aborted| aborted.0.downcast_ref::<DomException>())
            .is_some_and(|exception| exception.name == "AbortError")
    }

    /// `toMatchObject({ code })`.
    fn error_code(error: &AuthError) -> Option<String> {
        error
            .downcast_ref::<ErrnoException>()
            .and_then(|error| error.code.clone())
    }

    fn modify_to(credential: Option<Credential>) -> ModifyCredentialFn {
        Box::new(move |_| async move { Ok(credential) }.boxed())
    }

    fn errno(message: &str, code: Option<&str>) -> ErrnoException {
        ErrnoException::new(message, code)
    }

    fn eperm() -> ErrnoException {
        errno("operation not permitted", Some("EPERM"))
    }

    /// `vi.fn(async () => {})` as a lock's release.
    #[derive(Clone, Default)]
    struct ReleaseMock(Arc<AtomicUsize>);

    impl ReleaseMock {
        fn release(&self) -> Release {
            let calls = self.0.clone();
            Box::new(move || {
                calls.fetch_add(1, Ordering::SeqCst);
                async { Ok(()) }.boxed()
            })
        }

        fn release_sync(&self) -> ReleaseSync {
            let calls = self.0.clone();
            Box::new(move || {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(())
            })
        }

        fn calls(&self) -> usize {
            self.0.load(Ordering::SeqCst)
        }
    }

    /// A `vi.fn` that counts its calls.
    #[derive(Clone, Default)]
    struct Calls(Arc<AtomicUsize>);

    impl Calls {
        fn hit(&self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }

        fn count(&self) -> usize {
            self.0.load(Ordering::SeqCst)
        }
    }

    /// `vi.spyOn(lockfile, "lock")`: counts calls, runs the queued once-implementations first, then the default
    /// implementation, and without one calls through to the real lock.
    #[derive(Clone, Default)]
    struct LockSpy {
        calls: Calls,
        once: Arc<Mutex<VecDeque<LockFn>>>,
        default: Arc<Mutex<Option<LockFn>>>,
    }

    impl LockSpy {
        fn install() -> Self {
            let spy = Self::default();
            let installed = spy.clone();
            lockfile::stub_lock(Some(Arc::new(move |file: &str, options: LockOptions| {
                installed.calls.hit();
                let implementation = installed
                    .once
                    .lock()
                    .pop_front()
                    .or_else(|| installed.default.lock().clone());
                match implementation {
                    Some(implementation) => implementation(file, options),
                    None => lockfile::original_lock(file, options),
                }
            })));
            spy
        }

        fn mock_implementation(self, implementation: LockFn) -> Self {
            *self.default.lock() = Some(implementation);
            self
        }

        fn mock_once(self, implementation: LockFn) -> Self {
            self.once.lock().push_back(implementation);
            self
        }

        fn mock_rejected_value_once(self, error: ErrnoException) -> Self {
            self.mock_once(reject_with(error))
        }

        fn mock_resolved_value_once(self, release: ReleaseMock) -> Self {
            self.mock_once(Arc::new(move |_, _| {
                let release = release.release();
                async move { Ok(release) }.boxed()
            }))
        }

        fn calls(&self) -> usize {
            self.calls.count()
        }

        fn mock_restore(&self) {
            lockfile::stub_lock(None);
        }
    }

    fn reject_with(error: ErrnoException) -> LockFn {
        Arc::new(move |_, _| {
            let error = error.clone();
            async move { Err(error) }.boxed()
        })
    }

    /// `vi.spyOn(lockfile, "lockSync")`.
    #[derive(Clone, Default)]
    struct LockSyncSpy {
        calls: Calls,
        once: Arc<Mutex<VecDeque<LockSyncFn>>>,
    }

    impl LockSyncSpy {
        fn install() -> Self {
            let spy = Self::default();
            let installed = spy.clone();
            lockfile::stub_lock_sync(Some(Arc::new(move |file: &str, options: LockOptions| {
                installed.calls.hit();
                let implementation = installed.once.lock().pop_front();
                match implementation {
                    Some(implementation) => implementation(file, options),
                    None => lockfile::original_lock_sync(file, options),
                }
            })));
            spy
        }

        fn mock_once(self, implementation: LockSyncFn) -> Self {
            self.once.lock().push_back(implementation);
            self
        }

        fn calls(&self) -> usize {
            self.calls.count()
        }
    }

    /// `new Promise((resolve) => { markStarted = resolve })`: a promise and its resolver.
    fn deferred() -> (oneshot::Sender<()>, Shared<BoxFuture<'static, ()>>) {
        let (resolve, receiver) = oneshot::channel::<()>();
        let promise = async move {
            let _ = receiver.await;
        }
        .boxed()
        .shared();
        (resolve, promise)
    }

    /// `vi.fn(async () => ({ result: undefined, next }))` for `withLockAsync`.
    fn update_fn(
        calls: &Calls,
        next: Option<&str>,
    ) -> impl FnOnce(Option<String>) -> BoxFuture<'static, Result<LockResult<()>, AuthError>>
    + Send
    + 'static {
        let calls = calls.clone();
        let next = next.map(str::to_owned);
        move |_| {
            calls.hit();
            async move { Ok(LockResult { result: (), next }) }.boxed()
        }
    }

    #[tokio::test]
    async fn reads_and_resolves_stored_api_key_credentials() {
        let fixture = Fixture::new();
        // SAFETY: only this case reads or writes TEST_AUTH_STORAGE_KEY.
        unsafe { std::env::set_var("TEST_AUTH_STORAGE_KEY", "environment-key") };
        fixture.write_auth_json(
            json!({ "anthropic": { "type": "api_key", "key": "$TEST_AUTH_STORAGE_KEY" } }),
        );
        let storage = fixture.create();
        let read = storage.read("anthropic", none()).await.unwrap();
        // SAFETY: as above.
        unsafe { std::env::remove_var("TEST_AUTH_STORAGE_KEY") };
        assert_eq!(read, Some(api_key("environment-key")));
    }

    #[tokio::test]
    async fn resolves_command_backed_api_key_credentials() {
        let fixture = Fixture::new();
        fixture.write_auth_json(
            json!({ "anthropic": { "type": "api_key", "key": "!printf 'command-key'" } }),
        );
        let storage = fixture.create();
        assert_eq!(
            storage.read("anthropic", none()).await.unwrap(),
            Some(api_key("command-key"))
        );
    }

    // Regression test for #12164: a failed command stays cached until the key is saved again.
    #[tokio::test]
    // The guard only excludes cases on other threads; nothing on this thread takes it.
    #[allow(clippy::await_holding_lock)]
    async fn runs_a_command_backed_key_again_after_it_is_saved() {
        // The resolve-config-value cases clear the process-wide command cache; this case relies on it.
        let _serial = crate::resolve_config_value::serial();
        let fixture = Fixture::new();
        let name = format!("PI_TEST_AUTH_STORAGE_COMMAND_{}", date_now());
        let stored = credential(json!({ "type": "api_key", "key": format!("!printenv {name}") }));
        fixture.write_auth_json(json!({ "anthropic": stored }));
        let storage = fixture.create();
        let unresolved = Credential::ApiKey(ApiKeyCredential {
            key: None,
            ..ApiKeyCredential::default()
        });
        assert_eq!(
            storage.read("anthropic", none()).await.unwrap(),
            Some(unresolved.clone())
        );
        // SAFETY: the variable's name is this case's own.
        unsafe { std::env::set_var(&name, "command-key") };
        assert_eq!(
            storage.read("anthropic", none()).await.unwrap(),
            Some(unresolved)
        );

        storage
            .modify("anthropic", modify_to(Some(stored)), none())
            .await
            .unwrap();
        let read = storage.read("anthropic", none()).await.unwrap();
        // SAFETY: as above.
        unsafe { std::env::remove_var(&name) };
        assert_eq!(read, Some(api_key("command-key")));
    }

    #[tokio::test]
    async fn returns_oauth_credentials_unchanged() {
        let stored = json!({
            "type": "oauth",
            "access": "access-token",
            "refresh": "refresh-token",
            "expires": date_now() + 60_000.0,
        });
        let storage = AuthStorage::in_memory(data(json!({ "anthropic": stored })));
        assert_eq!(
            storage.read("anthropic", none()).await.unwrap(),
            Some(credential(stored))
        );
    }

    #[tokio::test]
    async fn credential_scoped_env_takes_precedence_and_remains_inspectable() {
        let fixture = Fixture::new();
        fixture.write_auth_json(json!({
            "anthropic": {
                "type": "api_key",
                "key": "$SCOPED_KEY",
                "env": { "SCOPED_KEY": "scoped-value", "REGION": "test-region" },
            },
        }));
        let storage = fixture.create();
        let read = storage.read("anthropic", none()).await.unwrap();
        let Some(Credential::ApiKey(read)) = read else {
            panic!("expected an api-key credential, got {read:?}");
        };
        assert_eq!(read.key.as_deref(), Some("scoped-value"));
        assert_eq!(
            serde_json::to_value(&read.env).unwrap(),
            json!({ "SCOPED_KEY": "scoped-value", "REGION": "test-region" })
        );
    }

    #[tokio::test]
    async fn coalesces_file_reloads_across_concurrent_readers_and_storage_instances() {
        let fixture = Fixture::new();
        fixture.write_auth_json(json!({ "anthropic": { "type": "api_key", "key": "old" } }));
        let first = fixture.create();
        let second = fixture.create();
        let lock_spy = LockSpy::install();

        fixture.write_auth_json(json!({
            "anthropic": { "type": "api_key", "key": "new" },
            "openai": { "type": "api_key", "key": "openai-key" },
        }));

        let (anthropic, openai, credentials) = tokio::join!(
            first.read("anthropic", with_signal(&AbortController::new())),
            second.read("openai", with_signal(&AbortController::new())),
            first.list(with_signal(&AbortController::new())),
        );
        assert_eq!(anthropic.unwrap(), Some(api_key("new")));
        assert_eq!(openai.unwrap(), Some(api_key("openai-key")));
        assert_eq!(
            credentials.unwrap(),
            vec![
                info("anthropic", AuthType::ApiKey),
                info("openai", AuthType::ApiKey),
            ]
        );
        assert_eq!(lock_spy.calls(), 1);

        assert_eq!(
            second.read("anthropic", none()).await.unwrap(),
            Some(api_key("new"))
        );
        assert_eq!(lock_spy.calls(), 1);

        let other_path = fixture.path("other-auth.json");
        std::fs::write(
            &other_path,
            pi_js::stringify(&json!({ "other": { "type": "api_key", "key": "other-key" } })),
        )
        .unwrap();
        let other_first = AuthStorage::create(Some(&other_path)).unwrap();
        let other_second = AuthStorage::create(Some(&other_path)).unwrap();
        other_first.read("other", none()).await.unwrap();
        other_second.read("other", none()).await.unwrap();
        other_first.list(none()).await.unwrap();
        assert_eq!(lock_spy.calls(), 1);

        let third = fixture.create();
        fixture.write_auth_json(json!({ "anthropic": { "type": "api_key", "key": "newest" } }));
        let (first_reload, third_reload) = tokio::join!(
            first.read("anthropic", none()),
            third.read("anthropic", none()),
        );
        assert_eq!(first_reload.unwrap(), Some(api_key("newest")));
        assert_eq!(third_reload.unwrap(), Some(api_key("newest")));
        assert_eq!(lock_spy.calls(), 2);
    }

    #[tokio::test]
    async fn keeps_a_coalesced_reload_alive_while_another_credential_reader_is_waiting() {
        let fixture = Fixture::new();
        fixture.write_auth_json(json!({ "anthropic": { "type": "api_key", "key": "old" } }));
        let storage = fixture.create();
        // Change the file size so the revision changes even with coarse file timestamps (#12190).
        fixture.write_auth_json(json!({ "anthropic": { "type": "api_key", "key": "newer" } }));
        let (grant_lock, lock_granted) = deferred();
        let release = ReleaseMock::default();
        let lock_spy = {
            let release = release.clone();
            LockSpy::install().mock_implementation(Arc::new(move |_, _| {
                let lock_granted = lock_granted.clone();
                let release = release.release();
                async move {
                    lock_granted.await;
                    Ok(release)
                }
                .boxed()
            }))
        };
        let first_controller = AbortController::new();
        let second_controller = AbortController::new();
        let first = tokio::spawn({
            let storage = storage.clone();
            let options = with_signal(&first_controller);
            async move { storage.read("anthropic", options).await }
        });
        let second = tokio::spawn({
            let storage = storage.clone();
            let options = with_signal(&second_controller);
            async move { storage.read("anthropic", options).await }
        });
        // Let both reads start, as calling `storage.read` does in JavaScript.
        tokio::task::yield_now().await;

        first_controller.abort(None);
        assert!(is_abort_error(&first.await.unwrap().unwrap_err()));
        grant_lock.send(()).unwrap();
        assert_eq!(second.await.unwrap().unwrap(), Some(api_key("newer")));
        assert_eq!(lock_spy.calls(), 1);
        assert_eq!(release.calls(), 1);
    }

    #[cfg(unix)]
    fn file_mode(path: &str) -> u32 {
        use std::os::unix::fs::PermissionsExt;
        std::fs::metadata(path).unwrap().permissions().mode() & 0o777
    }

    // test.skipIf(process.platform === "win32")
    #[cfg(unix)]
    #[test]
    fn creates_new_auth_files_with_owner_only_permissions() {
        let fixture = Fixture::new();
        fixture.create();

        assert_eq!(file_mode(&fixture.auth_json_path), 0o600);
    }

    // test.skipIf(process.platform === "win32")
    #[cfg(unix)]
    #[tokio::test]
    async fn preserves_the_mode_of_an_existing_auth_file() {
        use std::os::unix::fs::PermissionsExt;
        let fixture = Fixture::new();
        fixture.write_auth_json(json!({ "anthropic": { "type": "api_key", "key": "old" } }));
        std::fs::set_permissions(
            &fixture.auth_json_path,
            std::fs::Permissions::from_mode(0o660),
        )
        .unwrap();
        let storage = fixture.create();

        storage
            .modify("anthropic", modify_to(Some(api_key("new"))), none())
            .await
            .unwrap();

        assert_eq!(file_mode(&fixture.auth_json_path), 0o660);
    }

    #[tokio::test]
    async fn modify_persists_a_credential_while_preserving_unrelated_external_edits() {
        let fixture = Fixture::new();
        fixture.write_auth_json(json!({ "anthropic": { "type": "api_key", "key": "old" } }));
        let storage = fixture.create();
        fixture.write_auth_json(json!({
            "anthropic": { "type": "api_key", "key": "old" },
            "openai": { "type": "api_key", "key": "external" },
        }));

        storage
            .modify("anthropic", modify_to(Some(api_key("new"))), none())
            .await
            .unwrap();

        assert_eq!(
            fixture.read_auth_json(),
            json!({
                "anthropic": { "type": "api_key", "key": "new" },
                "openai": { "type": "api_key", "key": "external" },
            })
        );
    }

    #[tokio::test]
    async fn modify_with_undefined_leaves_the_current_credential_unchanged() {
        let fixture = Fixture::new();
        fixture.write_auth_json(json!({ "anthropic": { "type": "api_key", "key": "stored" } }));
        let storage = fixture.create();
        assert_eq!(
            storage
                .modify("anthropic", modify_to(None), none())
                .await
                .unwrap(),
            Some(api_key("stored"))
        );
        assert_eq!(
            storage.read("anthropic", none()).await.unwrap(),
            Some(api_key("stored"))
        );
    }

    #[tokio::test]
    async fn serializes_concurrent_modifications() {
        let fixture = Fixture::new();
        fixture.write_auth_json(json!({}));
        let first = fixture.create();
        let second = fixture.create();
        let (first_result, second_result) = tokio::join!(
            first.modify(
                "anthropic",
                modify_to(Some(api_key("anthropic-key"))),
                none()
            ),
            second.modify("openai", modify_to(Some(api_key("openai-key"))), none()),
        );
        first_result.unwrap();
        second_result.unwrap();
        assert_eq!(
            fixture.read_auth_json(),
            json!({
                "anthropic": { "type": "api_key", "key": "anthropic-key" },
                "openai": { "type": "api_key", "key": "openai-key" },
            })
        );
    }

    #[tokio::test]
    async fn delete_removes_one_credential_while_preserving_others() {
        let fixture = Fixture::new();
        fixture.write_auth_json(json!({
            "anthropic": { "type": "api_key", "key": "anthropic-key" },
            "openai": { "type": "api_key", "key": "openai-key" },
        }));
        let storage = fixture.create();
        fixture.write_auth_json(json!({
            "anthropic": { "type": "api_key", "key": "anthropic-key" },
            "openai": { "type": "api_key", "key": "openai-key" },
            "google": { "type": "api_key", "key": "external-key" },
        }));
        storage.delete("anthropic", none()).await.unwrap();
        assert_eq!(
            storage.list(none()).await.unwrap(),
            vec![
                info("openai", AuthType::ApiKey),
                info("google", AuthType::ApiKey),
            ]
        );
        assert_eq!(storage.read("anthropic", none()).await.unwrap(), None);
        assert_eq!(
            storage.read("openai", none()).await.unwrap(),
            Some(api_key("openai-key"))
        );
        assert_eq!(
            storage.read("google", none()).await.unwrap(),
            Some(api_key("external-key"))
        );
    }

    #[tokio::test]
    async fn in_memory_storage_implements_the_same_credential_store_behavior() {
        let storage = AuthStorage::in_memory(data(
            json!({ "anthropic": { "type": "api_key", "key": "initial" } }),
        ));
        assert_eq!(
            storage.read("anthropic", none()).await.unwrap(),
            Some(api_key("initial"))
        );
        storage
            .modify("anthropic", modify_to(Some(api_key("updated"))), none())
            .await
            .unwrap();
        assert_eq!(
            storage.read("anthropic", none()).await.unwrap(),
            Some(api_key("updated"))
        );
        storage.delete("anthropic", none()).await.unwrap();
        assert_eq!(storage.list(none()).await.unwrap(), Vec::new());
    }

    #[tokio::test]
    async fn does_not_write_after_lock_acquisition_failure_and_recovers_on_retry() {
        let fixture = Fixture::new();
        fixture.write_auth_json(json!({ "anthropic": { "type": "api_key", "key": "stored" } }));
        let storage = fixture.create();
        let lock_spy = LockSpy::install().mock_rejected_value_once(errno("lock unavailable", None));

        let error = storage
            .modify("openai", modify_to(Some(api_key("new"))), none())
            .await
            .unwrap_err();
        assert!(error.to_string().contains("lock unavailable"));
        assert_eq!(
            fixture.read_auth_json(),
            json!({ "anthropic": { "type": "api_key", "key": "stored" } })
        );

        lock_spy.mock_restore();
        storage
            .modify("openai", modify_to(Some(api_key("new"))), none())
            .await
            .unwrap();
        assert_eq!(
            fixture.read_auth_json(),
            json!({
                "anthropic": { "type": "api_key", "key": "stored" },
                "openai": { "type": "api_key", "key": "new" },
            })
        );
    }

    #[tokio::test]
    async fn retries_a_briefly_contended_file_lock() {
        let fixture = Fixture::new();
        fixture.write_auth_json(json!({ "anthropic": { "type": "api_key", "key": "stored" } }));
        let backend = fixture.backend();
        let release = ReleaseMock::default();
        let lock_spy = LockSpy::install()
            .mock_rejected_value_once(errno("locked", Some("ELOCKED")))
            .mock_resolved_value_once(release.clone());
        let update = Calls::default();

        backend
            .with_lock_async(update_fn(&update, None), none())
            .await
            .unwrap();

        assert_eq!(lock_spy.calls(), 2);
        assert_eq!(update.count(), 1);
        assert_eq!(release.calls(), 1);
    }

    mod windows_eperm_on_lock_acquisition {
        // #10801: a delete-pending lock directory on Windows makes mkdir fail with EPERM briefly.
        use super::*;

        #[tokio::test]
        async fn retries_transient_eperm_on_windows_async() {
            let fixture = Fixture::new();
            stub_platform(Some("win32"));
            fixture.write_auth_json(json!({}));
            let backend = fixture.backend();
            let release = ReleaseMock::default();
            let lock_spy = LockSpy::install()
                .mock_rejected_value_once(eperm())
                .mock_resolved_value_once(release.clone());
            let update = Calls::default();

            backend
                .with_lock_async(update_fn(&update, None), none())
                .await
                .unwrap();

            assert_eq!(lock_spy.calls(), 2);
            assert_eq!(update.count(), 1);
            assert_eq!(release.calls(), 1);
        }

        #[tokio::test]
        async fn surfaces_persistent_eperm_on_windows_after_a_bounded_number_of_retries_async() {
            let fixture = Fixture::new();
            stub_platform(Some("win32"));
            fixture.write_auth_json(json!({}));
            let backend = fixture.backend();
            let lock_spy = LockSpy::install().mock_implementation(reject_with(eperm()));
            let update = Calls::default();

            let error = backend
                .with_lock_async(update_fn(&update, None), none())
                .await
                .unwrap_err();
            assert_eq!(error_code(&error).as_deref(), Some("EPERM"));

            assert_eq!(lock_spy.calls(), 6);
            assert_eq!(update.count(), 0);
        }

        #[tokio::test]
        async fn does_not_retry_eperm_on_other_platforms_async() {
            let fixture = Fixture::new();
            stub_platform(Some("linux"));
            fixture.write_auth_json(json!({}));
            let backend = fixture.backend();
            let lock_spy = LockSpy::install().mock_rejected_value_once(eperm());

            let error = backend
                .with_lock_async(update_fn(&Calls::default(), None), none())
                .await
                .unwrap_err();
            assert_eq!(error_code(&error).as_deref(), Some("EPERM"));
            assert_eq!(lock_spy.calls(), 1);
        }

        #[test]
        fn retries_transient_eperm_on_windows_sync() {
            let fixture = Fixture::new();
            stub_platform(Some("win32"));
            fixture.write_auth_json(json!({}));
            let backend = fixture.backend();
            let release = ReleaseMock::default();
            let lock_spy = {
                let release = release.clone();
                LockSyncSpy::install()
                    .mock_once(Arc::new(|_, _| Err(eperm())))
                    .mock_once(Arc::new(move |_, _| Ok(release.release_sync())))
            };
            let update = Calls::default();

            backend
                .with_lock(|_| {
                    update.hit();
                    Ok(LockResult {
                        result: (),
                        next: None,
                    })
                })
                .unwrap();

            assert_eq!(lock_spy.calls(), 2);
            assert_eq!(update.count(), 1);
            assert_eq!(release.calls(), 1);
        }
    }

    #[tokio::test]
    async fn surfaces_a_compromised_file_storage_lock() {
        let fixture = Fixture::new();
        fixture.write_auth_json(json!({ "anthropic": { "type": "api_key", "key": "stored" } }));
        let backend = fixture.backend();
        let update = Calls::default();
        let compromised = errno("lock compromised", None);
        LockSpy::install().mock_implementation(Arc::new(move |_, options: LockOptions| {
            if let Some(on_compromised) = &options.on_compromised {
                on_compromised(compromised.clone());
            }
            let release: Release = Box::new(|| async { Ok(()) }.boxed());
            async move { Ok(release) }.boxed()
        }));

        let error = backend
            .with_lock_async(update_fn(&update, Some("{}")), none())
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), "lock compromised");
        assert_eq!(update.count(), 0);
        assert_eq!(
            fixture.read_auth_json(),
            json!({ "anthropic": { "type": "api_key", "key": "stored" } })
        );
    }

    #[tokio::test]
    async fn pre_aborted_file_operations_do_not_create_the_backing_file_or_run_the_mutation() {
        let fixture = Fixture::new();
        let backend = fixture.backend();
        let controller = AbortController::new();
        controller.abort(None);
        let update = Calls::default();

        let error = backend
            .with_lock_async(update_fn(&update, Some("{}")), with_signal(&controller))
            .await
            .unwrap_err();
        assert!(is_abort_error(&error));
        assert_eq!(update.count(), 0);
        assert!(!std::path::Path::new(&fixture.auth_json_path).exists());
    }

    // #11655: aliases of the same auth.json must share one lock.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_symlinked_auth_json_path_waits_for_the_lock_held_on_the_real_file() {
        let fixture = Fixture::new();
        fixture.write_auth_json(json!({ "anthropic": { "type": "api_key", "key": "stored" } }));
        let alias_path = fixture.path("alias.json");
        std::os::unix::fs::symlink(&fixture.auth_json_path, &alias_path).unwrap();
        let release = lockfile::original_lock(
            &fixture.auth_json_path,
            LockOptions {
                realpath: Some(false),
                ..LockOptions::default()
            },
        )
        .await
        .unwrap();
        let backend = FileAuthStorageBackend::new(Some(&alias_path)).unwrap();
        let update = Calls::default();
        let sync_update = Calls::default();

        let controller = AbortController::new();
        let pending =
            backend.with_lock_async(update_fn(&update, Some("{}")), with_signal(&controller));
        sleep_ms(200).await;
        controller.abort(None);
        assert!(is_abort_error(&pending.await.unwrap_err()));
        let error = backend
            .with_lock(|_| {
                sync_update.hit();
                Ok(LockResult {
                    result: (),
                    next: Some("{}".to_owned()),
                })
            })
            .unwrap_err();
        assert_eq!(error_code(&error).as_deref(), Some("ELOCKED"));
        release().await.unwrap();

        assert_eq!(update.count(), 0);
        assert_eq!(sync_update.count(), 0);
        assert_eq!(
            fixture.read_auth_json(),
            json!({ "anthropic": { "type": "api_key", "key": "stored" } })
        );
    }

    #[tokio::test]
    async fn aborts_while_waiting_for_a_held_file_lock_without_running_the_mutation_later() {
        let fixture = Fixture::new();
        fixture.write_auth_json(json!({ "anthropic": { "type": "api_key", "key": "stored" } }));
        let release = lockfile::original_lock(
            &fixture.auth_json_path,
            LockOptions {
                realpath: Some(false),
                ..LockOptions::default()
            },
        )
        .await
        .unwrap();
        let backend = fixture.backend();
        let controller = AbortController::new();
        let update = Calls::default();
        let pending =
            backend.with_lock_async(update_fn(&update, Some("{}")), with_signal(&controller));

        sleep_ms(10).await;
        controller.abort(None);
        assert!(is_abort_error(&pending.await.unwrap_err()));
        assert_eq!(update.count(), 0);

        release().await.unwrap();
        sleep_ms(150).await;
        assert_eq!(update.count(), 0);
        assert_eq!(
            fixture.read_auth_json(),
            json!({ "anthropic": { "type": "api_key", "key": "stored" } })
        );
    }

    #[tokio::test]
    async fn releases_a_file_lock_acquired_concurrently_with_cancellation_before_mutation() {
        let fixture = Fixture::new();
        fixture.write_auth_json(json!({ "anthropic": { "type": "api_key", "key": "stored" } }));
        let backend = fixture.backend();
        let controller = AbortController::new();
        let release = ReleaseMock::default();
        {
            let controller = controller.clone();
            let release = release.clone();
            LockSpy::install().mock_implementation(Arc::new(move |_, _| {
                controller.abort(None);
                let release = release.release();
                async move { Ok(release) }.boxed()
            }));
        }
        let update = Calls::default();

        let error = backend
            .with_lock_async(update_fn(&update, Some("{}")), with_signal(&controller))
            .await
            .unwrap_err();
        assert!(is_abort_error(&error));
        sleep_ms(0).await;
        assert_eq!(update.count(), 0);
        assert_eq!(release.calls(), 1);
    }

    #[tokio::test]
    async fn holds_the_file_lock_until_a_cancelled_active_callback_settles_without_committing_it() {
        let fixture = Fixture::new();
        fixture.write_auth_json(json!({ "anthropic": { "type": "api_key", "key": "stored" } }));
        let backend = fixture.backend();
        let controller = AbortController::new();
        let (mark_started, started) = deferred();
        let (finish, blocked) = deferred();
        let pending = backend.with_lock_async(
            move |_| {
                async move {
                    let _ = mark_started.send(());
                    blocked.await;
                    Ok(LockResult {
                        result: (),
                        next: Some(pi_js::stringify(
                            &json!({ "openai": { "type": "api_key", "key": "cancelled" } }),
                        )),
                    })
                }
                .boxed()
            },
            with_signal(&controller),
        );

        started.await;
        controller.abort(None);
        let competing_mutation = Calls::default();
        let competing = backend.with_lock_async(
            update_fn(
                &competing_mutation,
                Some(&pi_js::stringify(
                    &json!({ "google": { "type": "api_key", "key": "committed" } }),
                )),
            ),
            none(),
        );
        sleep_ms(20).await;
        assert_eq!(competing_mutation.count(), 0);

        finish.send(()).unwrap();
        assert!(is_abort_error(&pending.await.unwrap_err()));
        competing.await.unwrap();
        assert_eq!(competing_mutation.count(), 1);
        assert_eq!(
            fixture.read_auth_json(),
            json!({ "google": { "type": "api_key", "key": "committed" } })
        );
    }

    #[tokio::test]
    async fn cancels_a_signalled_credential_read_waiting_for_a_held_file_lock() {
        let fixture = Fixture::new();
        fixture.write_auth_json(json!({ "anthropic": { "type": "api_key", "key": "old" } }));
        let storage = fixture.create();
        fixture.write_auth_json(json!({ "anthropic": { "type": "api_key", "key": "new-value" } }));
        let release = lockfile::original_lock(
            &fixture.auth_json_path,
            LockOptions {
                realpath: Some(false),
                ..LockOptions::default()
            },
        )
        .await
        .unwrap();
        let lock_spy = LockSpy::install();
        let controller = AbortController::new();
        let pending = tokio::spawn({
            let storage = storage.clone();
            let options = with_signal(&controller);
            async move { storage.read("anthropic", options).await }
        });

        // Upstream waits 10 ms, the shortest retry delay. Node runs timers that are due together in deadline order,
        // tokio in any order, so a retry due in the same tick could run first. 5 ms aborts while the read still
        // waits for its first retry, as upstream's does.
        sleep_ms(5).await;
        controller.abort(None);
        assert!(is_abort_error(&pending.await.unwrap().unwrap_err()));
        release().await.unwrap();
        sleep_ms(150).await;
        assert_eq!(lock_spy.calls(), 1);
        assert_eq!(
            storage.read("anthropic", none()).await.unwrap(),
            Some(api_key("new-value"))
        );
    }

    #[tokio::test]
    async fn serializes_in_memory_mutations_across_providers() {
        let storage = AuthStorage::in_memory(None);
        let (mark_started, started) = deferred();
        let (finish, blocked) = deferred();
        let first = storage.modify(
            "anthropic",
            Box::new(move |_| {
                async move {
                    let _ = mark_started.send(());
                    blocked.await;
                    Ok(Some(api_key("anthropic-key")))
                }
                .boxed()
            }),
            none(),
        );
        started.await;
        let second_mutation = Calls::default();
        let second = storage.modify(
            "openai",
            {
                let second_mutation = second_mutation.clone();
                Box::new(move |_| {
                    second_mutation.hit();
                    async { Ok(Some(api_key("openai-key"))) }.boxed()
                })
            },
            none(),
        );
        sleep_ms(0).await;
        assert_eq!(second_mutation.count(), 0);

        finish.send(()).unwrap();
        let (first, second) = tokio::join!(first, second);
        first.unwrap();
        second.unwrap();
        assert_eq!(
            storage.read("anthropic", none()).await.unwrap(),
            Some(api_key("anthropic-key"))
        );
        assert_eq!(
            storage.read("openai", none()).await.unwrap(),
            Some(api_key("openai-key"))
        );
    }

    #[tokio::test]
    async fn cancels_a_queued_in_memory_mutation_without_running_it_later() {
        let storage = AuthStorage::in_memory(None);
        let (mark_started, started) = deferred();
        let (finish, blocked) = deferred();
        let first = storage.modify(
            "anthropic",
            Box::new(move |_| {
                async move {
                    let _ = mark_started.send(());
                    blocked.await;
                    Ok(Some(api_key("anthropic-key")))
                }
                .boxed()
            }),
            none(),
        );
        started.await;
        let controller = AbortController::new();
        let second_mutation = Calls::default();
        let second = storage.modify(
            "openai",
            {
                let second_mutation = second_mutation.clone();
                Box::new(move |_| {
                    second_mutation.hit();
                    async { Ok(Some(api_key("openai-key"))) }.boxed()
                })
            },
            with_signal(&controller),
        );

        controller.abort(None);
        assert!(is_abort_error(&second.await.unwrap_err()));
        assert_eq!(second_mutation.count(), 0);
        finish.send(()).unwrap();
        first.await.unwrap();
        sleep_ms(0).await;
        assert_eq!(second_mutation.count(), 0);
        assert_eq!(storage.read("openai", none()).await.unwrap(), None);
    }

    #[tokio::test]
    async fn preserves_the_stored_credential_after_cancelling_an_active_refresh_mutation() {
        let previous = json!({
            "type": "oauth",
            "access": "expired",
            "refresh": "refresh-token",
            "expires": 0,
        });
        let storage = AuthStorage::in_memory(data(json!({ "oauth": previous })));
        let controller = AbortController::new();
        let (mark_started, started) = deferred();
        let (finish, blocked) = deferred();
        let refreshed = {
            let mut refreshed = previous.clone();
            refreshed["access"] = json!("refreshed");
            refreshed["expires"] = json!(date_now() + 60_000.0);
            credential(refreshed)
        };
        let pending = storage.modify(
            "oauth",
            Box::new(move |_| {
                async move {
                    let _ = mark_started.send(());
                    blocked.await;
                    Ok(Some(refreshed))
                }
                .boxed()
            }),
            with_signal(&controller),
        );

        started.await;
        controller.abort(None);
        assert!(is_abort_error(&pending.await.unwrap_err()));
        let competing_mutation = Calls::default();
        let competing = storage.modify(
            "other",
            {
                let competing_mutation = competing_mutation.clone();
                Box::new(move |_| {
                    competing_mutation.hit();
                    async { Ok(Some(api_key("other"))) }.boxed()
                })
            },
            none(),
        );
        sleep_ms(0).await;
        assert_eq!(competing_mutation.count(), 0);

        finish.send(()).unwrap();
        competing.await.unwrap();
        assert_eq!(competing_mutation.count(), 1);
        assert_eq!(
            storage.read("oauth", none()).await.unwrap(),
            Some(credential(previous))
        );
    }

    /// The `credentials` of "translates a credential-store refresh failure": the first `modify` rejects.
    struct FailingOnceStore {
        base: AuthStorage,
        fail_next_modify: Mutex<bool>,
    }

    #[async_trait::async_trait]
    impl CredentialStore for FailingOnceStore {
        async fn read(
            &self,
            provider_id: &str,
            _options: AuthOperationOptions,
        ) -> Result<Option<Credential>, AuthError> {
            self.base.read(provider_id, none()).await
        }

        async fn list(
            &self,
            _options: AuthOperationOptions,
        ) -> Result<Vec<CredentialInfo>, AuthError> {
            self.base.list(none()).await
        }

        fn modify(
            &self,
            provider_id: &str,
            f: ModifyCredentialFn,
            _options: AuthOperationOptions,
        ) -> BoxFuture<'static, Result<Option<Credential>, AuthError>> {
            let mut fail_next_modify = self.fail_next_modify.lock();
            if *fail_next_modify {
                *fail_next_modify = false;
                return async { Err(auth_error("credential store unavailable")) }.boxed();
            }
            self.base.modify(provider_id, f, none())
        }

        fn delete(
            &self,
            provider_id: &str,
            _options: AuthOperationOptions,
        ) -> BoxFuture<'static, Result<(), AuthError>> {
            self.base.delete(provider_id, none())
        }
    }

    #[tokio::test]
    async fn translates_a_credential_store_refresh_failure_and_allows_a_later_retry() {
        let provider_id = "oauth-provider";
        let base = AuthStorage::in_memory(data(json!({
            provider_id: {
                "type": "oauth",
                "access": "expired-access",
                "refresh": "refresh-token",
                "expires": 0,
            },
        })));
        let credentials = FailingOnceStore {
            base,
            fail_next_modify: Mutex::new(true),
        };
        let provider = Provider {
            id: provider_id.to_owned(),
            name: "OAuth Provider".to_owned(),
            auth: ProviderAuth {
                api_key: None,
                oauth: Some(OAuthAuth {
                    name: "OAuth".to_owned(),
                    is_subscription: None,
                    login_label: None,
                    login: Arc::new(|_, _| async { Err(auth_error("not used")) }.boxed()),
                    refresh: Arc::new(|mut credential, _| {
                        async move {
                            credential.access = "refreshed-access".to_owned();
                            credential.expires = date_now() + 60_000.0;
                            Ok(credential)
                        }
                        .boxed()
                    }),
                    to_auth: Arc::new(|credential| {
                        async move {
                            Ok(ModelAuth {
                                api_key: Some(credential.access),
                                ..ModelAuth::default()
                            })
                        }
                        .boxed()
                    }),
                }),
            },
            ..Provider::default()
        };
        let models = create_models(Some(CreateModelsOptions {
            credentials: Some(Arc::new(credentials)),
            ..CreateModelsOptions::default()
        }));
        models.set_provider(provider);

        let error = models
            .get_auth(AuthTarget::Provider(provider_id), None)
            .await
            .unwrap_err();
        assert_eq!(
            error.downcast_ref::<ModelsError>().map(|error| error.code),
            Some(ModelsErrorCode::Auth)
        );
        let result = models
            .get_auth(AuthTarget::Provider(provider_id), None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(result.auth.api_key.as_deref(), Some("refreshed-access"));
    }

    #[tokio::test]
    async fn does_not_overwrite_malformed_auth_files() {
        let fixture = Fixture::new();
        fixture.write_auth_json(json!({ "anthropic": { "type": "api_key", "key": "stored" } }));
        let storage = fixture.create();
        std::fs::write(&fixture.auth_json_path, "{invalid-json").unwrap();
        assert!(
            storage
                .modify("openai", modify_to(Some(api_key("new"))), none())
                .await
                .is_err()
        );
        assert_eq!(
            std::fs::read_to_string(&fixture.auth_json_path).unwrap(),
            "{invalid-json"
        );
    }
}
