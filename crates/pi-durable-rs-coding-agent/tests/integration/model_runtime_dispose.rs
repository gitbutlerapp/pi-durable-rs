//! `ModelRuntime::dispose()` with an OAuth refresh in flight: an expired login in an auth.json file and a token
//! endpoint whose response the test releases. A file, not the in-memory store, as reads of the in-memory store wait
//! for a write in progress. Each wait on the flow is bounded by [`TEST_TIMEOUT`].

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures::FutureExt;
use futures::future::{MaybeDone, maybe_done};
use pi_durable_rs_ai::auth::types::{
    AuthOperationOptions, Credential, CredentialStore, ModelAuth, OAuthAuth, OAuthCredential,
    ProviderAuth, auth_error,
};
use pi_durable_rs_ai::models::{AuthTarget, Models, ModelsRefreshOptions, Provider};
use pi_durable_rs_ai::types::{Model, ModelInputModality};
use pi_durable_rs_coding_agent::core::auth_storage::AuthStorage;
use pi_durable_rs_coding_agent::core::auth_storage::lockfile::{self, LockOptions};
use pi_durable_rs_coding_agent::core::model_runtime::{CreateModelRuntimeOptions, ModelRuntime};
use tokio::sync::{Notify, watch};

const PROVIDER_ID: &str = "rotating-oauth";

/// The hang guard of each wait.
const TEST_TIMEOUT: Duration = Duration::from_secs(120);

async fn within<F: Future>(what: &str, future: F) -> F::Output {
    tokio::time::timeout(TEST_TIMEOUT, future)
        .await
        .unwrap_or_else(|_| panic!("{what} did not happen within {TEST_TIMEOUT:?}"))
}

fn now() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as f64
}

/// The login, its file and the token endpoint the test controls.
struct RotatingLogin {
    _dir: tempfile::TempDir,
    credentials: Arc<AuthStorage>,
    refresh_count: Arc<AtomicUsize>,
    refresh_started: Arc<Notify>,
    respond: watch::Sender<bool>,
}

impl RotatingLogin {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let auth_path = dir.path().join("auth.json");
        std::fs::write(
            &auth_path,
            serde_json::json!({
                PROVIDER_ID: {
                    "type": "oauth",
                    "access": "old-access",
                    "refresh": "old-refresh",
                    "expires": now() - 1000.0,
                }
            })
            .to_string(),
        )
        .unwrap();
        let credentials =
            Arc::new(AuthStorage::create(Some(&auth_path.to_string_lossy())).unwrap());
        Self {
            _dir: dir,
            credentials,
            refresh_count: Arc::default(),
            refresh_started: Arc::default(),
            respond: watch::channel(false).0,
        }
    }

    fn provider(&self) -> Provider {
        let refresh_count = self.refresh_count.clone();
        let refresh_started = self.refresh_started.clone();
        let response = self.respond.subscribe();
        let model = Model {
            id: "model".into(),
            name: "Model".into(),
            api: "openai-completions".into(),
            provider: PROVIDER_ID.into(),
            base_url: "https://example.test/v1".into(),
            reasoning: false,
            input: vec![ModelInputModality::Text],
            context_window: 1000.0,
            max_tokens: 100.0,
            ..Model::default()
        };
        Provider {
            id: PROVIDER_ID.into(),
            name: PROVIDER_ID.into(),
            auth: ProviderAuth {
                api_key: None,
                oauth: Some(OAuthAuth {
                    name: "OAuth".into(),
                    is_subscription: None,
                    login_label: None,
                    signed_in_label: None,
                    login: Arc::new(|_, _| async { Err(auth_error("unused")) }.boxed()),
                    // The token endpoint has already spent "old-refresh" when this request is in flight.
                    refresh: Arc::new(move |credential, _signal| {
                        refresh_count.fetch_add(1, Ordering::SeqCst);
                        refresh_started.notify_one();
                        let mut response = response.clone();
                        async move {
                            response.wait_for(|respond| *respond).await.unwrap();
                            Ok(OAuthCredential {
                                access: "new-access".into(),
                                refresh: "new-refresh".into(),
                                expires: now() + 3_600_000.0,
                                ..credential
                            })
                        }
                        .boxed()
                    }),
                    to_auth: Arc::new(|credential: OAuthCredential| {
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
            get_models: Arc::new(move || Ok(vec![model.clone()])),
            // A catalog refresh that needs the credential, as for an extension provider, resolves (and so
            // refreshes) an expired one.
            refresh_models: Some(Arc::new(|_| async { Ok(()) }.boxed())),
            ..Provider::default()
        }
    }

    async fn model_runtime(&self) -> ModelRuntime {
        let runtime = ModelRuntime::create(CreateModelRuntimeOptions {
            credentials: Some(self.credentials.clone()),
            models_path: Some(None),
            allow_model_network: Some(false),
            ..CreateModelRuntimeOptions::default()
        })
        .await
        .unwrap();
        runtime.register_native_provider(self.provider()).unwrap();
        runtime
    }

    fn respond(&self) {
        self.respond.send_replace(true);
    }

    async fn stored(&self) -> OAuthCredential {
        match self
            .credentials
            .read(PROVIDER_ID, AuthOperationOptions::default())
            .await
            .unwrap()
        {
            Some(Credential::OAuth(credential)) => credential,
            other => panic!("expected an OAuth credential, got {other:?}"),
        }
    }
}

fn catalog_refresh() -> ModelsRefreshOptions {
    ModelsRefreshOptions {
        allow_network: Some(true),
        providers: Some(vec![PROVIDER_ID.to_owned()]),
        ..ModelsRefreshOptions::default()
    }
}

/// Lets the tasks that can run do so: the next macrotask, after work that is already runnable.
async fn settle() {
    tokio::time::sleep(Duration::from_millis(10)).await;
}

/// Counts the attempts to take the auth.json lock, through `lockfile::stub_lock`, until dropped. The stub holds for
/// the test's thread, where the tasks of its current-thread runtime run.
struct LockAttempts(watch::Receiver<usize>);

impl LockAttempts {
    fn install() -> LockAttempts {
        let (attempted, attempts) = watch::channel(0);
        lockfile::stub_lock(Some(Arc::new(move |file: &str, options: LockOptions| {
            attempted.send_modify(|count| *count += 1);
            lockfile::original_lock(file, options)
        })));
        LockAttempts(attempts)
    }

    /// How many times the lock was asked for so far.
    fn count(&self) -> usize {
        *self.0.borrow()
    }

    /// Waits until the lock was asked for `count` times in all.
    async fn reach(&mut self, what: &str, count: usize) {
        within(what, self.0.wait_for(|attempts| *attempts >= count))
            .await
            .unwrap();
    }
}

impl Drop for LockAttempts {
    fn drop(&mut self) {
        lockfile::stub_lock(None);
    }
}

#[tokio::test]
async fn dispose_waits_until_the_rotated_token_from_a_catalog_refresh_is_saved() {
    let login = RotatingLogin::new();
    let model_runtime = login.model_runtime().await;

    // A startup catalog refresh runs in the background and nothing awaits it before the runtime retires.
    let catalog_refresh = tokio::spawn({
        let model_runtime = model_runtime.clone();
        async move { model_runtime.refresh(catalog_refresh()).await }
    });
    within("the refresh start", login.refresh_started.notified()).await;

    let mut disposing = std::pin::pin!(maybe_done(model_runtime.dispose()));
    settle().await;
    assert!(futures::poll!(disposing.as_mut()).is_pending());

    login.respond();
    within("the dispose", disposing.as_mut()).await;
    assert!(matches!(*disposing, MaybeDone::Done(())));
    let stored = login.stored().await;
    assert_eq!(
        (stored.access.as_str(), stored.refresh.as_str()),
        ("new-access", "new-refresh")
    );
    assert_eq!(login.refresh_count.load(Ordering::SeqCst), 1);
    within("the catalog refresh", catalog_refresh)
        .await
        .unwrap();
}

#[tokio::test]
async fn a_disposed_model_runtime_starts_no_new_oauth_refresh() {
    let login = RotatingLogin::new();
    let model_runtime = login.model_runtime().await;

    within("the dispose", model_runtime.dispose()).await;
    // A background catalog refresh or a stale reference reaching the runtime after it retired.
    let refresh_result = model_runtime.refresh(catalog_refresh()).await;
    assert!(
        model_runtime
            .get_auth(AuthTarget::Provider(PROVIDER_ID), None)
            .await
            .is_err()
    );

    assert!(refresh_result.aborted);
    assert_eq!(login.refresh_count.load(Ordering::SeqCst), 0);
    assert_eq!(login.stored().await.refresh, "old-refresh");
}

#[tokio::test]
async fn a_refresh_waiting_for_the_auth_json_lock_when_its_model_runtime_retires_sends_no_token_request()
 {
    let login = RotatingLogin::new();
    let model_runtime = login.model_runtime().await;
    let mut lock_attempts = LockAttempts::install();
    let lock_held = Arc::new(Notify::new());
    let (release_lock, lock_released) = tokio::sync::oneshot::channel::<()>();
    // Another writer (another pi process, a login) holds the lock.
    let holder = login.credentials.modify(
        PROVIDER_ID,
        Box::new({
            let lock_held = lock_held.clone();
            move |_| {
                async move {
                    lock_held.notify_one();
                    lock_released.await.unwrap();
                    Ok(None)
                }
                .boxed()
            }
        }),
        AuthOperationOptions::default(),
    );
    let holder = tokio::spawn(holder);
    within("the lock", lock_held.notified()).await;
    let attempts_by_holder = lock_attempts.count();

    let auth = tokio::spawn({
        let model_runtime = model_runtime.clone();
        async move {
            model_runtime
                .get_auth(AuthTarget::Provider(PROVIDER_ID), None)
                .await
        }
    });
    // The refresh's modification waits for the lock from its first attempt on.
    lock_attempts
        .reach("the refresh's lock attempt", attempts_by_holder + 1)
        .await;
    let disposing = model_runtime.dispose();
    release_lock.send(()).unwrap();
    within("the lock holder", holder).await.unwrap().unwrap();

    assert!(within("the auth", auth).await.unwrap().is_err());
    within("the dispose", disposing).await;
    assert_eq!(login.refresh_count.load(Ordering::SeqCst), 0);
    assert_eq!(login.stored().await.refresh, "old-refresh");
}

#[tokio::test]
async fn a_model_runtime_not_disposed_refreshes_the_expired_token() {
    let login = RotatingLogin::new();
    let model_runtime = login.model_runtime().await;

    let auth = tokio::spawn({
        let model_runtime = model_runtime.clone();
        async move {
            model_runtime
                .get_auth(AuthTarget::Provider(PROVIDER_ID), None)
                .await
        }
    });
    within("the refresh start", login.refresh_started.notified()).await;
    login.respond();
    let auth = within("the auth", auth).await.unwrap().unwrap();
    assert_eq!(
        auth.and_then(|auth| auth.auth.api_key).as_deref(),
        Some("new-access")
    );
    within("the dispose", model_runtime.dispose()).await;
}
