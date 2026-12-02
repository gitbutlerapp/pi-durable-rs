//! Port of packages/coding-agent/test/models-store.test.ts at upstream 0b251093e.
//!
//! The cases share one temporary directory and one `models-store.json`, as upstream's do. Upstream runs them one
//! after another in a worker of their own; here [`shared`] serializes them, and the first store of the shared path
//! claims the process's shared read state, which upstream's first case does by running first. `vi.spyOn(lockfile,
//! "lock")` is [`LockSpy`] over `lockfile::stub_lock`, which holds for the test's thread; the cases run on
//! current-thread runtimes, so the reload task the store spawns sees the stub too.

mod filemodelsstore {
    use std::collections::VecDeque;
    use std::os::unix::fs::PermissionsExt;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, LazyLock};
    use std::time::Duration;

    use futures::FutureExt;
    use parking_lot::Mutex;
    use serde_json::{Value, json};
    use tokio::sync::{MutexGuard, oneshot};

    use pi_ai::models_store::{
        ModelsStore, ModelsStoreEntry, ModelsStoreError, ModelsStoreOperationOptions,
    };
    use pi_ai::types::{AnyModel, BaseModel};
    use pi_coding_agent::core::auth_storage::lockfile::{self, LockFn, LockOptions};
    use pi_coding_agent::core::models_store::FileModelsStore;
    use pi_js::abort::{AbortController, DomException};

    /// `sharedTempDir` and `sharedModelsPath`, made by `beforeAll`; the directory goes when the process ends.
    struct Shared {
        temp_dir: tempfile::TempDir,
        models_path: String,
    }

    static SHARED: LazyLock<Shared> = LazyLock::new(|| {
        let temp_dir = tempfile::Builder::new()
            .prefix("pi-models-store-shared-")
            .tempdir()
            .unwrap();
        let models_path = temp_dir
            .path()
            .join("models-store.json")
            .to_string_lossy()
            .into_owned();
        // Upstream's first case makes the first store of the file, which claims the shared read state.
        FileModelsStore::new(Some(&models_path)).unwrap();
        Shared {
            temp_dir,
            models_path,
        }
    });

    static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    /// One case at a time, with `afterEach(() => vi.restoreAllMocks())` when it ends.
    struct Fixture {
        _serial: MutexGuard<'static, ()>,
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            lockfile::stub_lock(None);
        }
    }

    async fn shared() -> (Fixture, &'static Shared) {
        let serial = SERIAL.lock().await;
        (Fixture { _serial: serial }, &SHARED)
    }

    impl Shared {
        fn path(&self, name: &str) -> String {
            self.temp_dir
                .path()
                .join(name)
                .to_string_lossy()
                .into_owned()
        }
    }

    fn model_json(provider: &str, id: &str) -> Value {
        json!({
            "id": id,
            "name": id,
            "api": "openai-completions",
            "provider": provider,
            "baseUrl": "https://example.test/v1",
            "reasoning": false,
            "input": ["text"],
            "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0 },
            "contextWindow": 1000,
            "maxTokens": 100,
        })
    }

    fn model(provider: &str, id: &str) -> AnyModel {
        pi_js::from_value(model_json(provider, id)).unwrap()
    }

    fn entry(models: Vec<AnyModel>, checked_at: Option<f64>) -> ModelsStoreEntry {
        ModelsStoreEntry {
            models,
            checked_at,
            ..ModelsStoreEntry::default()
        }
    }

    fn ids(entry: &Option<ModelsStoreEntry>) -> Option<Vec<String>> {
        entry.as_ref().map(|entry| {
            entry
                .models
                .iter()
                .map(|model| model.id().to_owned())
                .collect()
        })
    }

    fn with_signal(controller: &AbortController) -> ModelsStoreOperationOptions {
        ModelsStoreOperationOptions {
            signal: Some(controller.signal().clone()),
        }
    }

    /// `toMatchObject({ name: "AbortError" })`.
    fn is_abort_error(error: &ModelsStoreError) -> bool {
        match error {
            ModelsStoreError::Aborted(reason) => reason
                .downcast_ref::<DomException>()
                .is_some_and(|exception| exception.name == "AbortError"),
            ModelsStoreError::Store(_) => false,
        }
    }

    /// `vi.spyOn(lockfile, "lock")`: counts calls and calls the mock implementation, or the real lock.
    #[derive(Clone, Default)]
    struct LockSpy {
        calls: Arc<AtomicUsize>,
        implementation: Arc<Mutex<Option<LockFn>>>,
        once: Arc<Mutex<VecDeque<LockFn>>>,
    }

    impl LockSpy {
        fn install() -> Self {
            let spy = Self::default();
            let installed = spy.clone();
            lockfile::stub_lock(Some(Arc::new(move |file: &str, options: LockOptions| {
                installed.calls.fetch_add(1, Ordering::SeqCst);
                let implementation = installed
                    .once
                    .lock()
                    .pop_front()
                    .or_else(|| installed.implementation.lock().clone());
                match implementation {
                    Some(implementation) => implementation(file, options),
                    None => lockfile::original_lock(file, options),
                }
            })));
            spy
        }

        fn mock_implementation(self, implementation: LockFn) -> Self {
            *self.implementation.lock() = Some(implementation);
            self
        }

        fn calls(&self) -> usize {
            self.calls.load(Ordering::SeqCst)
        }
    }

    #[tokio::test]
    async fn persists_provider_catalogs_without_replacing_unrelated_providers() {
        let (_fixture, shared) = shared().await;
        let store = FileModelsStore::new(Some(&shared.models_path)).unwrap();

        store
            .write("one", &entry(vec![model("one", "m1")], Some(100.0)), None)
            .await
            .unwrap();
        store
            .write("two", &entry(vec![model("two", "m2")], Some(200.0)), None)
            .await
            .unwrap();

        let reloaded = FileModelsStore::new(Some(&shared.models_path)).unwrap();
        assert_eq!(
            ids(&reloaded.read("one", None).await.unwrap()),
            Some(vec!["m1".to_owned()])
        );
        assert_eq!(
            reloaded
                .read("one", None)
                .await
                .unwrap()
                .and_then(|entry| entry.checked_at),
            Some(100.0)
        );
        assert_eq!(
            ids(&reloaded.read("two", None).await.unwrap()),
            Some(vec!["m2".to_owned()])
        );

        reloaded.delete("one", None).await.unwrap();
        assert_eq!(reloaded.read("one", None).await.unwrap(), None);
        assert_eq!(
            ids(&reloaded.read("two", None).await.unwrap()),
            Some(vec!["m2".to_owned()])
        );
    }

    #[tokio::test]
    async fn preserves_the_mode_of_an_existing_models_file() {
        let (_fixture, shared) = shared().await;
        let managed_models_path = shared.path("managed-mode.json");
        std::fs::write(&managed_models_path, "{}").unwrap();
        std::fs::set_permissions(&managed_models_path, std::fs::Permissions::from_mode(0o660))
            .unwrap();
        let store = FileModelsStore::new(Some(&managed_models_path)).unwrap();

        store
            .write("one", &entry(vec![model("one", "m1")], Some(100.0)), None)
            .await
            .unwrap();

        let mode = std::fs::metadata(&managed_models_path)
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o660);
    }

    #[tokio::test]
    async fn coalesces_file_reloads_across_concurrent_readers_and_interleaved_storage_instances() {
        let (_fixture, shared) = shared().await;
        std::fs::write(
            &shared.models_path,
            pi_js::stringify(&json!({
                "one": { "models": [model_json("one", "old")] },
                "two": { "models": [model_json("two", "m2")] },
            })),
        )
        .unwrap();
        let first = FileModelsStore::new(Some(&shared.models_path)).unwrap();
        let second = FileModelsStore::new(Some(&shared.models_path)).unwrap();
        let lock_spy = LockSpy::install();

        let (c1, c2, c3) = (
            AbortController::new(),
            AbortController::new(),
            AbortController::new(),
        );
        let (o1, o2, o3) = (with_signal(&c1), with_signal(&c2), with_signal(&c3));
        let (one, two, missing) = tokio::join!(
            first.read("one", Some(&o1)),
            second.read("two", Some(&o2)),
            first.read("missing", Some(&o3)),
        );
        assert_eq!(ids(&one.unwrap()), Some(vec!["old".to_owned()]));
        assert_eq!(ids(&two.unwrap()), Some(vec!["m2".to_owned()]));
        assert_eq!(missing.unwrap(), None);
        assert_eq!(lock_spy.calls(), 1);

        assert_eq!(
            ids(&second.read("one", None).await.unwrap()),
            Some(vec!["old".to_owned()])
        );
        assert_eq!(lock_spy.calls(), 1);

        let other_path = shared.path("other-models-store.json");
        std::fs::write(&other_path, "{}").unwrap();
        let other = FileModelsStore::new(Some(&other_path)).unwrap();
        assert_eq!(other.read("one", None).await.unwrap(), None);
        assert_eq!(other.read("one", None).await.unwrap(), None);
        let third = FileModelsStore::new(Some(&shared.models_path)).unwrap();
        std::fs::write(
            &shared.models_path,
            pi_js::stringify(&json!({ "one": { "models": [model_json("one", "newest-model")] } })),
        )
        .unwrap();
        let (first_reload, third_reload) =
            tokio::join!(first.read("one", None), third.read("one", None));
        assert_eq!(
            ids(&first_reload.unwrap()),
            Some(vec!["newest-model".to_owned()])
        );
        assert_eq!(
            ids(&third_reload.unwrap()),
            Some(vec!["newest-model".to_owned()])
        );
        assert_eq!(lock_spy.calls(), 3);
    }

    #[tokio::test]
    async fn keeps_a_coalesced_reload_alive_while_another_reader_is_still_waiting() {
        let (_fixture, shared) = shared().await;
        std::fs::write(
            &shared.models_path,
            pi_js::stringify(&json!({ "one": { "models": [model_json("one", "stored")] } })),
        )
        .unwrap();
        let store = FileModelsStore::new(Some(&shared.models_path)).unwrap();
        let (grant_lock, lock_granted) = oneshot::channel::<()>();
        let lock_granted = lock_granted.shared();
        let release = Arc::new(AtomicUsize::new(0));
        let release_calls = release.clone();
        let lock_spy = LockSpy::install().mock_implementation(Arc::new(move |_, _| {
            let lock_granted = lock_granted.clone();
            let release_calls = release_calls.clone();
            async move {
                let _ = lock_granted.await;
                let release: lockfile::Release = Box::new(move || {
                    release_calls.fetch_add(1, Ordering::SeqCst);
                    async { Ok(()) }.boxed()
                });
                Ok(release)
            }
            .boxed()
        }));
        let first_controller = AbortController::new();
        let second_controller = AbortController::new();
        let first_options = with_signal(&first_controller);
        let second_options = with_signal(&second_controller);
        // Calling a JavaScript async function runs it to its first await: the first read starts the reload and
        // the second joins it.
        let mut first = std::pin::pin!(store.read("one", Some(&first_options)));
        let mut second = std::pin::pin!(store.read("one", Some(&second_options)));
        assert!(futures::poll!(first.as_mut()).is_pending());
        assert!(futures::poll!(second.as_mut()).is_pending());

        first_controller.abort(None);
        let first = first.await;
        assert!(first.as_ref().is_err_and(is_abort_error), "{first:?}");
        let _ = grant_lock.send(());
        let second = second.await;
        assert_eq!(ids(&second.unwrap()), Some(vec!["stored".to_owned()]));
        assert_eq!(lock_spy.calls(), 1);
        assert_eq!(release.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn cancels_a_catalog_write_waiting_for_a_held_file_lock_without_writing_later() {
        let (_fixture, shared) = shared().await;
        std::fs::write(
            &shared.models_path,
            pi_js::stringify(&json!({ "one": { "models": [model_json("one", "existing")] } })),
        )
        .unwrap();
        let store = FileModelsStore::new(Some(&shared.models_path)).unwrap();
        let release = lockfile::lock(
            &shared.models_path,
            LockOptions {
                realpath: Some(false),
                ..LockOptions::default()
            },
        )
        .await
        .unwrap();
        let controller = AbortController::new();
        let options = with_signal(&controller);
        let cancelled = entry(vec![model("two", "cancelled")], None);
        let mut pending = std::pin::pin!(store.write("two", &cancelled, Some(&options)));

        tokio::select! {
            result = pending.as_mut() => panic!("the write finished while the lock was held: {result:?}"),
            () = tokio::time::sleep(Duration::from_millis(10)) => {}
        }
        controller.abort(None);
        let result = pending.await;
        assert!(result.as_ref().is_err_and(is_abort_error), "{result:?}");
        release().await.unwrap();
        tokio::time::sleep(Duration::from_millis(150)).await;

        let stored: serde_json::Map<String, Value> =
            serde_json::from_str(&std::fs::read_to_string(&shared.models_path).unwrap()).unwrap();
        assert!(stored.contains_key("one"));
        assert!(!stored.contains_key("two"));
    }
}
