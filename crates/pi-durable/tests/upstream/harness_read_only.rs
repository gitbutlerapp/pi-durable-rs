//! Port of packages/durable/test/harness-read-only.test.ts at upstream 0b251093e.
//!
//! A read-only Harness: a viewer of a session another process drives, such as a synced copy on another device.
//!
//! Deviations from upstream:
//! - Temporary directories are `tempfile` directories, removed when the test ends.
//! - `head()` reads the file with rusqlite, upstream's `DatabaseSync` beside every open handle.
//! - `rejects.toBeInstanceOf(ReadOnlySession)` downcasts the error to `ReadOnlySession`.
//! - The JSONL case waits for JSONL storage, which comes in phase 7.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use futures::FutureExt;
use parking_lot::Mutex;
use pi_ai::providers::faux::{
    FauxAssistantMessageOptions, RegisterFauxProviderOptions, faux_assistant_message,
};
use pi_durable::entries::USER_ENTRY;
use pi_durable::errors::ReadOnlySession;
use pi_durable::harness::live::LIVE_DOC;
use pi_durable::harness::types::{
    AgentChange, CommitValue, Conversation, ConversationCreateOptions, Harness, HarnessModels,
    HarnessOptions, ModelRef, OnWake, RootOptions, SubmissionDraft, Wake, downcast_commit,
};
use pi_durable::ids::id_from_number;
use pi_durable::storage::sqlite::node::open_node_sqlite_storage;
use pi_durable::types::{ConversationOwnership, DocArgs, EntryDraft, Storage, TaskId};
use pi_js::AbortReason;
use serde_json::json;

use crate::chat_support::{
    ChatSetup, OpenChatOptions, OpenedChat, all_entries, chat_setup, open_chat, unanswered,
};
use crate::session_support::context;

fn sqlite_path(directory: &tempfile::TempDir) -> PathBuf {
    directory.path().join("session.sqlite")
}

fn temp_dir() -> tempfile::TempDir {
    tempfile::Builder::new()
        .prefix("pi-durable-read-only-")
        .tempdir()
        .expect("a temporary directory")
}

async fn sqlite(path: &Path) -> Arc<dyn Storage> {
    Arc::new(
        open_node_sqlite_storage(path, Default::default())
            .await
            .expect("the storage opens"),
    )
}

async fn open_read_only(
    path: &Path,
    setup: &ChatSetup,
    on_wake: Option<OnWake>,
) -> Arc<dyn Harness> {
    let reports = setup.reports.clone();
    <dyn Harness>::open(
        sqlite(path).await,
        HarnessOptions {
            telemetry: None,
            models: HarnessModels::Models(setup.models.clone()),
            identity: None,
            registry: setup.registry.clone(),
            settings: None,
            env: None,
            conversation_created: None,
            now: None,
            set_timer: None,
            on_wake,
            on_report: Some(Arc::new(move |report| {
                reports.lock().push(report.error);
                Ok(())
            })),
            read_only: Some(true),
        },
        &context(),
    )
    .await
    .expect("the viewer opens")
}

/// The next sequence the file would commit, read beside every open handle; `None` before the schema exists.
fn head(path: &Path) -> Option<i64> {
    let db = rusqlite::Connection::open(path).expect("the database opens");
    let exists: Option<i64> = db
        .query_row(
            "SELECT 1 FROM sqlite_master WHERE name = 'durable_metadata'",
            [],
            |row| row.get(0),
        )
        .ok();
    exists?;
    db.query_row(
        "SELECT next_seq FROM durable_metadata WHERE singleton = 1",
        [],
        |row| row.get(0),
    )
    .ok()
}

fn input(content: &str) -> SubmissionDraft {
    serde_json::from_value(json!({ "type": "input", "content": content })).expect("an input draft")
}

/// A session whose root generation is running in another Harness, still open, waiting for the model.
async fn running_session(path: &Path, setup: &ChatSetup) -> OpenedChat {
    let busy = unanswered();
    setup.faux.set_responses(vec![busy.step]);
    let driver = open_chat(sqlite(path).await, setup, OpenChatOptions::default())
        .await
        .unwrap();
    driver.root.submit(input("slow"), &context()).await.unwrap();
    busy.reached.await.unwrap();
    driver
}

/// The task of the conversation's current run, from `pi.live`.
async fn run_task(harness: &dyn Harness, conversation: &dyn Conversation) -> Option<TaskId> {
    let live = harness
        .snapshot(
            &LIVE_DOC.erased(),
            DocArgs::owned(conversation.id()),
            &context(),
        )
        .await
        .unwrap()?
        .to_value();
    let id = live.get("run")?.get("taskId")?.as_u64()?;
    Some(id_from_number(id))
}

async fn task_status(harness: &dyn Harness, id: TaskId) -> Option<String> {
    let record = harness.get_task(id, &context()).await.unwrap()?;
    let state = serde_json::to_value(&record.state).unwrap();
    state
        .get("status")
        .and_then(|status| status.as_str())
        .map(str::to_owned)
}

#[track_caller]
fn assert_read_only<T: std::fmt::Debug>(result: Result<T, AbortReason>) {
    match result {
        Ok(value) => panic!("expected ReadOnlySession, got {value:?}"),
        Err(error) => assert!(
            error.downcast_ref::<ReadOnlySession>().is_some(),
            "expected ReadOnlySession, got {error}"
        ),
    }
}

fn kinds(entries: &[pi_durable::types::EntryRecord]) -> Vec<String> {
    entries.iter().map(|entry| entry.kind.clone()).collect()
}

mod read_only_harness {
    use super::*;

    #[tokio::test]
    async fn opens_a_session_with_work_running_elsewhere_without_writing() {
        let directory = temp_dir();
        let path = sqlite_path(&directory);
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let driver = running_session(&path, &setup).await;
        let before = head(&path);
        let wakes: Arc<Mutex<Vec<Wake>>> = Arc::default();
        let kept = wakes.clone();

        let viewer = open_read_only(
            &path,
            &chat_setup(RegisterFauxProviderOptions::default()),
            Some(Arc::new(move |wake| {
                kept.lock().push(wake);
                Ok(())
            })),
        )
        .await;
        let root = viewer.root(&context(), None).await.unwrap();
        assert_eq!(
            kinds(&all_entries(root.as_ref(), None).await.unwrap()),
            std::slice::from_ref(&USER_ENTRY.kind)
        );
        let run = run_task(viewer.as_ref(), root.as_ref()).await;
        assert!(run.is_some());
        assert_eq!(
            task_status(viewer.as_ref(), run.unwrap()).await.as_deref(),
            Some("running")
        );
        let inspection = viewer.inspect(&context()).await.unwrap();
        assert_eq!(
            inspection.scheduling,
            pi_durable::harness::types::Scheduling::Paused
        );
        assert_eq!(
            viewer.wake(),
            Wake {
                active: false,
                at: None
            }
        );
        viewer.close(&context()).await.unwrap();

        assert_eq!(head(&path), before);
        assert!(wakes.lock().is_empty());
        driver.harness.close(&context()).await.unwrap();
    }

    // #11939: JSONL storage opened with its own `readOnly` writes nothing, not even recovery repairs.
    #[tokio::test]
    #[ignore = "phase 7: JSONL storage (storage/jsonl/); the app opens only SQLite storage (server/src/agent.ts, openNodeSqliteStorage)"]
    async fn opens_a_jsonl_session_with_work_running_elsewhere_without_writing() {
        // Upstream opens a JSONL session driven by another Harness, appends a torn line to `main.jsonl`, opens a
        // read-only viewer over JSONL storage opened with `readOnly`, reads the root's entries and its running run
        // task, closes the viewer, and checks that every file of the directory has its bytes as before. JSONL storage
        // (`packages/durable/src/storage/jsonl/`) is ported in phase 7, and this case with it.
    }

    #[tokio::test]
    async fn refuses_writes_and_scheduling_and_stays_usable() {
        let directory = temp_dir();
        let path = sqlite_path(&directory);
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        setup.faux.set_responses(vec![
            faux_assistant_message("one", FauxAssistantMessageOptions::default()).into(),
        ]);
        let driver = open_chat(sqlite(&path).await, &setup, OpenChatOptions::default())
            .await
            .unwrap();
        driver
            .root
            .submit(input("hi"), &context())
            .await
            .unwrap()
            .wait(&context())
            .await
            .unwrap();
        driver.harness.close(&context()).await.unwrap();
        let before = head(&path);

        let viewer_setup = chat_setup(RegisterFauxProviderOptions::default());
        let viewer = open_read_only(&path, &viewer_setup, None).await;
        let root = viewer.root(&context(), None).await.unwrap();
        let id = root.id();
        assert_read_only(
            root.commit(
                Box::new(move |tx| {
                    async move {
                        let entry = tx.append_entry(id, EntryDraft::new("app.note")).await?;
                        Ok(Box::new(entry) as CommitValue)
                    }
                    .boxed()
                }),
                &context(),
                None,
            )
            .await
            .map(|_| ()),
        );
        assert_read_only(root.submit(input("again"), &context()).await.map(|_| ()));
        assert_read_only(viewer.resume());
        assert_read_only(viewer.wait_for_idle(&context()).await);
        assert_read_only(root.abort(&context(), None).await);
        assert_read_only(
            viewer
                .create_conversation(
                    ConversationCreateOptions {
                        ownership: ConversationOwnership::Ownerless,
                        agent: None,
                        init: None,
                    },
                    &context(),
                )
                .await
                .map(|_| ()),
        );

        // Still healthy: reads work, and a commit that writes nothing succeeds.
        let nothing = root
            .commit(
                Box::new(|_tx| async { Ok(Box::new("nothing") as CommitValue) }.boxed()),
                &context(),
                None,
            )
            .await
            .unwrap();
        assert_eq!(downcast_commit::<&str>(nothing), Some("nothing"));
        assert_eq!(all_entries(root.as_ref(), None).await.unwrap().len(), 2);
        viewer.close(&context()).await.unwrap();
        assert_eq!(head(&path), before);
        assert!(viewer_setup.reports.lock().is_empty());
    }

    #[tokio::test]
    async fn refuses_to_create_the_root_of_an_empty_storage() {
        let directory = temp_dir();
        let path = sqlite_path(&directory);
        let viewer = open_read_only(
            &path,
            &chat_setup(RegisterFauxProviderOptions::default()),
            None,
        )
        .await;
        assert_read_only(
            viewer
                .root(
                    &context(),
                    Some(RootOptions {
                        agent: Some(AgentChange {
                            model: Some(Some(ModelRef {
                                provider: "faux".to_owned(),
                                model_id: "faux-1".to_owned(),
                            })),
                            ..Default::default()
                        }),
                        init: None,
                    }),
                )
                .await
                .map(|_| ()),
        );
        viewer.close(&context()).await.unwrap();
        assert_eq!(head(&path), Some(1));
    }

    #[tokio::test]
    async fn leaves_recovery_to_the_next_writable_open() {
        let directory = temp_dir();
        let path = sqlite_path(&directory);
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let driver = running_session(&path, &setup).await;
        let task_id = run_task(driver.harness.as_ref(), driver.root.as_ref())
            .await
            .expect("a running run");

        let viewer = open_read_only(
            &path,
            &chat_setup(RegisterFauxProviderOptions::default()),
            None,
        )
        .await;
        viewer.close(&context()).await.unwrap();

        // The writable open recovers the task once, as if the viewer had never opened it.
        let writer = open_chat(
            sqlite(&path).await,
            &chat_setup(RegisterFauxProviderOptions::default()),
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        let record = writer
            .harness
            .get_task(task_id, &context())
            .await
            .unwrap()
            .unwrap();
        let state = serde_json::to_value(&record.state).unwrap();
        assert_eq!(state.get("status"), Some(&json!("pending")));
        assert_eq!(record.restarts, Some(1));
        writer.harness.close(&context()).await.unwrap();
        driver.harness.close(&context()).await.unwrap();
    }
}
