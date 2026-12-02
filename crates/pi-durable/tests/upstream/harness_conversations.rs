//! Port of packages/durable/test/harness-conversations.test.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - Temporary directories are `tempfile` directories, removed when the test ends (upstream's `afterEach`).
//! - Documents are read as JSON (`snapshot()` of the erased token); `expect.stringMatching(UUID_V7)` checks the
//!   `sessionId` against the same pattern.
//! - Commit callbacks of conversation handles return a `CommitValue`, taken back with `downcast_commit` ([`commit`]);
//!   `Harness.commit()` is `Session::commit` of the Harness behind the handle ([`harness_commit`]).
//! - `init: () => expect.unreachable()` is an init that panics.
//! - `grandchild.entries({ ..., conversationId: root.id } as never, ...)` passes the root's ID in `EntryQuery`, which
//!   `entries()` ignores.

use std::sync::{Arc, LazyLock};

use chord::delta::Json;
use futures::FutureExt;
use futures::future::BoxFuture;
use parking_lot::Mutex;
use pi_ai::models::create_models;
use pi_ai::types::{Message, ModelThinkingLevel, UserMessageContent};
use pi_durable::documents::{AnyDocToken, define_doc};
use pi_durable::entries::define_entry;
use pi_durable::harness::agent::{AGENT_DOC, configure};
use pi_durable::harness::harness::harness_impl;
use pi_durable::harness::live::LIVE_DOC;
use pi_durable::harness::provider::PROVIDER_DOC;
use pi_durable::harness::registry::create_registry;
use pi_durable::harness::types::{
    AgentChange, CommitValue, Conversation, ConversationCreateOptions, ConversationInit, Harness,
    HarnessModels, HarnessOptions, ModelRef, RootOptions, ToolsChange, downcast_commit,
};
use pi_durable::session::session::create_session;
use pi_durable::storage::memory::MemoryStorage;
use pi_durable::storage::sqlite::node::open_node_sqlite_storage;
use pi_durable::tasks::define_task;
use pi_durable::types::Id as _;
use pi_durable::types::{
    CommonDocDefinition, ConversationId, ConversationOwnership, Cursor, DocArgs, DocDefinition,
    DocumentFork, DocumentHistory, DocumentSemantics, EntryDraft, EntryId, EntryQuery, EntryRecord,
    JsonObject, PhaseHandler, ROOT_CONVERSATION_ID, ScanOrder, Session, Storage, Task,
    TaskDefinition, TaskId, TaskOptions, TaskOwnership, Tx,
};
use pi_js::AbortReason;
use regex::Regex;
use serde_json::{Value as JsonValue, json};

use crate::harness_support::{
    OpenHarnessOptions, OpenedHarness, add_tool, open_harness, tool, user,
};
use crate::session_support::{ControlledStorage, assert_throws, context, plain_error};

static UUID_V7: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new("^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$").unwrap()
});

fn sqlite_path(directory: &tempfile::TempDir) -> std::path::PathBuf {
    directory.path().join("session.sqlite")
}

fn temp_dir() -> tempfile::TempDir {
    tempfile::Builder::new()
        .prefix("pi-durable-harness-")
        .tempdir()
        .expect("a temporary directory")
}

async fn sqlite(path: &std::path::Path) -> Arc<dyn Storage> {
    Arc::new(
        open_node_sqlite_storage(path, Default::default())
            .await
            .expect("the storage opens"),
    )
}

static NOTE_DOC: LazyLock<AnyDocToken> = LazyLock::new(|| {
    define_doc(DocDefinition::<JsonObject> {
        common: CommonDocDefinition {
            kind: "test.note".to_owned(),
            version: 1,
            migrate: None,
            checkpoint_when: Arc::new(|_, _, _| Ok(false)),
        },
        semantics: DocumentSemantics::Conversation {
            history: DocumentHistory::Rewindable,
            fork: DocumentFork::AsOf,
        },
        initial: Arc::new(|| Ok(Json::from(json!({ "text": "" })))),
        _value: std::marker::PhantomData,
    })
    .unwrap()
    .erased()
});

fn agent_doc() -> AnyDocToken {
    AGENT_DOC.erased()
}

fn live_doc() -> AnyDocToken {
    LIVE_DOC.erased()
}

fn provider_doc() -> AnyDocToken {
    PROVIDER_DOC.erased()
}

/// A commit through a conversation handle, its value taken back as `T`.
async fn commit<T: Send + 'static>(
    conversation: &dyn Conversation,
    f: impl for<'t> FnOnce(&'t dyn Tx) -> BoxFuture<'t, Result<T, AbortReason>> + Send + 'static,
) -> Result<T, AbortReason> {
    let value = conversation
        .commit(
            Box::new(move |tx| async move { Ok(Box::new(f(tx).await?) as CommitValue) }.boxed()),
            &context(),
            None,
        )
        .await?;
    Ok(downcast_commit::<T>(value).expect("the commit's value"))
}

/// `harness.commit(change, context)`.
async fn harness_commit<T: Send + 'static>(
    harness: &dyn Harness,
    f: impl for<'t> FnOnce(&'t dyn Tx) -> BoxFuture<'t, Result<T, AbortReason>> + Send + 'static,
) -> Result<T, AbortReason> {
    harness_impl(harness)
        .expect("a Harness")
        .commit(Box::new(f), &context(), None)
        .await
}

async fn snapshot(
    harness: &dyn Harness,
    token: &AnyDocToken,
    id: ConversationId,
) -> Option<JsonValue> {
    harness
        .snapshot(token, DocArgs::owned(id), &context())
        .await
        .unwrap()
        .map(|value| value.to_value())
}

/// The draft text of `pi.agent`'s `field` in `tx`.
async fn agent_field(tx: &dyn Tx, id: ConversationId, field: &str) -> Option<JsonValue> {
    let draft = tx
        .doc(&agent_doc(), DocArgs::owned(id), None)
        .await
        .unwrap();
    draft.get(field).unwrap().map(|value| value.to_value())
}

async fn set_note(tx: &dyn Tx, id: ConversationId, text: &str) -> Result<(), AbortReason> {
    let draft = tx.doc(&NOTE_DOC, DocArgs::owned(id), None).await?;
    draft
        .set("text", Json::from(json!(text)))
        .map_err(AbortReason::error)
}

async fn note_text(tx: &dyn Tx, id: ConversationId) -> Result<String, AbortReason> {
    let draft = tx.doc(&NOTE_DOC, DocArgs::owned(id), None).await?;
    Ok(draft
        .get("text")
        .map_err(AbortReason::error)?
        .and_then(|value| value.to_value().as_str().map(str::to_owned))
        .unwrap_or_default())
}

fn message_draft(text: &str) -> EntryDraft {
    let mut draft = EntryDraft::new("message");
    draft.model = Some(vec![Message::User(user(text))]);
    draft
}

async fn append(conversation: &dyn Conversation, text: &str) -> EntryRecord {
    let id = conversation.id();
    let draft = message_draft(text);
    commit(conversation, move |tx| {
        async move { tx.append_entry(id, draft).await }.boxed()
    })
    .await
    .unwrap()
}

fn query(conversation: &dyn Conversation, order: Option<ScanOrder>) -> EntryQuery {
    EntryQuery {
        conversation_id: conversation.id(),
        min_entry_id: None,
        max_entry_id: None,
        order,
    }
}

fn text_of(entry: &EntryRecord) -> String {
    match entry.model.as_ref().and_then(|model| model.first()) {
        Some(Message::User(user)) => match &user.content {
            UserMessageContent::Text(text) => text.clone(),
            UserMessageContent::Blocks(_) => String::new(),
        },
        _ => String::new(),
    }
}

async fn all_entries(conversation: &dyn Conversation, order: Option<ScanOrder>) -> Vec<String> {
    let mut texts = Vec::new();
    let mut cursor: Option<Cursor> = None;
    loop {
        let page = conversation
            .entries(query(conversation, order), 2, cursor, &context())
            .await
            .unwrap();
        texts.extend(page.items.iter().map(text_of));
        cursor = page.next;
        if cursor.is_none() {
            break;
        }
    }
    texts
}

fn ownerless() -> ConversationCreateOptions {
    ConversationCreateOptions {
        ownership: ConversationOwnership::Ownerless,
        agent: None,
        init: None,
    }
}

fn thinking(level: ModelThinkingLevel) -> AgentChange {
    AgentChange {
        thinking_level: Some(Some(level)),
        ..Default::default()
    }
}

fn model(provider: &str, model_id: &str) -> ModelRef {
    ModelRef {
        provider: provider.to_owned(),
        model_id: model_id.to_owned(),
    }
}

fn unreachable_init() -> ConversationInit {
    Arc::new(|_, _| async { panic!("init must not run") }.boxed())
}

async fn tool_names(conversation: &dyn Conversation) -> Vec<String> {
    conversation
        .agent(&context())
        .await
        .unwrap()
        .tools
        .iter()
        .map(|each| each.name.clone())
        .collect()
}

fn write_types(writes: &[pi_durable::types::StorageWrite]) -> Vec<String> {
    writes
        .iter()
        .map(|write| {
            serde_json::to_value(write).unwrap()["type"]
                .as_str()
                .unwrap()
                .to_owned()
        })
        .collect()
}

async fn opened(storage: Arc<dyn Storage>, tools: &[&str]) -> OpenedHarness {
    open_harness(storage, tools, OpenHarnessOptions::default())
        .await
        .unwrap()
}

type JsonTask = Task<JsonValue, JsonValue, JsonValue, ()>;

/// A task whose one phase does nothing.
fn idle_task(name: &str, phase: &str) -> JsonTask {
    let mut phases: indexmap::IndexMap<String, PhaseHandler<JsonValue, JsonValue, JsonValue, ()>> =
        indexmap::IndexMap::new();
    phases.insert(
        phase.to_owned(),
        Arc::new(|_task, _runtime, _context| async { Ok(()) }.boxed()),
    );
    let checkpoint = json!({ "phase": phase });
    define_task(TaskDefinition {
        name: name.to_owned(),
        version: 1,
        initial: Arc::new(move |_| Ok(checkpoint.clone())),
        phases,
        abort: Arc::new(|_task, _runtime, _context| async { Ok(()) }.boxed()),
        migrate: None,
        hooks: None,
    })
    .unwrap()
}

#[track_caller]
fn assert_session_id(value: Option<JsonValue>) -> String {
    let value = value.expect("a provider document");
    let object = value.as_object().unwrap();
    assert_eq!(object.len(), 1, "unexpected provider document {value}");
    let id = object["sessionId"].as_str().unwrap().to_owned();
    assert!(UUID_V7.is_match(&id), "not a UUID v7: {id}");
    id
}

mod harness_root_and_conversations {
    use super::*;

    #[tokio::test]
    async fn creates_the_root_lazily_with_its_agent_change_and_init_in_one_commit() {
        let storage = Arc::new(ControlledStorage::new());
        let OpenedHarness { harness, .. } = opened(storage.clone(), &["read", "bash"]).await;
        assert_eq!(storage.commit_count(), 0);
        let root = harness
            .root(
                &context(),
                Some(RootOptions {
                    agent: Some(thinking(ModelThinkingLevel::High)),
                    init: Some(Arc::new(|tx, id| {
                        async move {
                            // The agent change applied before init.
                            assert_eq!(
                                agent_field(tx, id, "thinkingLevel").await,
                                Some(json!("high"))
                            );
                            set_note(tx, id, "root note").await
                        }
                        .boxed()
                    })),
                }),
            )
            .await
            .unwrap();
        assert_eq!(root.id(), ROOT_CONVERSATION_ID);
        assert_eq!(storage.commit_count(), 1);
        // Conversation, five built-in documents, and the init note.
        assert_eq!(
            write_types(&storage.commits.lock()[0]),
            [
                "conversation",
                "document.create",
                "document.create",
                "document.create",
                "document.create",
                "document.create",
                "document.create",
            ]
        );
        assert_eq!(
            snapshot(&*harness, &live_doc(), root.id()).await,
            Some(json!({}))
        );
        assert_session_id(snapshot(&*harness, &provider_doc(), root.id()).await);
        assert_eq!(
            snapshot(&*harness, &agent_doc(), root.id()).await,
            Some(json!({ "thinkingLevel": "high" }))
        );
        let agent = root.agent(&context()).await.unwrap();
        assert_eq!(agent.thinking_level, ModelThinkingLevel::High);
        assert_eq!(tool_names(root.as_ref()).await, ["read", "bash"]);
        assert_eq!(
            snapshot(&*harness, &NOTE_DOC, root.id()).await,
            Some(json!({ "text": "root note" }))
        );

        let again = harness
            .root(
                &context(),
                Some(RootOptions {
                    agent: Some(thinking(ModelThinkingLevel::Low)),
                    init: Some(unreachable_init()),
                }),
            )
            .await
            .unwrap();
        assert_eq!(again.id(), root.id());
        assert_eq!(storage.commit_count(), 1);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn keeps_root_and_conversation_identity_and_state_across_reopen() {
        let directory = temp_dir();
        let path = sqlite_path(&directory);
        let first = opened(sqlite(&path).await, &["read"]).await;
        let root = first.harness.root(&context(), None).await.unwrap();
        root.configure(
            AgentChange {
                model: Some(Some(model("anthropic", "claude"))),
                cwd: Some(Some("/repo".to_owned())),
                ..Default::default()
            },
            &context(),
        )
        .await
        .unwrap();
        let entry = append(root.as_ref(), "hello").await;
        let child = first
            .harness
            .create_conversation(ownerless(), &context())
            .await
            .unwrap();
        let fork = root.fork(entry.id, ownerless(), &context()).await.unwrap();
        let mut provider_session_ids = Vec::new();
        for conversation in [&root, &child, &fork] {
            provider_session_ids.push(
                snapshot(&*first.harness, &provider_doc(), conversation.id())
                    .await
                    .and_then(|value| value["sessionId"].as_str().map(str::to_owned)),
            );
        }
        // Regression coverage for #10424: a fork must not inherit its parent's provider identity.
        for session_id in &provider_session_ids {
            assert!(UUID_V7.is_match(session_id.as_deref().unwrap()));
        }
        assert_eq!(
            provider_session_ids
                .iter()
                .collect::<std::collections::HashSet<_>>()
                .len(),
            3
        );
        first.harness.close(&context()).await.unwrap();
        assert!(root.agent(&context()).await.is_err());

        // The new process installs nothing: the stored choices survive, the tools do not resolve.
        let second = opened(sqlite(&path).await, &[]).await;
        let reopened = second
            .harness
            .root(
                &context(),
                Some(RootOptions {
                    agent: None,
                    init: Some(unreachable_init()),
                }),
            )
            .await
            .unwrap();
        assert_eq!(reopened.id(), ROOT_CONVERSATION_ID);
        let agent = reopened.agent(&context()).await.unwrap();
        assert_eq!(agent.model, Some(model("anthropic", "claude")));
        assert_eq!(agent.cwd.as_deref(), Some("/repo"));
        assert!(agent.tools.is_empty());
        assert_eq!(all_entries(reopened.as_ref(), None).await, ["hello"]);
        assert_eq!(
            second
                .harness
                .conversation(child.id(), &context())
                .await
                .unwrap()
                .map(|conversation| conversation.id()),
            Some(child.id())
        );
        let mut reopened_ids = Vec::new();
        for id in [root.id(), child.id(), fork.id()] {
            reopened_ids.push(
                snapshot(&*second.harness, &provider_doc(), id)
                    .await
                    .and_then(|value| value["sessionId"].as_str().map(str::to_owned)),
            );
        }
        assert_eq!(reopened_ids, provider_session_ids);
        let reopened_fork = second
            .harness
            .conversation(fork.id(), &context())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(all_entries(reopened_fork.as_ref(), None).await, ["hello"]);
        assert_eq!(
            reopened_fork.agent(&context()).await.unwrap().model,
            Some(model("anthropic", "claude"))
        );
        assert!(
            second
                .harness
                .conversation(pi_durable::ids::id_from_number(999), &context())
                .await
                .unwrap()
                .is_none()
        );
        second.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn creates_independent_conversations_atomically_with_init_and_rolls_back_failures() {
        let storage = Arc::new(ControlledStorage::new());
        let OpenedHarness { harness, registry } = opened(storage.clone(), &["read"]).await;
        let created = harness
            .create_conversation(
                ConversationCreateOptions {
                    ownership: ConversationOwnership::Ownerless,
                    agent: None,
                    init: Some(Arc::new(|tx, id| {
                        async move {
                            tx.append_entry(id, message_draft("seed")).await?;
                            Ok(())
                        }
                        .boxed()
                    })),
                },
                &context(),
            )
            .await
            .unwrap();
        assert_eq!(storage.commit_count(), 1);
        assert_eq!(all_entries(created.as_ref(), None).await, ["seed"]);

        let before = storage.commit_count();
        assert_throws(
            harness
                .create_conversation(
                    ConversationCreateOptions {
                        ownership: ConversationOwnership::Ownerless,
                        agent: Some(thinking(ModelThinkingLevel::High)),
                        init: Some(Arc::new(|_, _| {
                            async { Err(plain_error("init failed")) }.boxed()
                        })),
                    },
                    &context(),
                )
                .await
                .map(|_| ()),
            "init failed",
        );
        assert_eq!(storage.commit_count(), before);

        // A conversation on the default selection follows installs live.
        add_tool(&registry, tool("bash", None), None);
        assert_eq!(tool_names(created.as_ref()).await, ["read", "bash"]);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn forks_at_a_concrete_entry_with_the_as_of_agent_and_applies_agent_and_init_overrides() {
        let OpenedHarness { harness, registry } =
            opened(Arc::new(MemoryStorage::new()), &["read"]).await;
        let legacy = tool("legacy", None);
        add_tool(&registry, legacy.clone(), None);
        let root = harness.root(&context(), None).await.unwrap();
        root.configure(thinking(ModelThinkingLevel::Low), &context())
            .await
            .unwrap();
        let at = append(root.as_ref(), "one").await;
        root.configure(
            AgentChange {
                thinking_level: Some(Some(ModelThinkingLevel::High)),
                tools: Some(Some(ToolsChange::Exactly(vec![tool("read", None)]))),
                ..Default::default()
            },
            &context(),
        )
        .await
        .unwrap();
        append(root.as_ref(), "two").await;

        let child = root.fork(at.id, ownerless(), &context()).await.unwrap();
        assert_eq!(
            snapshot(&*harness, &agent_doc(), child.id()).await,
            Some(json!({ "thinkingLevel": "low" }))
        );
        assert_eq!(all_entries(child.as_ref(), None).await, ["one"]);

        let overridden = root
            .fork(
                at.id,
                ConversationCreateOptions {
                    ownership: ConversationOwnership::Ownerless,
                    agent: Some(AgentChange {
                        thinking_level: Some(Some(ModelThinkingLevel::Minimal)),
                        tools: Some(Some(ToolsChange::Exactly(vec![legacy]))),
                        ..Default::default()
                    }),
                    init: Some(Arc::new(|tx, id| {
                        async move {
                            assert_eq!(
                                agent_field(tx, id, "thinkingLevel").await,
                                Some(json!("minimal"))
                            );
                            Ok(())
                        }
                        .boxed()
                    })),
                },
                &context(),
            )
            .await
            .unwrap();
        assert_eq!(
            snapshot(&*harness, &agent_doc(), overridden.id()).await,
            Some(json!({ "thinkingLevel": "minimal", "tools": ["legacy"] }))
        );
        assert_eq!(
            snapshot(&*harness, &agent_doc(), root.id()).await,
            Some(json!({ "thinkingLevel": "high", "tools": ["read"] }))
        );

        let unrelated = harness
            .create_conversation(ownerless(), &context())
            .await
            .unwrap();
        assert!(root.fork(at.id, ownerless(), &context()).await.is_ok());
        assert_throws(
            unrelated
                .fork(at.id, ownerless(), &context())
                .await
                .map(|_| ()),
            "is not visible",
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn paginates_fork_aware_history_through_deep_ancestor_caps_and_same_commit_prefixes() {
        let OpenedHarness { harness, .. } = opened(Arc::new(MemoryStorage::new()), &[]).await;
        let root = harness.root(&context(), None).await.unwrap();
        append(root.as_ref(), "r1").await;
        let root_id = root.id();
        let pair = commit(root.as_ref(), move |tx| {
            async move {
                Ok(vec![
                    tx.append_entry(root_id, message_draft("r2")).await?,
                    tx.append_entry(root_id, message_draft("r3")).await?,
                ])
            }
            .boxed()
        })
        .await
        .unwrap();
        let r2 = pair[0].clone();
        let child = root.fork(r2.id, ownerless(), &context()).await.unwrap();
        let c1 = append(child.as_ref(), "c1").await;
        append(child.as_ref(), "c2").await;
        let grandchild = child.fork(c1.id, ownerless(), &context()).await.unwrap();
        append(grandchild.as_ref(), "g1").await;

        assert_eq!(all_entries(root.as_ref(), None).await, ["r3", "r2", "r1"]);
        assert_eq!(
            all_entries(child.as_ref(), None).await,
            ["c2", "c1", "r2", "r1"]
        );
        assert_eq!(
            all_entries(grandchild.as_ref(), None).await,
            ["g1", "c1", "r2", "r1"]
        );
        // #10546
        assert_eq!(
            all_entries(grandchild.as_ref(), Some(ScanOrder::Ascending)).await,
            ["r1", "r2", "c1", "g1"]
        );
        let bounded = grandchild
            .entries(
                EntryQuery {
                    conversation_id: root.id(),
                    min_entry_id: Some(r2.id),
                    max_entry_id: Some(c1.id),
                    order: None,
                },
                10,
                None,
                &context(),
            )
            .await
            .unwrap();
        assert_eq!(
            bounded
                .items
                .iter()
                .map(|entry| entry.id)
                .collect::<Vec<EntryId>>(),
            [c1.id, r2.id]
        );
        let message = define_entry::<JsonValue>("message").unwrap();
        assert!(message.is(bounded.items.first()));
        assert!(!message.is(None));
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn binds_commits_and_task_creation_to_the_conversation() {
        let OpenedHarness { harness, .. } = opened(Arc::new(MemoryStorage::new()), &[]).await;
        let conversation = harness
            .create_conversation(ownerless(), &context())
            .await
            .unwrap();
        let task = idle_task("test.work", "run");
        let kept = task.clone();
        let task_id: TaskId = commit(conversation.as_ref(), move |tx| {
            async move {
                tx.create_task(
                    &kept,
                    json!({ "n": 1 }),
                    TaskOptions::new(TaskOwnership::Conversation),
                )
                .await
            }
            .boxed()
        })
        .await
        .unwrap();
        let record = harness_commit(&*harness, move |tx| {
            async move { tx.task(task_id).await }.boxed()
        })
        .await
        .unwrap();
        assert_eq!(
            record.map(|record| record.conversation_id),
            Some(conversation.id())
        );
        assert_throws(
            harness_commit(&*harness, move |tx| {
                async move {
                    tx.create_task(
                        &task,
                        json!({ "n": 2 }),
                        TaskOptions::new(TaskOwnership::Conversation),
                    )
                    .await
                }
                .boxed()
            })
            .await,
            "requires options.conversationId",
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn runs_conversationcreated_in_every_creating_commit_after_the_built_ins_and_before_agent_and_init()
     {
        let seen: Arc<Mutex<Vec<String>>> = Arc::default();
        let kept = seen.clone();
        let harness = <dyn Harness>::open(
            Arc::new(MemoryStorage::new()),
            HarnessOptions {
                telemetry: None,
                models: HarnessModels::Models(create_models(None)),
                identity: None,
                registry: create_registry::<pi_durable::harness::types::ToolRegistration>(),
                settings: None,
                env: None,
                conversation_created: Some(Arc::new(move |tx, conversation| {
                    let seen = kept.clone();
                    async move {
                        let cwd = agent_field(tx, conversation.id, "cwd").await;
                        let cwd = cwd
                            .as_ref()
                            .and_then(|cwd| cwd.as_str())
                            .unwrap_or("undefined")
                            .to_owned();
                        seen.lock().push(format!(
                            "{}:{}:{cwd}",
                            conversation.id.get(),
                            if conversation.parent.is_none() {
                                "new"
                            } else {
                                "fork"
                            },
                        ));
                        if note_text(tx, conversation.id).await?.is_empty() {
                            set_note(tx, conversation.id, "created").await?;
                        }
                        if cwd == "/fail" {
                            return Err(plain_error("no"));
                        }
                        Ok(())
                    }
                    .boxed()
                })),
                now: None,
                set_timer: None,
                on_wake: None,
                on_report: None,
                read_only: None,
            },
            &context(),
        )
        .await
        .unwrap();
        let kept = seen.clone();
        let root = harness
            .root(
                &context(),
                Some(RootOptions {
                    agent: Some(AgentChange {
                        cwd: Some(Some("/root".to_owned())),
                        ..Default::default()
                    }),
                    init: Some(Arc::new(move |tx, id| {
                        let seen = kept.clone();
                        async move {
                            let text = note_text(tx, id).await?;
                            seen.lock().push(format!("init:{text}"));
                            Ok(())
                        }
                        .boxed()
                    })),
                }),
            )
            .await
            .unwrap();
        // A raw creation in a commit, as in a tool, and a fork, which already has the asOf copies.
        let raw = harness_commit(&*harness, |tx| {
            async move {
                Ok(tx
                    .create_conversation(ConversationOwnership::Ownerless)
                    .await?
                    .id)
            }
            .boxed()
        })
        .await
        .unwrap();
        let entry = append(root.as_ref(), "hello").await;
        let fork = root.fork(entry.id, ownerless(), &context()).await.unwrap();
        let number = |id: ConversationId| id.get();
        assert_eq!(
            *seen.lock(),
            [
                format!("{}:new:undefined", number(root.id())),
                "init:created".to_owned(),
                format!("{}:new:undefined", number(raw)),
                format!("{}:fork:/root", number(fork.id())),
            ]
        );
        assert_eq!(
            snapshot(&*harness, &NOTE_DOC, raw).await,
            Some(json!({ "text": "created" }))
        );
        // A throw fails the creating commit.
        root.configure(
            AgentChange {
                cwd: Some(Some("/fail".to_owned())),
                ..Default::default()
            },
            &context(),
        )
        .await
        .unwrap();
        assert!(root.fork(entry.id, ownerless(), &context()).await.is_ok());
        let failing = append(root.as_ref(), "after").await;
        assert_throws(
            root.fork(failing.id, ownerless(), &context())
                .await
                .map(|_| ()),
            "no",
        );
        harness.close(&context()).await.unwrap();
    }
}

mod harness_agent {
    use super::*;

    #[tokio::test]
    async fn replaces_whole_fields_clears_them_with_null_and_leaves_undefined_fields_alone() {
        let OpenedHarness { harness, registry } = opened(Arc::new(MemoryStorage::new()), &[]).await;
        let read = tool("read", None);
        let bash = tool("bash", None);
        let edit = tool("edit", None);
        let mut coding = pi_durable::harness::types::Extension::new("coding");
        coding.tools = Some(vec![read.clone(), bash.clone(), edit.clone()]);
        registry.install(Arc::new(coding)).unwrap();
        let root = harness.root(&context(), None).await.unwrap();
        let agent_token = agent_doc();
        let stored = || snapshot(&*harness, &agent_token, root.id());
        let agent = root.agent(&context()).await.unwrap();
        assert_eq!(agent.thinking_level, ModelThinkingLevel::Off);
        assert_eq!(tool_names(root.as_ref()).await, ["read", "bash", "edit"]);
        assert_eq!(agent.model, None);

        let change = |change: AgentChange| {
            let root = root.clone();
            async move { root.configure(change, &context()).await.unwrap() }
        };
        change(AgentChange {
            model: Some(Some(model("openai", "gpt"))),
            thinking_level: Some(Some(ModelThinkingLevel::Medium)),
            ..Default::default()
        })
        .await;
        change(AgentChange {
            model: None,
            instructions: Some(Some("Be terse.".to_owned())),
            ..Default::default()
        })
        .await;
        assert_eq!(
            stored().await,
            Some(json!({
                "model": { "provider": "openai", "modelId": "gpt" },
                "thinkingLevel": "medium",
                "instructions": "Be terse.",
            }))
        );
        change(AgentChange {
            model: Some(None),
            instructions: Some(None),
            ..Default::default()
        })
        .await;
        assert_eq!(stored().await, Some(json!({ "thinkingLevel": "medium" })));

        let tools = |tools: Option<ToolsChange>| AgentChange {
            tools: Some(tools),
            ..Default::default()
        };
        change(tools(Some(ToolsChange::Remove(vec![edit.clone()])))).await;
        assert_eq!(tool_names(root.as_ref()).await, ["read", "bash"]);
        // A new filter replaces the old one: edit is offered again.
        change(tools(Some(ToolsChange::Remove(vec![bash.clone()])))).await;
        assert_eq!(tool_names(root.as_ref()).await, ["read", "edit"]);
        change(tools(Some(ToolsChange::Exactly(vec![
            edit.clone(),
            read.clone(),
        ]))))
        .await;
        assert_eq!(tool_names(root.as_ref()).await, ["edit", "read"]);
        change(tools(None)).await;
        assert_eq!(tool_names(root.as_ref()).await, ["read", "bash", "edit"]);
        // Names are stored without checking the registry.
        change(tools(Some(ToolsChange::Exactly(vec![
            tool("missing", None),
            read.clone(),
        ]))))
        .await;
        assert_eq!(
            stored().await.and_then(|value| value.get("tools").cloned()),
            Some(json!(["missing", "read"]))
        );
        assert_eq!(tool_names(root.as_ref()).await, ["read"]);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn gives_conversations_created_through_tx_their_documents_empty_an_owner_copy_or_the_fork_s_as_of_copy()
     {
        let OpenedHarness { harness, .. } = opened(Arc::new(MemoryStorage::new()), &["read"]).await;
        let root = harness
            .root(
                &context(),
                Some(RootOptions {
                    agent: Some(AgentChange {
                        model: Some(Some(model("faux", "m"))),
                        instructions: Some(Some("Main role.".to_owned())),
                        cwd: Some(Some("/repo".to_owned())),
                        ..Default::default()
                    }),
                    init: None,
                }),
            )
            .await
            .unwrap();
        let owner = idle_task("test.owner", "never");
        let (task_id, plain, owned) = commit(root.as_ref(), move |tx| {
            async move {
                let task_id = tx
                    .create_task(
                        &owner,
                        json!({}),
                        TaskOptions::new(TaskOwnership::Conversation),
                    )
                    .await?;
                let plain = tx
                    .create_conversation(ConversationOwnership::Ownerless)
                    .await?;
                let owned = tx
                    .create_conversation(ConversationOwnership::Task { task_id })
                    .await?;
                // The copy exists when createConversation() returns, so a configure() in the same callback overrides
                // it.
                assert_eq!(agent_field(tx, owned.id, "cwd").await, Some(json!("/repo")));
                configure(
                    tx,
                    owned.id,
                    &AgentChange {
                        cwd: Some(Some("/worktree".to_owned())),
                        ..Default::default()
                    },
                )
                .await?;
                Ok((task_id, plain.id, owned.id))
            }
            .boxed()
        })
        .await
        .unwrap();
        assert_eq!(
            snapshot(&*harness, &agent_doc(), plain).await,
            Some(json!({}))
        );
        assert_eq!(
            snapshot(&*harness, &live_doc(), plain).await,
            Some(json!({}))
        );
        let plain_session = assert_session_id(snapshot(&*harness, &provider_doc(), plain).await);
        let root_session = assert_session_id(snapshot(&*harness, &provider_doc(), root.id()).await);
        let owned_session = assert_session_id(snapshot(&*harness, &provider_doc(), owned).await);
        assert_ne!(owned_session, root_session);
        assert_eq!(
            snapshot(&*harness, &agent_doc(), owned).await,
            Some(json!({
                "model": { "provider": "faux", "modelId": "m" },
                "instructions": "Main role.",
                "cwd": "/worktree",
            }))
        );

        // A later owner change does not reach the child.
        root.configure(thinking(ModelThinkingLevel::High), &context())
            .await
            .unwrap();
        assert_eq!(
            snapshot(&*harness, &agent_doc(), owned)
                .await
                .and_then(|value| value.get("thinkingLevel").cloned()),
            None
        );

        // A task-owned fork keeps its as-of copy of its fork parent, not its owner's agent.
        let at = commit(root.as_ref(), move |tx| {
            async move { Ok(tx.append_entry(plain, EntryDraft::new("note")).await?.id) }.boxed()
        })
        .await
        .unwrap();
        let fork = commit(root.as_ref(), move |tx| {
            async move {
                Ok(tx
                    .fork_conversation(plain, at, ConversationOwnership::Task { task_id })
                    .await?
                    .id)
            }
            .boxed()
        })
        .await
        .unwrap();
        assert_eq!(
            snapshot(&*harness, &agent_doc(), fork).await,
            Some(json!({}))
        );
        assert_eq!(
            snapshot(&*harness, &live_doc(), fork).await,
            Some(json!({}))
        );
        let fork_session = assert_session_id(snapshot(&*harness, &provider_doc(), fork).await);
        assert_ne!(fork_session, plain_session);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn reads_an_absent_agent_for_conversations_a_plain_session_created_without_writing() {
        let storage = Arc::new(ControlledStorage::new());
        let session = create_session(storage.clone(), None);
        let id = session
            .commit(
                Box::new(|tx: &dyn Tx| {
                    async move {
                        Ok(tx
                            .create_conversation(ConversationOwnership::Ownerless)
                            .await?
                            .id)
                    }
                    .boxed()
                }),
                &context(),
                None,
            )
            .await
            .unwrap();
        let OpenedHarness { harness, .. } = opened(storage.clone(), &["read"]).await;
        let raw = harness.conversation(id, &context()).await.unwrap().unwrap();
        assert_eq!(snapshot(&*harness, &live_doc(), id).await, None);
        let commits = storage.commit_count();
        let agent = raw.agent(&context()).await.unwrap();
        assert_eq!(agent.thinking_level, ModelThinkingLevel::Off);
        assert_eq!(tool_names(raw.as_ref()).await, ["read"]);
        assert_eq!(storage.commit_count(), commits);
        raw.configure(thinking(ModelThinkingLevel::Low), &context())
            .await
            .unwrap();
        assert_eq!(
            snapshot(&*harness, &agent_doc(), id).await,
            Some(json!({ "thinkingLevel": "low" }))
        );
        harness.close(&context()).await.unwrap();
    }
}

mod harness_lifecycle {
    use super::*;

    #[tokio::test]
    async fn returns_stateless_handles_and_rejects_operations_after_close() {
        let OpenedHarness { harness, .. } = opened(Arc::new(MemoryStorage::new()), &[]).await;
        let root = harness.root(&context(), None).await.unwrap();
        let again = harness.root(&context(), None).await.unwrap();
        assert!(!std::ptr::eq(
            Arc::as_ptr(&again).cast::<()>(),
            Arc::as_ptr(&root).cast::<()>()
        ));
        assert_eq!(again.id(), root.id());
        harness.close(&context()).await.unwrap();
        assert_throws(
            harness.root(&context(), None).await.map(|_| ()),
            "is closed",
        );
        assert_throws(
            harness
                .create_conversation(ownerless(), &context())
                .await
                .map(|_| ()),
            "is closed",
        );
        assert_throws(
            harness
                .conversation(root.id(), &context())
                .await
                .map(|_| ()),
            "is closed",
        );
    }

    #[tokio::test]
    async fn forwards_generic_session_document_apis() {
        let OpenedHarness { harness, .. } = opened(Arc::new(MemoryStorage::new()), &[]).await;
        let root = harness.root(&context(), None).await.unwrap();
        let id = root.id();
        let entry = commit(root.as_ref(), move |tx| {
            async move {
                set_note(tx, id, "first").await?;
                tx.append_entry(id, message_draft("m")).await
            }
            .boxed()
        })
        .await
        .unwrap();
        harness_commit(&*harness, move |tx| {
            async move { set_note(tx, id, "second").await }.boxed()
        })
        .await
        .unwrap();
        assert_eq!(
            snapshot(&*harness, &NOTE_DOC, id).await,
            Some(json!({ "text": "second" }))
        );
        assert_eq!(
            harness
                .snapshot_as_of(&NOTE_DOC, DocArgs::owned(id), entry.id, &context())
                .await
                .unwrap()
                .map(|value| value.to_value()),
            Some(json!({ "text": "first" }))
        );
        let watch = harness
            .watch_doc(&NOTE_DOC, DocArgs::owned(id), &context())
            .await
            .unwrap();
        assert_eq!(
            watch.as_ref().map(|watch| watch.value().to_value()),
            Some(json!({ "text": "second" }))
        );
        if let Some(watch) = watch {
            watch.stop().await;
        }
        harness.close(&context()).await.unwrap();
    }
}
