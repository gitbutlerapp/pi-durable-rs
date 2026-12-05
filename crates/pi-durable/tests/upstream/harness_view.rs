//! Port of packages/durable/test/harness-view.test.ts at upstream 867444aa6.
//!
//! Deviations from upstream:
//! - Commit callbacks of conversation handles return a `CommitValue`, taken back with `downcast_commit` ([`commit`]).
//! - `replay()` applies each frame's operations to the JSON of the view (`Json::from(ConversationView)`) and compares
//!   JSON values, as `applyImmutable` works on the view object upstream.
//! - A view's `entries` are an `Arc` list of `Arc` entries and its `docs` a map of `Json` documents. `toBe` on
//!   `entries` or on one entry is `Arc::ptr_eq`. `toBe` on a document compares `Json` identity with `same()`; `toBe`
//!   on the `docs` object checks that every document is the same `Json`.
//! - `expect(rebuilt).not.toBe(last)`: Rust counts the mounts with `ConversationViews::mount_count()`, which is 0 once
//!   the last watch stopped, so the next watch builds a new mount.
//! - `{ from: Number.NaN }` cannot be built: `EntryId` is an integer type, so the bound check has no such case.
//! - The WeakRef and `gc()` check holds a `Weak` of the first entry's `Arc`, which the views hold: the watch's
//!   revisions, the mount's window and the values of pending calls and listener arguments. Upstream's splice and
//!   replace operations hold the entry objects themselves, so its WeakRef also covers the operations; here an
//!   operation holds the entry's JSON (`Json`, a separate allocation), so the case also keeps a `Weak` of the JSON
//!   object of every entry every frame's operations delivered, and checks that none upgrades: no delivered, pending
//!   or folded call's operations are kept. Each round that one still upgrades drains again in place of `gc()`. The
//!   SQLite directory is a `tempfile` directory.
//! - `drained()` (`setTimeout(0)`) is [`flush`], which waits until the Harness core is idle, so the watch callbacks
//!   have run.
//! - The cases that record a watch's frames while the test makes commits run their bodies after the open through
//!   `Harness::run_on_core`, as upstream's run on the Harness's event loop: a caller off the core is only resumed
//!   before the core's next step (PORTING.md, "Runtime"), and each commit's frame must be published before the next
//!   commit enters. "publishes one frame per touching commit, whose operations rebuild every revision", whose commits
//!   the core makes, stays as it is.

use std::borrow::Borrow;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Weak};

use chord::context::with_abort_signal;
use chord::delta::{Json, JsonObject as DeltaObject, Op, Seg, apply_immutable};
use chord::watch::{WatchCall, WatchEnd};
use futures::FutureExt;
use futures::future::BoxFuture;
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_ai::providers::faux::{
    FauxAssistantMessageOptions, FauxResponseStep, RegisterFauxProviderOptions,
    faux_assistant_message, faux_text,
};
use pi_ai::types::{AssistantMessage, ModelThinkingLevel};
use pi_durable::documents::{AnyDocToken, define_doc};
use pi_durable::env::line_scan::RangeError;
use pi_durable::harness::agent::AGENT_DOC;
use pi_durable::harness::inbox::INBOX_DOC;
use pi_durable::harness::live::LIVE_DOC;
use pi_durable::harness::provider::PROVIDER_DOC;
use pi_durable::harness::types::{
    AgentChange, CommitValue, Conversation, ConversationCreateOptions, ConversationWatch, Harness,
    SubmissionDraft, downcast_commit,
};
use pi_durable::harness::usage::USAGE_DOC;
use pi_durable::harness::view::{ConversationView, ConversationWindow, conversation_views};
use pi_durable::storage::memory::MemoryStorage;
use pi_durable::storage::sqlite::node::open_node_sqlite_storage;
use pi_durable::types::{
    CommitChange, CommitObserver, CommitPublication, CommonDocDefinition, ConversationId,
    ConversationOwnership, ConversationParent, ConversationRecord, DocArgs, DocDefinition,
    DocumentCommitChange, DocumentFork, DocumentHistory, DocumentSemantics, DraftHead, EntryDraft,
    EntryId, EntryQuery, EntryRecord, JsonObject, Observer, Storage, TableCommitChange, Tx,
};
use pi_js::{AbortController, AbortReason};
use serde_json::{Value as JsonValue, json};

use crate::chat_support::{all_entries, chat_setup, open_chat, wait_for};
use crate::session_support::{ValueCall, context, flush, message, on_value, plain_error};
use crate::task_support::{aborted, deferred};

type Frame = ValueCall<ConversationView>;

const MOUNTED: [&str; 5] = ["pi.agent", "pi.inbox", "pi.live", "pi.provider", "pi.usage"];

/// A watch of a conversation, its acquisition revision, and every frame it delivered.
struct Recorded {
    initial: ConversationView,
    frames: Arc<Mutex<Vec<Frame>>>,
    watch: ConversationWatch,
}

impl Recorded {
    fn frames(&self) -> Vec<Frame> {
        self.frames.lock().clone()
    }

    async fn stop(&self) {
        self.watch.stop().await;
    }
}

/// Start a watch of `conversation` that records its acquisition revision and every delivered frame.
async fn record(conversation: &dyn Conversation, window: Option<ConversationWindow>) -> Recorded {
    let watch = conversation.watch(&context(), window).await.unwrap();
    let initial = watch.value();
    let frames: Arc<Mutex<Vec<Frame>>> = Arc::default();
    {
        let frames = frames.clone();
        watch
            .start(Arc::new(on_value(move |call: Frame, _| {
                frames.lock().push(call);
                async { Ok(()) }
            })))
            .unwrap();
    }
    Recorded {
        initial,
        frames,
        watch,
    }
}

/// A freshly built view of `conversation`, for comparing with an advanced one.
async fn fresh(
    conversation: &dyn Conversation,
    window: Option<ConversationWindow>,
) -> ConversationView {
    let watch = conversation.watch(&context(), window).await.unwrap();
    let value = watch.value();
    watch.stop().await;
    value
}

/// The view as committed state defines it, read without any mount: the newest `size` entries, the entry before them,
/// and the built-in documents.
async fn committed(
    harness: &dyn Harness,
    conversation: &dyn Conversation,
    record: ConversationRecord,
    size: usize,
) -> ConversationView {
    let mut docs = IndexMap::new();
    for token in [
        AGENT_DOC.erased(),
        LIVE_DOC.erased(),
        INBOX_DOC.erased(),
        PROVIDER_DOC.erased(),
        USAGE_DOC.erased(),
    ] {
        let value = harness
            .snapshot(&token, DocArgs::owned(conversation.id()), &context())
            .await
            .unwrap();
        if let Some(value) = value {
            docs.insert(token.definition.kind.clone(), value);
        }
    }
    let mut newest = conversation
        .entries(
            EntryQuery::new(conversation.id()),
            size + 1,
            None,
            &context(),
        )
        .await
        .unwrap()
        .items;
    let before = if newest.len() > size {
        newest.pop().map(|entry| entry.id)
    } else {
        None
    };
    newest.reverse();
    ConversationView {
        conversation: record,
        entries: newest.into_iter().map(Arc::new).collect(),
        before,
        docs,
    }
}

fn view_json(view: &ConversationView) -> JsonValue {
    Json::from(view.clone()).to_value()
}

/// Replay every frame's operations from `initial`, checking each delivered revision on the way.
fn replay(initial: &ConversationView, frames: &[Frame]) -> JsonValue {
    let mut value = Json::from(initial.clone());
    for frame in frames {
        value = apply_immutable(&value, &frame.ops).unwrap();
        assert_eq!(value.to_value(), view_json(&frame.value));
    }
    value.to_value()
}

fn ops_json(ops: &[Op]) -> Vec<JsonValue> {
    ops.iter().map(|op| op.to_json().to_value()).collect()
}

fn answer(text: &str) -> AssistantMessage {
    faux_assistant_message(faux_text(text), FauxAssistantMessageOptions::default())
}

/// Let watch callbacks, which run after the commit, catch up.
async fn drained() {
    flush().await;
}

/// Counts the stored commits that touch what a view of the conversation mounts.
struct Touches {
    id: ConversationId,
    count: AtomicUsize,
}

impl CommitObserver for Touches {
    fn advance(
        &self,
        publication: &CommitPublication,
        _context: &chord::context::Context,
    ) -> pi_durable::types::ObserverAdvance {
        let touched = publication.changes.iter().any(|change| match change {
            CommitChange::Table(TableCommitChange::Entry { value }) => {
                value.conversation_id == self.id
            }
            CommitChange::Document(DocumentCommitChange::Change {
                record,
                conversation_id,
                ops,
                ..
            }) => {
                *conversation_id == Some(self.id)
                    && MOUNTED.contains(&record.kind.as_str())
                    && !ops.is_empty()
            }
            _ => false,
        });
        if touched {
            self.count.fetch_add(1, Ordering::SeqCst);
        }
        Ok(None)
    }

    fn end(&self, _end: WatchEnd) -> Result<(), AbortReason> {
        Ok(())
    }
}

fn touches(harness: &dyn Harness, conversation: &dyn Conversation) -> Arc<Touches> {
    let counter = Arc::new(Touches {
        id: conversation.id(),
        count: AtomicUsize::new(0),
    });
    harness.observe_commits(counter.clone());
    counter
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

/// `conversation.commit((tx) => tx.appendEntry(conversation.id, draft), context)`.
async fn append(conversation: &dyn Conversation, draft: EntryDraft) -> EntryRecord {
    let id = conversation.id();
    commit(conversation, move |tx| {
        async move { tx.append_entry(id, draft).await }.boxed()
    })
    .await
    .unwrap()
}

fn kinds(view: &ConversationView) -> Vec<String> {
    view.entries
        .iter()
        .map(|entry| entry.kind.clone())
        .collect()
}

/// Every document of `a` is the same `Json` as `b`'s, and they have the same kinds.
fn same_docs(a: &ConversationView, b: &ConversationView) -> bool {
    a.docs.len() == b.docs.len()
        && a.docs
            .iter()
            .all(|(kind, doc)| b.docs.get(kind).is_some_and(|other| doc.same(other)))
}

fn ownerless() -> ConversationCreateOptions {
    ConversationCreateOptions {
        ownership: ConversationOwnership::Ownerless,
        agent: None,
        init: None,
    }
}

fn input(content: &str) -> SubmissionDraft {
    serde_json::from_value(json!({ "type": "input", "content": content })).expect("an input draft")
}

fn live_doc() -> AnyDocToken {
    LIVE_DOC.erased()
}

/// `(await tx.doc(LiveDoc, id)).tools = []`.
async fn clear_tools(tx: &dyn Tx, id: ConversationId) -> Result<(), AbortReason> {
    let draft = tx.doc(&live_doc(), DocArgs::owned(id), None).await?;
    draft
        .set("tools", Json::from(json!([])))
        .map_err(AbortReason::error)
}

mod conversation_view {
    use super::*;

    #[tokio::test]
    async fn hydrates_the_newest_entries_and_the_built_in_documents() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        setup.faux.set_responses(vec![answer("hello").into()]);
        let opened = open_chat(Arc::new(MemoryStorage::new()), &setup, Default::default())
            .await
            .unwrap();
        let (harness, root) = (opened.harness, opened.root);
        root.submit(input("hi"), &context())
            .await
            .unwrap()
            .wait(&context())
            .await
            .unwrap();
        let view = fresh(root.as_ref(), None).await;
        assert_eq!(
            serde_json::to_value(&view.conversation).unwrap(),
            json!({ "id": root.id().0 })
        );
        assert_eq!(
            owned(&view.entries),
            all_entries(root.as_ref(), None).await.unwrap()
        );
        assert_eq!(view.before, None);
        let mut keys: Vec<&str> = view.docs.keys().map(String::as_str).collect();
        keys.sort_unstable();
        assert_eq!(keys, MOUNTED);
        assert_eq!(view.docs["pi.live"].to_value(), json!({}));
        assert_eq!(view.docs["pi.inbox"].to_value(), json!({ "items": [] }));
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn publishes_one_frame_per_touching_commit_whose_operations_rebuild_every_revision() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let release = deferred::<()>();
        let step = {
            let release = release.promise.clone();
            FauxResponseStep::async_factory(move |_request, options, _state, _model| {
                let release = release.clone();
                let signal = options
                    .and_then(|options| options.base.signal.clone())
                    .expect("a generation's request has a signal");
                async move {
                    let outcome = tokio::select! {
                        released = release => released,
                        cancelled = aborted::<()>(signal) => cancelled,
                    };
                    match outcome {
                        Ok(()) => Ok(answer("a longer answer")),
                        Err(reason) => Err(Box::new(std::io::Error::other(reason.to_string()))
                            as pi_ai::types::ProviderError),
                    }
                }
            })
        };
        setup.faux.set_responses(vec![step]);
        let opened = open_chat(Arc::new(MemoryStorage::new()), &setup, Default::default())
            .await
            .unwrap();
        let (harness, root) = (opened.harness, opened.root);
        let recorded = record(root.as_ref(), None).await;
        let touching = touches(harness.as_ref(), root.as_ref());
        let submission = root.submit(input("hi"), &context()).await.unwrap();
        {
            let frames = recorded.frames.clone();
            wait_for(
                move || {
                    frames.lock().iter().any(|frame| {
                        frame.value.docs["pi.live"]
                            .get("generation")
                            .is_some_and(|generation| !generation.to_value().is_null())
                    })
                },
                None,
            )
            .await;
        }
        release.resolve(());
        submission.wait(&context()).await.unwrap();
        harness.wait_for_idle(&context()).await.unwrap();
        drained().await;
        let frames = recorded.frames();
        // One frame per stored commit, and one for the attempt, a deferred commit stored with the answer.
        assert_eq!(frames.len(), touching.count.load(Ordering::SeqCst) + 1);
        let last = replay(&recorded.initial, &frames);
        let length = last["entries"].as_array().unwrap().len();
        assert_eq!(
            last,
            view_json(
                &committed(
                    harness.as_ref(),
                    root.as_ref(),
                    recorded.initial.conversation.clone(),
                    length
                )
                .await
            )
        );
        assert!(
            ops_json(&frames[0].ops).iter().any(|op| {
                op[0] == json!("p")
                    && op[1] == json!(["entries"])
                    && op[2] == json!(0)
                    && op[3] == json!(0)
                    && op[4].as_array().is_some_and(|inserted| {
                        inserted.len() == 1 && inserted[0]["kind"] == json!("pi.user")
                    })
            }),
            "{:?}",
            ops_json(&frames[0].ops)
        );
        // Document operations keep their exact shape under the mount path.
        let all: Vec<JsonValue> = frames
            .iter()
            .flat_map(|frame| ops_json(&frame.ops))
            .collect();
        assert!(all.contains(&json!(["s", ["docs", "pi.live", "generation"], { "attempt": 1 }])));
        recorded.stop().await;
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn shares_unchanged_parts_between_revisions_and_skips_commits_that_touch_nothing_mounted()
    {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let opened = open_chat(Arc::new(MemoryStorage::new()), &setup, Default::default())
            .await
            .unwrap();
        let (harness, root) = (opened.harness, opened.root);
        // The body runs on the Harness's core, as upstream's runs on its event loop: each commit's frame is
        // published before the next commit enters.
        let on_core = harness.clone();
        on_core
            .run_on_core(move || async move {
                let other = harness
                    .create_conversation(ownerless(), &context())
                    .await
                    .unwrap();
                let recorded = record(root.as_ref(), None).await;
                append(other.as_ref(), EntryDraft::new("note")).await;
                root.configure(
                    AgentChange {
                        thinking_level: Some(Some(ModelThinkingLevel::High)),
                        ..AgentChange::default()
                    },
                    &context(),
                )
                .await
                .unwrap();
                append(root.as_ref(), EntryDraft::new("note")).await;
                drained().await;
                let frames = recorded.frames();
                assert_eq!(frames.len(), 2);
                assert_eq!(
                    ops_json(&frames[0].ops),
                    vec![json!(["s", ["docs", "pi.agent", "thinkingLevel"], "high"])]
                );
                assert!(Arc::ptr_eq(
                    &frames[0].value.entries,
                    &recorded.initial.entries
                ));
                assert!(frames[0].value.docs["pi.live"].same(&recorded.initial.docs["pi.live"]));
                assert!(same_docs(&frames[1].value, &frames[0].value));
                recorded.stop().await;
                harness.close(&context()).await.unwrap();
            })
            .await;
    }

    #[tokio::test]
    async fn keeps_head_markers_in_place_a_summary_and_a_reset_are_appended_entries() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let opened = open_chat(Arc::new(MemoryStorage::new()), &setup, Default::default())
            .await
            .unwrap();
        let (harness, root) = (opened.harness, opened.root);
        // The body runs on the Harness's core, as upstream's runs on its event loop: each append's frame is
        // published before the next append enters.
        let on_core = harness.clone();
        on_core
            .run_on_core(move || async move {
                append(root.as_ref(), EntryDraft::new("a")).await;
                let b = append(root.as_ref(), EntryDraft::new("b")).await;
                append(root.as_ref(), EntryDraft::new("c")).await;
                let recorded = record(root.as_ref(), None).await;
                let summary = append(
                    root.as_ref(),
                    EntryDraft {
                        head: Some(DraftHead::Entry(b.id)),
                        ..EntryDraft::new("summary")
                    },
                )
                .await;
                append(root.as_ref(), EntryDraft::new("d")).await;
                root.reset(None, &context()).await.unwrap();
                drained().await;
                let frames = recorded.frames();
                let kinds: Vec<Vec<String>> =
                    frames.iter().map(|frame| kinds(&frame.value)).collect();
                assert_eq!(
                    kinds,
                    vec![
                        vec!["a", "b", "c", "summary"],
                        vec!["a", "b", "c", "summary", "d"],
                        vec!["a", "b", "c", "summary", "d", "pi.reset"],
                    ]
                );
                assert_eq!(
                    ops_json(&frames[0].ops),
                    vec![json!([
                        "p",
                        ["entries"],
                        3,
                        0,
                        [serde_json::to_value(&summary).unwrap()]
                    ])]
                );
                // The summary's `head` tells a renderer where the entries it summarizes end.
                assert_eq!(frames[0].value.entries[3].head, Some(b.id));
                let last = replay(&recorded.initial, &frames);
                assert_eq!(
                    last,
                    view_json(
                        &committed(
                            harness.as_ref(),
                            root.as_ref(),
                            recorded.initial.conversation.clone(),
                            6
                        )
                        .await
                    )
                );
                recorded.stop().await;
                harness.close(&context()).await.unwrap();
            })
            .await;
    }

    #[tokio::test]
    async fn shows_a_fork_s_inherited_entries_in_id_order_its_head_markers_in_place() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let opened = open_chat(Arc::new(MemoryStorage::new()), &setup, Default::default())
            .await
            .unwrap();
        let (harness, root) = (opened.harness, opened.root);
        // The body runs on the Harness's core, as upstream's runs on its event loop: each commit's frame is
        // published before the next commit enters.
        let on_core = harness.clone();
        on_core
            .run_on_core(move || async move {
                let a = append(root.as_ref(), EntryDraft::new("a")).await;
                let b = append(root.as_ref(), EntryDraft::new("b")).await;
                let fork = root.fork(b.id, ownerless(), &context()).await.unwrap();
                let recorded = record(fork.as_ref(), None).await;
                append(
                    fork.as_ref(),
                    EntryDraft {
                        head: Some(DraftHead::Entry(b.id)),
                        ..EntryDraft::new("summary")
                    },
                )
                .await;
                drained().await;
                let frames = recorded.frames();
                let ids: Vec<EntryId> = recorded
                    .initial
                    .entries
                    .iter()
                    .map(|entry| entry.id)
                    .collect();
                assert_eq!(ids, vec![a.id, b.id]);
                assert_eq!(kinds(&frames[0].value), vec!["a", "b", "summary"]);
                assert_eq!(
                    frames[0].value,
                    committed(
                        harness.as_ref(),
                        fork.as_ref(),
                        recorded.initial.conversation.clone(),
                        3
                    )
                    .await
                );
                recorded.stop().await;
                harness.close(&context()).await.unwrap();
            })
            .await;
    }

    #[tokio::test]
    async fn shows_a_fork_s_inherited_entries_and_follows_only_the_fork_s_own_commits() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let opened = open_chat(Arc::new(MemoryStorage::new()), &setup, Default::default())
            .await
            .unwrap();
        let (harness, root) = (opened.harness, opened.root);
        // The body runs on the Harness's core, as upstream's runs on its event loop: each commit's frame is
        // published before the next commit enters.
        let on_core = harness.clone();
        on_core
            .run_on_core(move || async move {
                let first = append(root.as_ref(), EntryDraft::new("first")).await;
                let fork = root.fork(first.id, ownerless(), &context()).await.unwrap();
                let recorded = record(fork.as_ref(), None).await;
                assert_eq!(kinds(&recorded.initial), vec!["first"]);
                assert_eq!(
                    recorded.initial.conversation.parent,
                    Some(ConversationParent {
                        conversation_id: root.id(),
                        at: first.id,
                    })
                );
                append(root.as_ref(), EntryDraft::new("parent")).await;
                append(fork.as_ref(), EntryDraft::new("child")).await;
                drained().await;
                let frames: Vec<Vec<String>> = recorded
                    .frames()
                    .iter()
                    .map(|frame| kinds(&frame.value))
                    .collect();
                assert_eq!(frames, vec![vec!["first", "child"]]);
                recorded.stop().await;
                harness.close(&context()).await.unwrap();
            })
            .await;
    }

    #[tokio::test]
    async fn unmounts_a_retired_document_and_mounts_its_recreation_whole() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let opened = open_chat(Arc::new(MemoryStorage::new()), &setup, Default::default())
            .await
            .unwrap();
        let (harness, root) = (opened.harness, opened.root);
        // The body runs on the Harness's core, as upstream's runs on its event loop: each commit's frame is
        // published before the next commit enters.
        let on_core = harness.clone();
        on_core
            .run_on_core(move || async move {
                let recorded = record(root.as_ref(), None).await;
                let id = root.id();
                commit(root.as_ref(), move |tx| {
                    async move { tx.retire_doc(&live_doc(), DocArgs::owned(id)).await }.boxed()
                })
                .await
                .unwrap();
                commit(root.as_ref(), move |tx| clear_tools(tx, id).boxed())
                    .await
                    .unwrap();
                drained().await;
                let frames = recorded.frames();
                let ops: Vec<Vec<JsonValue>> =
                    frames.iter().map(|frame| ops_json(&frame.ops)).collect();
                assert_eq!(
                    ops,
                    vec![
                        vec![json!(["d", ["docs", "pi.live"]])],
                        vec![json!(["s", ["docs", "pi.live"], { "tools": [] }])],
                    ]
                );
                assert!(frames[0].value.docs.get("pi.live").is_none());
                recorded.stop().await;
                harness.close(&context()).await.unwrap();
            })
            .await;
    }

    #[tokio::test]
    async fn folds_undelivered_commits_into_one_call_whose_ops_reach_the_newest_view() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let opened = open_chat(Arc::new(MemoryStorage::new()), &setup, Default::default())
            .await
            .unwrap();
        let (harness, root) = (opened.harness, opened.root);
        let watch = root.watch(&context(), None).await.unwrap();
        let initial = watch.value();
        for _ in 0..101 {
            append(root.as_ref(), EntryDraft::new("note")).await;
        }
        let frames: Arc<Mutex<Vec<Frame>>> = Arc::default();
        {
            let frames = frames.clone();
            watch
                .start(Arc::new(on_value(move |call: Frame, _| {
                    frames.lock().push(call);
                    async { Ok(()) }
                })))
                .unwrap();
        }
        drained().await;
        let frames = frames.lock().clone();
        assert_eq!(frames.len(), 1);
        assert_ne!(frames[0].ops.first().map(Op::verb), Some("r"));
        assert_eq!(
            apply_immutable(&Json::from(initial.clone()), &frames[0].ops)
                .unwrap()
                .to_value(),
            view_json(&frames[0].value)
        );
        // The default window took 100 appends, then dropped its oldest 51 at the 101st, down to 50.
        assert_eq!(
            frames[0].value,
            committed(
                harness.as_ref(),
                root.as_ref(),
                initial.conversation.clone(),
                50
            )
            .await
        );
        watch.stop().await;
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn keeps_watches_of_one_conversation_independent_and_remounts_after_the_last_one_detaches()
     {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let opened = open_chat(Arc::new(MemoryStorage::new()), &setup, Default::default())
            .await
            .unwrap();
        let (harness, root) = (opened.harness, opened.root);
        // The body runs on the Harness's core, as upstream's runs on its event loop: each commit's frame is
        // published before the next commit enters.
        let on_core = harness.clone();
        on_core
            .run_on_core(move || async move {
                let kept = record(root.as_ref(), None).await;
                let recorded = record(root.as_ref(), None).await;
                append(root.as_ref(), EntryDraft::new("one")).await;
                drained().await;
                assert_eq!(kinds(&kept.frames().last().unwrap().value), vec!["one"]);
                recorded.stop().await;
                assert_eq!(recorded.frames().len(), 1);
                append(root.as_ref(), EntryDraft::new("two")).await;
                drained().await;
                let last = kept.frames().last().unwrap().value.clone();
                assert_eq!(kinds(&last), vec!["one", "two"]);
                kept.stop().await;
                // No observer is left, so the mount was dropped: a new observer builds a new revision from committed state.
                let views = conversation_views(&harness).unwrap();
                assert_eq!(views.mount_count(), 0);
                let rebuilt = fresh(root.as_ref(), None).await;
                assert_eq!(rebuilt, last);
                harness.close(&context()).await.unwrap();
            })
            .await;
    }

    #[tokio::test]
    async fn ends_watches_at_close_and_rejects_later_acquisition() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let opened = open_chat(Arc::new(MemoryStorage::new()), &setup, Default::default())
            .await
            .unwrap();
        let (harness, root) = (opened.harness, opened.root);
        let watch = root.watch(&context(), None).await.unwrap();
        harness.close(&context()).await.unwrap();
        assert_eq!(watch.closed().await, WatchEnd::Ended);
        assert!(watch.value().entries.is_empty());
        assert!(root.watch(&context(), None).await.is_err());
    }

    #[tokio::test]
    async fn rejects_an_acquisition_cancelled_or_closed_while_it_waits_for_the_session_line() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let opened = open_chat(Arc::new(MemoryStorage::new()), &setup, Default::default())
            .await
            .unwrap();
        let (harness, root) = (opened.harness, opened.root);
        let hold = || {
            let release = deferred::<()>();
            let released = release.promise.clone();
            let blocking = root.commit(
                Box::new(move |_tx: &dyn Tx| {
                    async move {
                        released.await?;
                        Ok(Box::new(()) as CommitValue)
                    }
                    .boxed()
                }),
                &context(),
                None,
            );
            (release, blocking)
        };
        let (release, blocking) = hold();
        let controller = AbortController::new();
        let cancelled = root.watch(&with_abort_signal(controller.signal(), &context()), None);
        controller.abort(Some(plain_error("cancelled")));
        release.resolve(());
        blocking.await.unwrap();
        let error = cancelled.await.err().expect("the acquisition is cancelled");
        assert!(message(&error).contains("cancelled"), "{error}");

        let (release, blocking) = hold();
        let closed_while_queued = root.watch(&context(), None);
        let closing = harness.close(&context());
        release.resolve(());
        blocking.await.unwrap();
        let error = closed_while_queued
            .await
            .err()
            .expect("the acquisition is rejected");
        assert!(message(&error).contains("Harness is closed"), "{error}");
        closing.await.unwrap();
    }

    #[tokio::test]
    async fn shares_one_mount_between_concurrent_observers_and_isolates_a_failing_listener() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let opened = open_chat(Arc::new(MemoryStorage::new()), &setup, Default::default())
            .await
            .unwrap();
        let (harness, root) = (opened.harness, opened.root);
        // The body runs on the Harness's core, as upstream's runs on its event loop: each append's frame is
        // published before the next append enters.
        let on_core = harness.clone();
        on_core
            .run_on_core(move || async move {
                let failing = root.watch(&context(), None).await.unwrap();
                let recorded = record(root.as_ref(), None).await;
                let shared = root.watch(&context(), None).await.unwrap();
                // Each observer has its own window; the documents are the mount's.
                assert_eq!(failing.value(), shared.value());
                assert!(same_docs(&failing.value(), &shared.value()));
                shared.stop().await;
                failing
                    .start(Arc::new(|_call: WatchCall<ConversationView>, _context| {
                        async { Err(plain_error("listener failed")) }.boxed()
                    }))
                    .unwrap();
                append(root.as_ref(), EntryDraft::new("one")).await;
                append(root.as_ref(), EntryDraft::new("two")).await;
                drained().await;
                assert_eq!(failing.closed().await.kind(), "listener_error");
                assert_eq!(recorded.frames().len(), 2);
                recorded.stop().await;
                harness.close(&context()).await.unwrap();
            })
            .await;
    }

    static OTHER: LazyLock<AnyDocToken> = LazyLock::new(|| {
        define_doc(DocDefinition::<JsonObject> {
            common: CommonDocDefinition {
                kind: "app.other".to_owned(),
                version: 1,
                migrate: None,
                checkpoint_when: Arc::new(|_, _, _| Ok(false)),
            },
            semantics: DocumentSemantics::Conversation {
                history: DocumentHistory::Latest,
                fork: DocumentFork::Initial,
            },
            initial: Arc::new(|| Ok(Json::from(json!({ "n": 0 })))),
            _value: std::marker::PhantomData,
        })
        .unwrap()
        .erased()
    });

    #[tokio::test]
    async fn publishes_one_frame_for_a_commit_that_appends_several_entries_and_edits_a_document() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let opened = open_chat(Arc::new(MemoryStorage::new()), &setup, Default::default())
            .await
            .unwrap();
        let (harness, root) = (opened.harness, opened.root);
        // The body runs on the Harness's core, as upstream's runs on its event loop: each commit's frame is
        // published before the next commit enters.
        let on_core = harness.clone();
        on_core
            .run_on_core(move || async move {
                let recorded = record(root.as_ref(), None).await;
                let id = root.id();
                commit(root.as_ref(), move |tx| {
                    async move {
                        tx.append_entry(id, EntryDraft::new("a")).await?;
                        clear_tools(tx, id).await?;
                        tx.append_entry(id, EntryDraft::new("b")).await?;
                        Ok(())
                    }
                    .boxed()
                })
                .await
                .unwrap();
                // A document that is not mounted publishes nothing.
                commit(root.as_ref(), move |tx| {
                    async move {
                        let draft = tx.doc(&OTHER, DocArgs::owned(id), None).await?;
                        draft
                            .set("n", Json::from(json!(1)))
                            .map_err(AbortReason::error)
                    }
                    .boxed()
                })
                .await
                .unwrap();
                drained().await;
                let frames = recorded.frames();
                assert_eq!(frames.len(), 1);
                assert_eq!(kinds(&frames[0].value), vec!["a", "b"]);
                assert_eq!(
                    replay(&recorded.initial, &frames),
                    view_json(
                        &committed(
                            harness.as_ref(),
                            root.as_ref(),
                            recorded.initial.conversation.clone(),
                            2
                        )
                        .await
                    )
                );
                recorded.stop().await;
                harness.close(&context()).await.unwrap();
            })
            .await;
    }
}

/// Append one entry of `kind` per commit; returns the entries.
async fn notes(conversation: &dyn Conversation, count: usize, kind: &str) -> Vec<EntryRecord> {
    let mut entries = Vec::new();
    for index in 0..count {
        entries.push(
            append(
                conversation,
                EntryDraft {
                    data: Some(json!(index)),
                    ..EntryDraft::new(kind)
                },
            )
            .await,
        );
    }
    entries
}

fn ids<E: Borrow<EntryRecord>>(entries: &[E]) -> Vec<EntryId> {
    entries.iter().map(|entry| entry.borrow().id).collect()
}

/// A view's entries as values, to compare with entries read from the conversation.
fn owned(entries: &[Arc<EntryRecord>]) -> Vec<EntryRecord> {
    entries
        .iter()
        .map(|entry| EntryRecord::clone(entry))
        .collect()
}

fn window(from: Option<EntryId>, min: Option<f64>, max: Option<f64>) -> Option<ConversationWindow> {
    Some(ConversationWindow { from, min, max })
}

fn is_range_error(error: &AbortReason) -> bool {
    error.downcast_ref::<RangeError>().is_some()
}

/// Weak references to the JSON objects of the entries `ops` deliver: the items a splice of `entries` inserts, and the
/// entries of a root replacement.
fn delivered_entries(ops: &[Op]) -> Vec<Weak<DeltaObject>> {
    let entries_path = [Seg::Key("entries".to_owned())];
    ops.iter()
        .flat_map(|op| match op {
            Op::Splice(path, _, _, items) if *path == entries_path => items.as_slice(),
            Op::Replace(value) => value
                .get("entries")
                .and_then(Json::as_array)
                .map_or(&[][..], Vec::as_slice),
            _ => &[],
        })
        .filter_map(|json| match json {
            Json::Object(object) => Some(Arc::downgrade(object)),
            _ => None,
        })
        .collect()
}

/// Records the values an observer of a view gets.
#[derive(Default)]
struct Changes(Mutex<Vec<ConversationView>>);

impl Observer<ConversationView> for Changes {
    fn advance(
        &self,
        call: WatchCall<ConversationView>,
        _context: &chord::context::Context,
    ) -> pi_durable::types::ObserverAdvance {
        if let WatchCall::Value { value, .. } = call {
            self.0.lock().push(value);
        }
        Ok(None)
    }

    fn end(&self, _end: WatchEnd) -> Result<(), AbortReason> {
        Ok(())
    }
}

mod conversation_view_window {
    use super::*;

    async fn open() -> (Arc<dyn Harness>, Arc<dyn Conversation>) {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let opened = open_chat(Arc::new(MemoryStorage::new()), &setup, Default::default())
            .await
            .unwrap();
        (opened.harness, opened.root)
    }

    #[tokio::test]
    async fn starts_with_the_newest_min_entries_and_the_entry_before_them_or_the_whole_short_transcript()
     {
        let (harness, root) = open().await;
        let written = notes(root.as_ref(), 10, "note").await;
        let view = fresh(root.as_ref(), window(None, Some(4.0), None)).await;
        assert_eq!(ids(&view.entries), ids(&written[6..]));
        assert_eq!(view.before, Some(written[5].id));
        // The default window: the newest 50, here all ten, starting the transcript.
        let all = fresh(root.as_ref(), None).await;
        assert_eq!(ids(&all.entries), ids(&written));
        assert_eq!(all.before, None);
        assert!(view_json(&all).get("before").is_none());
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn takes_appends_up_to_max_then_drops_its_oldest_in_one_splice_down_to_min() {
        let (harness, root) = open().await;
        // The body runs on the Harness's core, as upstream's runs on its event loop: each commit's frame is
        // published before the next commit enters.
        let on_core = harness.clone();
        on_core
            .run_on_core(move || async move {
                let written = notes(root.as_ref(), 4, "note").await;
                let recorded = record(root.as_ref(), window(None, Some(3.0), Some(5.0))).await;
                assert_eq!(ids(&recorded.initial.entries), ids(&written[1..]));
                let appended = notes(root.as_ref(), 3, "note").await;
                drained().await;
                let frames = recorded.frames();
                let lengths: Vec<usize> = frames
                    .iter()
                    .map(|frame| frame.value.entries.len())
                    .collect();
                assert_eq!(lengths, vec![4, 5, 3]);
                let (e5, e7) = (&appended[0], &appended[2]);
                let entry = |entry: &EntryRecord| serde_json::to_value(entry).unwrap();
                assert_eq!(
                    ops_json(&frames[0].ops),
                    vec![json!(["p", ["entries"], 3, 0, [entry(e5)]])]
                );
                assert_eq!(
                    ops_json(&frames[2].ops),
                    vec![
                        json!(["p", ["entries"], 5, 0, [entry(e7)]]),
                        json!(["p", ["entries"], 0, 3, []]),
                        json!(["s", ["before"], written[3].id.0]),
                    ]
                );
                assert_eq!(ids(&frames[2].value.entries), ids(&appended));
                assert_eq!(frames[2].value.before, Some(written[3].id));
                let last = replay(&recorded.initial, &frames);
                assert_eq!(
                    last,
                    view_json(
                        &committed(
                            harness.as_ref(),
                            root.as_ref(),
                            recorded.initial.conversation.clone(),
                            3
                        )
                        .await
                    )
                );
                // Entries that stay are the same entries: a splice moves them, it never copies them.
                assert!(Arc::ptr_eq(
                    &frames[2].value.entries[0],
                    &frames[1].value.entries[3]
                ));
                recorded.stop().await;
                harness.close(&context()).await.unwrap();
            })
            .await;
    }

    #[tokio::test]
    async fn keeps_the_newest_min_of_a_commit_that_appends_more_than_max_at_once() {
        let (harness, root) = open().await;
        // The body runs on the Harness's core, as upstream's runs on its event loop: each commit's frame is
        // published before the next commit enters.
        let on_core = harness.clone();
        on_core
            .run_on_core(move || async move {
                notes(root.as_ref(), 2, "note").await;
                let recorded = record(root.as_ref(), window(None, Some(2.0), Some(3.0))).await;
                let id = root.id();
                let burst = commit(root.as_ref(), move |tx| {
                    async move {
                        let mut entries = Vec::new();
                        for _ in 0..5 {
                            entries.push(tx.append_entry(id, EntryDraft::new("burst")).await?);
                        }
                        Ok(entries)
                    }
                    .boxed()
                })
                .await
                .unwrap();
                drained().await;
                let frames = recorded.frames();
                assert_eq!(frames.len(), 1);
                assert_eq!(ids(&frames[0].value.entries), ids(&burst[3..]));
                assert_eq!(frames[0].value.before, Some(burst[2].id));
                assert_eq!(
                    replay(&recorded.initial, &frames),
                    view_json(
                        &committed(
                            harness.as_ref(),
                            root.as_ref(),
                            recorded.initial.conversation.clone(),
                            2
                        )
                        .await
                    )
                );
                recorded.stop().await;
                harness.close(&context()).await.unwrap();
            })
            .await;
    }

    #[tokio::test]
    async fn starts_at_from_when_the_entries_since_fit_in_max_otherwise_at_the_newest_min() {
        let (harness, root) = open().await;
        let written = notes(root.as_ref(), 30, "note").await;
        let bounded = |from: EntryId| window(Some(from), Some(5.0), Some(10.0));
        // Ten entries since `from`: all of them, with the entry before `from`.
        let within = fresh(root.as_ref(), bounded(written[20].id)).await;
        assert_eq!(ids(&within.entries), ids(&written[20..]));
        assert_eq!(within.before, Some(written[19].id));
        // Fewer than `min` since `from`: only those.
        let short = fresh(root.as_ref(), bounded(written[28].id)).await;
        assert_eq!(ids(&short.entries), ids(&written[28..]));
        assert_eq!(short.before, Some(written[27].id));
        // Resuming after the newest entry: an empty window right after it.
        let resumed = fresh(root.as_ref(), bounded(EntryId(written[29].id.0 + 1))).await;
        assert!(resumed.entries.is_empty());
        assert_eq!(resumed.before, Some(written[29].id));
        // Eleven since `from`: more than `max`, so the newest `min`; `before` shows the client a gap.
        let beyond = fresh(root.as_ref(), bounded(written[19].id)).await;
        assert_eq!(ids(&beyond.entries), ids(&written[25..]));
        assert_eq!(beyond.before, Some(written[24].id));
        // From the transcript's start.
        let whole = fresh(root.as_ref(), window(Some(written[0].id), Some(40.0), None)).await;
        assert_eq!(ids(&whole.entries), ids(&written));
        assert_eq!(whole.before, None);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn advances_a_resumed_window_by_appends_from_its_start() {
        let (harness, root) = open().await;
        // The body runs on the Harness's core, as upstream's runs on its event loop: each commit's frame is
        // published before the next commit enters.
        let on_core = harness.clone();
        on_core
            .run_on_core(move || async move {
                let written = notes(root.as_ref(), 5, "note").await;
                let recorded = record(
                    root.as_ref(),
                    window(Some(EntryId(written[4].id.0 + 1)), None, None),
                )
                .await;
                let later = notes(root.as_ref(), 2, "note").await;
                drained().await;
                let frames = recorded.frames();
                let last = &frames.last().unwrap().value;
                assert_eq!(ids(&last.entries), ids(&later));
                assert_eq!(last.before, Some(written[4].id));
                assert_eq!(replay(&recorded.initial, &frames), view_json(last));
                recorded.stop().await;
                harness.close(&context()).await.unwrap();
            })
            .await;
    }

    #[tokio::test]
    async fn uses_from_only_for_the_first_value_a_from_past_the_newest_entry_starts_empty_and_takes_every_append()
     {
        let (harness, root) = open().await;
        // The body runs on the Harness's core, as upstream's runs on its event loop: each commit's frame is
        // published before the next commit enters.
        let on_core = harness.clone();
        on_core
            .run_on_core(move || async move {
                let written = notes(root.as_ref(), 3, "note").await;
                let from = EntryId(written[2].id.0 + 1000);
                let recorded = record(root.as_ref(), window(Some(from), None, None)).await;
                assert!(recorded.initial.entries.is_empty());
                assert_eq!(recorded.initial.before, Some(written[2].id));
                // An entry below `from` is still appended: the window continues from its attachment.
                let next = notes(root.as_ref(), 1, "note").await.remove(0);
                assert!(next.id < from);
                drained().await;
                let frames = recorded.frames();
                let last = &frames.last().unwrap().value;
                assert_eq!(owned(&last.entries), vec![next]);
                assert_eq!(last.before, Some(written[2].id));
                recorded.stop().await;
                harness.close(&context()).await.unwrap();
            })
            .await;
    }

    #[tokio::test]
    async fn rejects_window_bounds_that_are_not_integers_or_put_max_below_min() {
        let (harness, root) = open().await;
        for bounds in [
            window(None, Some(0.0), None),
            window(None, Some(1.5), None),
            window(None, Some(10.0), Some(9.0)),
        ] {
            let error = root
                .watch(&context(), bounds)
                .await
                .err()
                .expect("the window is rejected");
            assert!(is_range_error(&error), "{error}");
        }
        let error = harness
            .observe_conversation(
                root.id(),
                Arc::new(Changes::default()),
                &context(),
                window(None, None, Some(0.0)),
            )
            .await
            .err()
            .expect("the window is rejected");
        assert!(is_range_error(&error), "{error}");
        // `max` may equal `min`.
        root.watch(&context(), window(None, Some(3.0), Some(3.0)))
            .await
            .unwrap()
            .stop()
            .await;
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn gives_each_observer_its_own_window_over_one_mount() {
        let (harness, root) = open().await;
        // The body runs on the Harness's core, as upstream's runs on its event loop: each commit's frame is
        // published before the next commit enters.
        let on_core = harness.clone();
        on_core
            .run_on_core(move || async move {
                let written = notes(root.as_ref(), 6, "note").await;
                let changes = Arc::new(Changes::default());
                let observation = harness
                    .observe_conversation(
                        root.id(),
                        changes.clone(),
                        &context(),
                        window(None, Some(2.0), Some(3.0)),
                    )
                    .await
                    .unwrap();
                let wide = record(root.as_ref(), window(None, Some(5.0), None)).await;
                assert_eq!(ids(&observation.value.entries), ids(&written[4..]));
                assert_eq!(ids(&wide.initial.entries), ids(&written[1..]));
                let next = notes(root.as_ref(), 1, "note").await.remove(0);
                drained().await;
                let changes = changes.0.lock().clone();
                let with_next = |from: usize| {
                    let mut expected = ids(&written[from..]);
                    expected.push(next.id);
                    expected
                };
                assert_eq!(ids(&changes[0].entries), with_next(4));
                let wide_frames = wide.frames();
                assert_eq!(ids(&wide_frames[0].value.entries), with_next(1));
                assert!(same_docs(&changes[0], &wide_frames[0].value));
                observation.detach();
                wide.stop().await;
                harness.close(&context()).await.unwrap();
            })
            .await;
    }

    #[tokio::test]
    async fn bounds_an_overflow_replacement_by_max() {
        let (harness, root) = open().await;
        let watch = root
            .watch(&context(), window(None, Some(5.0), Some(6.0)))
            .await
            .unwrap();
        // Past 10,000 pending operations, the next call is one root replacement: here an append per commit, and a
        // splice and a `before` every other commit.
        for _ in 0..6000 {
            append(root.as_ref(), EntryDraft::new("note")).await;
        }
        let frames: Arc<Mutex<Vec<Frame>>> = Arc::default();
        {
            let frames = frames.clone();
            watch
                .start(Arc::new(on_value(move |call: Frame, _| {
                    frames.lock().push(call);
                    async { Ok(()) }
                })))
                .unwrap();
        }
        drained().await;
        let frames = frames.lock().clone();
        assert_eq!(frames.len(), 1);
        assert_eq!(
            ops_json(&frames[0].ops),
            vec![json!(["r", view_json(&frames[0].value)])]
        );
        assert!(frames[0].value.entries.len() <= 6);
        watch.stop().await;
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn lets_a_long_lived_watch_drop_the_entries_that_left_its_window() {
        // On SQLite, which keeps no entry objects, so only the watch can hold the first one.
        let directory = tempfile::Builder::new()
            .prefix("pi-durable-view-")
            .tempdir()
            .unwrap();
        let storage: Arc<dyn Storage> = Arc::new(
            open_node_sqlite_storage(&directory.path().join("session.sqlite"), Default::default())
                .await
                .unwrap(),
        );
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let opened = open_chat(storage, &setup, Default::default())
            .await
            .unwrap();
        let (harness, root) = (opened.harness, opened.root);
        let watch = root
            .watch(&context(), window(None, Some(5.0), Some(10.0)))
            .await
            .unwrap();
        // Upstream's splice and replace operations hold the entry objects themselves, so its one WeakRef also covers
        // the operations that delivered the first entry. Here an operation holds the entry's JSON instead: keep a weak
        // reference to the JSON of every entry every frame's operations delivered.
        let first: Arc<Mutex<Option<Weak<EntryRecord>>>> = Arc::default();
        let delivered: Arc<Mutex<Vec<Weak<DeltaObject>>>> = Arc::default();
        let count = Arc::new(AtomicUsize::new(0));
        {
            let (first, delivered, count) = (first.clone(), delivered.clone(), count.clone());
            watch
                .start(Arc::new(on_value(move |call: Frame, _| {
                    count.store(call.value.entries.len(), Ordering::SeqCst);
                    delivered.lock().extend(delivered_entries(&call.ops));
                    let mut first = first.lock();
                    if first.is_none()
                        && let Some(entry) = call.value.entries.first()
                    {
                        *first = Some(Arc::downgrade(entry));
                    }
                    async { Ok(()) }
                })))
                .unwrap();
        }
        notes(root.as_ref(), 1, "note").await;
        {
            let first = first.clone();
            wait_for(move || first.lock().is_some(), None).await;
        }
        notes(root.as_ref(), 200, "note").await;
        drained().await;
        assert!(count.load(Ordering::SeqCst) <= 10);
        let first = first.lock().clone().expect("the first entry was delivered");
        let delivered = delivered.lock().clone();
        assert!(
            delivered.len() >= 201,
            "{} entries delivered",
            delivered.len()
        );
        let held = || {
            delivered
                .iter()
                .filter(|json| json.upgrade().is_some())
                .count()
        };
        for _ in 0..3 {
            if first.upgrade().is_none() && held() == 0 {
                break;
            }
            drained().await;
        }
        assert!(first.upgrade().is_none());
        // No delivered or pending operation is kept, the first frame's included.
        assert_eq!(held(), 0);
        watch.stop().await;
        harness.close(&context()).await.unwrap();
    }
}
