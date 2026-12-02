//! Port of packages/durable/test/session-deferred-commits.test.ts at upstream 0b251093e.
//!
//! Deferred commits (`CommitPersistence`): what a deferred commit holds in memory, what stores it, and what Storage
//! and each kind of listener then sees.
//!
//! Deviations from upstream:
//! - Drafts are Chord's explicit draft handles (PORTING.md): `doc.text += "a"` reads the text and sets the longer
//!   string, which the tracker records as the same append op upstream's proxy records.
//! - `armed()` returns the delays of the armed timers, which is all upstream compares of them.
//! - "retains a held revision only until it is stored" checks the revision's reachability with a `Weak` reference to
//!   its root container, where upstream collects garbage and checks a `WeakRef`.

use std::marker::PhantomData;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock};

use chord::context::Context;
use chord::delta::{Draft, Json, apply_immutable};
use chord::json::TypeError;
use futures::FutureExt;
use parking_lot::Mutex;
use pi_durable::documents::{AnyDocToken, define_doc};
use pi_durable::errors::ReadOnlySession;
use pi_durable::session::session::{
    DocumentCacheSizes, ObservedCommit, SessionImpl, SessionOptions,
};
use pi_durable::session::transaction::Transaction;
use pi_durable::types::{
    CommitChange, CommitObserver, CommitOptions, CommitPersistence, CommitPublication,
    CommonDocDefinition, ConversationId, DocArgs, DocDefinition, DocumentAddress,
    DocumentCommitChange, DocumentContent, DocumentFork, DocumentHistory, DocumentId,
    DocumentObserver, DocumentPoint, DocumentReader, DocumentScope, DocumentSemantics, EntryDraft,
    JsonObject, Session, SessionEnd, SetTimer, Storage, StorageWrite, TimerCallback,
};
use pi_js::AbortReason;
use serde_json::json;

use crate::session_support::{
    ControlledStorage, ValueCall, assert_throws, change, context, create_conversation, flush,
    follow_commits, on_value, plain_error,
};

fn error(error: TypeError) -> AbortReason {
    AbortReason::error(error)
}

fn text_definition(
    kind: &str,
    version: u32,
    semantics: DocumentSemantics,
    initial: serde_json::Value,
    checkpoint_when: pi_durable::types::CheckpointWhen,
    migrate: Option<pi_durable::types::DocMigrate>,
) -> AnyDocToken {
    define_doc(DocDefinition::<JsonObject> {
        common: CommonDocDefinition {
            kind: kind.to_owned(),
            version,
            migrate,
            checkpoint_when,
        },
        semantics,
        initial: Arc::new(move || Ok(Json::from(initial.clone()))),
        _value: PhantomData,
    })
    .unwrap()
    .erased()
}

fn latest_initial() -> DocumentSemantics {
    DocumentSemantics::Conversation {
        history: DocumentHistory::Latest,
        fork: DocumentFork::Initial,
    }
}

/// A latest, initial-fork conversation document, the kind a deferred commit may hold.
static TEXT_DOC: LazyLock<AnyDocToken> = LazyLock::new(|| {
    text_definition(
        "test.deferred.text",
        1,
        latest_initial(),
        json!({ "text": "" }),
        Arc::new(|value, _, _| {
            if value.get("explode").and_then(Json::as_bool) == Some(true) {
                return Err(plain_error("checkpoint failed"));
            }
            Ok(value.get("base").and_then(Json::as_bool) == Some(true))
        }),
        None,
    )
});

/// `TextDoc` at version 2, which a reload migrates to.
static TEXT_DOC_V2: LazyLock<AnyDocToken> = LazyLock::new(|| {
    text_definition(
        "test.deferred.text",
        2,
        latest_initial(),
        json!({ "text": "", "migrated": true }),
        Arc::new(|_, _, _| Ok(false)),
        // `migrate()` gets the older version's untyped value: version 1's `Text`.
        Some(Arc::new(|value, _| {
            let mut migrated = value.to_value();
            migrated["migrated"] = json!(true);
            Ok(Json::from(migrated))
        })),
    )
});

static REWINDABLE_DOC: LazyLock<AnyDocToken> = LazyLock::new(|| {
    text_definition(
        "test.deferred.rewindable",
        1,
        DocumentSemantics::Conversation {
            history: DocumentHistory::Rewindable,
            fork: DocumentFork::AsOf,
        },
        json!({ "text": "" }),
        Arc::new(|_, _, _| Ok(false)),
        None,
    )
});

static CURRENT_FORK_DOC: LazyLock<AnyDocToken> = LazyLock::new(|| {
    text_definition(
        "test.deferred.current-fork",
        1,
        DocumentSemantics::Conversation {
            history: DocumentHistory::Latest,
            fork: DocumentFork::Current,
        },
        json!({ "text": "" }),
        Arc::new(|_, _, _| Ok(false)),
        None,
    )
});

static SESSION_TEXT_DOC: LazyLock<AnyDocToken> = LazyLock::new(|| {
    text_definition(
        "test.deferred.session",
        1,
        DocumentSemantics::Session,
        json!({ "text": "" }),
        Arc::new(|_, _, _| Ok(false)),
        None,
    )
});

/// Chord's `MAX_PENDING_OPS`: held operations past which a store writes the whole value.
const MAX_PENDING_OPS: usize = 10_000;

const DEFERRED: CommitOptions = CommitOptions {
    persistence: Some(CommitPersistence::Deferred { within_ms: None }),
};

const IMMEDIATE: CommitOptions = CommitOptions {
    persistence: Some(CommitPersistence::Immediate),
};

fn within(within_ms: f64) -> CommitOptions {
    CommitOptions {
        persistence: Some(CommitPersistence::Deferred {
            within_ms: Some(within_ms),
        }),
    }
}

/// What `observeCommits()` got.
#[derive(Clone, Default)]
struct Stored(Arc<Mutex<Vec<CommitPublication>>>);

impl Stored {
    fn len(&self) -> usize {
        self.0.lock().len()
    }

    fn last(&self) -> CommitPublication {
        self.0
            .lock()
            .last()
            .cloned()
            .expect("a commit was published")
    }

    fn all(&self) -> Vec<CommitPublication> {
        self.0.lock().clone()
    }
}

impl CommitObserver for Stored {
    fn advance(
        &self,
        publication: &CommitPublication,
        _context: &Context,
    ) -> pi_durable::types::ObserverAdvance {
        self.0.lock().push(publication.clone());
        Ok(None)
    }

    fn end(&self, _end: chord::watch::WatchEnd) -> Result<(), AbortReason> {
        Ok(())
    }
}

/// One foreground timer the Session armed.
struct Armed {
    callback: Mutex<Option<TimerCallback>>,
    delay_ms: f64,
    disarmed: AtomicBool,
    fired: AtomicBool,
}

impl Armed {
    fn live(&self) -> bool {
        !self.disarmed.load(Ordering::SeqCst) && !self.fired.load(Ordering::SeqCst)
    }
}

#[derive(Default)]
struct OpenOptions {
    retention_ms: Option<f64>,
    persist_within_ms: Option<f64>,
}

/// A Session over controlled storage with a manual clock and manual foreground timers (background ones are declined,
/// so commits evict), recording what `observeCommits()` and the Session's own observers get.
struct Opened {
    clock: Arc<Mutex<f64>>,
    storage: Arc<ControlledStorage>,
    session: Arc<SessionImpl>,
    stored: Stored,
    observed: Arc<Mutex<Vec<ObservedCommit>>>,
    conversation_id: ConversationId,
    record_id: DocumentId,
    timers: Arc<Mutex<Vec<Arc<Armed>>>>,
}

impl Opened {
    /// The delays of the timers armed and neither disarmed nor fired.
    fn armed(&self) -> Vec<f64> {
        self.timers
            .lock()
            .iter()
            .filter(|timer| timer.live())
            .map(|timer| timer.delay_ms)
            .collect()
    }

    /// Fire every armed timer and let the line run what they queued.
    async fn fire(&self) {
        let timers: Vec<Arc<Armed>> = self.timers.lock().clone();
        for timer in timers {
            if !timer.live() {
                continue;
            }
            timer.fired.store(true, Ordering::SeqCst);
            let callback = timer.callback.lock().take();
            if let Some(callback) = callback {
                callback();
            }
        }
        self.session
            .read_on_line(|_| async { Ok(()) }.boxed())
            .await
            .unwrap();
    }

    /// The number of batches admitted to Storage so far; `since()` returns the ones after it.
    fn mark(&self) -> usize {
        self.storage.commits.lock().len()
    }

    fn since(&self, from: usize) -> Vec<Vec<StorageWrite>> {
        self.storage.commits.lock()[from..].to_vec()
    }

    async fn stored_text(&self) -> Option<serde_json::Value> {
        stored_value(&self.storage, self.record_id).await
    }

    fn sizes(&self) -> DocumentCacheSizes {
        self.session.document_cache_sizes()
    }

    fn observed(&self) -> Vec<ObservedCommit> {
        self.observed.lock().clone()
    }
}

async fn stored_value(storage: &ControlledStorage, id: DocumentId) -> Option<serde_json::Value> {
    storage
        .document(id, DocumentPoint::Current, &context())
        .await
        .unwrap()
        .map(|document| document.value.to_value())
}

async fn open(options: OpenOptions) -> Opened {
    let clock = Arc::new(Mutex::new(1_000.0));
    let timers: Arc<Mutex<Vec<Arc<Armed>>>> = Arc::default();
    let set_timer: SetTimer = {
        let timers = timers.clone();
        Arc::new(move |callback, delay_ms, timer_options| {
            if timer_options.background {
                return Ok(None);
            }
            let timer = Arc::new(Armed {
                callback: Mutex::new(Some(callback)),
                delay_ms,
                disarmed: AtomicBool::new(false),
                fired: AtomicBool::new(false),
            });
            timers.lock().push(timer.clone());
            Ok(Some(Box::new(move || {
                timer.disarmed.store(true, Ordering::SeqCst);
            })))
        })
    };
    let storage = Arc::new(ControlledStorage::new());
    let retention = options.retention_ms.unwrap_or(600_000.0);
    let persist_within = options.persist_within_ms;
    let session = SessionImpl::new(
        storage.clone(),
        SessionOptions {
            now: Some({
                let clock = clock.clone();
                Arc::new(move || Ok(*clock.lock()))
            }),
            document_retention_ms: Some(Arc::new(move || Ok(Some(retention)))),
            set_timer: Some(set_timer),
            read_only: false,
            persist_within_ms: Some(Arc::new(move || Ok(persist_within))),
        },
    );
    let stored = Stored::default();
    session
        .try_observe_commits(Arc::new(stored.clone()))
        .unwrap();
    let observed: Arc<Mutex<Vec<ObservedCommit>>> = Arc::default();
    {
        let observed = observed.clone();
        follow_commits(&session, move |publication, _| {
            observed.lock().push(publication.clone());
        });
    }
    let conversation_id = create_conversation(&session).await;
    commit(&session, None, move |tx| {
        async move {
            tx.doc(&TEXT_DOC, DocArgs::owned(conversation_id), None)
                .await?;
            Ok(())
        }
        .boxed()
    })
    .await
    .unwrap();
    let record_id = storage
        .find_document(
            &address(conversation_id),
            DocumentPoint::Current,
            &context(),
        )
        .await
        .unwrap()
        .unwrap()
        .id;
    Opened {
        clock,
        storage,
        session,
        stored,
        observed,
        conversation_id,
        record_id,
        timers,
    }
}

fn address(conversation_id: ConversationId) -> DocumentAddress {
    DocumentAddress {
        kind: "test.deferred.text".to_owned(),
        scope: DocumentScope::Conversation { conversation_id },
        key: None,
    }
}

/// A commit whose callback gets the concrete transaction.
fn commit<T, F>(
    session: &SessionImpl,
    options: Option<CommitOptions>,
    f: F,
) -> futures::future::BoxFuture<'static, Result<T, AbortReason>>
where
    T: Send + 'static,
    F: for<'t> FnOnce(&'t Transaction) -> futures::future::BoxFuture<'t, Result<T, AbortReason>>
        + Send
        + 'static,
{
    session.commit_with(change(f), &context(), None, options)
}

/// `draft.text += text`.
fn append_to(draft: &Draft, text: &str) -> Result<(), AbortReason> {
    let current = draft
        .get("text")
        .map_err(error)?
        .and_then(|value| value.as_str().map(str::to_owned))
        .unwrap_or_default();
    draft.set("text", current + text).map_err(error)
}

fn append(
    session: &SessionImpl,
    conversation_id: ConversationId,
    text: &str,
    options: CommitOptions,
) -> futures::future::BoxFuture<'static, Result<(), AbortReason>> {
    let text = text.to_owned();
    commit(session, Some(options), move |tx| {
        async move {
            let doc = tx
                .doc(&TEXT_DOC, DocArgs::owned(conversation_id), None)
                .await?;
            append_to(&doc, &text)
        }
        .boxed()
    })
}

fn changes_of(batches: &[Vec<StorageWrite>]) -> Vec<(DocumentId, DocumentContent)> {
    batches
        .iter()
        .flatten()
        .filter_map(|write| match write {
            StorageWrite::DocumentChange { id, content } => Some((*id, content.clone())),
            _ => None,
        })
        .collect()
}

fn content_kind(content: &DocumentContent) -> &'static str {
    match content {
        DocumentContent::Base { .. } => "base",
        DocumentContent::Delta { .. } => "delta",
    }
}

fn json_of(value: &impl serde::Serialize) -> serde_json::Value {
    serde_json::to_value(value).unwrap()
}

fn write_type(write: &StorageWrite) -> &'static str {
    match write {
        StorageWrite::Conversation { .. } => "conversation",
        StorageWrite::Entry { .. } => "entry",
        StorageWrite::Task { .. } => "task",
        StorageWrite::Submission { .. } => "submission",
        StorageWrite::DocumentCreate { .. } => "document.create",
        StorageWrite::DocumentCopy { .. } => "document.copy",
        StorageWrite::DocumentChange { .. } => "document.change",
        StorageWrite::DocumentRetire { .. } => "document.retire",
    }
}

fn observed_kind(publication: &ObservedCommit) -> &'static str {
    match publication {
        ObservedCommit::Stored { .. } => "stored",
        ObservedCommit::Memory { .. } => "memory",
    }
}

/// The document changes of an observed commit.
fn observed_document_changes(publication: &ObservedCommit) -> Vec<DocumentCommitChange> {
    match publication {
        ObservedCommit::Stored { changes, .. } => changes
            .iter()
            .filter_map(|change| match change {
                CommitChange::Document(document) => Some(document.clone()),
                CommitChange::Table(_) => None,
            })
            .collect(),
        ObservedCommit::Memory { changes } => changes.clone(),
    }
}

async fn snapshot(
    session: &SessionImpl,
    token: &AnyDocToken,
    conversation_id: ConversationId,
) -> Option<serde_json::Value> {
    session
        .snapshot(token, DocArgs::owned(conversation_id), &context())
        .await
        .unwrap()
        .map(|value| value.to_value())
}

/// Hold more than `MAX_PENDING_OPS` operations: deferred commits of one set per key, each below the tracker's own
/// limit, past which a commit is one root replacement.
async fn overflow(session: &SessionImpl, conversation_id: ConversationId) {
    commit(session, None, move |tx| {
        async move {
            let doc = tx
                .doc(&TEXT_DOC, DocArgs::owned(conversation_id), None)
                .await?;
            doc.set("keys", Json::from(json!({}))).map_err(error)
        }
        .boxed()
    })
    .await
    .unwrap();
    let mut from = 0;
    while from <= MAX_PENDING_OPS {
        commit(session, Some(DEFERRED), move |tx| {
            async move {
                let doc = tx
                    .doc(&TEXT_DOC, DocArgs::owned(conversation_id), None)
                    .await?;
                let keys = doc.at("keys").map_err(error)?;
                for index in from..from + 4_000 {
                    keys.set(format!("k{index}"), index as f64).map_err(error)?;
                }
                Ok(())
            }
            .boxed()
        })
        .await
        .unwrap();
        from += 4_000;
    }
}

mod holding_a_deferred_commit {
    use super::*;
    use pretty_assertions::assert_eq;

    #[tokio::test]
    async fn adopts_a_commit_that_only_changes_an_existing_latest_initial_fork_conversation_document_in_memory_unstored()
     {
        let opened = open(OpenOptions::default()).await;
        let Opened {
            session,
            storage,
            stored,
            conversation_id,
            ..
        } = &opened;
        let admitted = storage.commit_count();
        let publications = stored.len();
        append(session, *conversation_id, "a", DEFERRED)
            .await
            .unwrap();
        append(session, *conversation_id, "b", DEFERRED)
            .await
            .unwrap();
        assert_eq!(storage.commit_count(), admitted);
        assert_eq!(stored.len(), publications);
        assert_eq!(
            snapshot(session, &TEXT_DOC, *conversation_id).await,
            Some(json!({ "text": "ab" }))
        );
        assert_eq!(opened.stored_text().await, Some(json!({ "text": "" })));
        assert_eq!(opened.sizes().held, 1);
        let observed = opened.observed();
        let kinds: Vec<&str> = observed[observed.len() - 2..]
            .iter()
            .map(observed_kind)
            .collect();
        assert_eq!(kinds, ["memory", "memory"]);
    }

    #[tokio::test]
    async fn stores_a_deferred_commit_at_once_when_it_writes_anything_else() {
        let opened = open(OpenOptions::default()).await;
        let session = opened.session.clone();
        let storage = opened.storage.clone();
        let conversation_id = opened.conversation_id;
        let owned = move || DocArgs::owned(conversation_id);
        let stores = |change: pi_durable::session::session::CommitWithFn<'static, ()>| {
            let session = session.clone();
            let storage = storage.clone();
            async move {
                let admitted = storage.commit_count();
                session
                    .commit_with(change, &context(), None, Some(DEFERRED))
                    .await
                    .unwrap();
                storage.commit_count() > admitted
            }
        };
        // An entry next to the held document's change.
        assert!(
            stores(change(move |tx| {
                async move {
                    append_to(&tx.doc(&TEXT_DOC, owned(), None).await?, "x")?;
                    tx.append_entry(conversation_id, EntryDraft::new("test.note"))
                        .await?;
                    Ok(())
                }
                .boxed()
            }))
            .await
        );
        // Creation, then other document semantics.
        assert!(
            stores(change(move |tx| {
                async move {
                    tx.doc(&REWINDABLE_DOC, owned(), None).await?;
                    Ok(())
                }
                .boxed()
            }))
            .await
        );
        assert!(
            stores(change(move |tx| {
                async move {
                    tx.doc(&REWINDABLE_DOC, owned(), None)
                        .await?
                        .set("text", "r")
                        .map_err(error)
                }
                .boxed()
            }))
            .await
        );
        assert!(
            stores(change(move |tx| {
                async move {
                    tx.doc(&CURRENT_FORK_DOC, owned(), None).await?;
                    Ok(())
                }
                .boxed()
            }))
            .await
        );
        assert!(
            stores(change(move |tx| {
                async move {
                    tx.doc(&CURRENT_FORK_DOC, owned(), None)
                        .await?
                        .set("text", "c")
                        .map_err(error)
                }
                .boxed()
            }))
            .await
        );
        assert!(
            stores(change(move |tx| {
                async move {
                    tx.doc(&SESSION_TEXT_DOC, DocArgs::session(), None).await?;
                    Ok(())
                }
                .boxed()
            }))
            .await
        );
        assert!(
            stores(change(move |tx| {
                async move {
                    tx.doc(&SESSION_TEXT_DOC, DocArgs::session(), None)
                        .await?
                        .set("text", "s")
                        .map_err(error)
                }
                .boxed()
            }))
            .await
        );
        // A held document next to an immediate one: the whole commit is stored.
        assert!(
            stores(change(move |tx| {
                async move {
                    append_to(&tx.doc(&TEXT_DOC, owned(), None).await?, "y")?;
                    append_to(
                        &tx.doc(&SESSION_TEXT_DOC, DocArgs::session(), None).await?,
                        "s",
                    )
                }
                .boxed()
            }))
            .await
        );
        // Retirement.
        assert!(
            stores(change(move |tx| {
                async move { tx.retire_doc(&CURRENT_FORK_DOC, owned()).await }.boxed()
            }))
            .await
        );
        assert_eq!(opened.sizes().held, 0);
        // The control: the same change alone is held.
        assert!(
            !stores(change(move |tx| {
                async move { append_to(&tx.doc(&TEXT_DOC, owned(), None).await?, "z") }.boxed()
            }))
            .await
        );
    }

    #[tokio::test]
    async fn stores_a_deferred_commit_that_migrates_its_document_at_once_as_a_base() {
        let opened = open(OpenOptions::default()).await;
        let conversation_id = opened.conversation_id;
        let from = opened.mark();
        commit(&opened.session, Some(DEFERRED), move |tx| {
            async move {
                tx.doc(&TEXT_DOC_V2, DocArgs::owned(conversation_id), None)
                    .await?
                    .set("text", "v2")
                    .map_err(error)
            }
            .boxed()
        })
        .await
        .unwrap();
        let kinds: Vec<&str> = changes_of(&opened.since(from))
            .iter()
            .map(|(_, content)| content_kind(content))
            .collect();
        assert_eq!(kinds, ["base"]);
        assert_eq!(opened.sizes().held, 0);
    }

    #[tokio::test]
    async fn rejects_a_deferred_commit_on_a_read_only_session_like_any_commit_with_writes() {
        let opened = open(OpenOptions::default()).await;
        let viewer = SessionImpl::new(
            opened.storage.clone(),
            SessionOptions {
                document_retention_ms: Some(Arc::new(|| Ok(Some(600_000.0)))),
                read_only: true,
                ..SessionOptions::default()
            },
        );
        let error = append(&viewer, opened.conversation_id, "a", DEFERRED)
            .await
            .unwrap_err();
        assert!(
            error.downcast_ref::<ReadOnlySession>().is_some(),
            "{error:?}"
        );
    }

    #[tokio::test]
    async fn rejects_a_withinms_that_is_not_a_number_of_milliseconds_0_or_more() {
        let opened = open(OpenOptions::default()).await;
        let session = &opened.session;
        let conversation_id = opened.conversation_id;
        let error = append(session, conversation_id, "a", within(-1.0))
            .await
            .unwrap_err();
        assert!(error.downcast_ref::<TypeError>().is_some(), "{error:?}");
        let error = append(session, conversation_id, "a", within(f64::NAN))
            .await
            .unwrap_err();
        assert!(error.downcast_ref::<TypeError>().is_some(), "{error:?}");
        assert_eq!(
            append(session, conversation_id, "a", IMMEDIATE)
                .await
                .unwrap(),
            ()
        );
    }
}

mod storing_held_changes {
    use super::*;
    use pretty_assertions::assert_eq;

    #[tokio::test]
    async fn stores_them_first_folded_with_its_own_in_a_commit_that_writes_the_document() {
        let opened = open(OpenOptions::default()).await;
        let (session, conversation_id) = (&opened.session, opened.conversation_id);
        append(session, conversation_id, "a", DEFERRED)
            .await
            .unwrap();
        append(session, conversation_id, "b", DEFERRED)
            .await
            .unwrap();
        let from = opened.mark();
        append(session, conversation_id, "c", IMMEDIATE)
            .await
            .unwrap();
        assert_eq!(opened.since(from).len(), 1);
        let contents: Vec<serde_json::Value> = changes_of(&opened.since(from))
            .iter()
            .map(|(_, content)| json_of(content))
            .collect();
        assert_eq!(
            contents,
            [json!({ "version": 1, "kind": "delta", "ops": [["a", ["text"], "abc"]] })]
        );
        assert_eq!(opened.stored_text().await, Some(json!({ "text": "abc" })));
        assert_eq!(opened.sizes().held, 0);
    }

    #[tokio::test]
    async fn stores_them_in_a_commit_that_only_reads_the_document_with_its_other_writes() {
        let opened = open(OpenOptions::default()).await;
        let (session, conversation_id) = (&opened.session, opened.conversation_id);
        append(session, conversation_id, "held", DEFERRED)
            .await
            .unwrap();
        let from = opened.mark();
        commit(session, None, move |tx| {
            async move {
                let text = tx
                    .doc(&TEXT_DOC, DocArgs::owned(conversation_id), None)
                    .await?
                    .get("text")
                    .map_err(error)?
                    .map(|text| text.to_value());
                let mut draft = EntryDraft::new("test.derived");
                draft.data = text;
                tx.append_entry(conversation_id, draft).await?;
                Ok(())
            }
            .boxed()
        })
        .await
        .unwrap();
        let batches = opened.since(from);
        assert_eq!(batches.len(), 1);
        let mut types: Vec<&str> = batches[0].iter().map(write_type).collect();
        types.sort();
        assert_eq!(types, ["document.change", "entry"]);
        assert_eq!(opened.stored_text().await, Some(json!({ "text": "held" })));
    }

    #[tokio::test]
    async fn leaves_them_held_through_commits_that_neither_read_nor_write_the_document_or_write_nothing()
     {
        let opened = open(OpenOptions::default()).await;
        let (session, conversation_id) = (&opened.session, opened.conversation_id);
        append(session, conversation_id, "held", DEFERRED)
            .await
            .unwrap();
        let from = opened.mark();
        commit(session, None, move |tx| {
            async move {
                tx.append_entry(conversation_id, EntryDraft::new("test.unrelated"))
                    .await?;
                Ok(())
            }
            .boxed()
        })
        .await
        .unwrap();
        commit(session, None, move |tx| {
            async move {
                tx.doc(&TEXT_DOC, DocArgs::owned(conversation_id), None)
                    .await?;
                Ok(())
            }
            .boxed()
        })
        .await
        .unwrap();
        assert_eq!(changes_of(&opened.since(from)), []);
        assert_eq!(opened.sizes().held, 1);
    }

    #[tokio::test]
    async fn keeps_them_when_a_commit_that_reads_the_document_fails_before_storage() {
        let opened = open(OpenOptions::default()).await;
        let (session, conversation_id) = (&opened.session, opened.conversation_id);
        append(session, conversation_id, "held", DEFERRED)
            .await
            .unwrap();
        assert_throws(
            commit(session, None, move |tx| {
                async move {
                    append_to(
                        &tx.doc(&TEXT_DOC, DocArgs::owned(conversation_id), None)
                            .await?,
                        "!",
                    )?;
                    tx.append_entry(conversation_id, EntryDraft::new("test.note"))
                        .await?;
                    Err::<(), _>(plain_error("callback failed"))
                }
                .boxed()
            })
            .await,
            "callback failed",
        );
        // Its checkpoint predicate throws: settlement fails after every other step.
        assert_throws(
            commit(session, None, move |tx| {
                async move {
                    tx.doc(&TEXT_DOC, DocArgs::owned(conversation_id), None)
                        .await?
                        .set("explode", true)
                        .map_err(error)
                }
                .boxed()
            })
            .await,
            "checkpoint failed",
        );
        assert_eq!(opened.sizes().held, 1);
        opened.fire().await;
        assert_eq!(opened.stored_text().await, Some(json!({ "text": "held" })));
    }

    #[tokio::test]
    async fn stores_every_held_document_in_one_transaction_when_the_earliest_deadline_comes() {
        let opened = open(OpenOptions::default()).await;
        let (session, conversation_id) = (&opened.session, opened.conversation_id);
        let other = create_conversation(session).await;
        commit(session, None, move |tx| {
            async move {
                tx.doc(&TEXT_DOC, DocArgs::owned(other), None).await?;
                Ok(())
            }
            .boxed()
        })
        .await
        .unwrap();
        append(session, conversation_id, "one", DEFERRED)
            .await
            .unwrap();
        append(session, other, "two", DEFERRED).await.unwrap();
        assert_eq!(opened.armed(), [1_000.0]);
        let publications = opened.stored.len();
        let from = opened.mark();
        opened.fire().await;
        assert_eq!(opened.since(from).len(), 1);
        assert_eq!(changes_of(&opened.since(from)).len(), 2);
        assert_eq!(opened.stored.len(), publications + 1);
        assert_eq!(opened.sizes().held, 0);
        assert_eq!(opened.armed(), Vec::<f64>::new());
        let other_id = opened
            .storage
            .find_document(&address(other), DocumentPoint::Current, &context())
            .await
            .unwrap()
            .unwrap()
            .id;
        assert_eq!(
            stored_value(&opened.storage, other_id).await,
            Some(json!({ "text": "two" }))
        );
    }

    #[tokio::test]
    async fn arms_the_earliest_deadline_of_the_held_commits_each_with_its_withinms_or_the_default()
    {
        let opened = open(OpenOptions {
            persist_within_ms: Some(2_000.0),
            ..OpenOptions::default()
        })
        .await;
        let (session, conversation_id) = (&opened.session, opened.conversation_id);
        append(session, conversation_id, "a", DEFERRED)
            .await
            .unwrap();
        assert_eq!(opened.armed(), [2_000.0]);
        *opened.clock.lock() += 500.0;
        // Earlier: the timer moves up.
        append(session, conversation_id, "b", within(100.0))
            .await
            .unwrap();
        assert_eq!(opened.armed(), [100.0]);
        // Later: the deadline stays.
        append(session, conversation_id, "c", within(60_000.0))
            .await
            .unwrap();
        assert_eq!(opened.armed(), [100.0]);
    }

    #[tokio::test]
    async fn arms_no_timer_for_an_infinite_window_and_moves_the_timer_on_when_a_commit_stores_the_held_document()
     {
        let opened = open(OpenOptions::default()).await;
        let (session, conversation_id) = (&opened.session, opened.conversation_id);
        append(session, conversation_id, "a", within(f64::INFINITY))
            .await
            .unwrap();
        assert_eq!(opened.armed(), Vec::<f64>::new());
        assert_eq!(opened.sizes().held, 1);
        append(session, conversation_id, "b", DEFERRED)
            .await
            .unwrap();
        assert_eq!(opened.armed(), [1_000.0]);
        append(session, conversation_id, "c", IMMEDIATE)
            .await
            .unwrap();
        assert_eq!(opened.armed(), Vec::<f64>::new());
        assert_eq!(opened.sizes().held, 0);
    }

    #[tokio::test]
    async fn stores_them_at_close_after_the_commits_admitted_before_it_and_closes_storage_when_that_store_fails()
     {
        let opened = open(OpenOptions::default()).await;
        append(&opened.session, opened.conversation_id, "held", DEFERRED)
            .await
            .unwrap();
        opened.session.close(&context()).await.unwrap();
        assert_eq!(
            stored_value(opened.storage.reopen(), opened.record_id).await,
            Some(json!({ "text": "held" }))
        );

        let failing = open(OpenOptions::default()).await;
        append(&failing.session, failing.conversation_id, "lost", DEFERRED)
            .await
            .unwrap();
        let failure = plain_error("disk gone");
        failing.storage.fail_next_commit(failure.clone());
        let error = failing.session.close(&context()).await.unwrap_err();
        assert!(error.ptr_eq(&failure), "{error:?}");
        match failing.session.closed().await {
            SessionEnd::Failed { error } => assert!(error.ptr_eq(&failure), "{error:?}"),
            SessionEnd::Closed => panic!("expected a failed Session"),
        }
        // Closed: the backend refuses calls until reopened.
        assert_throws(
            failing
                .storage
                .document(failing.record_id, DocumentPoint::Current, &context())
                .await,
            "closed",
        );
        assert_eq!(
            stored_value(failing.storage.reopen(), failing.record_id).await,
            Some(json!({ "text": "" }))
        );
    }

    #[tokio::test]
    async fn stores_nothing_once_the_session_failed() {
        let opened = open(OpenOptions::default()).await;
        append(&opened.session, opened.conversation_id, "lost", DEFERRED)
            .await
            .unwrap();
        let from = opened.mark();
        opened.session.fail(plain_error("crash"), None, None, None);
        opened.session.closed().await;
        assert_eq!(opened.since(from), Vec::<Vec<StorageWrite>>::new());
        assert_eq!(
            stored_value(opened.storage.reopen(), opened.record_id).await,
            Some(json!({ "text": "" }))
        );
    }

    #[tokio::test]
    async fn stores_them_before_unloaddocuments_drops_the_trackers() {
        let opened = open(OpenOptions::default()).await;
        let (session, conversation_id) = (&opened.session, opened.conversation_id);
        append(session, conversation_id, "held", DEFERRED)
            .await
            .unwrap();
        session.unload_documents().await.unwrap();
        assert_eq!(opened.stored_text().await, Some(json!({ "text": "held" })));
        let sizes = opened.sizes();
        assert_eq!((sizes.cached, sizes.held), (0, 0));
        assert_eq!(
            snapshot(session, &TEXT_DOC, conversation_id).await,
            Some(json!({ "text": "held" }))
        );
    }

    #[tokio::test]
    async fn stores_them_before_a_token_of_another_definition_version_reloads_the_document() {
        let opened = open(OpenOptions::default()).await;
        let (session, conversation_id) = (&opened.session, opened.conversation_id);
        append(session, conversation_id, "held", DEFERRED)
            .await
            .unwrap();
        let from = opened.mark();
        assert_eq!(
            snapshot(session, &TEXT_DOC_V2, conversation_id).await,
            Some(json!({ "text": "held", "migrated": true }))
        );
        let kinds: Vec<&str> = changes_of(&opened.since(from))
            .iter()
            .map(|(_, content)| content_kind(content))
            .collect();
        assert_eq!(kinds, ["delta"]);
        assert_eq!(opened.stored_text().await, Some(json!({ "text": "held" })));
        // The same inside a commit, which then migrates with a base.
        commit(session, None, move |tx| {
            async move {
                tx.doc(&TEXT_DOC, DocArgs::owned(conversation_id), None)
                    .await?;
                Ok(())
            }
            .boxed()
        })
        .await
        .unwrap();
        append(session, conversation_id, "+", DEFERRED)
            .await
            .unwrap();
        commit(session, None, move |tx| {
            async move {
                append_to(
                    &tx.doc(&TEXT_DOC_V2, DocArgs::owned(conversation_id), None)
                        .await?,
                    "v2",
                )
            }
            .boxed()
        })
        .await
        .unwrap();
        assert_eq!(
            opened.stored_text().await,
            Some(json!({ "text": "held+v2", "migrated": true }))
        );
    }

    #[tokio::test]
    async fn stores_them_before_the_document_s_retirement_in_the_retiring_commit() {
        let opened = open(OpenOptions::default()).await;
        let (session, conversation_id) = (&opened.session, opened.conversation_id);
        append(session, conversation_id, "held", DEFERRED)
            .await
            .unwrap();
        let from = opened.mark();
        commit(session, None, move |tx| {
            async move {
                tx.retire_doc(&TEXT_DOC, DocArgs::owned(conversation_id))
                    .await
            }
            .boxed()
        })
        .await
        .unwrap();
        let batches = opened.since(from);
        let types: Vec<&str> = batches[0].iter().map(write_type).collect();
        assert_eq!(types, ["document.change", "document.retire"]);
        assert_eq!(
            json_of(&changes_of(&batches)[0].1),
            json!({ "version": 1, "kind": "delta", "ops": [["a", ["text"], "held"]] })
        );
        assert_eq!(opened.sizes().held, 0);
        assert_eq!(snapshot(session, &TEXT_DOC, conversation_id).await, None);
    }
}

mod bases_and_overflow {
    use super::*;
    use pretty_assertions::assert_eq;

    #[tokio::test]
    async fn stores_a_base_when_a_held_commit_selected_one_and_counts_the_store_as_one_delta_otherwise()
     {
        let opened = open(OpenOptions::default()).await;
        let (session, conversation_id) = (&opened.session, opened.conversation_id);
        let from = opened.mark();
        commit(session, Some(DEFERRED), move |tx| {
            async move {
                let doc = tx
                    .doc(&TEXT_DOC, DocArgs::owned(conversation_id), None)
                    .await?;
                doc.set("text", "x").map_err(error)?;
                doc.set("base", true).map_err(error)
            }
            .boxed()
        })
        .await
        .unwrap();
        append(session, conversation_id, "y", DEFERRED)
            .await
            .unwrap();
        opened.fire().await;
        let contents: Vec<serde_json::Value> = changes_of(&opened.since(from))
            .iter()
            .map(|(_, content)| json_of(content))
            .collect();
        assert_eq!(
            contents,
            [json!({ "version": 1, "kind": "base", "value": { "text": "xy", "base": true } })]
        );
    }

    #[tokio::test]
    async fn stores_the_whole_value_once_more_than_max_pending_ops_operations_are_held() {
        let opened = open(OpenOptions::default()).await;
        let (session, conversation_id) = (&opened.session, opened.conversation_id);
        overflow(session, conversation_id).await;
        let from = opened.mark();
        opened.fire().await;
        let value = snapshot(session, &TEXT_DOC, conversation_id).await.unwrap();
        let contents: Vec<serde_json::Value> = changes_of(&opened.since(from))
            .iter()
            .map(|(_, content)| json_of(content))
            .collect();
        assert_eq!(
            contents,
            [json!({ "version": 1, "kind": "base", "value": value })]
        );
        // A durable listener replaces its copy with the stored value.
        let last = opened.stored.last();
        let changes: Vec<serde_json::Value> = last
            .changes
            .iter()
            .map(|change| match change {
                CommitChange::Document(DocumentCommitChange::Change { ops, .. }) => {
                    json!({ "type": "document", "ops": json_of(&ops.to_vec()) })
                }
                other => panic!("expected a document change, got {other:?}"),
            })
            .collect();
        assert_eq!(
            changes,
            [json!({ "type": "document", "ops": [["r", value]] })]
        );
    }

    #[tokio::test]
    async fn stores_a_base_of_the_commit_s_own_value_when_it_stores_an_overflowed_hold() {
        let opened = open(OpenOptions::default()).await;
        let (session, conversation_id) = (&opened.session, opened.conversation_id);
        overflow(session, conversation_id).await;
        append(session, conversation_id, "a", DEFERRED)
            .await
            .unwrap();
        let from = opened.mark();
        append(session, conversation_id, "b", IMMEDIATE)
            .await
            .unwrap();
        let value = snapshot(session, &TEXT_DOC, conversation_id).await.unwrap();
        assert_eq!(value["text"], json!("ab"));
        let contents: Vec<serde_json::Value> = changes_of(&opened.since(from))
            .iter()
            .map(|(_, content)| json_of(content))
            .collect();
        assert_eq!(
            contents,
            [json!({ "version": 1, "kind": "base", "value": value })]
        );
    }
}

mod publications {
    use super::*;
    use pretty_assertions::assert_eq;

    #[tokio::test]
    async fn give_observecommits_exactly_what_was_stored_and_nothing_for_a_held_commit() {
        let opened = open(OpenOptions::default()).await;
        let (session, conversation_id, record_id) =
            (&opened.session, opened.conversation_id, opened.record_id);
        let from = opened.mark();
        let publications = opened.stored.len();
        append(session, conversation_id, "a", DEFERRED)
            .await
            .unwrap();
        append(session, conversation_id, "b", DEFERRED)
            .await
            .unwrap();
        append(session, conversation_id, "c", IMMEDIATE)
            .await
            .unwrap();
        append(session, conversation_id, "d", DEFERRED)
            .await
            .unwrap();
        opened.fire().await;
        append(session, conversation_id, "e", DEFERRED)
            .await
            .unwrap();
        commit(session, None, move |tx| {
            async move {
                tx.doc(&TEXT_DOC, DocArgs::owned(conversation_id), None)
                    .await?;
                tx.append_entry(conversation_id, EntryDraft::new("test.note"))
                    .await?;
                Ok(())
            }
            .boxed()
        })
        .await
        .unwrap();
        append(session, conversation_id, "f", DEFERRED)
            .await
            .unwrap();
        session.close(&context()).await.unwrap();
        let batches = opened.since(from);
        let published = opened.stored.all()[publications..].to_vec();
        assert_eq!(published.len(), batches.len());
        // A replica built from the publications alone always equals what Storage holds.
        let mut from_storage = Json::from(json!({ "text": "" }));
        let mut from_publications = Json::from(json!({ "text": "" }));
        for (index, batch) in batches.iter().enumerate() {
            let (_, content) = changes_of(std::slice::from_ref(batch))
                .into_iter()
                .find(|(id, _)| *id == record_id)
                .unwrap();
            let (ops, value) = published[index]
                .changes
                .iter()
                .find_map(|candidate| match candidate {
                    CommitChange::Document(DocumentCommitChange::Change {
                        record,
                        ops,
                        value,
                        ..
                    }) if record.id == record_id => Some((ops.clone(), value.clone())),
                    _ => None,
                })
                .unwrap();
            from_storage = match content {
                DocumentContent::Base { value, .. } => value,
                DocumentContent::Delta { ops, .. } => apply_immutable(&from_storage, &ops).unwrap(),
            };
            from_publications = apply_immutable(&from_publications, &ops).unwrap();
            assert_eq!(from_publications, from_storage);
            assert_eq!(value, from_storage);
        }
        assert_eq!(from_storage, Json::from(json!({ "text": "abcdef" })));
        let types: Vec<Vec<&str>> = published
            .iter()
            .map(|publication| {
                let mut types: Vec<&str> = publication
                    .changes
                    .iter()
                    .map(|change| match change {
                        CommitChange::Document(_) => "document",
                        CommitChange::Table(table) => match table {
                            pi_durable::types::TableCommitChange::Conversation { .. } => {
                                "conversation"
                            }
                            pi_durable::types::TableCommitChange::Entry { .. } => "entry",
                            pi_durable::types::TableCommitChange::Task { .. } => "task",
                            pi_durable::types::TableCommitChange::Submission { .. } => "submission",
                        },
                    })
                    .collect();
                types.sort();
                types
            })
            .collect();
        assert_eq!(
            types,
            [
                vec!["document"],
                vec!["document"],
                vec!["document", "entry"],
                vec!["document"],
            ]
        );
    }

    #[tokio::test]
    async fn show_every_held_commit_to_watches_and_the_session_s_own_observers_once() {
        let opened = open(OpenOptions::default()).await;
        let (session, conversation_id) = (&opened.session, opened.conversation_id);
        let watch = session
            .watch_doc(&TEXT_DOC, DocArgs::owned(conversation_id), &context())
            .await
            .unwrap()
            .unwrap();
        let values: Arc<Mutex<Vec<String>>> = Arc::default();
        {
            let values = values.clone();
            watch
                .start(Arc::new(on_value(move |call: ValueCall<JsonObject>, _| {
                    values.lock().push(
                        call.value
                            .get("text")
                            .and_then(Json::as_str)
                            .unwrap_or_default()
                            .to_owned(),
                    );
                    async { Ok(()) }
                })))
                .unwrap();
        }
        let from = opened.observed().len();
        for text in ["a", "b", "c"] {
            append(session, conversation_id, text, DEFERRED)
                .await
                .unwrap();
            flush().await;
        }
        append(session, conversation_id, "d", IMMEDIATE)
            .await
            .unwrap();
        flush().await;
        opened.fire().await;
        assert_eq!(*values.lock(), ["a", "ab", "abc", "abcd"]);
        let seen = opened.observed()[from..].to_vec();
        let kinds: Vec<&str> = seen.iter().map(observed_kind).collect();
        assert_eq!(kinds, ["memory", "memory", "memory", "stored"]);
        // The storing commit shows its own operations; the held ones were shown already. The timer showed nothing.
        // Every change, as upstream maps them: a table change or a document change other than `change` is `false`.
        let document_ops = |change: &DocumentCommitChange| match change {
            DocumentCommitChange::Change { ops, .. } => json_of(&ops.to_vec()),
            _ => json!(false),
        };
        let ops: Vec<serde_json::Value> = seen
            .iter()
            .map(|publication| match publication {
                ObservedCommit::Stored { changes, .. } => changes
                    .iter()
                    .map(|change| match change {
                        CommitChange::Document(document) => document_ops(document),
                        CommitChange::Table(_) => json!(false),
                    })
                    .collect(),
                ObservedCommit::Memory { changes } => changes.iter().map(document_ops).collect(),
            })
            .collect();
        assert_eq!(
            ops,
            [
                json!([[["a", ["text"], "a"]]]),
                json!([[["a", ["text"], "b"]]]),
                json!([[["a", ["text"], "c"]]]),
                json!([[["a", ["text"], "d"]]]),
            ]
        );
        watch.stop().await;
    }
}

mod pinning {
    use super::*;
    use pretty_assertions::assert_eq;

    fn pinned(sizes: DocumentCacheSizes) -> (usize, usize, usize) {
        (sizes.cached, sizes.held, sizes.attached)
    }

    async fn settle_line(session: &SessionImpl) {
        session
            .read_on_line(|_| async { Ok(()) }.boxed())
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn keeps_a_held_document_cached_with_retention_0_until_it_is_stored_then_lets_it_go() {
        let opened = open(OpenOptions {
            retention_ms: Some(0.0),
            ..OpenOptions::default()
        })
        .await;
        let (session, conversation_id) = (&opened.session, opened.conversation_id);
        settle_line(session).await;
        assert_eq!(pinned(opened.sizes()), (0, 0, 0));
        append(session, conversation_id, "held", DEFERRED)
            .await
            .unwrap();
        settle_line(session).await;
        assert_eq!(pinned(opened.sizes()), (1, 1, 1));
        opened.fire().await;
        commit(session, None, |_| async { Ok(()) }.boxed())
            .await
            .unwrap();
        assert_eq!(pinned(opened.sizes()), (0, 0, 0));
        assert_eq!(
            snapshot(session, &TEXT_DOC, conversation_id).await,
            Some(json!({ "text": "held" }))
        );
    }

    #[tokio::test]
    async fn retains_a_held_revision_only_until_it_is_stored() {
        let opened = open(OpenOptions {
            retention_ms: Some(0.0),
            ..OpenOptions::default()
        })
        .await;
        let (session, conversation_id) = (&opened.session, opened.conversation_id);
        let collect = || async {
            for _ in 0..5 {
                flush().await;
            }
        };
        append(session, conversation_id, &"x".repeat(1_000), DEFERRED)
            .await
            .unwrap();
        let revision = match session
            .snapshot(&TEXT_DOC, DocArgs::owned(conversation_id), &context())
            .await
            .unwrap()
            .unwrap()
        {
            Json::Object(members) => Arc::downgrade(&members),
            other => panic!("expected an object, got {other:?}"),
        };
        collect().await;
        assert!(revision.upgrade().is_some());
        opened.fire().await;
        commit(session, None, |_| async { Ok(()) }.boxed())
            .await
            .unwrap();
        // The recorded publications would keep it.
        opened.stored.0.lock().clear();
        opened.observed.lock().clear();
        collect().await;
        assert!(revision.upgrade().is_none());
    }
}

mod crash {
    use super::*;
    use pretty_assertions::assert_eq;

    #[tokio::test]
    async fn leaves_storage_at_the_last_stored_state_which_memory_had_and_nothing_held_after_reopen()
     {
        let opened = open(OpenOptions::default()).await;
        let (session, conversation_id, record_id) =
            (&opened.session, opened.conversation_id, opened.record_id);
        let states: Arc<Mutex<Vec<String>>> = Arc::default();
        {
            let states = states.clone();
            follow_commits(session, move |publication, _| {
                for change in observed_document_changes(publication) {
                    // Publications carry untyped document values; this one is `TextDoc`'s.
                    if let DocumentCommitChange::Change { record, value, .. } = change
                        && record.id == record_id
                    {
                        states.lock().push(
                            value
                                .get("text")
                                .and_then(Json::as_str)
                                .unwrap_or_default()
                                .to_owned(),
                        );
                    }
                }
            });
        }
        append(session, conversation_id, "a", DEFERRED)
            .await
            .unwrap();
        opened.fire().await;
        append(session, conversation_id, "b", DEFERRED)
            .await
            .unwrap();
        append(session, conversation_id, "c", DEFERRED)
            .await
            .unwrap();
        session.fail(plain_error("crash"), None, None, None);
        session.closed().await;
        opened.storage.reopen();
        let reopened = SessionImpl::new(
            opened.storage.clone(),
            SessionOptions {
                document_retention_ms: Some(Arc::new(|| Ok(Some(600_000.0)))),
                ..SessionOptions::default()
            },
        );
        let value = snapshot(&reopened, &TEXT_DOC, conversation_id)
            .await
            .unwrap();
        assert_eq!(value, json!({ "text": "a" }));
        assert!(
            states
                .lock()
                .contains(&value["text"].as_str().unwrap().to_owned())
        );
        assert_eq!(reopened.document_cache_sizes().held, 0);
        reopened.close(&context()).await.unwrap();
    }
}
