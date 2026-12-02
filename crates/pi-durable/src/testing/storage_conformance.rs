//! Port of packages/durable/src/testing/storage-conformance.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - Records, writes, queries and addresses are written as JSON (`serde_json::json!`) in upstream's shape and read
//!   into the storage types with serde, so each case reads as upstream's. Values a case checks are made JSON with
//!   `serde_json::to_value`; `undefined` is JSON `null` (testing/types.rs).
//! - `assertionFacade` returns [`Expect`]: `expect(actual).toBe(x)` is `expect.that(actual).to_be(x)`, and
//!   `expect(promise).rejects.toThrow(text)` is `expect.rejects(future, text).await`. Each case gets the facade as its
//!   second argument instead of closing over it.
//! - `checkReceipts` wraps the storage in [`ReceiptCheck`] instead of a Proxy. Rust's borrow of `receive` ends when
//!   `commit()` returns, so a receipt after the call settled cannot happen and is not checked at run time.
//! - A read a `receive` callback starts (`read = storage.entry(...)`) is polled once at once by [`start`], since Rust
//!   futures do nothing until polled, then runs as a task of its own, as upstream's promise runs on its own, and is
//!   awaited later. A storage that closes after its commit (sqlite-storage.test.ts's `ReopeningStorage`) waits for
//!   that read to finish.
//! - `String(refused.refused)` is `Error: ` and the refusal's message: Rust errors have no `name`, and every refusal
//!   upstream checks is a plain `Error`.
//! - The JavaScript-only parts of two cases are left out, as comments where they were: the prototype checks of
//!   "detaches prototype-like JSON keys without changing object prototypes" (`Object.getPrototypeOf`, a polluted
//!   `Object.prototype`), and `instanceof Error`, which is a rejection here.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context as TaskContext, Poll};

use async_trait::async_trait;
use chord::context::{BACKGROUND_CONTEXT, Context};
use chord::json::JsonValue;
use futures::FutureExt;
use futures::future::BoxFuture;
use pi_js::AbortReason;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::json;

use crate::errors::error_message;
use crate::testing::commit_writes::commit_writes;
use crate::testing::types::{
    StorageConformanceAssertions, StorageConformanceCase, StorageConformanceOptions,
};
use crate::types::{
    CommitResult, ConversationId, ConversationQuery, ConversationRecord, Cursor, DocumentAddress,
    DocumentId, DocumentPoint, DocumentQuery, DocumentRecord, EntryId, EntryQuery, EntryRecord,
    HeadMarker, Page, ROOT_CONVERSATION_ID, ScanOrder, Seq, Storage, StorageWrite, StoredDocument,
    StoredEntry, SubmissionId, SubmissionQuery, SubmissionRecord, TaskId, TaskQuery, TaskRecord,
};

fn context() -> &'static Context {
    &BACKGROUND_CONTEXT
}

async fn create_root(storage: &dyn Storage) -> Result<ConversationId, AbortReason> {
    commit_writes(
        storage,
        writes(json!([{ "type": "conversation", "value": { "id": ROOT_CONVERSATION_ID } }])),
        context(),
    )
    .await?;
    Ok(ROOT_CONVERSATION_ID)
}

/// Upstream's `phase` parameter defaults to `"ready"`, and no case passes another.
fn pending_task(id: u64, conversation_id: impl Serialize) -> JsonValue {
    let phase = "ready";
    json!({
        "id": id,
        "conversationId": conversation_id,
        "kind": "test.task",
        "version": 1,
        "input": { "value": id },
        "state": { "status": "pending", "checkpoint": { "phase": phase } },
        "background": false,
        "abortRequested": false,
    })
}

/// `entry(id, conversationId, kind = "message", extra = {})`.
fn entry(id: u64, conversation_id: impl Serialize, kind: &str, extra: JsonValue) -> JsonValue {
    spread(
        &json!({ "id": id, "conversationId": conversation_id, "kind": kind }),
        extra,
    )
}

/// `{ ...base, ...extra }` of two JSON objects.
fn spread(base: &JsonValue, extra: JsonValue) -> JsonValue {
    let mut object = base.as_object().cloned().unwrap_or_default();
    if let JsonValue::Object(extra) = extra {
        object.extend(extra);
    }
    JsonValue::Object(object)
}

/// A storage type read from its JSON, as upstream writes it as an object literal.
fn de<T: DeserializeOwned>(value: JsonValue) -> T {
    serde_json::from_value(value.clone())
        .unwrap_or_else(|error| panic!("conformance value {value} does not parse: {error}"))
}

fn writes(value: JsonValue) -> Vec<StorageWrite> {
    de(value)
}

/// A value as JSON, the form the assertions compare.
fn js(value: impl Serialize) -> JsonValue {
    serde_json::to_value(value).expect("a conformance value serializes")
}

/// `storage.entry()`'s result as JSON: `{ entry, commitSeq }`.
fn stored_entry(found: &Option<StoredEntry>) -> JsonValue {
    match found {
        Some(found) => json!({ "entry": js(&found.entry), "commitSeq": found.commit_seq }),
        None => JsonValue::Null,
    }
}

/// `result.stored`.
fn stored(result: &CommitResult) -> usize {
    match result {
        CommitResult::Stored { stored } | CommitResult::Refused { stored, .. } => *stored,
    }
}

/// `result.kind`.
fn kind(result: &CommitResult) -> &'static str {
    match result {
        CommitResult::Stored { .. } => "stored",
        CommitResult::Refused { .. } => "refused",
    }
}

/// `result.kind === "refused" && String(result.refused)`.
fn refusal(result: &CommitResult) -> JsonValue {
    match result {
        CommitResult::Stored { .. } => JsonValue::Bool(false),
        CommitResult::Refused { refused, .. } => {
            JsonValue::String(format!("Error: {}", error_message(refused)))
        }
    }
}

/// `result` as JSON: `{ kind: "stored", stored }`, or with the refusal as `String()` makes it.
fn commit_result(result: &CommitResult) -> JsonValue {
    match result {
        CommitResult::Stored { stored } => json!({ "kind": "stored", "stored": stored }),
        CommitResult::Refused { stored, .. } => {
            json!({ "kind": "refused", "stored": stored, "refused": refusal(result) })
        }
    }
}

/// `items.map(({ id }) => id)`.
fn ids<T: Serialize>(items: &[T]) -> Vec<u64> {
    items
        .iter()
        .map(|item| {
            js(item)["id"]
                .as_u64()
                .expect("a conformance record has an ID")
        })
        .collect()
}

/// A cursor after `JSON.parse(JSON.stringify(cursor))`.
fn round_trip(cursor: &Option<Cursor>) -> Option<Cursor> {
    cursor.as_ref().map(|cursor| {
        serde_json::from_str(&pi_js::stringify(&JsonValue::Object(cursor.clone())))
            .expect("a cursor round-trips through JSON text")
    })
}

/// A read started inside a `receive` callback: polled once when started, then run as a task until awaited.
pub enum Started<T> {
    Ready(T),
    Pending(tokio::task::JoinHandle<T>),
}

/// Starts `future` now, as calling an async JavaScript function runs it up to its first `await`, and lets it go on
/// as a task, as a JavaScript promise goes on whether or not anything awaits it yet.
pub fn start<T: Send + 'static>(mut future: BoxFuture<'static, T>) -> Started<T> {
    let waker = futures::task::noop_waker();
    let mut task_context = TaskContext::from_waker(&waker);
    match Pin::new(&mut future).poll(&mut task_context) {
        Poll::Ready(value) => Started::Ready(value),
        Poll::Pending => Started::Pending(tokio::spawn(future)),
    }
}

impl<T> Started<T> {
    pub async fn finish(self) -> T {
        match self {
            Self::Ready(value) => value,
            Self::Pending(task) => match task.await {
                Ok(value) => value,
                Err(error) => std::panic::resume_unwind(error.into_panic()),
            },
        }
    }
}

/// `await read` of a read a callback may have started: `undefined` when it did not.
async fn finish_read(
    read: Option<Started<Result<Option<StoredEntry>, AbortReason>>>,
) -> Result<Option<StoredEntry>, AbortReason> {
    match read {
        Some(read) => read.finish().await,
        None => Ok(None),
    }
}

type ConformanceTest = fn(Arc<dyn Storage>, Expect) -> BoxFuture<'static, Result<(), AbortReason>>;

/// `assertionFacade(assertions)`: `expect`.
#[derive(Clone)]
pub struct Expect(Arc<dyn StorageConformanceAssertions>);

/// What `expect(actual)` returns.
pub struct AssertionResult {
    assertions: Arc<dyn StorageConformanceAssertions>,
    actual: JsonValue,
}

impl Expect {
    pub fn that(&self, actual: impl Serialize) -> AssertionResult {
        AssertionResult {
            assertions: Arc::clone(&self.0),
            actual: js(actual),
        }
    }

    /// `expect(operation).rejects.toThrow(message_includes)`.
    pub async fn rejects<T>(
        &self,
        operation: impl Future<Output = Result<T, AbortReason>> + Send,
        message_includes: &str,
    ) {
        self.0
            .rejects(
                operation.map(|result| result.map(drop)).boxed(),
                message_includes,
            )
            .await;
    }
}

impl AssertionResult {
    pub fn to_be(&self, expected: impl Serialize) {
        self.assertions.strict_equal(&self.actual, &js(expected));
    }

    pub fn to_be_defined(&self) {
        self.assertions
            .ok(!self.actual.is_null(), Some("Expected value to be defined"));
    }

    pub fn to_be_greater_than(&self, expected: impl Serialize) {
        let number = |value: &JsonValue| value.as_f64().unwrap_or(f64::NAN);
        self.assertions
            .greater_than(number(&self.actual), number(&js(expected)));
    }

    pub fn to_be_undefined(&self) {
        self.assertions.strict_equal(&self.actual, &JsonValue::Null);
    }

    pub fn to_equal(&self, expected: impl Serialize) {
        self.assertions.deep_equal(&self.actual, &js(expected));
    }

    pub fn to_have_length(&self, expected: usize) {
        let length = match &self.actual {
            JsonValue::Array(items) => js(items.len()),
            JsonValue::String(text) => js(pi_js::utf16_len(text)),
            _ => JsonValue::Null,
        };
        self.assertions.strict_equal(&length, &js(expected));
    }

    pub fn to_match_object(&self, expected: impl Serialize) {
        self.assertions
            .partial_deep_equal(&self.actual, &js(expected));
    }
}

/// `storage` with every commit checked against the receipt contract: one `receive` per stored batch, in order, with
/// increasing seqs, all before the call settles.
struct ReceiptCheck {
    storage: Arc<dyn Storage>,
    assertions: Arc<dyn StorageConformanceAssertions>,
}

fn check_receipts(
    storage: Arc<dyn Storage>,
    assertions: Arc<dyn StorageConformanceAssertions>,
) -> Arc<dyn Storage> {
    Arc::new(ReceiptCheck {
        storage,
        assertions,
    })
}

#[async_trait]
impl Storage for ReceiptCheck {
    async fn commit(
        &self,
        batches: &[Vec<StorageWrite>],
        receive: &mut (dyn FnMut(usize, Seq) + Send),
        commit_context: &Context,
    ) -> Result<CommitResult, AbortReason> {
        let mut seqs: Vec<Seq> = Vec::new();
        let assertions = &self.assertions;
        let mut recording = |index: usize, seq: Seq| {
            assertions.strict_equal(&js(index), &js(seqs.len()));
            if let Some(last) = seqs.last() {
                assertions.greater_than(seq.0 as f64, last.0 as f64);
            }
            seqs.push(seq);
            receive(index, seq);
        };
        let result = self
            .storage
            .commit(batches, &mut recording, commit_context)
            .await?;
        self.assertions
            .strict_equal(&js(seqs.len()), &js(stored(&result)));
        Ok(result)
    }

    fn publishing(
        &self,
        publish: Box<dyn FnOnce() + Send>,
        publishing_context: &Context,
    ) -> Result<(), AbortReason> {
        self.storage.publishing(publish, publishing_context)
    }

    async fn mint_id(&self) -> Result<u64, AbortReason> {
        self.storage.mint_id().await
    }

    async fn conversation(
        &self,
        id: ConversationId,
        context: &Context,
    ) -> Result<Option<ConversationRecord>, AbortReason> {
        self.storage.conversation(id, context).await
    }

    async fn scan_conversations(
        &self,
        query: &ConversationQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        context: &Context,
    ) -> Result<Page<ConversationRecord, Cursor>, AbortReason> {
        self.storage
            .scan_conversations(query, limit, cursor, context)
            .await
    }

    async fn entry(
        &self,
        id: EntryId,
        context: &Context,
    ) -> Result<Option<StoredEntry>, AbortReason> {
        self.storage.entry(id, context).await
    }

    async fn entry_in(
        &self,
        conversation_id: ConversationId,
        id: EntryId,
        context: &Context,
    ) -> Result<Option<StoredEntry>, AbortReason> {
        self.storage.entry_in(conversation_id, id, context).await
    }

    async fn find_latest_head_marker(
        &self,
        conversation_id: ConversationId,
        at_or_before_entry_id: Option<EntryId>,
        context: &Context,
    ) -> Result<Option<HeadMarker>, AbortReason> {
        self.storage
            .find_latest_head_marker(conversation_id, at_or_before_entry_id, context)
            .await
    }

    async fn scan_entries(
        &self,
        query: &EntryQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        context: &Context,
    ) -> Result<Page<EntryRecord, Cursor>, AbortReason> {
        self.storage
            .scan_entries(query, limit, cursor, context)
            .await
    }

    async fn task(&self, id: TaskId, context: &Context) -> Result<Option<TaskRecord>, AbortReason> {
        self.storage.task(id, context).await
    }

    async fn scan_tasks(
        &self,
        query: &TaskQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        context: &Context,
    ) -> Result<Page<TaskRecord, Cursor>, AbortReason> {
        self.storage.scan_tasks(query, limit, cursor, context).await
    }

    async fn submission(
        &self,
        id: SubmissionId,
        context: &Context,
    ) -> Result<Option<SubmissionRecord>, AbortReason> {
        self.storage.submission(id, context).await
    }

    async fn scan_submissions(
        &self,
        query: &SubmissionQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        context: &Context,
    ) -> Result<Page<SubmissionRecord, Cursor>, AbortReason> {
        self.storage
            .scan_submissions(query, limit, cursor, context)
            .await
    }

    async fn submission_by_request(
        &self,
        conversation_id: ConversationId,
        request_id: &str,
        context: &Context,
    ) -> Result<Option<SubmissionRecord>, AbortReason> {
        self.storage
            .submission_by_request(conversation_id, request_id, context)
            .await
    }

    async fn find_document(
        &self,
        address: &DocumentAddress,
        at: DocumentPoint,
        context: &Context,
    ) -> Result<Option<DocumentRecord>, AbortReason> {
        self.storage.find_document(address, at, context).await
    }

    async fn document(
        &self,
        id: DocumentId,
        at: DocumentPoint,
        context: &Context,
    ) -> Result<Option<StoredDocument>, AbortReason> {
        self.storage.document(id, at, context).await
    }

    async fn scan_documents(
        &self,
        query: &DocumentQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        context: &Context,
    ) -> Result<Page<DocumentRecord, Cursor>, AbortReason> {
        self.storage
            .scan_documents(query, limit, cursor, context)
            .await
    }

    async fn close(&self, context: &Context) -> Result<(), AbortReason> {
        self.storage.close(context).await
    }
}

fn create_case(
    options: &StorageConformanceOptions,
    name: &str,
    test: ConformanceTest,
) -> StorageConformanceCase {
    let options = options.clone();
    StorageConformanceCase {
        name: name.to_owned(),
        run: Arc::new(move || {
            let assertions = Arc::clone(&options.assertions);
            (options.with_storage)(Box::new(move |storage| {
                test(
                    check_receipts(storage, Arc::clone(&assertions)),
                    Expect(assertions),
                )
            }))
        }),
    }
}

const CURRENT: DocumentPoint = DocumentPoint::Current;

fn at(seq: Seq) -> DocumentPoint {
    DocumentPoint::Seq(seq)
}

/// A page with only the IDs of its items: `Page<Identified, Cursor>`.
fn identified<T: Serialize>(page: Page<T, Cursor>) -> Page<u64, Cursor> {
    Page {
        items: ids(&page.items),
        next: page.next,
    }
}

type Scan = Box<
    dyn Fn(Option<ScanOrder>, Option<Cursor>) -> BoxFuture<'static, Result<Page<u64>, AbortReason>>
        + Send
        + Sync,
>;

/// Creates runner-independent cases. `withStorage` must call and await its callback exactly once per case.
pub fn create_storage_conformance(
    options: StorageConformanceOptions,
) -> Vec<StorageConformanceCase> {
    vec![
        create_case(
            &options,
            "reserves ID 1 for the immutable root conversation",
            |storage, expect| {
                async move {
                    expect.that(storage.mint_id().await?).to_be(2);
                    expect
                        .that(create_root(&*storage).await?)
                        .to_be(ROOT_CONVERSATION_ID);
                    expect
                        .that(storage.conversation(ROOT_CONVERSATION_ID, context()).await?)
                        .to_equal(json!({ "id": ROOT_CONVERSATION_ID }));
                    expect
                        .rejects(
                            commit_writes(
                                &*storage,
                                writes(json!([{ "type": "conversation", "value": { "id": ROOT_CONVERSATION_ID } }])),
                                context(),
                            ),
                            &format!("ID {ROOT_CONVERSATION_ID} already belongs to conversation"),
                        )
                        .await;
                    Ok(())
                }
                .boxed()
            },
        ),
        create_case(
            &options,
            "receives a durable commit once before resolving, and never a refused one",
            |storage, expect| {
                async move {
                    let root_id = create_root(&*storage).await?;
                    let mut events: Vec<String> = Vec::new();
                    let entry_id = storage.mint_id().await?;
                    let mut read = None;
                    let mut seq: Option<Seq> = None;
                    let reader = Arc::clone(&storage);
                    let result = storage
                        .commit(
                            &[writes(json!([{ "type": "entry", "value": entry(entry_id, root_id, "message", json!({})) }]))],
                            &mut |_index, received| {
                                seq = Some(received);
                                events.push(format!("receive {received}"));
                                // The batch is durable when it is received: a read started now observes it.
                                let reader = Arc::clone(&reader);
                                read = Some(start(
                                    async move { reader.entry(EntryId(entry_id), context()).await }.boxed(),
                                ));
                            },
                            context(),
                        )
                        .await?;
                    events.push(format!("resolve {}", stored(&result)));
                    let seq_text = seq.map_or_else(|| "undefined".to_owned(), |seq| seq.to_string());
                    expect
                        .that(&events)
                        .to_equal(json!([format!("receive {seq_text}"), "resolve 1"]));
                    expect
                        .that(finish_read(read).await?.map(|found| found.commit_seq))
                        .to_be(seq);

                    events.clear();
                    let refused = storage
                        .commit(
                            &[writes(json!([{ "type": "conversation", "value": { "id": root_id } }]))],
                            &mut |_index, received| events.push(format!("receive {received}")),
                            context(),
                        )
                        .await?;
                    expect.that(stored(&refused)).to_be(0);
                    expect
                        .that(refusal(&refused))
                        .to_be(format!("Error: ID {root_id} already belongs to conversation"));
                    expect.that(&events).to_equal(json!([]));

                    let next = commit_writes(
                        &*storage,
                        writes(json!([{ "type": "entry", "value": entry(storage.mint_id().await?, root_id, "message", json!({})) }])),
                        context(),
                    )
                    .await?;
                    expect.that(next).to_be_greater_than(seq);
                    Ok(())
                }
                .boxed()
            },
        ),
        create_case(
            &options,
            "commits mixed table writes atomically and rolls all of them back on failure",
            |storage, expect| {
                async move {
                    let root_id = create_root(&*storage).await?;
                    let entry_id = storage.mint_id().await?;
                    let task_id = storage.mint_id().await?;
                    let submission_id = storage.mint_id().await?;
                    let task = pending_task(task_id, root_id);
                    let input = json!({
                        "id": submission_id,
                        "conversationId": root_id,
                        "requestId": "request-1",
                        "type": "input",
                        "status": "placed",
                        "entry": entry_id,
                    });
                    let initial_seq = commit_writes(
                        &*storage,
                        writes(json!([
                            { "type": "entry", "value": entry(entry_id, root_id, "user", json!({ "data": { "text": "hello" } })) },
                            { "type": "task", "value": task },
                            { "type": "submission", "value": input },
                        ])),
                        context(),
                    )
                    .await?;

                    expect
                        .that(stored_entry(&storage.entry(EntryId(entry_id), context()).await?))
                        .to_equal(json!({
                            "entry": entry(entry_id, root_id, "user", json!({ "data": { "text": "hello" } })),
                            "commitSeq": initial_seq,
                        }));
                    expect
                        .that(storage.task(TaskId(task_id), context()).await?)
                        .to_equal(&task);
                    expect
                        .that(storage.submission(SubmissionId(submission_id), context()).await?)
                        .to_equal(&input);

                    let transient_entry_id = storage.mint_id().await?;
                    let running_task = spread(
                        &task,
                        json!({ "state": { "status": "running", "checkpoint": { "phase": "effect" } } }),
                    );
                    let done_input = spread(&input, json!({ "status": "done", "answer": transient_entry_id }));
                    expect
                        .rejects(
                            commit_writes(
                                &*storage,
                                writes(json!([
                                    { "type": "task", "value": running_task },
                                    { "type": "submission", "value": done_input },
                                    { "type": "entry", "value": entry(transient_entry_id, root_id, "assistant", json!({})) },
                                    { "type": "conversation", "value": { "id": root_id } },
                                ])),
                                context(),
                            ),
                            &format!("ID {root_id} already belongs to conversation"),
                        )
                        .await;

                    expect
                        .that(storage.task(TaskId(task_id), context()).await?)
                        .to_equal(&task);
                    expect
                        .that(storage.submission(SubmissionId(submission_id), context()).await?)
                        .to_equal(&input);
                    expect
                        .that(stored_entry(&storage.entry(EntryId(transient_entry_id), context()).await?))
                        .to_be_undefined();
                    let after_rollback_seq = commit_writes(
                        &*storage,
                        writes(json!([{ "type": "entry", "value": entry(storage.mint_id().await?, root_id, "after-rollback", json!({})) }])),
                        context(),
                    )
                    .await?;
                    expect
                        .that(after_rollback_seq)
                        .to_be_greater_than(initial_seq);
                    Ok(())
                }
                .boxed()
            },
        ),
        create_case(
            &options,
            "detaches retained writes and every returned record",
            |storage, expect| {
                async move {
                    let root_id = create_root(&*storage).await?;
                    let entry_id = storage.mint_id().await?;
                    let task_id = storage.mint_id().await?;
                    let submission_id = storage.mint_id().await?;
                    let mut entry_data = json!({ "nested": [1, 2] });
                    let mut checkpoint = json!({ "phase": "ready", "nested": { "count": 1 } });
                    let mut detail = json!({ "codes": ["initial"] });
                    let stored_entry_value =
                        entry(entry_id, root_id, "note", json!({ "data": entry_data }));
                    let stored_task = spread(
                        &pending_task(task_id, root_id),
                        json!({ "state": { "status": "pending", "checkpoint": checkpoint } }),
                    );
                    let stored_input = json!({
                        "id": submission_id,
                        "conversationId": root_id,
                        "type": "input",
                        "status": "unanswered",
                        "reason": "failed",
                        "detail": detail,
                    });
                    let retained = writes(json!([
                        { "type": "entry", "value": stored_entry_value },
                        { "type": "task", "value": stored_task },
                        { "type": "submission", "value": stored_input },
                    ]));
                    commit_writes(&*storage, retained, context()).await?;

                    entry_data["nested"].as_array_mut().unwrap().push(json!(3));
                    checkpoint["nested"]["count"] = json!(2);
                    detail["codes"]
                        .as_array_mut()
                        .unwrap()
                        .push(json!("mutated"));
                    expect
                        .that(
                            storage
                                .entry(EntryId(entry_id), context())
                                .await?
                                .map(|found| found.entry.data),
                        )
                        .to_equal(json!({ "nested": [1, 2] }));
                    expect
                        .that(
                            storage
                                .task(TaskId(task_id), context())
                                .await?
                                .map(|task| task.state),
                        )
                        .to_equal(json!({
                            "status": "pending",
                            "checkpoint": { "phase": "ready", "nested": { "count": 1 } },
                        }));
                    expect
                        .that(
                            storage
                                .submission(SubmissionId(submission_id), context())
                                .await?
                                .map(|submission| submission.detail),
                        )
                        .to_equal(json!({ "codes": ["initial"] }));

                    let mut read_entry = storage
                        .entry(EntryId(entry_id), context())
                        .await?
                        .unwrap()
                        .entry;
                    if let Some(data) = read_entry.data.as_mut() {
                        data["nested"].as_array_mut().unwrap().push(json!(9));
                    }
                    let mut read_task =
                        js(storage.task(TaskId(task_id), context()).await?.unwrap());
                    if read_task["state"]["status"] != "terminal" {
                        read_task["state"]["checkpoint"]["nested"]["count"] = json!(9);
                    }
                    let mut read_input = storage
                        .submission(SubmissionId(submission_id), context())
                        .await?
                        .unwrap();
                    if let Some(detail) = read_input.detail.as_mut() {
                        detail["codes"]
                            .as_array_mut()
                            .unwrap()
                            .push(json!("read mutation"));
                    }

                    expect
                        .that(
                            storage
                                .entry(EntryId(entry_id), context())
                                .await?
                                .map(|found| found.entry.data),
                        )
                        .to_equal(json!({ "nested": [1, 2] }));
                    expect
                        .that(
                            storage
                                .task(TaskId(task_id), context())
                                .await?
                                .map(|task| task.state),
                        )
                        .to_equal(json!({
                            "status": "pending",
                            "checkpoint": { "phase": "ready", "nested": { "count": 1 } },
                        }));
                    expect
                        .that(
                            storage
                                .submission(SubmissionId(submission_id), context())
                                .await?
                                .map(|submission| submission.detail),
                        )
                        .to_equal(json!({ "codes": ["initial"] }));
                    Ok(())
                }
                .boxed()
            },
        ),
        create_case(
            &options,
            "detaches prototype-like JSON keys without changing object prototypes",
            |storage, expect| {
                async move {
                    let root_id = create_root(&*storage).await?;
                    let entry_id = storage.mint_id().await?;
                    let mut data: JsonValue = serde_json::from_str(
                        r#"{"__proto__":{"polluted":false},"constructor":{"label":"stored"},"toString":"value"}"#,
                    )
                    .expect("the data parses");
                    commit_writes(
                        &*storage,
                        writes(json!([{ "type": "entry", "value": entry(entry_id, root_id, "note", json!({ "data": data })) }])),
                        context(),
                    )
                    .await?;

                    data["__proto__"]["polluted"] = json!(true);
                    data["constructor"]["label"] = json!("mutated");
                    let mut first_read = storage
                        .entry(EntryId(entry_id), context())
                        .await?
                        .unwrap()
                        .entry
                        .data
                        .unwrap_or_default();
                    // JavaScript only: `Object.getPrototypeOf(firstRead)` is `Object.prototype`. JSON objects have no
                    // prototype in Rust.
                    expect
                        .that(first_read.as_object().is_some_and(|object| object.contains_key("__proto__")))
                        .to_be(true);
                    expect
                        .that(&first_read["__proto__"])
                        .to_equal(json!({ "polluted": false }));
                    expect
                        .that(&first_read["constructor"])
                        .to_equal(json!({ "label": "stored" }));
                    expect.that(&first_read["toString"]).to_be("value");
                    // JavaScript only: `({}).polluted` is `undefined`, so `Object.prototype` was not changed.

                    first_read["__proto__"]["polluted"] = json!(true);
                    let second_read = storage
                        .entry(EntryId(entry_id), context())
                        .await?
                        .unwrap()
                        .entry
                        .data
                        .unwrap_or_default();
                    expect
                        .that(&second_read["__proto__"])
                        .to_equal(json!({ "polluted": false }));
                    expect
                        .that(&second_read["constructor"])
                        .to_equal(json!({ "label": "stored" }));
                    expect.that(&second_read["toString"]).to_be("value");
                    Ok(())
                }
                .boxed()
            },
        ),
        create_case(
            &options,
            "indexes entries committed out of ID order",
            |storage, expect| {
                async move {
                    let root_id = create_root(&*storage).await?;
                    commit_writes(
                        &*storage,
                        writes(json!([
                            { "type": "entry", "value": entry(30, root_id, "message", json!({})) },
                            { "type": "entry", "value": entry(10, root_id, "message", json!({})) },
                            { "type": "entry", "value": entry(20, root_id, "marker", json!({ "head": 10 })) },
                        ])),
                        context(),
                    )
                    .await?;

                    expect
                        .that(ids(&storage
                            .scan_entries(&de(json!({ "conversationId": root_id })), 10, None, context())
                            .await?
                            .items))
                        .to_equal(json!([30, 20, 10]));
                    expect
                        .that(storage.find_latest_head_marker(root_id, None, context()).await?.map(|marker| marker.id))
                        .to_be(20);
                    Ok(())
                }
                .boxed()
            },
        ),
        create_case(
            &options,
            "continues an entry cursor below its last item after a newer commit",
            |storage, expect| {
                async move {
                    let root_id = create_root(&*storage).await?;
                    let oldest_id = storage.mint_id().await?;
                    let middle_id = storage.mint_id().await?;
                    let newest_id = storage.mint_id().await?;
                    commit_writes(
                        &*storage,
                        writes(json!([
                            { "type": "entry", "value": entry(oldest_id, root_id, "message", json!({})) },
                            { "type": "entry", "value": entry(middle_id, root_id, "message", json!({})) },
                            { "type": "entry", "value": entry(newest_id, root_id, "message", json!({})) },
                        ])),
                        context(),
                    )
                    .await?;

                    let query: EntryQuery = de(json!({ "conversationId": root_id }));
                    let first = storage.scan_entries(&query, 2, None, context()).await?;
                    expect.that(ids(&first.items)).to_equal(json!([newest_id, middle_id]));
                    let appended_id = storage.mint_id().await?;
                    commit_writes(
                        &*storage,
                        writes(json!([{ "type": "entry", "value": entry(appended_id, root_id, "message", json!({})) }])),
                        context(),
                    )
                    .await?;
                    let second = storage
                        .scan_entries(&query, 2, first.next.as_ref(), context())
                        .await?;
                    expect.that(ids(&second.items)).to_equal(json!([oldest_id]));
                    expect.that(&second.next).to_be_undefined();
                    Ok(())
                }
                .boxed()
            },
        ),
        create_case(
            &options,
            "paginates conversations by opaque cursor in ascending ID order",
            |storage, expect| {
                async move {
                    let root_id = create_root(&*storage).await?;
                    let second_id = storage.mint_id().await?;
                    let third_id = storage.mint_id().await?;
                    commit_writes(
                        &*storage,
                        writes(json!([
                            { "type": "conversation", "value": { "id": third_id } },
                            { "type": "conversation", "value": { "id": second_id } },
                        ])),
                        context(),
                    )
                    .await?;

                    let query = ConversationQuery::default();
                    let first = storage
                        .scan_conversations(&query, 2, None, context())
                        .await?;
                    expect
                        .that(ids(&first.items))
                        .to_equal(json!([root_id, second_id]));
                    expect.that(&first.next).to_be_defined();
                    let round_tripped_cursor = round_trip(&first.next);
                    let second = storage
                        .scan_conversations(&query, 2, round_tripped_cursor.as_ref(), context())
                        .await?;
                    expect.that(ids(&second.items)).to_equal(json!([third_id]));
                    expect.that(&second.next).to_be_undefined();
                    Ok(())
                }
                .boxed()
            },
        ),
        create_case(
            &options,
            "filters and pages conversations by durable owner edges",
            |storage, expect| {
                async move {
                    let root_id = create_root(&*storage).await?;
                    let other_owner_id = storage.mint_id().await?;
                    let first_task_id = storage.mint_id().await?;
                    let second_task_id = storage.mint_id().await?;
                    let first_id = storage.mint_id().await?;
                    let second_id = storage.mint_id().await?;
                    let third_id = storage.mint_id().await?;
                    commit_writes(
                        &*storage,
                        writes(json!([
                            { "type": "conversation", "value": { "id": other_owner_id } },
                            {
                                "type": "conversation",
                                "value": { "id": first_id, "owner": { "conversationId": root_id, "taskId": first_task_id } },
                            },
                            {
                                "type": "conversation",
                                "value": { "id": second_id, "owner": { "conversationId": root_id, "taskId": second_task_id } },
                            },
                            {
                                "type": "conversation",
                                "value": { "id": third_id, "owner": { "conversationId": other_owner_id, "taskId": first_task_id } },
                            },
                        ])),
                        context(),
                    )
                    .await?;

                    let by_root: ConversationQuery = de(json!({ "ownerConversationId": root_id }));
                    let first = storage.scan_conversations(&by_root, 1, None, context()).await?;
                    expect.that(ids(&first.items)).to_equal(json!([first_id]));
                    expect.that(&first.next).to_be_defined();
                    let second = storage
                        .scan_conversations(&by_root, 1, first.next.as_ref(), context())
                        .await?;
                    expect.that(ids(&second.items)).to_equal(json!([second_id]));
                    expect.that(&second.next).to_be_undefined();
                    expect
                        .that(ids(&storage
                            .scan_conversations(&de(json!({ "ownerTaskId": first_task_id })), 10, None, context())
                            .await?
                            .items))
                        .to_equal(json!([first_id, third_id]));
                    expect
                        .that(ids(&storage
                            .scan_conversations(
                                &de(json!({ "ownerConversationId": root_id, "ownerTaskId": first_task_id })),
                                10,
                                None,
                                context(),
                            )
                            .await?
                            .items))
                        .to_equal(json!([first_id]));
                    Ok(())
                }
                .boxed()
            },
        ),
        create_case(
            &options,
            "scans deep fork history newest-first through every ancestor cap",
            |storage, expect| {
                async move {
                    let root_id = create_root(&*storage).await?;
                    let root_first = storage.mint_id().await?;
                    let root_fork_point = storage.mint_id().await?;
                    let root_excluded_same_commit = storage.mint_id().await?;
                    let root_entries_seq = commit_writes(
                        &*storage,
                        writes(json!([
                            { "type": "entry", "value": entry(root_first, root_id, "message", json!({})) },
                            { "type": "entry", "value": entry(root_fork_point, root_id, "marker", json!({ "head": root_first })) },
                            { "type": "entry", "value": entry(root_excluded_same_commit, root_id, "message", json!({})) },
                        ])),
                        context(),
                    )
                    .await?;
                    let child_id = storage.mint_id().await?;
                    commit_writes(
                        &*storage,
                        writes(json!([{
                            "type": "conversation",
                            "value": { "id": child_id, "parent": { "conversationId": root_id, "at": root_fork_point } },
                        }])),
                        context(),
                    )
                    .await?;
                    let child_fork_point = storage.mint_id().await?;
                    let child_excluded = storage.mint_id().await?;
                    commit_writes(
                        &*storage,
                        writes(json!([
                            { "type": "entry", "value": entry(child_fork_point, child_id, "note", json!({})) },
                            { "type": "entry", "value": entry(child_excluded, child_id, "message", json!({})) },
                        ])),
                        context(),
                    )
                    .await?;
                    let root_excluded_later = storage.mint_id().await?;
                    commit_writes(
                        &*storage,
                        writes(json!([{ "type": "entry", "value": entry(root_excluded_later, root_id, "message", json!({})) }])),
                        context(),
                    )
                    .await?;
                    let grandchild_id = storage.mint_id().await?;
                    commit_writes(
                        &*storage,
                        writes(json!([{
                            "type": "conversation",
                            "value": { "id": grandchild_id, "parent": { "conversationId": child_id, "at": child_fork_point } },
                        }])),
                        context(),
                    )
                    .await?;
                    let grandchild_head = storage.mint_id().await?;
                    let grandchild_tail = storage.mint_id().await?;
                    let grandchild_entries_seq = commit_writes(
                        &*storage,
                        writes(json!([
                            { "type": "entry", "value": entry(grandchild_head, grandchild_id, "marker", json!({ "head": grandchild_head })) },
                            { "type": "entry", "value": entry(grandchild_tail, grandchild_id, "message", json!({})) },
                        ])),
                        context(),
                    )
                    .await?;
                    let child_excluded_later = storage.mint_id().await?;
                    commit_writes(
                        &*storage,
                        writes(json!([{ "type": "entry", "value": entry(child_excluded_later, child_id, "message", json!({})) }])),
                        context(),
                    )
                    .await?;

                    let descending: EntryQuery = de(json!({ "conversationId": grandchild_id }));
                    let first = storage.scan_entries(&descending, 2, None, context()).await?;
                    expect
                        .that(ids(&first.items))
                        .to_equal(json!([grandchild_tail, grandchild_head]));
                    let second = storage
                        .scan_entries(&descending, 2, first.next.as_ref(), context())
                        .await?;
                    expect
                        .that(ids(&second.items))
                        .to_equal(json!([child_fork_point, root_fork_point]));
                    let third = storage
                        .scan_entries(&descending, 2, second.next.as_ref(), context())
                        .await?;
                    expect.that(ids(&third.items)).to_equal(json!([root_first]));
                    expect.that(&third.next).to_be_undefined();

                    // Oldest first: the root's segment, then each fork's, each capped at the next fork point.
                    let ascending = json!({ "conversationId": grandchild_id, "order": "ascending" });
                    let first_up = storage
                        .scan_entries(&de(ascending.clone()), 2, None, context())
                        .await?;
                    expect
                        .that(ids(&first_up.items))
                        .to_equal(json!([root_first, root_fork_point]));
                    let second_up = storage
                        .scan_entries(&de(ascending.clone()), 2, first_up.next.as_ref(), context())
                        .await?;
                    expect
                        .that(ids(&second_up.items))
                        .to_equal(json!([child_fork_point, grandchild_head]));
                    let third_up = storage
                        .scan_entries(&descending, 2, second_up.next.as_ref(), context())
                        .await?;
                    expect.that(ids(&third_up.items)).to_equal(json!([grandchild_tail]));
                    expect.that(&third_up.next).to_be_undefined();
                    expect
                        .that(ids(&storage
                            .scan_entries(
                                &de(spread(
                                    &ascending,
                                    json!({ "minEntryId": root_fork_point, "maxEntryId": child_fork_point }),
                                )),
                                10,
                                None,
                                context(),
                            )
                            .await?
                            .items))
                        .to_equal(json!([root_fork_point, child_fork_point]));
                    expect
                        .rejects(
                            storage.scan_entries(
                                &de(json!({ "conversationId": grandchild_id, "order": "descending" })),
                                2,
                                first_up.next.as_ref(),
                                context(),
                            ),
                            "cursor",
                        )
                        .await;

                    let current_marker = storage
                        .find_latest_head_marker(ConversationId(grandchild_id), None, context())
                        .await?;
                    expect
                        .that(current_marker.as_ref().map(|marker| marker.id))
                        .to_be(grandchild_head);
                    expect
                        .that(current_marker.as_ref().and_then(|marker| marker.head))
                        .to_be(grandchild_head);
                    let historical_marker = storage
                        .find_latest_head_marker(
                            ConversationId(grandchild_id),
                            Some(EntryId(child_fork_point)),
                            context(),
                        )
                        .await?;
                    expect
                        .that(historical_marker.as_ref().map(|marker| marker.id))
                        .to_be(root_fork_point);
                    expect
                        .that(historical_marker.as_ref().and_then(|marker| marker.head))
                        .to_be(root_first);
                    expect
                        .that(
                            storage
                                .find_latest_head_marker(
                                    ConversationId(grandchild_id),
                                    Some(EntryId(root_first)),
                                    context(),
                                )
                                .await?,
                        )
                        .to_be_undefined();

                    let active: EntryQuery = de(json!({
                        "conversationId": grandchild_id,
                        "minEntryId": current_marker.as_ref().and_then(|marker| marker.head),
                    }));
                    let active_first = storage.scan_entries(&active, 1, None, context()).await?;
                    expect.that(ids(&active_first.items)).to_equal(json!([grandchild_tail]));
                    expect.that(&active_first.next).to_be_defined();
                    let active_second = storage
                        .scan_entries(&active, 1, active_first.next.as_ref(), context())
                        .await?;
                    expect.that(ids(&active_second.items)).to_equal(json!([grandchild_head]));
                    expect.that(&active_second.next).to_be_undefined();

                    expect
                        .that(ids(&storage
                            .scan_entries(
                                &de(json!({
                                    "conversationId": grandchild_id,
                                    "minEntryId": historical_marker.as_ref().and_then(|marker| marker.head),
                                    "maxEntryId": child_fork_point,
                                })),
                                10,
                                None,
                                context(),
                            )
                            .await?
                            .items))
                        .to_equal(json!([child_fork_point, root_fork_point, root_first]));

                    let entry_at = |id: u64| {
                        let storage = Arc::clone(&storage);
                        async move { storage.entry(EntryId(id), context()).await }
                    };
                    let entry_in = |conversation_id: u64, id: u64| {
                        let storage = Arc::clone(&storage);
                        async move {
                            storage
                                .entry_in(ConversationId(conversation_id), EntryId(id), context())
                                .await
                        }
                    };
                    expect
                        .that(stored_entry(&entry_at(root_first).await?))
                        .to_equal(json!({
                            "entry": entry(root_first, root_id, "message", json!({})),
                            "commitSeq": root_entries_seq,
                        }));
                    expect
                        .that(entry_at(root_fork_point).await?.map(|found| found.commit_seq))
                        .to_be(root_entries_seq);
                    expect
                        .that(entry_at(grandchild_head).await?.map(|found| found.commit_seq))
                        .to_be(grandchild_entries_seq);
                    expect
                        .that(entry_at(grandchild_tail).await?.map(|found| found.commit_seq))
                        .to_be(grandchild_entries_seq);
                    expect.that(stored_entry(&entry_at(999_999).await?)).to_be_undefined();

                    expect
                        .that(stored_entry(&entry_in(grandchild_id, root_first).await?))
                        .to_equal(json!({
                            "entry": entry(root_first, root_id, "message", json!({})),
                            "commitSeq": root_entries_seq,
                        }));
                    expect
                        .that(
                            entry_in(grandchild_id, child_fork_point)
                                .await?
                                .map(|found| found.entry.conversation_id),
                        )
                        .to_be(child_id);
                    expect
                        .that(entry_in(grandchild_id, grandchild_tail).await?.map(|found| found.commit_seq))
                        .to_be(grandchild_entries_seq);
                    expect
                        .that(stored_entry(&entry_in(grandchild_id, root_excluded_same_commit).await?))
                        .to_be_undefined();
                    expect
                        .that(stored_entry(&entry_in(grandchild_id, root_excluded_later).await?))
                        .to_be_undefined();
                    expect
                        .that(stored_entry(&entry_in(grandchild_id, child_excluded).await?))
                        .to_be_undefined();
                    expect
                        .that(stored_entry(&entry_in(grandchild_id, child_excluded_later).await?))
                        .to_be_undefined();
                    expect
                        .that(stored_entry(&entry_in(root_id.0, grandchild_head).await?))
                        .to_be_undefined();
                    expect
                        .that(stored_entry(&entry_in(grandchild_id, 999_999).await?))
                        .to_be_undefined();
                    expect
                        .rejects(entry_in(999_999, root_first), "Unknown conversation")
                        .await;
                    expect
                        .rejects(
                            storage.scan_entries(&de(json!({ "conversationId": 999_999 })), 10, None, context()),
                            "Unknown conversation",
                        )
                        .await;
                    Ok(())
                }
                .boxed()
            },
        ),
        create_case(
            &options,
            "scans tables in either ID order and continues a cursor in its order",
            |storage, expect| {
                async move {
                    let root_id = create_root(&*storage).await?;
                    let mut conversation_ids = vec![root_id.0];
                    let mut task_ids: Vec<u64> = Vec::new();
                    let mut submission_ids: Vec<u64> = Vec::new();
                    for _index in 0..3 {
                        let conversation_id = storage.mint_id().await?;
                        let task_id = storage.mint_id().await?;
                        let submission_id = storage.mint_id().await?;
                        commit_writes(
                            &*storage,
                            writes(json!([
                                { "type": "conversation", "value": { "id": conversation_id } },
                                { "type": "task", "value": pending_task(task_id, root_id) },
                                {
                                    "type": "submission",
                                    "value": { "id": submission_id, "conversationId": root_id, "type": "input", "status": "queued" },
                                },
                            ])),
                            context(),
                        )
                        .await?;
                        conversation_ids.push(conversation_id);
                        task_ids.push(task_id);
                        submission_ids.push(submission_id);
                    }
                    let conversations = Arc::clone(&storage);
                    let tasks = Arc::clone(&storage);
                    let submissions = Arc::clone(&storage);
                    let scans: Vec<(Scan, Vec<u64>)> = vec![
                        (
                            Box::new(move |order, cursor| {
                                let storage = Arc::clone(&conversations);
                                async move {
                                    let query = ConversationQuery { order, ..ConversationQuery::default() };
                                    Ok(identified(storage.scan_conversations(&query, 2, cursor.as_ref(), context()).await?))
                                }
                                .boxed()
                            }),
                            conversation_ids,
                        ),
                        (
                            Box::new(move |order, cursor| {
                                let storage = Arc::clone(&tasks);
                                async move {
                                    let query = TaskQuery { order, ..TaskQuery::default() };
                                    Ok(identified(storage.scan_tasks(&query, 2, cursor.as_ref(), context()).await?))
                                }
                                .boxed()
                            }),
                            task_ids,
                        ),
                        (
                            Box::new(move |order, cursor| {
                                let storage = Arc::clone(&submissions);
                                async move {
                                    let query = SubmissionQuery { order, ..SubmissionQuery::default() };
                                    Ok(identified(storage.scan_submissions(&query, 2, cursor.as_ref(), context()).await?))
                                }
                                .boxed()
                            }),
                            submission_ids,
                        ),
                    ];
                    async fn all(scan: &Scan, order: Option<ScanOrder>) -> Result<Vec<u64>, AbortReason> {
                        let mut found = Vec::new();
                        let mut page = scan(order, None).await?;
                        found.extend(page.items.iter().copied());
                        while page.next.is_some() {
                            // A cursor carries its order; the query may omit it.
                            page = scan(None, round_trip(&page.next)).await?;
                            found.extend(page.items.iter().copied());
                        }
                        Ok(found)
                    }
                    for (scan, ids) in &scans {
                        let reversed: Vec<u64> = ids.iter().rev().copied().collect();
                        expect.that(all(scan, None).await?).to_equal(ids);
                        expect.that(all(scan, Some(ScanOrder::Ascending)).await?).to_equal(ids);
                        expect
                            .that(all(scan, Some(ScanOrder::Descending)).await?)
                            .to_equal(&reversed);
                        let descending = scan(Some(ScanOrder::Descending), None).await?;
                        expect
                            .that(scan(Some(ScanOrder::Descending), descending.next.clone()).await?.items)
                            .to_equal(&reversed[2.min(reversed.len())..4.min(reversed.len())]);
                        expect
                            .rejects(scan(Some(ScanOrder::Ascending), descending.next.clone()), "cursor")
                            .await;
                    }
                    Ok(())
                }
                .boxed()
            },
        ),
        create_case(
            &options,
            "replaces complete task records and pages filtered task scans",
            |storage, expect| {
                async move {
                    let root_id = create_root(&*storage).await?;
                    let first_id = storage.mint_id().await?;
                    let second_id = storage.mint_id().await?;
                    let third_id = storage.mint_id().await?;
                    let first = spread(&pending_task(first_id, root_id), json!({ "memos": { "winner": "first" } }));
                    let second = spread(&pending_task(second_id, root_id), json!({ "background": true }));
                    let third = spread(&pending_task(third_id, root_id), json!({ "abortRequested": true }));
                    commit_writes(
                        &*storage,
                        writes(json!([
                            { "type": "task", "value": first },
                            { "type": "task", "value": second },
                            { "type": "task", "value": third },
                        ])),
                        context(),
                    )
                    .await?;

                    let running = spread(
                        &first,
                        json!({
                            "state": { "status": "running", "checkpoint": { "phase": "effect", "attempt": 1 } },
                            "abortRequested": true,
                        }),
                    );
                    commit_writes(&*storage, writes(json!([{ "type": "task", "value": running }])), context()).await?;
                    expect.that(storage.task(TaskId(first_id), context()).await?).to_equal(&running);
                    let terminal = json!({
                        "id": first_id,
                        "conversationId": root_id,
                        "kind": first["kind"],
                        "version": first["version"],
                        "input": first["input"],
                        "state": { "status": "terminal", "outcome": { "status": "completed", "result": { "entryId": 99 } } },
                        "background": false,
                        "abortRequested": true,
                    });
                    commit_writes(&*storage, writes(json!([{ "type": "task", "value": terminal }])), context()).await?;
                    expect.that(storage.task(TaskId(first_id), context()).await?).to_equal(&terminal);

                    let pending: TaskQuery = de(json!({ "status": "pending" }));
                    let pending_page = storage.scan_tasks(&pending, 1, None, context()).await?;
                    expect.that(ids(&pending_page.items)).to_equal(json!([second_id]));
                    expect.that(&pending_page.next).to_be_defined();
                    expect
                        .that(ids(&storage
                            .scan_tasks(&pending, 1, pending_page.next.as_ref(), context())
                            .await?
                            .items))
                        .to_equal(json!([third_id]));
                    expect
                        .that(storage
                            .scan_tasks(&de(json!({ "status": "terminal", "abortRequested": true })), 10, None, context())
                            .await?
                            .items)
                        .to_equal(json!([terminal]));
                    expect
                        .that(ids(&storage
                            .scan_tasks(&de(json!({ "background": true })), 10, None, context())
                            .await?
                            .items))
                        .to_equal(json!([second_id]));
                    Ok(())
                }
                .boxed()
            },
        ),
        create_case(
            &options,
            "stores owners and scans waiting and completing tasks by status",
            |storage, expect| {
                async move {
                    let root_id = create_root(&*storage).await?;
                    let owner_id = storage.mint_id().await?;
                    let waiting_id = storage.mint_id().await?;
                    let completing_id = storage.mint_id().await?;
                    let owner = pending_task(owner_id, root_id);
                    let waiting = spread(
                        &pending_task(waiting_id, root_id),
                        json!({
                            "owner": owner_id,
                            "state": { "status": "waiting", "checkpoint": { "phase": "next" }, "on": [owner_id], "policy": "allSettled" },
                            "memos": { "kept": true },
                        }),
                    );
                    let mut base = pending_task(completing_id, root_id);
                    base.as_object_mut().unwrap().remove("state");
                    let completing = spread(
                        &base,
                        json!({
                            "owner": owner_id,
                            "state": { "status": "completing", "outcome": { "status": "failed", "error": { "message": "held" } } },
                        }),
                    );
                    let task_writes = [&owner, &waiting, &completing]
                        .into_iter()
                        .map(|value| json!({ "type": "task", "value": value }))
                        .collect();
                    commit_writes(&*storage, writes(JsonValue::Array(task_writes)), context()).await?;
                    expect.that(storage.task(TaskId(waiting_id), context()).await?).to_equal(&waiting);
                    expect.that(storage.task(TaskId(completing_id), context()).await?).to_equal(&completing);
                    let scan = |status: &'static str| {
                        let storage = Arc::clone(&storage);
                        async move {
                            Ok::<_, AbortReason>(
                                storage
                                    .scan_tasks(&de(json!({ "status": status })), 10, None, context())
                                    .await?
                                    .items,
                            )
                        }
                    };
                    expect.that(scan("waiting").await?).to_equal(json!([waiting]));
                    expect.that(scan("completing").await?).to_equal(json!([completing]));
                    expect.that(ids(&scan("pending").await?)).to_equal(json!([owner_id]));
                    let terminal = spread(
                        &completing,
                        json!({ "state": { "status": "terminal", "outcome": completing["state"]["outcome"] } }),
                    );
                    commit_writes(&*storage, writes(json!([{ "type": "task", "value": terminal }])), context()).await?;
                    expect.that(scan("completing").await?).to_equal(json!([]));
                    expect.that(scan("terminal").await?).to_equal(json!([terminal]));
                    Ok(())
                }
                .boxed()
            },
        ),
        create_case(
            &options,
            "stores and scans sleeping tasks by status",
            |storage, expect| {
                async move {
                    let root_id = create_root(&*storage).await?;
                    let sleeping_id = storage.mint_id().await?;
                    let sleeping = spread(
                        &pending_task(sleeping_id, root_id),
                        json!({
                            "state": { "status": "sleeping", "checkpoint": { "phase": "next" }, "until": 61_000 },
                            "memos": { "kept": true },
                        }),
                    );
                    commit_writes(&*storage, writes(json!([{ "type": "task", "value": sleeping }])), context()).await?;
                    expect.that(storage.task(TaskId(sleeping_id), context()).await?).to_equal(&sleeping);
                    let scan = |status: &'static str| {
                        let storage = Arc::clone(&storage);
                        async move {
                            Ok::<_, AbortReason>(
                                storage
                                    .scan_tasks(&de(json!({ "status": status })), 10, None, context())
                                    .await?
                                    .items,
                            )
                        }
                    };
                    expect.that(scan("sleeping").await?).to_equal(json!([sleeping]));
                    let running = spread(
                        &sleeping,
                        json!({ "state": { "status": "running", "checkpoint": { "phase": "next" } } }),
                    );
                    commit_writes(&*storage, writes(json!([{ "type": "task", "value": running }])), context()).await?;
                    expect.that(scan("sleeping").await?).to_equal(json!([]));
                    expect.that(scan("running").await?).to_equal(json!([running]));
                    Ok(())
                }
                .boxed()
            },
        ),
        create_case(
            &options,
            "round-trips sleeps on signals, any waits, and wakes",
            |storage, expect| {
                async move {
                    let root_id = create_root(&*storage).await?;
                    let mut ids: Vec<u64> = Vec::new();
                    for _index in 0..5 {
                        ids.push(storage.mint_id().await?);
                    }
                    let signals = json!([{ "signal": "app.answer", "key": "a" }]);
                    let memos = json!({ "pi.signal.app.answer/a": { "version": 1, "value": { "text": "yes" } } });
                    let tasks = vec![
                        // A sleep without `until`, waiting only for a signal.
                        spread(
                            &pending_task(ids[0], root_id),
                            json!({ "state": { "status": "sleeping", "checkpoint": { "phase": "next" }, "signals": signals } }),
                        ),
                        spread(
                            &pending_task(ids[1], root_id),
                            json!({
                                "state": { "status": "sleeping", "checkpoint": { "phase": "next" }, "until": 61_000, "signals": signals },
                                "memos": memos,
                            }),
                        ),
                        spread(
                            &pending_task(ids[2], root_id),
                            json!({
                                "state": { "status": "waiting", "checkpoint": { "phase": "next" }, "on": [ids[0], ids[1]], "policy": "any" },
                            }),
                        ),
                        spread(
                            &pending_task(ids[3], root_id),
                            json!({
                                "state": { "status": "pending", "checkpoint": { "phase": "next" }, "wake": { "reason": "tasks", "ended": [ids[0]] } },
                            }),
                        ),
                        spread(
                            &pending_task(ids[4], root_id),
                            json!({
                                "state": {
                                    "status": "running",
                                    "checkpoint": { "phase": "next" },
                                    "wake": { "reason": "signal", "signal": "app.answer", "key": "a" },
                                },
                            }),
                        ),
                    ];
                    commit_writes(
                        &*storage,
                        writes(JsonValue::Array(
                            tasks.iter().map(|value| json!({ "type": "task", "value": value })).collect(),
                        )),
                        context(),
                    )
                    .await?;
                    for task in &tasks {
                        let id = TaskId(task["id"].as_u64().unwrap());
                        expect.that(storage.task(id, context()).await?).to_equal(task);
                    }
                    let scan = |status: &'static str| {
                        let storage = Arc::clone(&storage);
                        async move {
                            Ok::<_, AbortReason>(
                                storage
                                    .scan_tasks(&de(json!({ "status": status })), 10, None, context())
                                    .await?
                                    .items,
                            )
                        }
                    };
                    expect.that(scan("sleeping").await?).to_equal(json!([tasks[0], tasks[1]]));
                    expect.that(scan("waiting").await?).to_equal(json!([tasks[2]]));
                    Ok(())
                }
                .boxed()
            },
        ),
        create_case(
            &options,
            "indexes request IDs per conversation and replaces complete submission records",
            |storage, expect| {
                async move {
                    let root_id = create_root(&*storage).await?;
                    let second_conversation_id = storage.mint_id().await?;
                    commit_writes(
                        &*storage,
                        writes(json!([{ "type": "conversation", "value": { "id": second_conversation_id } }])),
                        context(),
                    )
                    .await?;
                    let first_id = storage.mint_id().await?;
                    let second_id = storage.mint_id().await?;
                    let other_conversation_id = storage.mint_id().await?;
                    let first = json!({
                        "id": first_id,
                        "conversationId": root_id,
                        "requestId": "same",
                        "type": "input",
                        "status": "queued",
                    });
                    let second = json!({
                        "id": second_id,
                        "conversationId": root_id,
                        "requestId": "other",
                        "type": "input",
                        "status": "queued",
                    });
                    let other_conversation = json!({
                        "id": other_conversation_id,
                        "conversationId": second_conversation_id,
                        "requestId": "same",
                        "type": "input",
                        "status": "queued",
                    });
                    commit_writes(
                        &*storage,
                        writes(json!([
                            { "type": "submission", "value": first },
                            { "type": "submission", "value": second },
                            { "type": "submission", "value": other_conversation },
                        ])),
                        context(),
                    )
                    .await?;
                    expect
                        .that(storage.submission_by_request(root_id, "same", context()).await?)
                        .to_equal(&first);
                    expect
                        .that(
                            storage
                                .submission_by_request(ConversationId(second_conversation_id), "same", context())
                                .await?,
                        )
                        .to_equal(&other_conversation);

                    let placed_second = spread(
                        &second,
                        json!({ "status": "placed", "entry": storage.mint_id().await? }),
                    );
                    commit_writes(
                        &*storage,
                        writes(json!([{ "type": "submission", "value": placed_second }])),
                        context(),
                    )
                    .await?;
                    expect
                        .that(storage.submission(SubmissionId(second_id), context()).await?)
                        .to_equal(&placed_second);
                    expect
                        .that(storage.submission_by_request(root_id, "other", context()).await?)
                        .to_equal(&placed_second);

                    let scan_ids = |query: JsonValue| {
                        let storage = Arc::clone(&storage);
                        async move {
                            let query: SubmissionQuery = de(query);
                            let mut found: Vec<u64> = Vec::new();
                            let mut cursor: Option<Cursor> = None;
                            loop {
                                let page = storage
                                    .scan_submissions(&query, 1, cursor.as_ref(), context())
                                    .await?;
                                found.extend(ids(&page.items));
                                cursor = page.next;
                                if cursor.is_none() {
                                    break;
                                }
                            }
                            Ok::<_, AbortReason>(found)
                        }
                    };
                    expect
                        .that(scan_ids(json!({})).await?)
                        .to_equal(json!([first_id, second_id, other_conversation_id]));
                    expect
                        .that(scan_ids(json!({ "conversationId": root_id })).await?)
                        .to_equal(json!([first_id, second_id]));
                    // A status change moves the record between status scans.
                    expect
                        .that(scan_ids(json!({ "status": "queued" })).await?)
                        .to_equal(json!([first_id, other_conversation_id]));
                    expect
                        .that(scan_ids(json!({ "status": "placed" })).await?)
                        .to_equal(json!([second_id]));
                    expect
                        .that(scan_ids(json!({ "conversationId": second_conversation_id, "status": "queued" })).await?)
                        .to_equal(json!([other_conversation_id]));
                    expect
                        .that(scan_ids(json!({ "conversationId": second_conversation_id, "status": "placed" })).await?)
                        .to_equal(json!([]));
                    expect
                        .that(storage
                            .scan_submissions(&de(json!({ "status": "placed" })), 10, None, context())
                            .await?
                            .items)
                        .to_equal(json!([placed_second]));
                    Ok(())
                }
                .boxed()
            },
        ),
        create_case(
            &options,
            "stores passive write submissions without input-only lifecycle states",
            |storage, expect| {
                async move {
                    let root_id = create_root(&*storage).await?;
                    let done_id = storage.mint_id().await?;
                    let failed_id = storage.mint_id().await?;
                    let queued_done = json!({
                        "id": done_id,
                        "conversationId": root_id,
                        "requestId": "passive-done",
                        "type": "write",
                        "status": "queued",
                    });
                    let queued_failed = json!({
                        "id": failed_id,
                        "conversationId": root_id,
                        "requestId": "passive-failed",
                        "type": "write",
                        "status": "queued",
                    });
                    commit_writes(
                        &*storage,
                        writes(json!([
                            { "type": "submission", "value": queued_done },
                            { "type": "submission", "value": queued_failed },
                        ])),
                        context(),
                    )
                    .await?;

                    let done = spread(
                        &queued_done,
                        json!({ "status": "done", "entry": storage.mint_id().await? }),
                    );
                    let unanswered = spread(
                        &queued_failed,
                        json!({ "status": "unanswered", "reason": "closed", "detail": { "retryable": false } }),
                    );
                    commit_writes(
                        &*storage,
                        writes(json!([
                            { "type": "submission", "value": done },
                            { "type": "submission", "value": unanswered },
                        ])),
                        context(),
                    )
                    .await?;
                    expect
                        .that(storage.submission(SubmissionId(done_id), context()).await?)
                        .to_equal(&done);
                    expect
                        .that(storage.submission_by_request(root_id, "passive-done", context()).await?)
                        .to_equal(&done);
                    expect
                        .that(storage.submission(SubmissionId(failed_id), context()).await?)
                        .to_equal(&unanswered);
                    expect
                        .that(storage.submission_by_request(root_id, "passive-failed", context()).await?)
                        .to_equal(&unanswered);
                    Ok(())
                }
                .boxed()
            },
        ),
        create_case(
            &options,
            "stores continue submissions, which have no entry and are never queued",
            |storage, expect| {
                async move {
                    let root_id = create_root(&*storage).await?;
                    let done_id = storage.mint_id().await?;
                    let failed_id = storage.mint_id().await?;
                    let placed_done = json!({
                        "id": done_id,
                        "conversationId": root_id,
                        "requestId": "continue-done",
                        "type": "continue",
                        "status": "placed",
                    });
                    let placed_failed = json!({
                        "id": failed_id,
                        "conversationId": root_id,
                        "requestId": "continue-failed",
                        "type": "continue",
                        "status": "placed",
                    });
                    commit_writes(
                        &*storage,
                        writes(json!([
                            { "type": "submission", "value": placed_done },
                            { "type": "submission", "value": placed_failed },
                        ])),
                        context(),
                    )
                    .await?;
                    expect
                        .that(storage.submission(SubmissionId(done_id), context()).await?)
                        .to_equal(&placed_done);
                    expect
                        .that(
                            storage
                                .scan_submissions(
                                    &de(json!({ "status": "placed" })),
                                    10,
                                    None,
                                    context(),
                                )
                                .await?
                                .items,
                        )
                        .to_equal(json!([placed_done, placed_failed]));

                    let done = spread(
                        &placed_done,
                        json!({ "status": "done", "answer": storage.mint_id().await? }),
                    );
                    let unanswered = spread(
                        &placed_failed,
                        json!({ "status": "unanswered", "reason": "nothing_to_answer" }),
                    );
                    commit_writes(
                        &*storage,
                        writes(json!([
                            { "type": "submission", "value": done },
                            { "type": "submission", "value": unanswered },
                        ])),
                        context(),
                    )
                    .await?;
                    expect
                        .that(storage.submission(SubmissionId(done_id), context()).await?)
                        .to_equal(&done);
                    expect
                        .that(
                            storage
                                .submission_by_request(root_id, "continue-done", context())
                                .await?,
                        )
                        .to_equal(&done);
                    expect
                        .that(
                            storage
                                .submission(SubmissionId(failed_id), context())
                                .await?,
                        )
                        .to_equal(&unanswered);
                    expect
                        .that(
                            storage
                                .submission_by_request(root_id, "continue-failed", context())
                                .await?,
                        )
                        .to_equal(&unanswered);
                    Ok(())
                }
                .boxed()
            },
        ),
        create_case(
            &options,
            "reconstructs rewindable documents and preserves half-open incarnations",
            |storage, expect| {
                async move {
                    let root_id = create_root(&*storage).await?;
                    let first_id = storage.mint_id().await?;
                    let first_record = json!({
                        "id": first_id,
                        "kind": "conversation.notes",
                        "scope": { "kind": "conversation", "conversationId": root_id },
                        "history": "rewindable",
                        "fork": "asOf",
                    });
                    let mut initial = json!({ "items": ["a"], "nested": { "count": 1 } });
                    let created_at = commit_writes(
                        &*storage,
                        writes(json!([{
                            "type": "document.create",
                            "record": first_record,
                            "content": { "kind": "base", "version": 1, "value": initial },
                        }])),
                        context(),
                    )
                    .await?;
                    let mut appended = json!(["b"]);
                    let ops = json!([
                        ["p", ["items"], 1, 0, appended],
                        ["s", ["nested", "count"], 2],
                    ]);
                    let changed_at = commit_writes(
                        &*storage,
                        writes(json!([{
                            "type": "document.change",
                            "id": first_id,
                            "content": { "kind": "delta", "version": 1, "ops": ops },
                        }])),
                        context(),
                    )
                    .await?;

                    initial["items"].as_array_mut().unwrap().push(json!("caller mutation"));
                    appended.as_array_mut().unwrap().push(json!("caller mutation"));
                    let document = |id: u64, point: DocumentPoint| {
                        let storage = Arc::clone(&storage);
                        async move { storage.document(DocumentId(id), point, context()).await }
                    };
                    expect
                        .that(document(first_id, at(created_at)).await?)
                        .to_match_object(json!({
                            "version": 1,
                            "value": { "items": ["a"], "nested": { "count": 1 } },
                            "deltasSinceBase": 0,
                        }));
                    let changed = document(first_id, at(changed_at)).await?.unwrap();
                    expect
                        .that(&changed.value)
                        .to_equal(json!({ "items": ["a", "b"], "nested": { "count": 2 } }));
                    expect.that(changed.deltas_since_base).to_be(1);
                    let mut changed_value = js(&changed.value);
                    changed_value["items"].as_array_mut().unwrap().push(json!("read mutation"));
                    expect
                        .that(document(first_id, CURRENT).await?.map(|found| found.value))
                        .to_equal(json!({ "items": ["a", "b"], "nested": { "count": 2 } }));

                    let checkpoint_at = commit_writes(
                        &*storage,
                        writes(json!([{
                            "type": "document.change",
                            "id": first_id,
                            "content": { "kind": "base", "version": 2, "value": { "items": ["checkpoint"], "nested": { "count": 3 } } },
                        }])),
                        context(),
                    )
                    .await?;
                    let replaced_at = commit_writes(
                        &*storage,
                        writes(json!([{
                            "type": "document.change",
                            "id": first_id,
                            "content": {
                                "kind": "delta",
                                "version": 2,
                                "ops": [["r", { "items": ["replacement"], "nested": { "count": 4 } }]],
                            },
                        }])),
                        context(),
                    )
                    .await?;
                    expect
                        .that(document(first_id, at(changed_at)).await?)
                        .to_match_object(json!({
                            "version": 1,
                            "value": { "items": ["a", "b"], "nested": { "count": 2 } },
                        }));
                    expect
                        .that(document(first_id, at(checkpoint_at)).await?)
                        .to_match_object(json!({
                            "version": 2,
                            "value": { "items": ["checkpoint"], "nested": { "count": 3 } },
                            "deltasSinceBase": 0,
                        }));
                    expect
                        .that(document(first_id, at(replaced_at)).await?)
                        .to_match_object(json!({
                            "value": { "items": ["replacement"], "nested": { "count": 4 } },
                            "deltasSinceBase": 1,
                        }));
                    expect
                        .that(document(first_id, CURRENT).await?.map(|found| found.deltas_since_base))
                        .to_be(1);

                    let second_id = storage.mint_id().await?;
                    let retired_at = commit_writes(
                        &*storage,
                        writes(json!([
                            {
                                "type": "document.create",
                                "record": spread(&first_record, json!({ "id": second_id })),
                                "content": { "kind": "base", "version": 1, "value": { "items": ["new"] } },
                            },
                            { "type": "document.retire", "id": first_id },
                            {
                                "type": "document.change",
                                "id": first_id,
                                "content": { "kind": "delta", "version": 2, "ops": [["s", ["retiring"], true]] },
                            },
                        ])),
                        context(),
                    )
                    .await?;
                    let address: DocumentAddress =
                        de(json!({ "kind": first_record["kind"], "scope": first_record["scope"] }));
                    expect
                        .that(storage.find_document(&address, at(changed_at), context()).await?.map(|record| record.id))
                        .to_be(first_id);
                    expect
                        .that(storage.find_document(&address, at(retired_at), context()).await?)
                        .to_match_object(json!({ "id": second_id, "createdAt": retired_at }));
                    expect
                        .that(ids(&storage
                            .scan_documents(
                                &de(json!({ "scope": first_record["scope"], "at": changed_at })),
                                10,
                                None,
                                context(),
                            )
                            .await?
                            .items))
                        .to_equal(json!([first_id]));
                    expect
                        .that(ids(&storage
                            .scan_documents(
                                &de(json!({ "scope": first_record["scope"], "at": retired_at })),
                                10,
                                None,
                                context(),
                            )
                            .await?
                            .items))
                        .to_equal(json!([second_id]));
                    expect.that(document(first_id, at(retired_at)).await?).to_be_undefined();
                    expect
                        .that(document(second_id, CURRENT).await?.map(|found| found.value))
                        .to_equal(json!({ "items": ["new"] }));
                    Ok(())
                }
                .boxed()
            },
        ),
        create_case(
            &options,
            "streams long document tails across root replacement deltas",
            |storage, expect| {
                async move {
                    let root_id = create_root(&*storage).await?;
                    let id = storage.mint_id().await?;
                    let record = json!({
                        "id": id,
                        "kind": "conversation.long-tail",
                        "scope": { "kind": "conversation", "conversationId": root_id },
                        "history": "rewindable",
                        "fork": "asOf",
                    });
                    let initial = json!({
                        "revision": 0,
                        "rows": (0..512).map(|value| json!({ "value": value, "stable": format!("row-{value}") })).collect::<Vec<_>>(),
                    });
                    let created_at = commit_writes(
                        &*storage,
                        writes(json!([{
                            "type": "document.create",
                            "record": record,
                            "content": { "kind": "base", "version": 1, "value": initial },
                        }])),
                        context(),
                    )
                    .await?;
                    let mut before_replacement = initial.clone();
                    let mut before_replacement_at = created_at;
                    let rows = before_replacement["rows"].as_array().unwrap().len() as i64;
                    for revision in 1..=24_i64 {
                        let index = ((revision * 17) % rows) as usize;
                        before_replacement["rows"][index]["value"] = json!(-revision);
                        before_replacement["revision"] = json!(revision);
                        before_replacement_at = commit_writes(
                            &*storage,
                            writes(json!([{
                                "type": "document.change",
                                "id": id,
                                "content": {
                                    "kind": "delta",
                                    "version": 1,
                                    "ops": [
                                        ["s", ["rows", index, "value"], -revision],
                                        ["s", ["revision"], revision],
                                    ],
                                },
                            }])),
                            context(),
                        )
                        .await?;
                    }

                    let mut replacement = json!({
                        "revision": 100,
                        "rows": (0..512).map(|value| json!({ "value": 10_000 + value, "stable": format!("new-{value}") })).collect::<Vec<_>>(),
                    });
                    let replacement_snapshot = replacement.clone();
                    let replacement_at = commit_writes(
                        &*storage,
                        writes(json!([{
                            "type": "document.change",
                            "id": id,
                            "content": { "kind": "delta", "version": 1, "ops": [["r", replacement]] },
                        }])),
                        context(),
                    )
                    .await?;
                    replacement["rows"][0]["value"] = json!(-999);

                    let mut current = replacement_snapshot.clone();
                    let rows = current["rows"].as_array().unwrap().len() as i64;
                    for revision in 101..=124_i64 {
                        let index = ((revision * 19) % rows) as usize;
                        current["rows"][index]["value"] = json!(-revision);
                        current["revision"] = json!(revision);
                        commit_writes(
                            &*storage,
                            writes(json!([{
                                "type": "document.change",
                                "id": id,
                                "content": {
                                    "kind": "delta",
                                    "version": 1,
                                    "ops": [
                                        ["s", ["rows", index, "value"], -revision],
                                        ["s", ["revision"], revision],
                                    ],
                                },
                            }])),
                            context(),
                        )
                        .await?;
                    }

                    let document = |point: DocumentPoint| {
                        let storage = Arc::clone(&storage);
                        async move {
                            Ok::<_, AbortReason>(
                                storage
                                    .document(DocumentId(id), point, context())
                                    .await?
                                    .map(|found| found.value),
                            )
                        }
                    };
                    expect.that(document(at(created_at)).await?).to_equal(&initial);
                    expect
                        .that(document(at(before_replacement_at)).await?)
                        .to_equal(&before_replacement);
                    expect
                        .that(document(at(replacement_at)).await?)
                        .to_equal(&replacement_snapshot);
                    let read = document(CURRENT).await?.unwrap();
                    expect.that(&read).to_equal(&current);
                    let mut read = js(&read);
                    read["rows"][0]["value"] = json!(-1_000);
                    expect.that(document(CURRENT).await?).to_equal(&current);
                    Ok(())
                }
                .boxed()
            },
        ),
        create_case(
            &options,
            "copies stored document bases independently and rejects ambiguous sources",
            |storage, expect| {
                async move {
                    let root_id = create_root(&*storage).await?;
                    let child_id = storage.mint_id().await?;
                    let second_child_id = storage.mint_id().await?;
                    commit_writes(
                        &*storage,
                        writes(json!([
                            { "type": "conversation", "value": { "id": child_id } },
                            { "type": "conversation", "value": { "id": second_child_id } },
                        ])),
                        context(),
                    )
                    .await?;
                    let source_id = storage.mint_id().await?;
                    let source_record = json!({
                        "id": source_id,
                        "kind": "copy.source",
                        "scope": { "kind": "conversation", "conversationId": root_id },
                        "history": "rewindable",
                        "fork": "asOf",
                    });
                    let created_at = commit_writes(
                        &*storage,
                        writes(json!([{
                            "type": "document.create",
                            "record": source_record,
                            "content": { "kind": "base", "version": 2, "value": { "count": 1, "rows": [{ "value": "base" }] } },
                        }])),
                        context(),
                    )
                    .await?;
                    commit_writes(
                        &*storage,
                        writes(json!([{
                            "type": "document.change",
                            "id": source_id,
                            "content": {
                                "kind": "delta",
                                "version": 2,
                                "ops": [
                                    ["s", ["count"], 2],
                                    ["p", ["rows"], 1, 0, [{ "value": "current" }]],
                                ],
                            },
                        }])),
                        context(),
                    )
                    .await?;
                    let historical_copy_id = storage.mint_id().await?;
                    let current_copy_id = storage.mint_id().await?;
                    let retired_copy_id = storage.mint_id().await?;
                    let child_record = |id: u64, conversation_id: u64| {
                        json!({
                            "id": id,
                            "kind": "copy.source",
                            "scope": { "kind": "conversation", "conversationId": conversation_id },
                            "history": "rewindable",
                            "fork": "asOf",
                        })
                    };
                    commit_writes(
                        &*storage,
                        writes(json!([
                            {
                                "type": "document.copy",
                                "record": child_record(historical_copy_id, child_id),
                                "source": { "id": source_id, "at": created_at },
                            },
                            {
                                "type": "document.copy",
                                "record": child_record(current_copy_id, second_child_id),
                                "source": { "id": source_id, "at": "current" },
                            },
                            {
                                "type": "document.copy",
                                "record": child_record(retired_copy_id, root_id.0),
                                "source": { "id": source_id, "at": "current" },
                            },
                            { "type": "document.retire", "id": retired_copy_id },
                        ])),
                        context(),
                    )
                    .await?;
                    let document = |id: u64| {
                        let storage = Arc::clone(&storage);
                        async move { storage.document(DocumentId(id), CURRENT, context()).await }
                    };
                    expect
                        .that(document(historical_copy_id).await?)
                        .to_match_object(json!({
                            "version": 2,
                            "value": { "count": 1, "rows": [{ "value": "base" }] },
                        }));
                    expect
                        .that(document(current_copy_id).await?)
                        .to_match_object(json!({
                            "version": 2,
                            "value": { "count": 2, "rows": [{ "value": "base" }, { "value": "current" }] },
                        }));
                    expect.that(document(retired_copy_id).await?).to_be_undefined();

                    commit_writes(
                        &*storage,
                        writes(json!([
                            {
                                "type": "document.change",
                                "id": source_id,
                                "content": { "kind": "base", "version": 2, "value": { "count": 99, "rows": [] } },
                            },
                            { "type": "document.retire", "id": source_id },
                        ])),
                        context(),
                    )
                    .await?;
                    expect
                        .that(document(current_copy_id).await?.map(|found| found.value))
                        .to_equal(json!({ "count": 2, "rows": [{ "value": "base" }, { "value": "current" }] }));

                    let latest_source_id = storage.mint_id().await?;
                    let latest_copy_id = storage.mint_id().await?;
                    let latest_source = json!({
                        "id": latest_source_id,
                        "kind": "copy.latest",
                        "scope": { "kind": "conversation", "conversationId": root_id },
                        "history": "latest",
                        "fork": "current",
                    });
                    commit_writes(
                        &*storage,
                        writes(json!([{
                            "type": "document.create",
                            "record": latest_source,
                            "content": { "kind": "base", "version": 4, "value": { "retained": "copy" } },
                        }])),
                        context(),
                    )
                    .await?;
                    commit_writes(
                        &*storage,
                        writes(json!([{
                            "type": "document.copy",
                            "record": spread(
                                &latest_source,
                                json!({ "id": latest_copy_id, "scope": { "kind": "conversation", "conversationId": child_id } }),
                            ),
                            "source": { "id": latest_source_id, "at": "current" },
                        }])),
                        context(),
                    )
                    .await?;
                    commit_writes(
                        &*storage,
                        writes(json!([
                            {
                                "type": "document.change",
                                "id": latest_source_id,
                                "content": { "kind": "base", "version": 4, "value": { "retained": "source-only" } },
                            },
                            { "type": "document.retire", "id": latest_source_id },
                        ])),
                        context(),
                    )
                    .await?;
                    expect
                        .that(document(latest_copy_id).await?)
                        .to_match_object(json!({ "version": 4, "value": { "retained": "copy" } }));

                    let conflict_id = storage.mint_id().await?;
                    let conflict_error = commit_writes(
                        &*storage,
                        writes(json!([
                            {
                                "type": "document.copy",
                                "record": child_record(conflict_id, child_id),
                                "source": { "id": current_copy_id, "at": "current" },
                            },
                            { "type": "document.retire", "id": current_copy_id },
                        ])),
                        context(),
                    )
                    .await
                    .err();
                    // Rejected without effect: the copy and the retirement in the same batch are both absent.
                    // `conflictError instanceof Error`: the commit was rejected.
                    expect.that(conflict_error.is_some()).to_be(true);
                    expect.that(document(conflict_id).await?).to_be_undefined();
                    expect
                        .that(document(current_copy_id).await?.map(|found| found.value))
                        .to_equal(json!({ "count": 2, "rows": [{ "value": "base" }, { "value": "current" }] }));

                    let mismatch_id = storage.mint_id().await?;
                    let mismatch_error = commit_writes(
                        &*storage,
                        writes(json!([{
                            "type": "document.copy",
                            "record": spread(&child_record(mismatch_id, child_id), json!({ "kind": "copy.mismatch" })),
                            "source": { "id": current_copy_id, "at": "current" },
                        }])),
                        context(),
                    )
                    .await
                    .err();
                    expect.that(mismatch_error.is_some()).to_be(true);
                    expect.that(document(mismatch_id).await?).to_be_undefined();
                    Ok(())
                }
                .boxed()
            },
        ),
        create_case(
            &options,
            "uses bases for version transitions and rejects historical reads of current-only documents",
            |storage, expect| {
                async move {
                    create_root(&*storage).await?;
                    let id = storage.mint_id().await?;
                    let record = json!({
                        "id": id,
                        "kind": "session.settings",
                        "scope": { "kind": "session" },
                    });
                    commit_writes(
                        &*storage,
                        writes(json!([{
                            "type": "document.create",
                            "record": record,
                            "content": { "kind": "base", "version": 1, "value": { "count": 1 } },
                        }])),
                        context(),
                    )
                    .await?;
                    commit_writes(
                        &*storage,
                        writes(json!([{
                            "type": "document.change",
                            "id": id,
                            "content": { "kind": "delta", "version": 1, "ops": [["s", ["count"], 2]] },
                        }])),
                        context(),
                    )
                    .await?;
                    let migrated_at = commit_writes(
                        &*storage,
                        writes(json!([{
                            "type": "document.change",
                            "id": id,
                            "content": { "kind": "base", "version": 2, "value": { "count": 3 } },
                        }])),
                        context(),
                    )
                    .await?;
                    expect
                        .that(storage.document(DocumentId(id), CURRENT, context()).await?)
                        .to_match_object(json!({ "version": 2, "value": { "count": 3 } }));
                    expect
                        .rejects(
                            storage.document(DocumentId(id), at(migrated_at), context()),
                            "does not retain historical content",
                        )
                        .await;

                    expect
                        .rejects(
                            commit_writes(
                                &*storage,
                                writes(json!([{
                                    "type": "document.change",
                                    "id": id,
                                    "content": { "kind": "delta", "version": 1, "ops": [["s", ["count"], 4]] },
                                }])),
                                context(),
                            ),
                            "version transition requires a base",
                        )
                        .await;
                    expect
                        .that(storage.document(DocumentId(id), CURRENT, context()).await?.map(|found| found.value))
                        .to_equal(json!({ "count": 3 }));
                    commit_writes(
                        &*storage,
                        writes(json!([{ "type": "document.retire", "id": id }])),
                        context(),
                    )
                    .await?;
                    expect
                        .that(storage.document(DocumentId(id), CURRENT, context()).await?)
                        .to_be_undefined();
                    Ok(())
                }
                .boxed()
            },
        ),
        create_case(
            &options,
            "indexes logical addresses and exact-scope scans independently",
            |storage, expect| {
                async move {
                    let root_id = create_root(&*storage).await?;
                    let first_id = storage.mint_id().await?;
                    let second_id = storage.mint_id().await?;
                    let conversation_id = storage.mint_id().await?;
                    let task_id = storage.mint_id().await?;
                    let task_singleton_id = storage.mint_id().await?;
                    let task_family_id = storage.mint_id().await?;
                    let task_other_kind_id = storage.mint_id().await?;
                    let created_at = commit_writes(
                        &*storage,
                        writes(json!([
                            { "type": "task", "value": pending_task(task_id, root_id) },
                            {
                                "type": "document.create",
                                "record": {
                                    "id": first_id,
                                    "kind": "cache",
                                    "scope": { "kind": "session" },
                                    "key": "__proto__",
                                },
                                "content": { "kind": "base", "version": 1, "value": { "owner": "first" } },
                            },
                            {
                                "type": "document.create",
                                "record": {
                                    "id": second_id,
                                    "kind": "cache",
                                    "scope": { "kind": "session" },
                                    "key": "constructor",
                                },
                                "content": { "kind": "base", "version": 1, "value": { "owner": "second" } },
                            },
                            {
                                "type": "document.create",
                                "record": {
                                    "id": conversation_id,
                                    "kind": "cache",
                                    "scope": { "kind": "conversation", "conversationId": root_id },
                                    "history": "latest",
                                    "fork": "current",
                                    "key": "__proto__",
                                },
                                "content": { "kind": "base", "version": 1, "value": { "owner": "conversation" } },
                            },
                            {
                                "type": "document.create",
                                "record": {
                                    "id": task_singleton_id,
                                    "kind": "task.cache",
                                    "scope": { "kind": "task", "taskId": task_id },
                                },
                                "content": { "kind": "base", "version": 1, "value": { "owner": "singleton" } },
                            },
                            {
                                "type": "document.create",
                                "record": {
                                    "id": task_family_id,
                                    "kind": "task.cache",
                                    "scope": { "kind": "task", "taskId": task_id },
                                    "key": "member",
                                },
                                "content": { "kind": "base", "version": 1, "value": { "owner": "family" } },
                            },
                            {
                                "type": "document.create",
                                "record": {
                                    "id": task_other_kind_id,
                                    "kind": "task.other",
                                    "scope": { "kind": "task", "taskId": task_id },
                                },
                                "content": { "kind": "base", "version": 1, "value": { "owner": "other" } },
                            },
                        ])),
                        context(),
                    )
                    .await?;

                    let find = |address: JsonValue| {
                        let storage = Arc::clone(&storage);
                        async move {
                            Ok::<_, AbortReason>(
                                storage
                                    .find_document(&de(address), CURRENT, context())
                                    .await?
                                    .map(|record| record.id),
                            )
                        }
                    };
                    expect
                        .that(find(json!({ "kind": "cache", "scope": { "kind": "session" }, "key": "__proto__" })).await?)
                        .to_be(first_id);
                    let session: DocumentQuery = de(json!({ "scope": { "kind": "session" }, "at": "current" }));
                    expect
                        .that(storage.scan_documents(&session, 1, None, context()).await?.items)
                        .to_have_length(1);
                    let first = storage.scan_documents(&session, 1, None, context()).await?;
                    let second = storage
                        .scan_documents(&session, 1, first.next.as_ref(), context())
                        .await?;
                    expect
                        .that(ids(&[first.items, second.items].concat()))
                        .to_equal(json!([first_id, second_id]));
                    expect
                        .that(ids(&storage
                            .scan_documents(
                                &de(json!({ "scope": { "kind": "conversation", "conversationId": root_id }, "at": "current" })),
                                10,
                                None,
                                context(),
                            )
                            .await?
                            .items))
                        .to_equal(json!([conversation_id]));
                    expect
                        .that(find(json!({ "kind": "task.cache", "scope": { "kind": "task", "taskId": task_id } })).await?)
                        .to_be(task_singleton_id);
                    expect
                        .that(
                            find(json!({ "kind": "task.cache", "scope": { "kind": "task", "taskId": task_id }, "key": "member" }))
                                .await?,
                        )
                        .to_be(task_family_id);
                    expect
                        .that(ids(&storage
                            .scan_documents(
                                &de(json!({ "scope": { "kind": "task", "taskId": task_id }, "at": "current", "kind": "task.cache" })),
                                10,
                                None,
                                context(),
                            )
                            .await?
                            .items))
                        .to_equal(json!([task_singleton_id, task_family_id]));
                    expect
                        .rejects(
                            storage.document(DocumentId(task_singleton_id), at(created_at), context()),
                            "does not retain historical content",
                        )
                        .await;
                    Ok(())
                }
                .boxed()
            },
        ),
        create_case(
            &options,
            "keeps document lifecycle failures atomic and gives create-plus-retire an empty lifetime",
            |storage, expect| {
                async move {
                    let root_id = create_root(&*storage).await?;
                    let first_id = storage.mint_id().await?;
                    let second_id = storage.mint_id().await?;
                    let record = json!({
                        "id": first_id,
                        "kind": "singleton",
                        "scope": { "kind": "session" },
                    });
                    commit_writes(
                        &*storage,
                        writes(json!([{
                            "type": "document.create",
                            "record": record,
                            "content": { "kind": "base", "version": 1, "value": { "value": 1 } },
                        }])),
                        context(),
                    )
                    .await?;
                    expect
                        .rejects(
                            commit_writes(
                                &*storage,
                                writes(json!([
                                    {
                                        "type": "document.create",
                                        "record": spread(&record, json!({ "id": second_id })),
                                        "content": { "kind": "base", "version": 1, "value": { "value": 2 } },
                                    },
                                    { "type": "document.change", "id": first_id, "content": { "kind": "delta", "version": 1, "ops": [] } },
                                ])),
                                context(),
                            ),
                            "already has a current incarnation",
                        )
                        .await;
                    expect
                        .that(storage.document(DocumentId(first_id), CURRENT, context()).await?.map(|found| found.value))
                        .to_equal(json!({ "value": 1 }));
                    expect
                        .that(storage.document(DocumentId(second_id), CURRENT, context()).await?)
                        .to_be_undefined();

                    let empty_id = storage.mint_id().await?;
                    let empty_at = commit_writes(
                        &*storage,
                        writes(json!([
                            {
                                "type": "document.create",
                                "record": {
                                    "id": empty_id,
                                    "kind": record["kind"],
                                    "key": "empty",
                                    "scope": { "kind": "conversation", "conversationId": root_id },
                                    "history": "rewindable",
                                    "fork": "initial",
                                },
                                "content": { "kind": "base", "version": 1, "value": {} },
                            },
                            { "type": "document.retire", "id": empty_id },
                        ])),
                        context(),
                    )
                    .await?;
                    expect
                        .that(storage.document(DocumentId(empty_id), CURRENT, context()).await?)
                        .to_be_undefined();
                    expect
                        .that(storage.document(DocumentId(empty_id), at(empty_at), context()).await?)
                        .to_be_undefined();
                    expect
                        .that(
                            storage
                                .find_document(
                                    &de(json!({
                                        "kind": record["kind"],
                                        "scope": { "kind": "conversation", "conversationId": root_id },
                                        "key": "empty",
                                    })),
                                    at(empty_at),
                                    context(),
                                )
                                .await?,
                        )
                        .to_be_undefined();
                    Ok(())
                }
                .boxed()
            },
        ),
        create_case(
            &options,
            "refuses a creation and a change of one document in one commit, in either order",
            |storage, expect| {
                async move {
                    create_root(&*storage).await?;
                    for order in ["create first", "change first"] {
                        let id = storage.mint_id().await?;
                        let create = json!({
                            "type": "document.create",
                            "record": { "id": id, "kind": "twice", "key": order, "scope": { "kind": "session" } },
                            "content": { "kind": "base", "version": 1, "value": { "x": 1 } },
                        });
                        let change = json!({
                            "type": "document.change",
                            "id": id,
                            "content": { "kind": "delta", "version": 1, "ops": [["s", ["x"], 2]] },
                        });
                        let batch = if order == "create first" {
                            json!([create, change])
                        } else {
                            json!([change, create])
                        };
                        expect
                            .rejects(
                                commit_writes(&*storage, writes(batch), context()),
                                "more than one content command",
                            )
                            .await;
                        expect
                            .that(storage.document(DocumentId(id), CURRENT, context()).await?)
                            .to_be_undefined();
                    }
                    Ok(())
                }
                .boxed()
            },
        ),
        create_case(
            &options,
            "rolls back record tables and secondary indexes when a document command fails",
            |storage, expect| {
                async move {
                    let root_id = create_root(&*storage).await?;
                    let task_id = storage.mint_id().await?;
                    let submission_id = storage.mint_id().await?;
                    let document_id = storage.mint_id().await?;
                    let task = pending_task(task_id, root_id);
                    let submission = json!({
                        "id": submission_id,
                        "conversationId": root_id,
                        "requestId": "atomic",
                        "type": "input",
                        "status": "queued",
                    });
                    let record = json!({
                        "id": document_id,
                        "kind": "atomic",
                        "scope": { "kind": "session" },
                    });
                    let baseline_seq = commit_writes(
                        &*storage,
                        writes(json!([
                            { "type": "task", "value": task },
                            { "type": "submission", "value": submission },
                            { "type": "document.create", "record": record, "content": { "kind": "base", "version": 1, "value": { "count": 1 } } },
                        ])),
                        context(),
                    )
                    .await?;

                    let entry_id = storage.mint_id().await?;
                    let conflicting_document_id = storage.mint_id().await?;
                    expect
                        .rejects(
                            commit_writes(
                                &*storage,
                                writes(json!([
                                    {
                                        "type": "task",
                                        "value": spread(&task, json!({ "state": { "status": "running", "checkpoint": { "phase": "effect" } } })),
                                    },
                                    {
                                        "type": "submission",
                                        "value": spread(&submission, json!({ "status": "unanswered", "reason": "failed" })),
                                    },
                                    { "type": "entry", "value": entry(entry_id, root_id, "transient", json!({})) },
                                    {
                                        "type": "document.create",
                                        "record": spread(&record, json!({ "id": conflicting_document_id })),
                                        "content": { "kind": "base", "version": 1, "value": { "count": 2 } },
                                    },
                                ])),
                                context(),
                            ),
                            "already has a current incarnation",
                        )
                        .await;

                    expect.that(storage.task(TaskId(task_id), context()).await?).to_equal(&task);
                    expect
                        .that(storage
                            .scan_tasks(&de(json!({ "status": "pending" })), 10, None, context())
                            .await?
                            .items)
                        .to_equal(json!([task]));
                    expect
                        .that(storage.submission_by_request(root_id, "atomic", context()).await?)
                        .to_equal(&submission);
                    expect
                        .that(stored_entry(&storage.entry(EntryId(entry_id), context()).await?))
                        .to_be_undefined();
                    expect
                        .that(storage.document(DocumentId(conflicting_document_id), CURRENT, context()).await?)
                        .to_be_undefined();
                    expect
                        .that(
                            storage
                                .find_document(&de(json!({ "kind": record["kind"], "scope": record["scope"] })), CURRENT, context())
                                .await?
                                .map(|found| found.id),
                        )
                        .to_be(document_id);
                    let after_rollback_seq = commit_writes(
                        &*storage,
                        writes(json!([{
                            "type": "document.change",
                            "id": document_id,
                            "content": { "kind": "delta", "version": 1, "ops": [["s", ["count"], 3]] },
                        }])),
                        context(),
                    )
                    .await?;
                    expect
                        .that(after_rollback_seq)
                        .to_be_greater_than(baseline_seq);
                    Ok(())
                }
                .boxed()
            },
        ),
        create_case(
            &options,
            "keeps one global record ID namespace and rejects exhausted ID minting",
            |storage, expect| {
                async move {
                    let root_id = create_root(&*storage).await?;
                    let explicit_entry_id: u64 = 100;
                    commit_writes(
                        &*storage,
                        writes(json!([{ "type": "entry", "value": entry(explicit_entry_id, root_id, "message", json!({})) }])),
                        context(),
                    )
                    .await?;
                    expect.that(storage.mint_id().await?).to_be(101);
                    expect
                        .rejects(
                            commit_writes(
                                &*storage,
                                writes(json!([{ "type": "task", "value": pending_task(explicit_entry_id, root_id) }])),
                                context(),
                            ),
                            &format!("ID {explicit_entry_id} already belongs to entry"),
                        )
                        .await;

                    /// `Number.MAX_SAFE_INTEGER`.
                    const MAX_SAFE_INTEGER: u64 = 9_007_199_254_740_991;
                    commit_writes(
                        &*storage,
                        writes(json!([{ "type": "entry", "value": entry(MAX_SAFE_INTEGER, root_id, "last-id", json!({})) }])),
                        context(),
                    )
                    .await?;
                    expect.rejects(storage.mint_id(), "ID space is exhausted").await;
                    expect.rejects(storage.mint_id(), "ID space is exhausted").await;
                    Ok(())
                }
                .boxed()
            },
        ),
        create_case(
            &options,
            "commits batches in order, each with its seq, checked against the earlier ones",
            |storage, expect| {
                async move {
                    let root_id = create_root(&*storage).await?;
                    let first_id = storage.mint_id().await?;
                    let last_id = storage.mint_id().await?;
                    let document_id = storage.mint_id().await?;
                    let mut receipts: Vec<(usize, Seq)> = Vec::new();
                    let mut read = None;
                    let reader = Arc::clone(&storage);
                    let result = storage
                        .commit(
                            &[
                                writes(json!([
                                    { "type": "entry", "value": entry(first_id, root_id, "message", json!({})) },
                                    {
                                        "type": "document.create",
                                        "record": {
                                            "id": document_id,
                                            "kind": "batch.doc",
                                            "scope": { "kind": "conversation", "conversationId": root_id },
                                            "history": "latest",
                                            "fork": "initial",
                                        },
                                        "content": { "kind": "base", "version": 1, "value": { "count": 1 } },
                                    },
                                ])),
                                // Changes the document the batch before created.
                                writes(json!([{
                                    "type": "document.change",
                                    "id": document_id,
                                    "content": { "kind": "delta", "version": 1, "ops": [["s", ["count"], 2]] },
                                }])),
                                writes(json!([{ "type": "entry", "value": entry(last_id, root_id, "message", json!({})) }])),
                            ],
                            &mut |index, seq| {
                                receipts.push((index, seq));
                                // Receipts follow the last durable batch: a read started at the first observes it.
                                if read.is_none() {
                                    let reader = Arc::clone(&reader);
                                    read = Some(start(
                                        async move { reader.entry(EntryId(last_id), context()).await }.boxed(),
                                    ));
                                }
                            },
                            context(),
                        )
                        .await?;
                    expect.that(commit_result(&result)).to_equal(json!({ "kind": "stored", "stored": 3 }));
                    expect
                        .that(receipts.iter().map(|(index, _)| *index).collect::<Vec<_>>())
                        .to_equal(json!([0, 1, 2]));
                    let seq_at = |index: usize| receipts.get(index).map(|(_, seq)| *seq);
                    let (first, second, last) = (seq_at(0), seq_at(1), seq_at(2));
                    expect.that(second).to_be_greater_than(first);
                    expect.that(last).to_be_greater_than(second);
                    expect
                        .that(finish_read(read).await?.map(|found| found.commit_seq))
                        .to_be(last);
                    expect
                        .that(storage.entry(EntryId(first_id), context()).await?.map(|found| found.commit_seq))
                        .to_be(first);
                    expect
                        .that(
                            storage
                                .document(DocumentId(document_id), CURRENT, context())
                                .await?
                                .map(|found| found.value),
                        )
                        .to_equal(json!({ "count": 2 }));
                    let next = commit_writes(
                        &*storage,
                        writes(json!([{ "type": "entry", "value": entry(storage.mint_id().await?, root_id, "message", json!({})) }])),
                        context(),
                    )
                    .await?;
                    expect.that(next).to_be_greater_than(last);
                    Ok(())
                }
                .boxed()
            },
        ),
        create_case(
            &options,
            "stores the batches before the first one refused, and none after it",
            |storage, expect| {
                async move {
                    let root_id = create_root(&*storage).await?;
                    let first_id = storage.mint_id().await?;
                    let after_id = storage.mint_id().await?;
                    let mut receipts: Vec<usize> = Vec::new();
                    let task_id = storage.mint_id().await?;
                    let result = storage
                        .commit(
                            &[
                                writes(json!([{ "type": "entry", "value": entry(first_id, root_id, "message", json!({})) }])),
                                // Refused against the state the first batch left: the ID is taken now.
                                writes(json!([
                                    { "type": "task", "value": pending_task(task_id, root_id) },
                                    { "type": "entry", "value": entry(first_id, root_id, "message", json!({})) },
                                ])),
                                writes(json!([{ "type": "entry", "value": entry(after_id, root_id, "message", json!({})) }])),
                            ],
                            &mut |index, _seq| receipts.push(index),
                            context(),
                        )
                        .await?;
                    expect.that(stored(&result)).to_be(1);
                    expect
                        .that(refusal(&result))
                        .to_be(format!("Error: ID {first_id} already belongs to entry"));
                    expect.that(&receipts).to_equal(json!([0]));
                    expect
                        .that(stored_entry(&storage.entry(EntryId(first_id), context()).await?))
                        .to_be_defined();
                    expect
                        .that(stored_entry(&storage.entry(EntryId(after_id), context()).await?))
                        .to_be_undefined();
                    expect
                        .that(ids(&storage.scan_tasks(&TaskQuery::default(), 10, None, context()).await?.items))
                        .to_equal(json!([]));

                    // A refused first batch stores nothing; the storage goes on.
                    let refused = storage
                        .commit(
                            &[writes(json!([{ "type": "conversation", "value": { "id": root_id } }]))],
                            &mut |index, _seq| receipts.push(index),
                            context(),
                        )
                        .await?;
                    expect.that(stored(&refused)).to_be(0);
                    expect
                        .that(refusal(&refused))
                        .to_be(format!("Error: ID {root_id} already belongs to conversation"));
                    expect.that(&receipts).to_equal(json!([0]));
                    commit_writes(
                        &*storage,
                        writes(json!([{ "type": "entry", "value": entry(after_id, root_id, "message", json!({})) }])),
                        context(),
                    )
                    .await?;
                    expect
                        .that(stored_entry(&storage.entry(EntryId(after_id), context()).await?))
                        .to_be_defined();
                    Ok(())
                }
                .boxed()
            },
        ),
        create_case(
            &options,
            "refuses a later batch its own malformed actions fail, keeping the batches before it",
            |storage, expect| {
                async move {
                    let root_id = create_root(&*storage).await?;
                    let document_id = storage.mint_id().await?;
                    commit_writes(
                        &*storage,
                        writes(json!([{
                            "type": "document.create",
                            "record": { "id": document_id, "kind": "staged", "scope": { "kind": "session" } },
                            "content": { "kind": "base", "version": 1, "value": { "n": 1 } },
                        }])),
                        context(),
                    )
                    .await?;
                    let first_id = storage.mint_id().await?;
                    let second_id = storage.mint_id().await?;
                    let after_id = storage.mint_id().await?;
                    let mut receipts: Vec<usize> = Vec::new();
                    let result = storage
                        .commit(
                            &[
                                writes(json!([{ "type": "entry", "value": entry(first_id, root_id, "message", json!({})) }])),
                                // Malformed in itself, whatever is stored: one document retired twice.
                                writes(json!([
                                    { "type": "entry", "value": entry(second_id, root_id, "message", json!({})) },
                                    { "type": "document.retire", "id": document_id },
                                    { "type": "document.retire", "id": document_id },
                                ])),
                                writes(json!([{ "type": "entry", "value": entry(after_id, root_id, "message", json!({})) }])),
                            ],
                            &mut |index, _seq| receipts.push(index),
                            context(),
                        )
                        .await?;
                    expect.that(stored(&result)).to_be(1);
                    expect.that(kind(&result)).to_be("refused");
                    expect.that(&receipts).to_equal(json!([0]));
                    expect
                        .that(stored_entry(&storage.entry(EntryId(first_id), context()).await?))
                        .to_be_defined();
                    expect
                        .that(stored_entry(&storage.entry(EntryId(second_id), context()).await?))
                        .to_be_undefined();
                    expect
                        .that(stored_entry(&storage.entry(EntryId(after_id), context()).await?))
                        .to_be_undefined();
                    expect
                        .that(
                            storage
                                .document(DocumentId(document_id), CURRENT, context())
                                .await?
                                .map(|found| found.value),
                        )
                        .to_equal(json!({ "n": 1 }));
                    Ok(())
                }
                .boxed()
            },
        ),
        create_case(
            &options,
            "resolves a batched copy against the state the earlier batches left",
            |storage, expect| {
                async move {
                    let root_id = create_root(&*storage).await?;
                    let child_id = storage.mint_id().await?;
                    let source_id = storage.mint_id().await?;
                    let copy_id = storage.mint_id().await?;
                    let record = |id: u64, conversation_id: u64| {
                        json!({
                            "id": id,
                            "kind": "batch.copy",
                            "scope": { "kind": "conversation", "conversationId": conversation_id },
                            "history": "rewindable",
                            "fork": "asOf",
                        })
                    };
                    let mut seqs: Vec<Seq> = Vec::new();
                    let result = storage
                        .commit(
                            &[
                                writes(json!([{
                                    "type": "document.create",
                                    "record": record(source_id, root_id.0),
                                    "content": { "kind": "base", "version": 1, "value": { "count": 1 } },
                                }])),
                                writes(json!([{
                                    "type": "document.change",
                                    "id": source_id,
                                    "content": { "kind": "delta", "version": 1, "ops": [["s", ["count"], 2]] },
                                }])),
                                writes(json!([
                                    { "type": "conversation", "value": { "id": child_id } },
                                    {
                                        "type": "document.copy",
                                        "record": record(copy_id, child_id),
                                        "source": { "id": source_id, "at": "current" },
                                    },
                                ])),
                            ],
                            &mut |_index, seq| seqs.push(seq),
                            context(),
                        )
                        .await?;
                    expect.that(commit_result(&result)).to_equal(json!({ "kind": "stored", "stored": 3 }));
                    expect
                        .that(storage.document(DocumentId(copy_id), CURRENT, context()).await?.map(|found| found.value))
                        .to_equal(json!({ "count": 2 }));
                    let first_seq = seqs.first().copied().expect("the first batch has a receipt");
                    expect
                        .that(
                            storage
                                .document(DocumentId(source_id), at(first_seq), context())
                                .await?
                                .map(|found| found.value),
                        )
                        .to_equal(json!({ "count": 1 }));

                    // A copy whose source the same batch changes is refused before the batch writes anything.
                    let later_id = storage.mint_id().await?;
                    let later_copy_id = storage.mint_id().await?;
                    let refused = storage
                        .commit(
                            &[writes(json!([
                                { "type": "conversation", "value": { "id": later_id } },
                                {
                                    "type": "document.copy",
                                    "record": record(later_copy_id, later_id),
                                    "source": { "id": source_id, "at": "current" },
                                },
                                {
                                    "type": "document.change",
                                    "id": source_id,
                                    "content": { "kind": "delta", "version": 1, "ops": [["s", ["count"], 3]] },
                                },
                            ]))],
                            &mut |_index, _seq| {},
                            context(),
                        )
                        .await?;
                    expect.that(stored(&refused)).to_be(0);
                    expect.that(kind(&refused)).to_be("refused");
                    expect
                        .that(storage.conversation(ConversationId(later_id), context()).await?)
                        .to_be_undefined();
                    expect
                        .that(storage.document(DocumentId(source_id), CURRENT, context()).await?.map(|found| found.value))
                        .to_equal(json!({ "count": 2 }));
                    Ok(())
                }
                .boxed()
            },
        ),
        create_case(
            &options,
            "rejects every operation after close",
            |storage, expect| {
                async move {
                    create_root(&*storage).await?;
                    storage.close(context()).await?;
                    expect
                        .rejects(storage.conversation(ROOT_CONVERSATION_ID, context()), "closed")
                        .await;
                    expect
                        .rejects(
                            commit_writes(
                                &*storage,
                                writes(json!([{ "type": "conversation", "value": { "id": ROOT_CONVERSATION_ID } }])),
                                context(),
                            ),
                            "closed",
                        )
                        .await;
                    expect.rejects(storage.mint_id(), "closed").await;
                    Ok(())
                }
                .boxed()
            },
        ),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::memory::MemoryStorage;
    use crate::testing::assertions::{AssertExpect, create_expect_assertions};

    #[tokio::test]
    async fn memory_storage_passes_every_case() {
        let cases = create_storage_conformance(StorageConformanceOptions {
            assertions: create_expect_assertions(Arc::new(AssertExpect)),
            with_storage: Arc::new(|use_storage| use_storage(Arc::new(MemoryStorage::new()))),
        });
        assert_eq!(cases.len(), 32);
        for case in cases {
            if let Err(error) = (case.run)().await {
                panic!("{}: {}", case.name, error_message(&error));
            }
        }
    }
}
