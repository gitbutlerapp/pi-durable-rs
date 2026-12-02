//! Storage compatibility: TypeScript at the pin and Rust write one SQLite file in turn, and each reads what the other
//! wrote.
//!
//! TypeScript's side runs in the oracle runner (`oracle/adapters/cross-writer.mjs`), which opens the file with the
//! pin's `openNodeSqliteStorage` for each call and closes it again. Two kinds of test:
//!
//! - Scenarios. One implementation commits [`scenario`], a script of commits that holds every record kind; the other
//!   opens the file and commits [`append`], which changes and retires what the scenario wrote and adds more. Then
//!   TypeScript and Rust both read everything (`readAll` of `oracle/adapters/fixture-dbs.mjs` and its Rust twin in
//!   fixture_dbs.rs) and must read the same, and the file's `sqlite3 .dump` must equal that of a file TypeScript
//!   wrote alone from the same JSON. Both directions, and a third test where Rust appends to `fixtures/db/v3.sqlite`,
//!   which TypeScript's Harness wrote at the pin.
//! - The storage conformance suite through [`CrossWriterStorage`], which hands its commits to TypeScript and Rust in
//!   turn, so every case reads in Rust what TypeScript committed and commits on top of it. The module
//!   `typescript_first` gives the first commit to TypeScript, `rust_first` to Rust; the file is created by the same
//!   side. After each case both implementations read the whole file and must read the same.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use async_trait::async_trait;
use chord::context::{BACKGROUND_CONTEXT, Context};
use parking_lot::Mutex;
use pi_durable::errors::error_message;
use pi_durable::storage::sqlite::node::open_node_sqlite_storage;
use pi_durable::storage::sqlite::storage::SqliteStorage;
use pi_durable::testing::runner::{CollectingRunner, register_storage_conformance};
use pi_durable::types::{
    CommitResult, ConversationId, ConversationQuery, ConversationRecord, Cursor, DocumentAddress,
    DocumentId, DocumentPoint, DocumentQuery, DocumentRecord, DocumentScope, EntryId, EntryQuery,
    EntryRecord, HeadMarker, Page, Seq, Storage, StorageWrite, StoredDocument, StoredEntry,
    SubmissionId, SubmissionQuery, SubmissionRecord, TaskId, TaskQuery, TaskRecord,
};
use pi_js::AbortReason;
use pi_oracle::{Oracle, OracleError};
use pretty_assertions::assert_eq;
use serde_json::{Map, Value, json};
use tempfile::TempDir;

use crate::fixture_dbs::{PAGE, dump, pretty, read_all, workspace_root};

/// The adapter module of the oracle runner, relative to `oracle/`.
const ADAPTER: &str = "./adapters/cross-writer.mjs";

fn context() -> &'static Context {
    &BACKGROUND_CONTEXT
}

fn path_arg(path: &Path) -> Value {
    Value::String(path.to_str().unwrap().to_owned())
}

/// A fresh directory for database files, removed when dropped.
fn directory() -> TempDir {
    tempfile::Builder::new()
        .prefix("pi-durable-cross-writer-")
        .tempdir()
        .unwrap()
}

/// Calls the adapter off the async runtime: an oracle call blocks until Node answers.
async fn call(export: &'static str, args: Vec<Value>) -> Result<Value, OracleError> {
    tokio::task::spawn_blocking(move || Oracle::shared().call(ADAPTER, export, &args))
        .await
        .unwrap()
}

/// What a TypeScript commit threw or refused with.
#[derive(Debug, thiserror::Error)]
#[error("{message}")]
struct TypeScriptError {
    name: String,
    message: String,
}

impl TypeScriptError {
    fn from_oracle(error: OracleError) -> AbortReason {
        match error {
            OracleError::Thrown(thrown) => AbortReason::error(TypeScriptError {
                name: thrown.name,
                message: thrown.message,
            }),
            other => panic!("the oracle runner failed: {other}"),
        }
    }
}

/// TypeScript creates the database file with the pin's schema.
async fn typescript_create(path: &Path) {
    call("create", vec![path_arg(path)])
        .await
        .unwrap_or_else(|error| panic!("TypeScript could not create {}: {error}", path.display()));
}

/// Rust creates the database file with its schema.
async fn rust_create(path: &Path) {
    open(path).await.close(context()).await.unwrap();
}

async fn open(path: &Path) -> SqliteStorage {
    open_node_sqlite_storage(path, Default::default())
        .await
        .unwrap_or_else(|error| panic!("Rust could not open {}: {error:?}", path.display()))
}

/// TypeScript commits each commit of `commits` (an array of commits, each an array of write arrays) and returns the
/// seqs of each commit's batches.
async fn typescript_commit_all(path: &Path, commits: &Value) -> Vec<Vec<u64>> {
    let seqs = call(
        "commitAll",
        vec![path_arg(path), Value::String(pi_js::stringify(commits))],
    )
    .await
    .unwrap_or_else(|error| panic!("TypeScript could not commit: {error}"));
    serde_json::from_value(seqs).unwrap()
}

/// Rust commits each commit of `commits` on one opened storage, as [`typescript_commit_all`] does.
async fn rust_commit_all(path: &Path, commits: &Value) -> Vec<Vec<u64>> {
    let storage = open(path).await;
    let mut all = Vec::new();
    for commit in commits.as_array().unwrap() {
        let batches: Vec<Vec<StorageWrite>> = serde_json::from_value(commit.clone())
            .unwrap_or_else(|error| panic!("commit {commit} does not parse: {error}"));
        let mut seqs = Vec::new();
        let result = storage
            .commit(&batches, &mut |_index, seq| seqs.push(seq.0), context())
            .await
            .unwrap_or_else(|error| panic!("Rust could not commit {commit}: {error:?}"));
        if let CommitResult::Refused { refused, .. } = result {
            panic!("Rust refused {commit}: {}", error_message(&refused));
        }
        all.push(seqs);
    }
    storage.close(context()).await.unwrap();
    all
}

/// Everything TypeScript reads from the file, as `JSON.stringify` writes it.
async fn typescript_read_all(path: &Path) -> Map<String, Value> {
    let text = call("readAll", vec![path_arg(path), json!(PAGE)])
        .await
        .unwrap_or_else(|error| panic!("TypeScript could not read {}: {error}", path.display()));
    match serde_json::from_str(text.as_str().unwrap()).unwrap() {
        Value::Object(map) => map,
        other => panic!("readAll returned {other}"),
    }
}

/// Everything Rust reads from the file.
async fn rust_read_all(path: &Path) -> Map<String, Value> {
    let storage = open(path).await;
    let read = read_all(&storage, PAGE).await;
    storage.close(context()).await.unwrap();
    read
}

/// TypeScript and Rust read the same from the file, part by part as `JSON.stringify` writes it. Returns the read.
async fn assert_same_reads(path: &Path) -> Map<String, Value> {
    let typescript = typescript_read_all(path).await;
    let rust = rust_read_all(path).await;
    assert_eq!(
        rust.keys().collect::<Vec<_>>(),
        typescript.keys().collect::<Vec<_>>()
    );
    for (key, value) in &typescript {
        assert_eq!(
            pretty(&rust[key]),
            pretty(value),
            "{key} differs between Rust and TypeScript"
        );
    }
    typescript
}

/// How many items the part `key` of a read holds.
fn count(read: &Map<String, Value>, key: &str) -> usize {
    read[key].as_array().map_or(0, Vec::len)
}

const ROOT: u64 = 1;
const USER_ENTRY: u64 = 2;
const ASSISTANT_ENTRY: u64 = 3;
const TASK: u64 = 4;
const INPUT: u64 = 5;
const NOTES: u64 = 6;
const SESSION_DOCUMENT: u64 = 7;
const FORK: u64 = 8;
const FORK_RESET: u64 = 9;
const TASK_DOCUMENT: u64 = 10;
const FORK_USER_ENTRY: u64 = 11;
const NEXT_NOTES: u64 = 12;
const CONTINUE: u64 = 13;
const CHILD: u64 = 14;
const NOTES_COPY: u64 = 15;
const WRITE: u64 = 16;

fn task(status_fields: Value) -> Value {
    json!({
        "id": TASK,
        "conversationId": ROOT,
        "kind": "pi.generation",
        "version": 1,
        "input": { "prompt": "hello", "limits": [1, 2.5, 1e21] },
        "state": status_fields,
        "background": false,
        "abortRequested": false,
    })
}

fn notes_record(id: u64) -> Value {
    json!({
        "id": id,
        "kind": "pi.notes",
        "scope": { "kind": "conversation", "conversationId": ROOT },
        "history": "rewindable",
        "fork": "asOf",
    })
}

/// The commits one implementation writes first: every table, a model message, numbers and text that JavaScript
/// formats and measures its own way, a commit of two batches, a fork with a head marker, and documents of every
/// scope, rewindable and latest-only, keyed and unkeyed.
fn scenario() -> Value {
    json!([
        [[{ "type": "conversation", "value": { "id": ROOT } }]],
        [[
            {
                "type": "entry",
                "value": {
                    "model": [{ "role": "user", "content": "hello", "timestamp": 1000 }],
                    "data": { "text": "hello" },
                    "kind": "pi.user",
                    "id": USER_ENTRY,
                    "conversationId": ROOT,
                },
            },
            {
                "type": "entry",
                "value": {
                    "id": ASSISTANT_ENTRY,
                    "conversationId": ROOT,
                    "kind": "pi.assistant",
                    "data": { "text": "h\u{e9}llo \u{1f600}\n\"quoted\"", "ratio": 1.5, "big": 1e21, "small": 1e-7, "negative": -0.25 },
                    "byTaskId": TASK,
                },
            },
            { "type": "task", "value": task(json!({ "status": "pending", "checkpoint": { "phase": "ready" } })) },
            {
                "type": "submission",
                "value": {
                    "id": INPUT,
                    "conversationId": ROOT,
                    "requestId": "request-1",
                    "type": "input",
                    "status": "placed",
                    "entry": USER_ENTRY,
                },
            },
        ]],
        [
            [{
                "type": "document.create",
                "record": notes_record(NOTES),
                "content": { "kind": "base", "version": 1, "value": { "items": ["a"], "nested": { "count": 1 } } },
            }],
            [{
                "type": "document.create",
                "record": { "id": SESSION_DOCUMENT, "kind": "pi.live", "scope": { "kind": "session" } },
                "content": { "kind": "base", "version": 3, "value": { "status": "idle" } },
            }],
        ],
        [[
            { "type": "conversation", "value": { "id": FORK, "parent": { "conversationId": ROOT, "at": ASSISTANT_ENTRY } } },
            {
                "type": "entry",
                "value": { "id": FORK_RESET, "conversationId": FORK, "kind": "pi.reset", "data": {}, "head": FORK_RESET },
            },
            {
                "type": "document.create",
                "record": {
                    "id": TASK_DOCUMENT,
                    "kind": "pi.tool.nested-call",
                    "key": "call-1",
                    "scope": { "kind": "task", "taskId": TASK },
                },
                "content": { "kind": "base", "version": 1, "value": { "calls": [] } },
            },
        ]],
        [[
            {
                "type": "document.change",
                "id": NOTES,
                "content": { "kind": "delta", "version": 1, "ops": [["p", ["items"], 1, 0, ["b"]], ["s", ["nested", "count"], 2]] },
            },
            { "type": "task", "value": task(json!({ "status": "running", "checkpoint": { "phase": "effect" } })) },
            {
                "type": "submission",
                "value": {
                    "id": INPUT,
                    "conversationId": ROOT,
                    "requestId": "request-1",
                    "type": "input",
                    "status": "done",
                    "entry": USER_ENTRY,
                    "answer": ASSISTANT_ENTRY,
                },
            },
        ]],
    ])
}

/// The commits the other implementation writes on top of [`scenario`]: it changes every kind of record the scenario
/// wrote, retires documents and creates a new incarnation at a retired address, copies a document into a child
/// conversation, and adds records of each table.
fn append() -> Value {
    json!([
        [[
            {
                "type": "entry",
                "value": {
                    "id": FORK_USER_ENTRY,
                    "conversationId": FORK,
                    "kind": "pi.user",
                    "model": [{ "role": "user", "content": [{ "type": "text", "text": "and then" }], "timestamp": 2000 }],
                },
            },
            {
                "type": "document.change",
                "id": NOTES,
                "content": { "kind": "base", "version": 2, "value": { "items": ["checkpoint"], "nested": { "count": 3 } } },
            },
            {
                "type": "document.change",
                "id": SESSION_DOCUMENT,
                "content": { "kind": "delta", "version": 3, "ops": [["s", ["status"], "busy"]] },
            },
        ]],
        [
            [
                { "type": "task", "value": task(json!({ "status": "sleeping", "checkpoint": { "phase": "next" }, "until": 61000 })) },
                {
                    "type": "submission",
                    "value": { "id": CONTINUE, "conversationId": ROOT, "requestId": "continue-1", "type": "continue", "status": "placed" },
                },
            ],
            [
                { "type": "document.retire", "id": NOTES },
                {
                    "type": "document.create",
                    "record": notes_record(NEXT_NOTES),
                    "content": { "kind": "base", "version": 2, "value": { "items": ["new"], "nested": { "count": 0 } } },
                },
            ],
        ],
        [[
            { "type": "conversation", "value": { "id": CHILD, "owner": { "conversationId": ROOT, "taskId": TASK } } },
            {
                "type": "document.copy",
                "record": {
                    "id": NOTES_COPY,
                    "kind": "pi.notes",
                    "scope": { "kind": "conversation", "conversationId": CHILD },
                    "history": "rewindable",
                    "fork": "asOf",
                },
                "source": { "id": NEXT_NOTES, "at": "current" },
            },
            {
                "type": "document.change",
                "id": TASK_DOCUMENT,
                "content": { "kind": "delta", "version": 1, "ops": [["p", ["calls"], 0, 0, [{ "id": "call-1", "done": false }]]] },
            },
            {
                "type": "submission",
                "value": { "id": WRITE, "conversationId": CHILD, "requestId": "write-1", "type": "write", "status": "queued" },
            },
        ]],
        [[
            {
                "type": "task",
                "value": task(json!({ "status": "terminal", "outcome": { "status": "completed", "result": { "text": "done" } } })),
            },
            { "type": "document.retire", "id": TASK_DOCUMENT },
            {
                "type": "submission",
                "value": {
                    "id": CONTINUE,
                    "conversationId": ROOT,
                    "requestId": "continue-1",
                    "type": "continue",
                    "status": "unanswered",
                    "reason": "nothing_to_answer",
                },
            },
            {
                "type": "entry",
                "value": { "id": 17, "conversationId": ROOT, "kind": "pi.system", "data": { "text": "\u{2028}line separators\u{2029}" } },
            },
        ]],
    ])
}

/// The commits of `commits` in order, then those of `more`.
fn concat(commits: &Value, more: &Value) -> Value {
    let mut all = commits.as_array().unwrap().clone();
    all.extend(more.as_array().unwrap().iter().cloned());
    Value::Array(all)
}

/// The seqs TypeScript's storage gave a file it wrote alone, and that file.
async fn typescript_alone(directory: &TempDir, commits: &Value) -> (PathBuf, Vec<Vec<u64>>) {
    let path = directory.path().join("typescript.sqlite");
    typescript_create(&path).await;
    let seqs = typescript_commit_all(&path, commits).await;
    (path, seqs)
}

/// The read holds what the scenario and the append wrote: the root, the fork and the owned child, the entries of
/// the root and the fork, the task and the submissions, and a document that is retired or keeps no history.
fn assert_read_covers_the_scenario(read: &Map<String, Value>) {
    assert_eq!(count(read, "conversations"), 3);
    // The fork's scan shows the two root entries it inherits up to its parent entry.
    assert_eq!(count(read, "entriesById"), 7);
    assert_eq!(count(read, "tasks"), 1);
    assert_eq!(count(read, "submissions"), 3);
    let retired = read["documentRevisions"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|revisions| {
            revisions["points"]
                .as_array()
                .unwrap()
                .iter()
                .any(|point| point["document"].is_null() || point.get("error").is_some())
        })
        .count();
    assert!(retired > 0, "no retired or current-only document was read");
}

#[tokio::test(flavor = "multi_thread")]
async fn typescript_writes_rust_appends_typescript_reads() {
    let directory = directory();
    let all = concat(&scenario(), &append());
    let (alone, alone_seqs) = typescript_alone(&directory, &all).await;

    let path = directory.path().join("cross.sqlite");
    typescript_create(&path).await;
    let mut seqs = typescript_commit_all(&path, &scenario()).await;
    seqs.extend(rust_commit_all(&path, &append()).await);
    assert_eq!(seqs, alone_seqs);

    let read = assert_same_reads(&path).await;
    assert_read_covers_the_scenario(&read);
    assert_eq!(dump(&path), dump(&alone));
}

#[tokio::test(flavor = "multi_thread")]
async fn rust_writes_typescript_appends_rust_reads() {
    let directory = directory();
    let all = concat(&scenario(), &append());
    let (alone, alone_seqs) = typescript_alone(&directory, &all).await;

    let path = directory.path().join("cross.sqlite");
    rust_create(&path).await;
    let mut seqs = rust_commit_all(&path, &scenario()).await;
    seqs.extend(typescript_commit_all(&path, &append()).await);
    assert_eq!(seqs, alone_seqs);

    let read = assert_same_reads(&path).await;
    assert_read_covers_the_scenario(&read);
    assert_eq!(dump(&path), dump(&alone));
}

/// Commits on top of `fixtures/db/v3.sqlite`, made from what Rust reads in it with IDs Rust mints: a new entry, the
/// first task replaced with `abortRequested`, a change of every current conversation document, then the last of them
/// retired, a new keyed document and a new submission.
async fn append_to_the_harness_run(path: &Path) -> Value {
    let storage = open(path).await;
    let conversations = storage
        .scan_conversations(&ConversationQuery::default(), 100, None, context())
        .await
        .unwrap()
        .items;
    let conversation = conversations[0].id;
    let entry_id = storage.mint_id().await.unwrap();
    let submission_id = storage.mint_id().await.unwrap();
    let document_id = storage.mint_id().await.unwrap();
    let mut writes = vec![
        json!({
            "type": "entry",
            "value": { "id": entry_id, "conversationId": conversation, "kind": "pi.user", "data": { "text": "from Rust" } },
        }),
        json!({
            "type": "submission",
            "value": {
                "id": submission_id,
                "conversationId": conversation,
                "requestId": "cross-writer",
                "type": "input",
                "status": "placed",
                "entry": entry_id,
            },
        }),
        json!({
            "type": "document.create",
            "record": {
                "id": document_id,
                "kind": "cross.writer",
                "key": "keyed",
                "scope": { "kind": "conversation", "conversationId": conversation },
            },
            "content": { "kind": "base", "version": 1, "value": { "writer": "rust" } },
        }),
    ];
    let tasks = storage
        .scan_tasks(&TaskQuery::default(), 100, None, context())
        .await
        .unwrap()
        .items;
    let mut task = serde_json::to_value(&tasks[0]).unwrap();
    task["abortRequested"] = json!(true);
    writes.push(json!({ "type": "task", "value": task }));
    let mut last_changed = None;
    for conversation in &conversations {
        let scope = DocumentScope::Conversation {
            conversation_id: conversation.id,
        };
        let query = DocumentQuery {
            scope,
            at: DocumentPoint::Current,
            kind: None,
        };
        for record in storage
            .scan_documents(&query, 100, None, context())
            .await
            .unwrap()
            .items
        {
            let stored = storage
                .document(record.id, DocumentPoint::Current, context())
                .await
                .unwrap()
                .unwrap();
            writes.push(json!({
                "type": "document.change",
                "id": record.id,
                "content": { "kind": "delta", "version": stored.version, "ops": [["s", ["crossWriter"], true]] },
            }));
            last_changed = Some(record.id);
        }
    }
    let retired = last_changed.expect("the harness run has no conversation document");
    storage.close(context()).await.unwrap();
    json!([[writes], [[{ "type": "document.retire", "id": retired }]]])
}

#[tokio::test(flavor = "multi_thread")]
async fn rust_appends_to_a_typescript_harness_run_and_typescript_reads_it() {
    let directory = directory();
    let fixture = workspace_root().join("fixtures/db/v3.sqlite");
    let path = directory.path().join("cross.sqlite");
    let alone = directory.path().join("typescript.sqlite");
    std::fs::copy(&fixture, &path).unwrap();
    std::fs::copy(&fixture, &alone).unwrap();
    let before = assert_same_reads(&path).await;

    let commits = append_to_the_harness_run(&path).await;
    let seqs = rust_commit_all(&path, &commits).await;
    assert_eq!(typescript_commit_all(&alone, &commits).await, seqs);

    let read = assert_same_reads(&path).await;
    assert_eq!(
        count(&read, "entriesById"),
        count(&before, "entriesById") + 1
    );
    assert_eq!(
        count(&read, "submissions"),
        count(&before, "submissions") + 1
    );
    assert_eq!(dump(&path), dump(&alone));
}

/// Which implementation writes a commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Writer {
    TypeScript,
    Rust,
}

impl Writer {
    fn other(self) -> Self {
        match self {
            Self::TypeScript => Self::Rust,
            Self::Rust => Self::TypeScript,
        }
    }
}

/// A storage over one file whose commits alternate between TypeScript and Rust, starting with `next`. Reads and
/// `mintId` go to Rust's storage. For a TypeScript commit, Rust's storage closes, TypeScript opens the file, commits
/// and closes it, and Rust opens it again before it hands TypeScript's receipts to `receive`; as with
/// sqlite-storage.test.ts's `ReopeningStorage`, IDs minted but not yet written are minted again after that reopen.
struct CrossWriterStorage {
    current: Mutex<Arc<SqliteStorage>>,
    path: PathBuf,
    next: Mutex<Writer>,
    closed: AtomicBool,
    /// How many commits each implementation ran: TypeScript's, then Rust's.
    commits: Mutex<(usize, usize)>,
}

impl CrossWriterStorage {
    fn new(current: SqliteStorage, path: PathBuf, first: Writer) -> Self {
        Self {
            current: Mutex::new(Arc::new(current)),
            path,
            next: Mutex::new(first),
            closed: AtomicBool::new(false),
            commits: Mutex::new((0, 0)),
        }
    }

    fn current(&self) -> Arc<SqliteStorage> {
        self.current.lock().clone()
    }

    /// TypeScript's `Storage.commit()` of `batches` on the file: its receipts and its result.
    async fn typescript_commit(
        &self,
        batches: &[Vec<StorageWrite>],
    ) -> Result<(Vec<(usize, Seq)>, CommitResult), AbortReason> {
        let text = pi_js::stringify(&serde_json::to_value(batches).unwrap());
        let reply = call("commit", vec![path_arg(&self.path), Value::String(text)])
            .await
            .map_err(TypeScriptError::from_oracle)?;
        let receipts: Vec<(usize, Seq)> = serde_json::from_value(reply["receipts"].clone())
            .unwrap_or_else(|error| panic!("receipts {reply}: {error}"));
        let result = &reply["result"];
        let stored = result["stored"].as_u64().unwrap() as usize;
        let result = match result["kind"].as_str() {
            Some("stored") => CommitResult::Stored { stored },
            Some("refused") => CommitResult::Refused {
                stored,
                refused: AbortReason::error(TypeScriptError {
                    name: result["refused"]["name"].as_str().unwrap().to_owned(),
                    message: result["refused"]["message"].as_str().unwrap().to_owned(),
                }),
            },
            _ => panic!("TypeScript's commit returned {result}"),
        };
        Ok((receipts, result))
    }
}

#[async_trait]
impl Storage for CrossWriterStorage {
    async fn commit(
        &self,
        batches: &[Vec<StorageWrite>],
        receive: &mut (dyn FnMut(usize, Seq) + Send),
        commit_context: &Context,
    ) -> Result<CommitResult, AbortReason> {
        let current = self.current();
        if self.closed.load(Ordering::SeqCst) {
            return current.commit(batches, receive, commit_context).await;
        }
        let writer = {
            let mut next = self.next.lock();
            let writer = *next;
            *next = writer.other();
            writer
        };
        {
            let mut commits = self.commits.lock();
            match writer {
                Writer::TypeScript => commits.0 += 1,
                Writer::Rust => commits.1 += 1,
            }
        }
        match writer {
            Writer::Rust => current.commit(batches, receive, commit_context).await,
            Writer::TypeScript => {
                current.close(context()).await?;
                drop(current);
                let committed = self.typescript_commit(batches).await;
                let reopened = open_node_sqlite_storage(&self.path, Default::default()).await?;
                *self.current.lock() = Arc::new(reopened);
                let (receipts, result) = committed?;
                for (index, seq) in receipts {
                    receive(index, seq);
                }
                Ok(result)
            }
        }
    }

    async fn mint_id(&self) -> Result<u64, AbortReason> {
        self.current().mint_id().await
    }

    async fn conversation(
        &self,
        id: ConversationId,
        read_context: &Context,
    ) -> Result<Option<ConversationRecord>, AbortReason> {
        self.current().conversation(id, read_context).await
    }

    async fn scan_conversations(
        &self,
        query: &ConversationQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        read_context: &Context,
    ) -> Result<Page<ConversationRecord, Cursor>, AbortReason> {
        self.current()
            .scan_conversations(query, limit, cursor, read_context)
            .await
    }

    async fn entry(
        &self,
        id: EntryId,
        read_context: &Context,
    ) -> Result<Option<StoredEntry>, AbortReason> {
        self.current().entry(id, read_context).await
    }

    async fn entry_in(
        &self,
        conversation_id: ConversationId,
        id: EntryId,
        read_context: &Context,
    ) -> Result<Option<StoredEntry>, AbortReason> {
        self.current()
            .entry_in(conversation_id, id, read_context)
            .await
    }

    async fn find_latest_head_marker(
        &self,
        conversation_id: ConversationId,
        at: Option<EntryId>,
        read_context: &Context,
    ) -> Result<Option<HeadMarker>, AbortReason> {
        self.current()
            .find_latest_head_marker(conversation_id, at, read_context)
            .await
    }

    async fn scan_entries(
        &self,
        query: &EntryQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        read_context: &Context,
    ) -> Result<Page<EntryRecord, Cursor>, AbortReason> {
        self.current()
            .scan_entries(query, limit, cursor, read_context)
            .await
    }

    async fn task(
        &self,
        id: TaskId,
        read_context: &Context,
    ) -> Result<Option<TaskRecord>, AbortReason> {
        self.current().task(id, read_context).await
    }

    async fn scan_tasks(
        &self,
        query: &TaskQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        read_context: &Context,
    ) -> Result<Page<TaskRecord, Cursor>, AbortReason> {
        self.current()
            .scan_tasks(query, limit, cursor, read_context)
            .await
    }

    async fn submission(
        &self,
        id: SubmissionId,
        read_context: &Context,
    ) -> Result<Option<SubmissionRecord>, AbortReason> {
        self.current().submission(id, read_context).await
    }

    async fn scan_submissions(
        &self,
        query: &SubmissionQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        read_context: &Context,
    ) -> Result<Page<SubmissionRecord, Cursor>, AbortReason> {
        self.current()
            .scan_submissions(query, limit, cursor, read_context)
            .await
    }

    async fn submission_by_request(
        &self,
        conversation_id: ConversationId,
        request_id: &str,
        read_context: &Context,
    ) -> Result<Option<SubmissionRecord>, AbortReason> {
        self.current()
            .submission_by_request(conversation_id, request_id, read_context)
            .await
    }

    async fn find_document(
        &self,
        address: &DocumentAddress,
        at: DocumentPoint,
        read_context: &Context,
    ) -> Result<Option<DocumentRecord>, AbortReason> {
        self.current()
            .find_document(address, at, read_context)
            .await
    }

    async fn document(
        &self,
        id: DocumentId,
        at: DocumentPoint,
        read_context: &Context,
    ) -> Result<Option<StoredDocument>, AbortReason> {
        self.current().document(id, at, read_context).await
    }

    async fn scan_documents(
        &self,
        query: &DocumentQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        read_context: &Context,
    ) -> Result<Page<DocumentRecord, Cursor>, AbortReason> {
        self.current()
            .scan_documents(query, limit, cursor, read_context)
            .await
    }

    async fn close(&self, close_context: &Context) -> Result<(), AbortReason> {
        if self.closed.swap(true, Ordering::SeqCst) {
            return Ok(());
        }
        self.current().close(close_context).await
    }
}

/// The conformance suite on a [`CrossWriterStorage`] whose first commit, and the file's creation, go to `first`.
/// After each passing case, TypeScript and Rust read the whole file and must read the same.
fn runner(suite: &str, first: Writer) -> CollectingRunner {
    let runner = CollectingRunner::new();
    register_storage_conformance(
        &runner,
        suite,
        Arc::new(move |use_storage| {
            Box::pin(async move {
                let directory = directory();
                let path = directory.path().join("storage.sqlite");
                match first {
                    Writer::TypeScript => typescript_create(&path).await,
                    Writer::Rust => rust_create(&path).await,
                }
                let storage = Arc::new(CrossWriterStorage::new(
                    open_node_sqlite_storage(&path, Default::default()).await?,
                    path.clone(),
                    first,
                ));
                let result = use_storage(storage.clone()).await;
                storage.close(context()).await?;
                if result.is_ok() {
                    // A case that commits more than once has both implementations commit.
                    let (typescript, rust) = *storage.commits.lock();
                    assert!(
                        typescript + rust < 2 || (typescript > 0 && rust > 0),
                        "TypeScript committed {typescript} times and Rust {rust} times"
                    );
                    assert_same_reads(&path).await;
                }
                drop(directory);
                result
            })
        }),
    );
    runner
}

/// Runs the conformance case `name` of `runner`'s suite `suite`.
async fn run_case(runner: CollectingRunner, suite: &str, name: &str) {
    let full_name = format!("{suite} > {name}");
    let case = runner
        .cases()
        .into_iter()
        .find(|case| case.name == full_name)
        .unwrap_or_else(|| panic!("no conformance case {full_name:?}"));
    if let Err(error) = (case.run)().await {
        panic!("{full_name}: {}", error_message(&error));
    }
}

fn case_names(runner: CollectingRunner) -> Vec<String> {
    runner.cases().into_iter().map(|case| case.name).collect()
}

macro_rules! conformance_suite {
    ($module:ident, $suite:literal, $first:expr) => {
        mod $module {
            use super::*;

            const SUITE: &str = $suite;

            async fn run(name: &str) {
                run_case(runner(SUITE, $first), SUITE, name).await;
            }

            #[test]
            fn registers_every_case() {
                let expected: Vec<String> = CASES
                    .iter()
                    .map(|name| format!("{SUITE} > {name}"))
                    .collect();
                pretty_assertions::assert_eq!(case_names(runner(SUITE, $first)), expected);
            }

            conformance_cases! {
                reserves_id_1_for_the_immutable_root_conversation =>
                    "reserves ID 1 for the immutable root conversation",
                receives_a_durable_commit_once_before_resolving_and_never_a_refused_one =>
                    "receives a durable commit once before resolving, and never a refused one",
                commits_mixed_table_writes_atomically_and_rolls_all_of_them_back_on_failure =>
                    "commits mixed table writes atomically and rolls all of them back on failure",
                detaches_retained_writes_and_every_returned_record =>
                    "detaches retained writes and every returned record",
                detaches_prototype_like_json_keys_without_changing_object_prototypes =>
                    "detaches prototype-like JSON keys without changing object prototypes",
                indexes_entries_committed_out_of_id_order =>
                    "indexes entries committed out of ID order",
                continues_an_entry_cursor_below_its_last_item_after_a_newer_commit =>
                    "continues an entry cursor below its last item after a newer commit",
                paginates_conversations_by_opaque_cursor_in_ascending_id_order =>
                    "paginates conversations by opaque cursor in ascending ID order",
                filters_and_pages_conversations_by_durable_owner_edges =>
                    "filters and pages conversations by durable owner edges",
                scans_deep_fork_history_newest_first_through_every_ancestor_cap =>
                    "scans deep fork history newest-first through every ancestor cap",
                scans_tables_in_either_id_order_and_continues_a_cursor_in_its_order =>
                    "scans tables in either ID order and continues a cursor in its order",
                replaces_complete_task_records_and_pages_filtered_task_scans =>
                    "replaces complete task records and pages filtered task scans",
                stores_owners_and_scans_waiting_and_completing_tasks_by_status =>
                    "stores owners and scans waiting and completing tasks by status",
                stores_and_scans_sleeping_tasks_by_status =>
                    "stores and scans sleeping tasks by status",
                round_trips_sleeps_on_signals_any_waits_and_wakes =>
                    "round-trips sleeps on signals, any waits, and wakes",
                indexes_request_ids_per_conversation_and_replaces_complete_submission_records =>
                    "indexes request IDs per conversation and replaces complete submission records",
                stores_passive_write_submissions_without_input_only_lifecycle_states =>
                    "stores passive write submissions without input-only lifecycle states",
                stores_continue_submissions_which_have_no_entry_and_are_never_queued =>
                    "stores continue submissions, which have no entry and are never queued",
                reconstructs_rewindable_documents_and_preserves_half_open_incarnations =>
                    "reconstructs rewindable documents and preserves half-open incarnations",
                streams_long_document_tails_across_root_replacement_deltas =>
                    "streams long document tails across root replacement deltas",
                copies_stored_document_bases_independently_and_rejects_ambiguous_sources =>
                    "copies stored document bases independently and rejects ambiguous sources",
                uses_bases_for_version_transitions_and_rejects_historical_reads_of_current_only_documents =>
                    "uses bases for version transitions and rejects historical reads of current-only documents",
                indexes_logical_addresses_and_exact_scope_scans_independently =>
                    "indexes logical addresses and exact-scope scans independently",
                keeps_document_lifecycle_failures_atomic_and_gives_create_plus_retire_an_empty_lifetime =>
                    "keeps document lifecycle failures atomic and gives create-plus-retire an empty lifetime",
                refuses_a_creation_and_a_change_of_one_document_in_one_commit_in_either_order =>
                    "refuses a creation and a change of one document in one commit, in either order",
                rolls_back_record_tables_and_secondary_indexes_when_a_document_command_fails =>
                    "rolls back record tables and secondary indexes when a document command fails",
                keeps_one_global_record_id_namespace_and_rejects_exhausted_id_minting =>
                    "keeps one global record ID namespace and rejects exhausted ID minting",
                commits_batches_in_order_each_with_its_seq_checked_against_the_earlier_ones =>
                    "commits batches in order, each with its seq, checked against the earlier ones",
                stores_the_batches_before_the_first_one_refused_and_none_after_it =>
                    "stores the batches before the first one refused, and none after it",
                refuses_a_later_batch_its_own_malformed_actions_fail_keeping_the_batches_before_it =>
                    "refuses a later batch its own malformed actions fail, keeping the batches before it",
                resolves_a_batched_copy_against_the_state_the_earlier_batches_left =>
                    "resolves a batched copy against the state the earlier batches left",
                rejects_every_operation_after_close =>
                    "rejects every operation after close",
            }
        }
    };
}

macro_rules! conformance_cases {
    ($($test:ident => $name:literal,)*) => {
        const CASES: &[&str] = &[$($name),*];

        $(
            #[tokio::test(flavor = "multi_thread")]
            async fn $test() {
                run($name).await;
            }
        )*
    };
}

conformance_suite!(
    typescript_first,
    "SqliteStorage written by TypeScript first, then Rust, in turn",
    Writer::TypeScript
);
conformance_suite!(
    rust_first,
    "SqliteStorage written by Rust first, then TypeScript, in turn",
    Writer::Rust
);
