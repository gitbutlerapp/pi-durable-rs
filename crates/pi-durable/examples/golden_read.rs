//! The Rust side of `scripts/golden-read.sh`, the golden read of a copy of the agent app's database (PLAN.md section
//! 5, "Storage compatibility suite"). No upstream counterpart.
//!
//! `golden_read dump <database> <plan.json> <out.jsonl>` opens the copy with Rust's SQLite storage, which migrates it
//! to schema v3, and makes the reads `oracle/golden-read.mjs` makes through TypeScript's storage, writing the same
//! JSON lines; that file says what the plan and the lines hold. Change both together.
//!
//! `golden_read typed <database> <plan.json>` reads every stored record of a migrated copy into its typed Rust shape
//! and writes it back: entries as `EntryRecord` (pi-ai messages and content blocks included) with the data of
//! `pi.tool-result` and `pi.compaction` entries as their types, tasks of the built-in kinds with their input,
//! checkpoint and result types, submissions, conversations and document records. Every value of a built-in document
//! is read as its value type: each stored base, each current value, and each value the dump reads at the plan's
//! revision seqs, the last two as Rust's storage replays them from a base and its deltas. Each must read, and each
//! record Rust rewrites (entries, tasks, submissions, conversations, document records) must write back the stored JSON
//! text byte for byte. A document value or entry datum that would write back differently (from the stored text of a
//! base, or the `JSON.stringify` text of a replayed value) is reported without failing: Rust never writes those back
//! from their typed shape. An older document value is migrated by its definition first and only has to read. It prints the failures grouped by record type, kind and
//! cause, and the content blocks pi-ai has no type for, which read as `Unknown` and are kept as stored.
//!
//! `golden_read write <programs.json> <database> <out.jsonl>` is Rust's side of the golden write: it runs the write
//! programs `scripts/golden-write.py` builds from the copy through Rust's Session and Harness functions, each on a
//! fresh file at `<database>`, and writes the stored rows as `oracle/golden-write.mjs` writes TypeScript's
//! (`tests/compat/golden_write.rs`, which also holds the constructed programs the compat tests run). The typed check
//! above cannot show the bytes Rust writes for a document value or an entry: a typed shape has one key order, and a
//! stored `pi.agent` has the order its fields were set in over its life. The Harness writes them field by field, and
//! the golden write compares those bytes.

use std::collections::{BTreeMap, HashSet};
use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::Path;

use chord::context::{BACKGROUND_CONTEXT, Context};
use chord::delta::Json;
use pi_durable::codemode::codemode::{
    CODEMODE_JOURNAL_DOC, CODEMODE_RUN_DOC, CODEMODE_STORE_DOC, JournalState, RunState, StoreState,
};
use pi_durable::documents::AnyDocDefinition;
use pi_durable::entries::{CompactionData, ToolResultData};
use pi_durable::errors::StorageRequestError;
use pi_durable::storage::sqlite::node::open_node_sqlite_storage;
use pi_durable::storage::sqlite::rows::{encode_json, parse_json};
use pi_durable::storage::sqlite::storage::SqliteStorage;
use pi_durable::types::{
    ConversationQuery, ConversationRecord, Cursor, DocumentAddress, DocumentId, DocumentPoint,
    DocumentQuery, DocumentRecord, DocumentScope, EntryQuery, EntryRecord, Page, ScanOrder, Seq,
    Storage, SubmissionQuery, SubmissionRecord, TaskId, TaskQuery, TaskRecord,
};
use pi_durable::{
    AGENT_DOC, AgentState, CompactionCheckpoint, CompactionInput, CompactionResult,
    GenerationCheckpoint, GenerationInput, GenerationResult, INBOX_DOC, InboxState, LIVE_DOC,
    LiveState, NESTED_CALL_DOC, NestedCallState, PROVIDER_DOC, ProviderState, ToolTaskCheckpoint,
    ToolTaskInput, ToolTaskResult, USAGE_DOC, UsageState,
};
use pi_js::AbortReason;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

// The constructed programs in it are the compat tests'; this example runs only `run_program`.
#[allow(dead_code)]
#[path = "../tests/compat/golden_write.rs"]
mod golden_write;

/// Page size of every scan, as in `oracle/golden-read.mjs`.
const PAGE: usize = 100;

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    match args.as_slice() {
        ["dump", database, plan, out] => {
            dump(Path::new(database), Path::new(plan), Path::new(out)).await
        }
        ["write", programs, database, out] => {
            write(Path::new(programs), Path::new(database), Path::new(out)).await
        }
        ["typed", database, plan] => {
            if !typed(Path::new(database), Path::new(plan)).await {
                std::process::exit(1);
            }
        }
        _ => {
            eprintln!(
                "usage: golden_read dump <database> <plan.json> <out.jsonl> | golden_read typed <database> <plan.json> \
                 | golden_read write <programs.json> <database> <out.jsonl>"
            );
            std::process::exit(2);
        }
    }
}

/// Runs the write programs of `programs` through Rust, each on a fresh file at `database`, and writes the stored rows
/// as `oracle/golden-write.mjs` writes TypeScript's (`tests/compat/golden_write.rs` says what they hold).
async fn write(programs: &Path, database: &Path, out: &Path) {
    let programs: Vec<Value> =
        serde_json::from_str(&std::fs::read_to_string(programs).expect("read the programs"))
            .expect("parse the programs");
    let mut out = BufWriter::new(File::create(out).expect("create the output"));
    for program in &programs {
        for line in golden_write::run_program(database, program).await {
            writeln!(out, "{line}").expect("write the output");
        }
    }
    out.flush().expect("write the output");
}

/// The plan of reads at earlier points that `scripts/golden-read.sh` writes.
#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct Plan {
    next_seq: u64,
    seqs: Vec<u64>,
    task_scopes: Vec<(TaskId, Vec<u64>)>,
    revisions: Vec<(DocumentId, Vec<u64>)>,
}

/// JSON lines, written as `JSON.stringify` writes them.
struct Lines(BufWriter<File>);

impl Lines {
    fn write(&mut self, value: &Value) {
        let mut line = pi_js::stringify(value);
        line.push('\n');
        self.0.write_all(line.as_bytes()).expect("write the dump");
    }
}

fn to_json(value: &impl Serialize) -> Value {
    serde_json::to_value(value).expect("records serialize as JSON")
}

fn optional(value: Option<impl Serialize>) -> Value {
    value.map_or(Value::Null, |value| to_json(&value))
}

/// "same" when `read` has the JSON text of `expected`, else the read (null when absent).
fn same(read: Option<Value>, expected: &Value) -> Value {
    match read {
        None => Value::Null,
        Some(read) if pi_js::stringify(&read) == pi_js::stringify(expected) => json!("same"),
        Some(read) => read,
    }
}

fn error_json(reason: &AbortReason, what: &str) -> Value {
    let error = reason
        .downcast_ref::<StorageRequestError>()
        .unwrap_or_else(|| panic!("{what}: {reason:?}"));
    json!({ "name": error.name(), "message": error.message })
}

/// Every page of a scan, `PAGE` items at a time, handed to `each`.
async fn scan_pages<T, F, Fut>(mut scan: F, mut each: impl AsyncFnMut(Vec<T>))
where
    F: FnMut(usize, Option<Cursor>) -> Fut,
    Fut: Future<Output = Result<Page<T, Cursor>, AbortReason>>,
{
    let mut cursor = None;
    loop {
        let page = scan(PAGE, cursor.take()).await.expect("scan");
        each(page.items).await;
        match page.next {
            Some(next) => cursor = Some(next),
            None => return,
        }
    }
}

async fn scan_all<T, F, Fut>(scan: F) -> Vec<T>
where
    F: FnMut(usize, Option<Cursor>) -> Fut,
    Fut: Future<Output = Result<Page<T, Cursor>, AbortReason>>,
{
    let mut items = Vec::new();
    scan_pages(scan, async |page| items.extend(page)).await;
    items
}

async fn dump(database: &Path, plan: &Path, out: &Path) {
    let plan: Plan = serde_json::from_str(&std::fs::read_to_string(plan).expect("read the plan"))
        .expect("parse the plan");
    let mut out = Lines(BufWriter::with_capacity(
        1 << 20,
        File::create(out).expect("create the dump"),
    ));
    let storage = open_node_sqlite_storage(database, Default::default())
        .await
        .unwrap_or_else(|error| panic!("open {}: {error:?}", database.display()));
    read_all(&storage, &plan, &mut out).await;
    storage.close(&BACKGROUND_CONTEXT).await.expect("close");
    out.0.flush().expect("write the dump");
}

async fn read_all(storage: &SqliteStorage, plan: &Plan, out: &mut Lines) {
    let context: &Context = &BACKGROUND_CONTEXT;
    let conversations: Vec<ConversationRecord> = scan_all(|n, c| async move {
        storage
            .scan_conversations(&ConversationQuery::default(), n, c.as_ref(), context)
            .await
    })
    .await;
    for record in &conversations {
        let record_json = to_json(record);
        let by_id = storage.conversation(record.id, context).await.unwrap();
        let head_marker = storage
            .find_latest_head_marker(record.id, None, context)
            .await
            .unwrap();
        out.write(&json!({
            "read": "conversation",
            "record": record_json,
            "byId": same(by_id.map(|found| to_json(&found)), &record_json),
            "headMarker": optional(head_marker),
        }));
    }
    for conversation in &conversations {
        let id = conversation.id;
        let query = EntryQuery {
            conversation_id: id,
            min_entry_id: None,
            max_entry_id: None,
            order: Some(ScanOrder::Ascending),
        };
        let mut visible = 0;
        scan_pages(
            |n, c| {
                let query = &query;
                async move { storage.scan_entries(query, n, c.as_ref(), context).await }
            },
            async |page: Vec<EntryRecord>| {
                for record in page {
                    visible += 1;
                    let record_json = to_json(&record);
                    let stored = storage.entry_in(id, record.id, context).await.unwrap();
                    let commit_seq = stored.as_ref().map(|stored| stored.commit_seq);
                    out.write(&json!({
                        "read": "entry",
                        "record": record_json,
                        "commitSeq": optional(commit_seq),
                        "byId": same(stored.map(|stored| to_json(&stored.entry)), &record_json),
                    }));
                }
            },
        )
        .await;
        out.write(
            &json!({ "read": "entries", "conversationId": to_json(&id), "visible": visible }),
        );
    }

    let mut tasks: Vec<TaskId> = Vec::new();
    let mut ids_by_kind: Vec<(String, Vec<TaskId>)> = Vec::new();
    scan_pages(
        |n, c| async move {
            storage
                .scan_tasks(&TaskQuery::default(), n, c.as_ref(), context)
                .await
        },
        async |page: Vec<TaskRecord>| {
            for record in page {
                tasks.push(record.id);
                match ids_by_kind
                    .iter_mut()
                    .find(|(kind, _)| *kind == record.kind)
                {
                    Some((_, ids)) => ids.push(record.id),
                    None => ids_by_kind.push((record.kind.clone(), vec![record.id])),
                }
                let record_json = to_json(&record);
                let by_id = storage.task(record.id, context).await.unwrap();
                out.write(&json!({
                    "read": "task",
                    "record": record_json,
                    "byId": same(by_id.map(|found| to_json(&found)), &record_json),
                }));
            }
        },
    )
    .await;
    for (kind, expected) in &ids_by_kind {
        let query = TaskQuery {
            kind: Some(kind.clone()),
            ..TaskQuery::default()
        };
        let mut ids: Vec<TaskId> = Vec::new();
        scan_pages(
            |n, c| {
                let query = &query;
                async move { storage.scan_tasks(query, n, c.as_ref(), context).await }
            },
            async |page: Vec<TaskRecord>| ids.extend(page.iter().map(|task| task.id)),
        )
        .await;
        out.write(&json!({
            "read": "tasksByKind",
            "kind": kind,
            "count": ids.len(),
            "ids": same(Some(to_json(&ids)), &to_json(expected)),
        }));
    }

    scan_pages(
        |n, c| async move {
            storage
                .scan_submissions(&SubmissionQuery::default(), n, c.as_ref(), context)
                .await
        },
        async |page: Vec<SubmissionRecord>| {
            for record in page {
                let record_json = to_json(&record);
                let by_id = storage.submission(record.id, context).await.unwrap();
                let mut line = json!({
                    "read": "submission",
                    "record": record_json,
                    "byId": same(by_id.map(|found| to_json(&found)), &record_json),
                });
                if let Some(request_id) = &record.request_id {
                    let found = storage
                        .submission_by_request(record.conversation_id, request_id, context)
                        .await
                        .unwrap();
                    line["byRequest"] = same(found.map(|found| to_json(&found)), &record_json);
                }
                out.write(&line);
            }
        },
    )
    .await;

    let address_of = |record: &DocumentRecord| DocumentAddress {
        kind: record.kind.clone(),
        scope: record.scope,
        key: record.key.clone(),
    };
    let mut conversation_scopes = vec![DocumentScope::Session];
    conversation_scopes.extend(conversations.iter().map(|conversation| {
        DocumentScope::Conversation {
            conversation_id: conversation.id,
        }
    }));
    let task_scopes = tasks.iter().map(|&task_id| DocumentScope::Task { task_id });
    for scope in conversation_scopes.iter().copied().chain(task_scopes) {
        let items = scan_documents(storage, scope, DocumentPoint::Current).await;
        if items.is_empty() {
            continue;
        }
        out.write(&json!({
            "read": "documents", "scope": to_json(&scope), "at": "current", "items": to_json(&items),
        }));
        for record in &items {
            let stored = storage
                .document(record.id, DocumentPoint::Current, context)
                .await
                .unwrap();
            let by_address = storage
                .find_document(&address_of(record), DocumentPoint::Current, context)
                .await
                .unwrap();
            out.write(&json!({
                "read": "document",
                "id": to_json(&record.id),
                "at": "current",
                "stored": optional(stored),
                "byAddress": same(by_address.map(|found| to_json(&found)), &to_json(record)),
            }));
        }
    }

    let mut incarnations: Vec<DocumentRecord> = Vec::new();
    let mut seen: HashSet<DocumentId> = HashSet::new();
    let scope_points = conversation_scopes
        .iter()
        .map(|&scope| (scope, plan.seqs.as_slice()))
        .chain(plan.task_scopes.iter().map(|(task_id, points)| {
            (DocumentScope::Task { task_id: *task_id }, points.as_slice())
        }));
    for (scope, points) in scope_points {
        let mut previous = "[]".to_owned();
        for &at in points {
            let items = scan_documents(storage, scope, DocumentPoint::Seq(Seq(at))).await;
            let items_json = to_json(&items);
            let text = pi_js::stringify(&items_json);
            if text == previous {
                continue;
            }
            previous = text;
            out.write(&json!({ "read": "documents", "scope": to_json(&scope), "at": at, "items": items_json }));
            for record in items {
                if seen.insert(record.id) {
                    incarnations.push(record);
                }
            }
        }
    }
    for record in &incarnations {
        let created = record.created_at.0;
        let end = record.retired_at.map_or(plan.next_seq, |seq| seq.0);
        let mut ats = vec![created, end - 1];
        ats.extend(
            plan.seqs
                .iter()
                .copied()
                .filter(|&at| at >= created && at < end),
        );
        ats.extend(record.retired_at.map(|seq| seq.0));
        ats.sort_unstable();
        ats.dedup();
        let mut previous = "null".to_owned();
        for at in ats {
            let stored = match storage
                .document(record.id, DocumentPoint::Seq(Seq(at)), context)
                .await
            {
                Ok(stored) => optional(stored),
                Err(reason) => {
                    // A current-only document refuses every historical read.
                    let error = error_json(&reason, &format!("document {} at {at}", record.id));
                    out.write(&json!({ "read": "document", "id": to_json(&record.id), "at": at, "error": error }));
                    break;
                }
            };
            let text = pi_js::stringify(&stored);
            if text == previous && Some(Seq(at)) != record.retired_at {
                continue;
            }
            previous = text;
            out.write(&json!({ "read": "document", "id": to_json(&record.id), "at": at, "stored": stored }));
        }
        for at in [created, end - 1] {
            let found = storage
                .find_document(&address_of(record), DocumentPoint::Seq(Seq(at)), context)
                .await
                .unwrap();
            out.write(&json!({
                "read": "documentByAddress", "id": to_json(&record.id), "at": at, "found": optional(found),
            }));
        }
    }

    for (id, seqs) in &plan.revisions {
        let mut previous: Option<String> = None;
        for &at in seqs {
            let stored = match storage
                .document(*id, DocumentPoint::Seq(Seq(at)), context)
                .await
            {
                Ok(stored) => optional(stored),
                Err(reason) => {
                    let error = error_json(&reason, &format!("document {id} at {at}"));
                    out.write(
                        &json!({ "read": "revision", "id": to_json(id), "at": at, "error": error }),
                    );
                    break;
                }
            };
            let text = pi_js::stringify(&stored);
            let shown = if previous.as_deref() == Some(text.as_str()) {
                json!("same")
            } else {
                stored
            };
            out.write(&json!({ "read": "revision", "id": to_json(id), "at": at, "stored": shown }));
            previous = Some(text);
        }
    }
}

async fn scan_documents(
    storage: &SqliteStorage,
    scope: DocumentScope,
    at: DocumentPoint,
) -> Vec<DocumentRecord> {
    let context: &Context = &BACKGROUND_CONTEXT;
    let query = DocumentQuery {
        scope,
        at,
        kind: None,
    };
    scan_all(|n, c| {
        let query = &query;
        async move { storage.scan_documents(query, n, c.as_ref(), context).await }
    })
    .await
}

/// Record type, kind and cause of a failure.
type GroupKey = (String, String, String);
/// A failure group: its key, then its count and the first record's ID.
type Group<'a> = (&'a GroupKey, &'a (usize, String));

/// Failures of the typed reads, counted by record type, kind and cause, with the first record's ID for each.
#[derive(Default)]
struct Failures {
    groups: BTreeMap<GroupKey, (usize, String)>,
    checked: BTreeMap<String, usize>,
    unknown_blocks: BTreeMap<String, usize>,
}

impl Failures {
    /// Reads `stored` as `T` and writes it back; a failure to read, or a text other than `stored`, is a failure.
    fn check<T: Serialize + DeserializeOwned>(
        &mut self,
        table: &str,
        kind: &str,
        id: &str,
        stored: &str,
    ) {
        *self.checked.entry(format!("{table} {kind}")).or_default() += 1;
        let cause = match parse_json::<T>(stored) {
            Err(error) => Some(format!(
                "does not read: {}",
                without_position(&error.to_string())
            )),
            Ok(typed) => {
                let written = encode_json(&typed);
                (written != stored).then(|| {
                    let expected: Value = serde_json::from_str(stored).expect("stored JSON parses");
                    let actual: Value =
                        serde_json::from_str(&written).expect("written JSON parses");
                    format!(
                        "writes back differently: {}",
                        first_difference(&expected, &actual, "$")
                    )
                })
            }
        };
        if let Some(cause) = cause {
            self.fail(table, kind, id, cause);
        }
    }

    fn fail(&mut self, table: &str, kind: &str, id: &str, cause: String) {
        let group = self
            .groups
            .entry((table.to_owned(), kind.to_owned(), cause))
            .or_insert((0, id.to_owned()));
        group.0 += 1;
    }
}

/// One value of a built-in document: a stored base, or a value Rust's storage replays from a base and its deltas.
struct DocValue<'a> {
    /// Where the value comes from, such as "document value" for a stored base; it starts with "document value".
    table: &'a str,
    id: String,
    kind: &'a str,
    version: u32,
    /// The value's JSON text: as stored for a base, as `JSON.stringify` writes it for a replayed value.
    content: &'a str,
}

impl DocValue<'_> {
    /// Checks the value against the value type of its kind, when the kind is a built-in document.
    fn check_builtin(&self, failures: &mut Failures) {
        match self.kind {
            "pi.agent" => self.check::<AgentState>(failures, &AGENT_DOC.definition),
            "pi.inbox" => self.check::<InboxState>(failures, &INBOX_DOC.definition),
            "pi.live" => self.check::<LiveState>(failures, &LIVE_DOC.definition),
            "pi.provider" => self.check::<ProviderState>(failures, &PROVIDER_DOC.definition),
            "pi.usage" => self.check::<UsageState>(failures, &USAGE_DOC.definition),
            "pi.tool.nested-call" => {
                self.check::<NestedCallState>(failures, &NESTED_CALL_DOC.definition);
            }
            "pi.codemode.run" => self.check::<RunState>(failures, &CODEMODE_RUN_DOC.definition),
            "pi.codemode.journal" => {
                self.check::<JournalState>(failures, &CODEMODE_JOURNAL_DOC.definition);
            }
            "pi.codemode.store" => {
                self.check::<StoreState>(failures, &CODEMODE_STORE_DOC.definition)
            }
            _ => {}
        }
    }

    /// A value at the definition's version reads as `T` and writes back as its text. An older one is migrated by
    /// the definition's `migrate`, as typed access does, and must read as `T`.
    fn check<T: Serialize + DeserializeOwned>(
        &self,
        failures: &mut Failures,
        definition: &AnyDocDefinition,
    ) {
        if self.version == definition.version {
            failures.check::<T>(self.table, self.kind, &self.id, self.content);
            return;
        }
        let what = format!("{} v{}", self.table, self.version);
        *failures
            .checked
            .entry(format!("{what} {}", self.kind))
            .or_default() += 1;
        let cause = (|| {
            let Some(migrate) = definition
                .migrate
                .as_ref()
                .filter(|_| self.version < definition.version)
            else {
                return Some(format!(
                    "has version {} and no migration to {}",
                    self.version, definition.version
                ));
            };
            let value: Json = parse_json(self.content).expect("stored JSON parses");
            let migrated = match migrate(value, self.version) {
                Ok(migrated) => migrated,
                Err(reason) => return Some(format!("does not migrate: {reason:?}")),
            };
            serde_json::from_value::<T>(to_json(&migrated))
                .err()
                .map(|error| format!("does not read after migrating: {error}"))
        })();
        if let Some(cause) = cause {
            failures.fail(&what, self.kind, &self.id, cause);
        }
    }
}

/// serde_json's message without " at line 1 column 1234", so equal causes group together.
fn without_position(message: &str) -> String {
    match message.rfind(" at line ") {
        Some(index) => message[..index].to_owned(),
        None => message.to_owned(),
    }
}

/// Where `actual` first differs from `expected`, with array indices as `[]` so equal causes group together.
fn first_difference(expected: &Value, actual: &Value, path: &str) -> String {
    match (expected, actual) {
        (Value::Object(expected), Value::Object(actual)) => {
            let expected_keys: Vec<&String> = expected.keys().collect();
            let actual_keys: Vec<&String> = actual.keys().collect();
            for (key, value) in expected {
                match actual.get(key) {
                    None => return format!("{path}.{key} is missing"),
                    Some(other) if differs(value, other) => {
                        return first_difference(value, other, &format!("{path}.{key}"));
                    }
                    Some(_) => {}
                }
            }
            if let Some(extra) = actual.keys().find(|key| !expected.contains_key(*key)) {
                return format!("{path}.{extra} is added");
            }
            if expected_keys != actual_keys {
                return format!(
                    "{path} has its keys in another order: {actual_keys:?} for {expected_keys:?}"
                );
            }
            format!("{path} differs in its text only")
        }
        (Value::Array(expected), Value::Array(actual)) if expected.len() == actual.len() => {
            for (value, other) in expected.iter().zip(actual) {
                if differs(value, other) {
                    return first_difference(value, other, &format!("{path}[]"));
                }
            }
            format!("{path} differs in its text only")
        }
        _ if !differs(expected, actual) => format!("{path} differs in its text only"),
        _ => {
            let shown = |value: &Value| {
                let text = pi_js::stringify(value);
                if text.chars().count() > 80 {
                    format!("{}...", text.chars().take(80).collect::<String>())
                } else {
                    text
                }
            };
            format!("{path} is {} for {}", shown(actual), shown(expected))
        }
    }
}

/// Whether two values write different JSON text: `Value`'s `==` ignores the order of keys.
fn differs(a: &Value, b: &Value) -> bool {
    pi_js::stringify(a) != pi_js::stringify(b)
}

/// The content block types pi-ai's message types model, per role.
const KNOWN_BLOCKS: &[(&str, &[&str])] = &[
    ("user", &["text", "image"]),
    ("toolResult", &["text", "image"]),
    ("assistant", &["text", "thinking", "toolCall"]),
];

fn count_unknown_blocks(failures: &mut Failures, record: &Value) {
    let Some(messages) = record.get("model").and_then(Value::as_array) else {
        return;
    };
    for message in messages {
        let role = message["role"].as_str().unwrap_or("");
        let Some(blocks) = message.get("content").and_then(Value::as_array) else {
            continue;
        };
        let known = KNOWN_BLOCKS
            .iter()
            .find(|(name, _)| *name == role)
            .map_or(&[][..], |(_, known)| *known);
        for block in blocks {
            let kind = block["type"].as_str().unwrap_or("");
            if !known.contains(&kind) {
                *failures
                    .unknown_blocks
                    .entry(format!("{role} block of type {kind:?}"))
                    .or_default() += 1;
            }
        }
    }
}

async fn typed(database: &Path, plan: &Path) -> bool {
    let plan: Plan = serde_json::from_str(&std::fs::read_to_string(plan).expect("read the plan"))
        .expect("parse the plan");
    let db = rusqlite::Connection::open_with_flags(
        database,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .unwrap_or_else(|error| panic!("open {}: {error}", database.display()));
    let mut failures = Failures::default();
    let rows = |sql: &str, each: &mut dyn FnMut(i64, String, String)| {
        let mut statement = db.prepare(sql).expect("prepare");
        let mut rows = statement.query([]).expect("query");
        while let Some(row) = rows.next().expect("row") {
            each(
                row.get(0).unwrap(),
                row.get(1).unwrap(),
                row.get(2).unwrap(),
            );
        }
    };

    rows(
        "SELECT id, '', record FROM conversations ORDER BY id",
        &mut |id, _, record| {
            failures.check::<ConversationRecord>("conversation", "", &id.to_string(), &record);
        },
    );
    rows(
        "SELECT id, json_extract(record, '$.kind'), record FROM entries ORDER BY id",
        &mut |id, kind, record| {
            let id = id.to_string();
            failures.check::<EntryRecord>("entry", &kind, &id, &record);
            let value: Value = serde_json::from_str(&record).expect("stored JSON parses");
            count_unknown_blocks(&mut failures, &value);
            if let Some(data) = value.get("data") {
                let data = pi_js::stringify(data);
                match kind.as_str() {
                    "pi.tool-result" => {
                        failures.check::<ToolResultData>("entry data", &kind, &id, &data)
                    }
                    "pi.compaction" => {
                        failures.check::<CompactionData>("entry data", &kind, &id, &data)
                    }
                    _ => {}
                }
            }
        },
    );
    rows(
        "SELECT id, kind, record FROM tasks ORDER BY id",
        &mut |id, kind, record| {
            let id = id.to_string();
            match kind.as_str() {
                "pi.generation" => failures.check::<TaskRecord<
                    GenerationInput,
                    GenerationCheckpoint,
                    GenerationResult,
                >>("task", &kind, &id, &record),
                "pi.tool" => failures
                    .check::<TaskRecord<ToolTaskInput, ToolTaskCheckpoint, ToolTaskResult>>(
                        "task", &kind, &id, &record,
                    ),
                "pi.compaction" => failures.check::<TaskRecord<
                    CompactionInput,
                    CompactionCheckpoint,
                    CompactionResult,
                >>("task", &kind, &id, &record),
                _ => failures.check::<TaskRecord>("task", &kind, &id, &record),
            }
        },
    );
    rows(
        "SELECT id, '', record FROM submissions ORDER BY id",
        &mut |id, _, record| {
            failures.check::<SubmissionRecord>("submission", "", &id.to_string(), &record);
        },
    );
    let mut documents: Vec<(DocumentId, String)> = Vec::new();
    rows(
        "SELECT id, kind, record FROM documents ORDER BY id",
        &mut |id, kind, record| {
            failures.check::<DocumentRecord>("document", &kind, &id.to_string(), &record);
            if let Ok(record) = parse_json::<DocumentRecord>(&record) {
                documents.push((record.id, kind));
            }
        },
    );
    let mut statement = db
        .prepare(
            "SELECT r.document_id, d.kind, r.version, r.content FROM document_revisions r \
             JOIN documents d ON d.id = r.document_id WHERE r.kind = 'base' ORDER BY r.document_id, r.seq",
        )
        .expect("prepare");
    let mut bases = statement.query([]).expect("query");
    while let Some(row) = bases.next().expect("row") {
        let id: i64 = row.get(0).unwrap();
        let kind: String = row.get(1).unwrap();
        let version: u32 = row.get(2).unwrap();
        let content: String = row.get(3).unwrap();
        DocValue {
            table: "document value",
            id: id.to_string(),
            kind: &kind,
            version,
            content: &content,
        }
        .check_builtin(&mut failures);
    }
    drop(bases);
    drop(statement);
    drop(db);

    // The values that exist only after deltas: every current value, and every value the dump reads at the plan's
    // revision seqs, as Rust's storage replays them from a base and its deltas.
    let storage = open_node_sqlite_storage(database, Default::default())
        .await
        .unwrap_or_else(|error| panic!("open {}: {error:?}", database.display()));
    let context: &Context = &BACKGROUND_CONTEXT;
    for (id, kind) in &documents {
        let stored = storage
            .document(*id, DocumentPoint::Current, context)
            .await
            .unwrap_or_else(|reason| panic!("document {id} at current: {reason:?}"));
        if let Some(stored) = stored {
            DocValue {
                table: "document value current",
                id: id.to_string(),
                kind,
                version: stored.version,
                content: &encode_json(&stored.value),
            }
            .check_builtin(&mut failures);
        }
    }
    let kinds: BTreeMap<DocumentId, &str> = documents
        .iter()
        .map(|(id, kind)| (*id, kind.as_str()))
        .collect();
    for (id, seqs) in &plan.revisions {
        let Some(kind) = kinds.get(id) else {
            continue;
        };
        // Consecutive reads with the same text are checked once, as the dump writes them once.
        let mut previous: Option<String> = None;
        for &at in seqs {
            let Ok(stored) = storage
                .document(*id, DocumentPoint::Seq(Seq(at)), context)
                .await
            else {
                // A current-only document refuses every historical read, as in the dump.
                break;
            };
            let Some(stored) = stored else {
                previous = None;
                continue;
            };
            let content = encode_json(&stored.value);
            if previous.as_deref() == Some(content.as_str()) {
                continue;
            }
            DocValue {
                table: "document value at a revision",
                id: id.to_string(),
                kind,
                version: stored.version,
                content: &content,
            }
            .check_builtin(&mut failures);
            previous = Some(content);
        }
    }
    storage.close(context).await.expect("close");

    for (what, count) in &failures.checked {
        println!("golden-read: typed: checked {count} {what}");
    }
    for (what, count) in &failures.unknown_blocks {
        println!("golden-read: typed: {count} {what}, read as Unknown and kept as stored");
    }
    // Document values and entry data are read typed but never written back typed: the Harness changes document
    // values as JSON in place, and entries are written once. A value of those that reads but would write back
    // differently, such as a key the pin's types do not have, is reported but does not fail the check.
    let reported_only = |table: &str, cause: &str| {
        (table.starts_with("document value") || table == "entry data")
            && cause.starts_with("writes back")
    };
    let (reported, failed): (Vec<_>, Vec<_>) = failures
        .groups
        .iter()
        .partition(|((table, _, cause), _)| reported_only(table, cause));
    let print = |groups: &[Group<'_>]| {
        for ((table, kind, cause), (count, first)) in groups {
            println!("- {table} {kind}: {count} {cause} (first: {first})");
        }
    };
    if !reported.is_empty() {
        let total: usize = reported.iter().map(|(_, (count, _))| count).sum();
        println!(
            "golden-read: typed: {total} document values and entry data read but would write back differently \
             (not a failure: Rust never writes them back typed; the golden write compares the bytes it writes):"
        );
        print(&reported);
    }
    if failed.is_empty() {
        println!(
            "golden-read: typed: every record reads, and every record Rust rewrites writes back as stored"
        );
        return true;
    }
    let total: usize = failed.iter().map(|(_, (count, _))| count).sum();
    println!("golden-read: typed: {total} records fail, by record type, kind and cause:");
    print(&failed);
    false
}
