//! Storage compatibility: the fixture databases of each schema version migrate and read in Rust.
//!
//! The TypeScript pi-durable's Harness wrote `fixtures/v1.sqlite` (v1.3.0, schema v1), `v2.sqlite` (v1.6.1, schema v2)
//! and `v3.sqlite` (schema v3) with the faux provider. Each test copies a fixture, lets Rust migrate the copy
//! (`open_node_sqlite_storage`) to schema v3, and then reads every record of it: each scan in small pages, each record
//! by ID, submissions by request ID, tasks by kind and documents by address, which read the indexed columns schema v3
//! turned from JSON literals into plain text. Documents are also read at every commit seq up to the newest one the
//! reads saw, which reaches the retired incarnations, among them the only keyed documents of the fixtures, and every
//! revision of each document.

use std::path::{Path, PathBuf};

use pi_durable_rs::errors::StorageRequestError;
use pi_durable_rs::storage::sqlite::node::open_node_sqlite_storage;
use pi_durable_rs::storage::sqlite::storage::SqliteStorage;
use pi_durable_rs::types::{
    ConversationQuery, Cursor, DocumentAddress, DocumentPoint, DocumentQuery, DocumentRecord,
    DocumentScope, EntryQuery, Page, ScanOrder, Seq, Storage, SubmissionQuery, TaskQuery,
};
use pi_durable_rs_chord::context::{BACKGROUND_CONTEXT, Context};
use pi_durable_rs_js::AbortReason;
use pretty_assertions::assert_eq;
use rusqlite::types::ValueRef;
use serde::Serialize;
use serde_json::{Map, Value, json};

/// Page size of every scan: small, so the scans also follow cursors.
const PAGE: usize = 3;

/// The fixture databases.
fn fixtures_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/compat/fixtures")
}

/// The schema version a database file records.
fn schema_version(path: &Path) -> String {
    sqlite3(path, "SELECT version FROM durable_schema")
}

/// The first column of each row `query` returns, one line per row, as the sqlite3 command line tool prints it.
fn sqlite3(path: &Path, query: &str) -> String {
    let connection = rusqlite::Connection::open(path)
        .unwrap_or_else(|error| panic!("cannot open {}: {error}", path.display()));
    let mut statement = connection
        .prepare(query)
        .unwrap_or_else(|error| panic!("{query} failed: {error}"));
    let mut rows = statement.query([]).unwrap();
    let mut out = String::new();
    while let Some(row) = rows.next().unwrap() {
        match row.get_ref(0).unwrap() {
            ValueRef::Null => {}
            ValueRef::Integer(value) => out.push_str(&value.to_string()),
            ValueRef::Real(value) => out.push_str(&value.to_string()),
            ValueRef::Text(text) | ValueRef::Blob(text) => {
                out.push_str(&String::from_utf8_lossy(text));
            }
        }
        out.push('\n');
    }
    out
}

async fn open(path: &Path) -> SqliteStorage {
    open_node_sqlite_storage(path, Default::default())
        .await
        .unwrap_or_else(|error| panic!("Rust could not open {}: {error:?}", path.display()))
}

/// Migrates a copy of `fixtures/<name>.sqlite`, which records schema `version`, and reads every record of it.
async fn check_reads(name: &str, version: &str) {
    let fixture = fixtures_dir().join(format!("{name}.sqlite"));
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("rust.sqlite");
    std::fs::copy(&fixture, &path)
        .unwrap_or_else(|error| panic!("cannot copy {}: {error}", fixture.display()));
    assert_eq!(schema_version(&path).trim(), version);
    let storage = open(&path).await;
    let read = read_all(&storage, PAGE).await;
    storage.close(&BACKGROUND_CONTEXT).await.unwrap();
    assert_eq!(schema_version(&path).trim(), "3");
    for key in [
        "conversations",
        "entriesById",
        "tasks",
        "submissionsByRequest",
        "documentsById",
    ] {
        let items = read[key].as_array().map_or(0, Vec::len);
        assert!(items > 0, "Rust read no {key}");
    }
    // The only keyed documents of the fixtures are retired task documents, so only the scans and address reads at
    // earlier points read them and the keyed address columns schema v3 rewrote. Task documents keep no history, so
    // reading them by ID at an earlier point fails.
    let keyed_retired =
        |record: &Value| record.get("key").is_some() && record.get("retiredAt").is_some();
    let array = |key: &str| read[key].as_array().unwrap().clone();
    assert!(
        array("documentHistory")
            .iter()
            .flat_map(|scope| scope["points"].as_array().unwrap().clone())
            .flat_map(|point| point["items"].as_array().unwrap().clone())
            .any(|record| keyed_retired(&record)),
        "Rust scanned no retired keyed document"
    );
    assert!(
        array("documentsByAddressAt")
            .iter()
            .any(|read| keyed_retired(&read["found"])),
        "Rust found no retired keyed document by address"
    );
    let revisions = array("documentRevisions");
    assert!(
        revisions.iter().any(|revisions| {
            let points = revisions["points"].as_array().unwrap();
            points
                .iter()
                .filter(|point| point["document"].is_object())
                .count()
                > 1
        }),
        "Rust read no earlier revision of a document"
    );
    assert!(
        revisions
            .iter()
            .flat_map(|revisions| revisions["points"].as_array().unwrap().clone())
            .any(|point| point.get("error").is_some()),
        "Rust read no document that keeps no history"
    );
}

fn to_json(value: &impl Serialize) -> Value {
    serde_json::to_value(value).unwrap()
}

fn optional(value: Option<impl Serialize>) -> Value {
    value.map_or(Value::Null, |value| to_json(&value))
}

/// Every item of a scan, a page of `limit` at a time.
async fn scan_all<T, F, Fut>(limit: usize, mut scan: F) -> Vec<T>
where
    F: FnMut(usize, Option<Cursor>) -> Fut,
    Fut: Future<Output = Result<Page<T, Cursor>, AbortReason>>,
{
    let mut items = Vec::new();
    let mut cursor = None;
    loop {
        let page = scan(limit, cursor.take()).await.unwrap();
        items.extend(page.items);
        match page.next {
            Some(next) => cursor = Some(next),
            None => return items,
        }
    }
}

/// Every record of the database, read through Rust's storage: one JSON array per kind of read.
async fn read_all(storage: &SqliteStorage, limit: usize) -> Map<String, Value> {
    let context: &Context = &BACKGROUND_CONTEXT;
    let conversations = scan_all(limit, |n, c| async move {
        storage
            .scan_conversations(&ConversationQuery::default(), n, c.as_ref(), context)
            .await
    })
    .await;
    let mut conversations_by_id = Vec::new();
    let mut entries = Vec::new();
    let mut entries_by_id = Vec::new();
    let mut head_markers = Vec::new();
    for conversation in &conversations {
        let id = conversation.id;
        conversations_by_id.push(optional(storage.conversation(id, context).await.unwrap()));
        let query = EntryQuery {
            conversation_id: id,
            min_entry_id: None,
            max_entry_id: None,
            order: Some(ScanOrder::Ascending),
        };
        let visible = scan_all(limit, |n, c| {
            let query = &query;
            async move { storage.scan_entries(query, n, c.as_ref(), context).await }
        })
        .await;
        for entry in &visible {
            let stored = storage.entry_in(id, entry.id, context).await.unwrap();
            entries_by_id.push(stored.map_or(Value::Null, |stored| {
                json!({ "entry": to_json(&stored.entry), "commitSeq": to_json(&stored.commit_seq) })
            }));
        }
        entries.push(json!({ "conversationId": to_json(&id), "items": to_json(&visible) }));
        head_markers.push(optional(
            storage
                .find_latest_head_marker(id, None, context)
                .await
                .unwrap(),
        ));
    }

    let tasks = scan_all(limit, |n, c| async move {
        storage
            .scan_tasks(&TaskQuery::default(), n, c.as_ref(), context)
            .await
    })
    .await;
    let mut tasks_by_id = Vec::new();
    for task in &tasks {
        tasks_by_id.push(optional(storage.task(task.id, context).await.unwrap()));
    }
    let mut kinds: Vec<&str> = Vec::new();
    for task in &tasks {
        if !kinds.contains(&task.kind.as_str()) {
            kinds.push(&task.kind);
        }
    }
    let mut tasks_by_kind = Vec::new();
    for kind in kinds {
        let query = TaskQuery {
            kind: Some(kind.to_owned()),
            ..TaskQuery::default()
        };
        let items = scan_all(limit, |n, c| {
            let query = &query;
            async move { storage.scan_tasks(query, n, c.as_ref(), context).await }
        })
        .await;
        let ids: Vec<Value> = items.iter().map(|task| to_json(&task.id)).collect();
        tasks_by_kind.push(json!({ "kind": kind, "ids": ids }));
    }

    let submissions = scan_all(limit, |n, c| async move {
        storage
            .scan_submissions(&SubmissionQuery::default(), n, c.as_ref(), context)
            .await
    })
    .await;
    let mut submissions_by_id = Vec::new();
    let mut submissions_by_request = Vec::new();
    for submission in &submissions {
        submissions_by_id.push(optional(
            storage.submission(submission.id, context).await.unwrap(),
        ));
        if let Some(request_id) = &submission.request_id {
            submissions_by_request.push(optional(
                storage
                    .submission_by_request(submission.conversation_id, request_id, context)
                    .await
                    .unwrap(),
            ));
        }
    }

    let mut scopes = vec![DocumentScope::Session];
    scopes.extend(
        conversations
            .iter()
            .map(|conversation| DocumentScope::Conversation {
                conversation_id: conversation.id,
            }),
    );
    scopes.extend(
        tasks
            .iter()
            .map(|task| DocumentScope::Task { task_id: task.id }),
    );
    let mut documents = Vec::new();
    let mut documents_by_id = Vec::new();
    let mut documents_by_address = Vec::new();
    let address_of = |record: &DocumentRecord| DocumentAddress {
        kind: record.kind.clone(),
        scope: record.scope,
        key: record.key.clone(),
    };
    let mut last_seq = 0;
    for stored in &entries_by_id {
        if let Some(seq) = stored["commitSeq"].as_u64() {
            last_seq = last_seq.max(seq);
        }
    }
    for &scope in &scopes {
        let query = DocumentQuery {
            scope,
            at: DocumentPoint::Current,
            kind: None,
        };
        let items = scan_all(limit, |n, c| {
            let query = &query;
            async move { storage.scan_documents(query, n, c.as_ref(), context).await }
        })
        .await;
        if items.is_empty() {
            continue;
        }
        for record in &items {
            last_seq = last_seq.max(record.created_at.0);
            documents_by_id.push(optional(
                storage
                    .document(record.id, DocumentPoint::Current, context)
                    .await
                    .unwrap(),
            ));
            documents_by_address.push(optional(
                storage
                    .find_document(&address_of(record), DocumentPoint::Current, context)
                    .await
                    .unwrap(),
            ));
        }
        documents.push(json!({ "scope": to_json(&scope), "items": to_json(&items) }));
    }
    let mut document_history = Vec::new();
    let mut incarnations: Vec<DocumentRecord> = Vec::new();
    for &scope in &scopes {
        let mut points = Vec::new();
        let mut previous = "[]".to_owned();
        for at in 1..=last_seq {
            let query = DocumentQuery {
                scope,
                at: DocumentPoint::Seq(Seq(at)),
                kind: None,
            };
            let items = scan_all(limit, |n, c| {
                let query = &query;
                async move { storage.scan_documents(query, n, c.as_ref(), context).await }
            })
            .await;
            let items_json = to_json(&items);
            let text = pi_durable_rs_js::stringify(&items_json);
            if text == previous {
                continue;
            }
            previous = text;
            points.push(json!({ "at": at, "items": items_json }));
            for record in items {
                if !incarnations.iter().any(|seen| seen.id == record.id) {
                    incarnations.push(record);
                }
            }
        }
        if !points.is_empty() {
            document_history.push(json!({ "scope": to_json(&scope), "points": points }));
        }
    }
    let mut document_revisions = Vec::new();
    let mut documents_by_address_at = Vec::new();
    for record in &incarnations {
        let mut points = Vec::new();
        let mut previous = "null".to_owned();
        let end = record.retired_at.map_or(last_seq + 1, |seq| seq.0);
        let ats = (record.created_at.0..end).chain(record.retired_at.map(|seq| seq.0));
        for at in ats {
            let stored = match storage
                .document(record.id, DocumentPoint::Seq(Seq(at)), context)
                .await
            {
                Ok(stored) => optional(stored),
                Err(reason) => {
                    // A current-only document refuses every historical read.
                    let error = reason
                        .downcast_ref::<StorageRequestError>()
                        .unwrap_or_else(|| panic!("document {} at {at}: {reason:?}", record.id));
                    points.push(json!({
                        "at": at,
                        "error": { "name": error.name(), "message": error.message },
                    }));
                    break;
                }
            };
            let text = pi_durable_rs_js::stringify(&stored);
            if text == previous && Some(Seq(at)) != record.retired_at {
                continue;
            }
            previous = text;
            points.push(json!({ "at": at, "document": stored }));
        }
        document_revisions.push(json!({ "id": to_json(&record.id), "points": points }));
        for at in [record.created_at.0, end - 1] {
            let found = optional(
                storage
                    .find_document(&address_of(record), DocumentPoint::Seq(Seq(at)), context)
                    .await
                    .unwrap(),
            );
            documents_by_address_at
                .push(json!({ "id": to_json(&record.id), "at": at, "found": found }));
        }
    }

    let mut out = Map::new();
    out.insert("conversations".into(), to_json(&conversations));
    out.insert(
        "conversationsById".into(),
        Value::Array(conversations_by_id),
    );
    out.insert("entries".into(), Value::Array(entries));
    out.insert("entriesById".into(), Value::Array(entries_by_id));
    out.insert("headMarkers".into(), Value::Array(head_markers));
    out.insert("tasks".into(), to_json(&tasks));
    out.insert("tasksById".into(), Value::Array(tasks_by_id));
    out.insert("tasksByKind".into(), Value::Array(tasks_by_kind));
    out.insert("submissions".into(), to_json(&submissions));
    out.insert("submissionsById".into(), Value::Array(submissions_by_id));
    out.insert(
        "submissionsByRequest".into(),
        Value::Array(submissions_by_request),
    );
    out.insert("documents".into(), Value::Array(documents));
    out.insert("documentsById".into(), Value::Array(documents_by_id));
    out.insert(
        "documentsByAddress".into(),
        Value::Array(documents_by_address),
    );
    out.insert("documentHistory".into(), Value::Array(document_history));
    out.insert("documentRevisions".into(), Value::Array(document_revisions));
    out.insert(
        "documentsByAddressAt".into(),
        Value::Array(documents_by_address_at),
    );
    out
}

#[tokio::test]
async fn v1_migrates_and_reads_every_record() {
    check_reads("v1", "1").await;
}

#[tokio::test]
async fn v2_migrates_and_reads_every_record() {
    check_reads("v2", "2").await;
}

#[tokio::test]
async fn v3_opens_and_reads_every_record() {
    check_reads("v3", "3").await;
}

/// The fixtures hold what the test is for: every built-in record kind, a content block of a type pi-ai does not model
/// (the agent app's `file` attachment), and the escaped JSON literals of schema v1 and v2 in the indexed columns that
/// the v3 migration rewrites.
#[test]
fn the_fixtures_cover_every_built_in_record_kind() {
    for (name, quoted) in [("v1", true), ("v2", true), ("v3", false)] {
        let path = fixtures_dir().join(format!("{name}.sqlite"));
        let entry_kinds = sqlite3(
            &path,
            "SELECT DISTINCT json_extract(record, '$.kind') FROM entries ORDER BY 1",
        );
        for kind in [
            "pi.assistant",
            "pi.compaction",
            "pi.reset",
            "pi.system",
            "pi.tool-result",
            "pi.user",
        ] {
            assert!(
                entry_kinds.lines().any(|line| line == kind),
                "{name} has no {kind} entry"
            );
        }
        let task_kinds = sqlite3(&path, "SELECT DISTINCT kind FROM tasks ORDER BY 1");
        let document_kinds = sqlite3(&path, "SELECT DISTINCT kind FROM documents ORDER BY 1");
        let quote = |kind: &str| {
            if quoted {
                format!("\"{kind}\"")
            } else {
                kind.to_owned()
            }
        };
        for kind in ["pi.compaction", "pi.generation", "pi.tool"] {
            assert!(
                task_kinds.lines().any(|line| line == quote(kind)),
                "{name} has no {kind} task:\n{task_kinds}"
            );
        }
        for kind in [
            "pi.agent",
            "pi.inbox",
            "pi.live",
            "pi.provider",
            "pi.tool.nested-call",
            "pi.usage",
        ] {
            assert!(
                document_kinds.lines().any(|line| line == quote(kind)),
                "{name} has no {kind} document:\n{document_kinds}"
            );
        }
        let request_ids = sqlite3(
            &path,
            "SELECT request_id FROM submissions WHERE request_id IS NOT NULL ORDER BY id",
        );
        assert!(
            request_ids.lines().any(|line| line == quote("request-1")),
            "{name} has no submission with a request ID:\n{request_ids}"
        );
        let statuses = sqlite3(&path, "SELECT DISTINCT status FROM tasks ORDER BY 1");
        let live = if name == "v1" { "running" } else { "sleeping" };
        assert!(
            statuses.lines().any(|line| line == live),
            "{name} has no {live} task:\n{statuses}"
        );
        let revisions = sqlite3(&path, "SELECT count(*) FROM document_revisions");
        assert!(revisions.trim().parse::<u32>().unwrap() > 0);
        let file_blocks = sqlite3(
            &path,
            r#"SELECT count(*) FROM entries WHERE record LIKE '%{"type":"file",%'"#,
        );
        assert_eq!(file_blocks.trim(), "1", "{name} has no file content block");
    }
}
