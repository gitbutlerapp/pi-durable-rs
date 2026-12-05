//! The golden write: Rust and TypeScript at the pin run the same write programs through their Session and the
//! Harness functions that write pi-durable's built-in documents and entries, each on a fresh SQLite file, and must
//! store the same bytes. No upstream counterpart.
//!
//! `oracle/adapters/golden-write.mjs` is TypeScript's side and says what a program and the result lines hold; change
//! both together. [`run_program`] is Rust's side. Two users:
//!
//! - The tests below run constructed programs ([`programs`]) on both sides through the oracle runner. They cover every
//!   field of `pi.agent` set, replaced and cleared in several orders, `addTools` on each shape of `tools` and
//!   `modelTools`, `createAgent`, a `pi.agent` a host wrote in its own key order read the way
//!   `Conversation.agent()` and `Harness.snapshot()` read it and copied to another conversation with `configure()`,
//!   usages with and without their optional counters in both buckets of `pi.usage`, and entries of every built-in kind
//!   with their optional fields.
//! - `crates/pi-durable/examples/golden_read.rs` (`write`), which `scripts/golden-read.sh` runs on programs built from
//!   a copy of the app database, with `oracle/golden-write.mjs` as TypeScript's side.
//!
//! The documents the Harness writes in the course of a run (`pi.live`, `pi.inbox`, `pi.provider`, the code mode and
//! nested call documents), and entries as generation, tools, compaction and reset build them, are compared byte for
//! byte by the scenarios' `harness` check (`crates/pi-durable/tests/scenarios/`).

use std::path::Path;
use std::sync::Arc;

use chord::context::BACKGROUND_CONTEXT;
use futures::FutureExt;
use parking_lot::Mutex;
use pi_durable::harness::agent::{
    AGENT_DOC, add_tools, configure, create_agent, resolve_agent, resolve_settings,
};
use pi_durable::harness::registry::create_registry;
use pi_durable::harness::types::{
    AgentChange, AgentState, CompactionSettings, Extension, ExtensionsChange, ModelRef,
    ModelToolsChange, ToolRegistration, ToolReturn, ToolsChange,
};
use pi_durable::harness::usage::{UsageBucket, record_usage};
use pi_durable::session::session::create_session;
use pi_durable::session::transaction::TransactionScope;
use pi_durable::storage::sqlite::node::open_node_sqlite_storage;
use pi_durable::types::{
    ConversationOwner, ConversationOwnership, ConversationRecord, DocArgs, EntryDraft, Session,
    TaskId, Tx,
};
use pi_js::AbortReason;
use serde_json::{Value, json};

/// Runs `program` on a fresh SQLite file at `path` and returns the stored rows as the adapter's JSON lines.
pub async fn run_program(path: &Path, program: &Value) -> Vec<String> {
    for suffix in ["", "-wal", "-shm"] {
        let _ = std::fs::remove_file(format!("{}{suffix}", path.display()));
    }
    let storage = open_node_sqlite_storage(path, Default::default())
        .await
        .unwrap_or_else(|error| panic!("open {}: {error:?}", path.display()));
    let session = create_session(Arc::new(storage), None);
    let conversations: Arc<Mutex<Vec<ConversationRecord>>> = Arc::default();
    let reads: Arc<Mutex<Vec<Value>>> = Arc::default();
    let name = program["name"].as_str().unwrap_or_default().to_owned();
    for step in program["steps"].as_array().into_iter().flatten() {
        let (step, scope) = match step {
            Value::Array(operations) => (operations.clone(), None),
            step => (
                step["operations"].as_array().cloned().unwrap_or_default(),
                Some(TransactionScope {
                    conversation_id: None,
                    task_id: Some(TaskId(step["taskId"].as_u64().expect("a task ID"))),
                }),
            ),
        };
        let conversations = conversations.clone();
        let reads = reads.clone();
        session
            .commit_with(
                Box::new(move |tx| {
                    async move {
                        for operation in &step {
                            apply(tx, operation, &conversations, &reads).await?;
                        }
                        Ok(())
                    }
                    .boxed()
                }),
                &BACKGROUND_CONTEXT,
                scope,
                None,
            )
            .await
            .unwrap_or_else(|error| panic!("program {name}: {error:?}"));
    }
    session.close(&BACKGROUND_CONTEXT).await.unwrap();
    let mut lines = rows(path, &name);
    for read in reads.lock().drain(..) {
        let mut line = serde_json::Map::new();
        line.insert("program".to_owned(), Value::String(name.clone()));
        line.insert("table".to_owned(), Value::String("agent".to_owned()));
        line.extend(read.as_object().cloned().unwrap_or_default());
        lines.push(pi_js::stringify(&Value::Object(line)));
    }
    lines
}

async fn apply(
    tx: &dyn Tx,
    operation: &Value,
    conversations: &Mutex<Vec<ConversationRecord>>,
    reads: &Mutex<Vec<Value>>,
) -> Result<(), AbortReason> {
    let record = |index: &Value| -> ConversationRecord {
        let index = index.as_u64().expect("a conversation index") as usize;
        conversations
            .lock()
            .get(index)
            .cloned()
            .unwrap_or_else(|| panic!("no conversation {index}"))
    };
    let id = || record(&operation["c"]).id;
    if operation.get("conversation").is_some() {
        let created = tx
            .create_conversation(ConversationOwnership::Ownerless)
            .await?;
        conversations.lock().push(created);
    } else if let Some(change) = operation.get("configure") {
        configure(tx, id(), &agent_change(change)).await?;
    } else if let Some(names) = operation.get("addTools") {
        let names: Vec<String> = serde_json::from_value(names.clone()).expect("tool names");
        add_tools(tx, id(), &names).await?;
    } else if let Some(create) = operation.get("createAgent") {
        let owner = record(&create["owner"]);
        let mut conversation = record(&operation["c"]);
        conversation.owner = Some(ConversationOwner {
            conversation_id: owner.id,
            task_id: TaskId(1_000_000),
        });
        create_agent(tx, &conversation).await?;
    } else if let Some(usage) = operation.get("recordUsage") {
        let bucket = match usage["bucket"].as_str() {
            Some("models") => UsageBucket::Models,
            Some("tools") => UsageBucket::Tools,
            other => panic!("unknown usage bucket {other:?}"),
        };
        let key = usage["key"].as_str().expect("a usage key");
        let value = serde_json::from_value(usage["usage"].clone()).expect("a usage");
        record_usage(tx, id(), bucket, key, &value).await?;
    } else if let Some(draft) = operation.get("appendEntry") {
        let draft: EntryDraft = serde_json::from_value(draft.clone()).expect("an entry draft");
        tx.append_entry(id(), draft).await?;
    } else if let Some(write) = operation.get("write") {
        let agent = tx
            .doc(&AGENT_DOC.erased(), DocArgs::owned(id()), None)
            .await?;
        for (key, value) in write.as_object().expect("an object to write") {
            agent
                .set(key.as_str(), chord::delta::Json::from(value.clone()))
                .map_err(AbortReason::error)?;
        }
    } else if let Some(copy) = operation.get("copyAgent") {
        let from = record(&copy["from"]).id;
        let stored = tx
            .doc(&AGENT_DOC.erased(), DocArgs::owned(from), None)
            .await?
            .value()
            .map_err(AbortReason::error)?
            .to_value();
        // As `Harness::resolve_agent` reads the committed document. The typed state, serialized, stands for the
        // stored object `Harness.snapshot(AgentDoc)` returns upstream.
        let state: AgentState = pi_js::from_value(stored).map_err(AbortReason::error)?;
        let stored = serde_json::to_value(&state).map_err(AbortReason::error)?;
        let agent = resolve_agent(
            Some(&state),
            create_registry::<ToolRegistration>().snapshot().as_ref(),
            &resolve_settings(None),
            &|error, _| panic!("no extension is registered: {error:?}"),
        );
        let change = AgentChange {
            model: agent.model.clone().map(Some),
            thinking_level: Some(Some(agent.thinking_level)),
            instructions: agent.instructions.clone().map(Some),
            cwd: agent.cwd.clone().map(Some),
            max_turns: agent.max_turns.map(Some),
            compaction: agent.compaction.clone().map(Some),
            ..AgentChange::default()
        };
        // `{ model, thinkingLevel, instructions, cwd, maxTurns, compaction }` of the agent, undefined ones left out.
        let mut copied = serde_json::Map::new();
        let mut put = |key: &str, value: Option<Value>| {
            if let Some(value) = value {
                copied.insert(key.to_owned(), value);
            }
        };
        put("model", agent.model.as_ref().map(|model| json!(model)));
        put("thinkingLevel", Some(json!(agent.thinking_level)));
        put(
            "instructions",
            agent.instructions.as_ref().map(|text| json!(text)),
        );
        put("cwd", agent.cwd.as_ref().map(|cwd| json!(cwd)));
        put("maxTurns", agent.max_turns.map(|turns| json!(turns)));
        put(
            "compaction",
            agent
                .compaction
                .as_ref()
                .map(|compaction| json!(compaction)),
        );
        reads.lock().push(json!({
            "c": copy["from"],
            "stored": pi_js::stringify(&stored),
            "agent": pi_js::stringify(&Value::Object(copied)),
        }));
        configure(tx, id(), &change).await?;
    } else {
        panic!("unknown operation {operation}");
    }
    Ok(())
}

/// An `AgentChange` from a change whose extensions and tools are names, as the adapter's `agentChange` reads it.
fn agent_change(change: &Value) -> AgentChange {
    fn names(value: &Value) -> Vec<String> {
        serde_json::from_value(value.clone()).expect("a list of names")
    }
    fn tools(value: &Value) -> Vec<ToolRegistration> {
        names(value).into_iter().map(tool).collect()
    }
    fn extensions(value: &Value) -> Vec<Arc<Extension>> {
        names(value)
            .into_iter()
            .map(|name| Arc::new(Extension::new(name)))
            .collect()
    }
    /// `None` when absent, `Some(None)` for `null`, else the field read by `read`.
    fn field<T>(change: &Value, key: &str, read: impl FnOnce(&Value) -> T) -> Option<Option<T>> {
        match change.get(key) {
            None => None,
            Some(Value::Null) => Some(None),
            Some(value) => Some(Some(read(value))),
        }
    }
    fn optional<'a>(value: &'a Value, key: &str) -> Option<&'a Value> {
        value.get(key)
    }
    AgentChange {
        // The program's object as it is, with its key order and other keys, as `{ ...change.model }` copies it.
        model: field(change, "model", |value| {
            serde_json::from_value::<ModelRef>(value.clone()).expect("a model reference")
        }),
        thinking_level: field(change, "thinkingLevel", |value| {
            serde_json::from_value(value.clone()).expect("a thinking level")
        }),
        extensions: field(change, "extensions", |value| match value {
            Value::Array(_) => ExtensionsChange::Exactly(extensions(value)),
            _ => ExtensionsChange::Edit {
                add: optional(value, "add").map(extensions),
                remove: optional(value, "remove").map(extensions),
            },
        }),
        tools: field(change, "tools", |value| match value {
            Value::Array(_) => ToolsChange::Exactly(tools(value)),
            _ => ToolsChange::Remove(tools(&value["remove"])),
        }),
        model_tools: field(change, "modelTools", |value| match value {
            Value::Array(_) => ModelToolsChange::Exactly(tools(value)),
            _ => ModelToolsChange::Edit {
                remove: optional(value, "remove").map(tools),
                add: optional(value, "add").map(tools),
            },
        }),
        instructions: field(change, "instructions", |value| {
            value.as_str().expect("instructions").to_owned()
        }),
        cwd: field(change, "cwd", |value| {
            value.as_str().expect("a cwd").to_owned()
        }),
        max_turns: field(change, "maxTurns", |value| {
            value.as_f64().expect("a number")
        }),
        compaction: field(change, "compaction", |value| {
            serde_json::from_value::<CompactionSettings>(value.clone())
                .expect("compaction settings")
        }),
        cache_retention: field(change, "cacheRetention", |value| {
            serde_json::from_value(value.clone()).expect("a cache retention")
        }),
    }
}

/// A registration with only a name, as the adapter's `{ name }`.
fn tool(name: String) -> ToolRegistration {
    ToolRegistration {
        name,
        description: String::new(),
        parameters: json!({ "type": "object" }),
        constrained_sampling: None,
        replay: None,
        execution_mode: None,
        prepare_arguments: None,
        structured_output_schema: None,
        callers: None,
        deferred: false,
        output_limits: None,
        execute: Arc::new(|_, _, _| async { Ok(ToolReturn::Result(Default::default())) }.boxed()),
        cancel: None,
    }
}

/// The stored rows as the adapter's `rows` writes them.
fn rows(path: &Path, program: &str) -> Vec<String> {
    let db =
        rusqlite::Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap_or_else(|error| panic!("open {}: {error}", path.display()));
    let mut lines = Vec::new();
    let mut statement = db
        .prepare("SELECT id, record FROM documents ORDER BY id")
        .unwrap();
    let mut found = statement.query([]).unwrap();
    while let Some(row) = found.next().unwrap() {
        let id: i64 = row.get(0).unwrap();
        let record: String = row.get(1).unwrap();
        lines.push(json!({ "program": program, "table": "documents", "id": id, "record": record }));
    }
    drop(found);
    let mut statement = db
        .prepare(
            "SELECT document_id, seq, kind, version, content FROM document_revisions ORDER BY document_id, seq",
        )
        .unwrap();
    let mut found = statement.query([]).unwrap();
    while let Some(row) = found.next().unwrap() {
        let document_id: i64 = row.get(0).unwrap();
        let seq: i64 = row.get(1).unwrap();
        let kind: String = row.get(2).unwrap();
        let version: i64 = row.get(3).unwrap();
        let content: String = row.get(4).unwrap();
        lines.push(json!({
            "program": program,
            "table": "document_revisions",
            "documentId": document_id,
            "seq": seq,
            "kind": kind,
            "version": version,
            "content": content,
        }));
    }
    drop(found);
    let mut statement = db
        .prepare("SELECT id, record FROM entries ORDER BY id")
        .unwrap();
    let mut found = statement.query([]).unwrap();
    while let Some(row) = found.next().unwrap() {
        let id: i64 = row.get(0).unwrap();
        let record: String = row.get(1).unwrap();
        lines.push(json!({ "program": program, "table": "entries", "id": id, "record": record }));
    }
    lines.iter().map(pi_js::stringify).collect()
}

/// The constructed programs the tests run, by name.
pub fn programs() -> Vec<Value> {
    vec![
        agent_fields(),
        agent_add_tools(),
        agent_create(),
        agent_copy(),
        usage(),
        entries(),
    ]
}

/// Every `pi.agent` field, set one per commit in each rotation of the field order, replaced in reverse, cleared and
/// set again (to the end of the object), and all at once; a write of an equal value; the edit forms of the lists.
fn agent_fields() -> Value {
    let fields: Vec<(&str, Value, Value)> = vec![
        (
            "model",
            json!({ "provider": "anthropic", "modelId": "claude-opus-5-5" }),
            json!({ "provider": "openai-codex", "modelId": "gpt-6-astra" }),
        ),
        ("thinkingLevel", json!("high"), json!("off")),
        (
            "extensions",
            json!(["coding-tools", "agent-tools"]),
            json!({ "remove": ["agent-tools"], "add": ["landing"] }),
        ),
        (
            "tools",
            json!({ "remove": ["bash"] }),
            json!(["read", "edit"]),
        ),
        (
            "modelTools",
            json!({ "add": ["tool_search"], "remove": ["write"] }),
            json!(["read"]),
        ),
        (
            "instructions",
            json!("Be brief."),
            json!("Be brief.\nAnd exact: \u{2028} \u{1F600}"),
        ),
        ("cwd", json!("/Users/someone/code/project"), json!("/tmp")),
        ("maxTurns", json!(3), json!(9007199254740991_u64)),
        (
            "compaction",
            json!({
                "modelOverrides": { "b/2": { "reserveTokens": 1, "enabled": false }, "10": {}, "2": { "backgroundTokens": 0 } },
                "keepRecentTokens": 20000,
                "enabled": true,
            }),
            json!({ "backgroundTokens": 32768, "reserveTokens": 16384 }),
        ),
    ];
    let count = fields.len();
    let mut steps = vec![
        (0..=count)
            .map(|_| json!({ "conversation": {} }))
            .collect::<Vec<_>>(),
    ];
    for rotation in 0..count {
        let order: Vec<usize> = (0..count).map(|index| (index + rotation) % count).collect();
        for &index in &order {
            let (key, first, _) = &fields[index];
            steps.push(vec![json!({ "configure": { *key: first }, "c": rotation })]);
        }
        for &index in order.iter().rev() {
            let (key, _, second) = &fields[index];
            steps.push(vec![
                json!({ "configure": { *key: second }, "c": rotation }),
            ]);
        }
        // The same value again changes nothing.
        let (key, _, second) = &fields[order[0]];
        steps.push(vec![
            json!({ "configure": { *key: second }, "c": rotation }),
        ]);
        // Cleared, then set again: it moves to the end.
        for &index in order.iter().step_by(2) {
            let (key, _, _) = &fields[index];
            steps.push(vec![json!({ "configure": { *key: null }, "c": rotation })]);
        }
        for &index in order.iter().step_by(2) {
            let (key, first, _) = &fields[index];
            steps.push(vec![json!({ "configure": { *key: first }, "c": rotation })]);
        }
    }
    let all: serde_json::Map<String, Value> = fields
        .iter()
        .rev()
        .map(|(key, first, _)| ((*key).to_owned(), first.clone()))
        .collect();
    steps.push(vec![json!({ "configure": all, "c": count })]);
    let cleared: serde_json::Map<String, Value> = fields
        .iter()
        .map(|(key, _, _)| ((*key).to_owned(), Value::Null))
        .collect();
    steps.push(vec![json!({ "configure": cleared, "c": count })]);
    json!({ "name": "agent fields", "steps": steps })
}

/// `addTools` on each shape of `tools` and `modelTools`, twice, with names it has and names it lacks.
fn agent_add_tools() -> Value {
    let shapes = [
        json!({}),
        json!({ "tools": ["read", "a"], "modelTools": ["read"] }),
        json!({ "tools": { "remove": ["a", "x"] }, "modelTools": { "remove": ["b", "y"], "add": ["z"] } }),
        json!({ "tools": { "remove": ["x"] }, "modelTools": { "add": ["a"] } }),
        json!({ "modelTools": { "remove": ["a"] } }),
        json!({ "cwd": "/w", "modelTools": { "remove": ["a", "b"] } }),
    ];
    let mut steps = vec![
        shapes
            .iter()
            .map(|_| json!({ "conversation": {} }))
            .collect::<Vec<_>>(),
    ];
    for (index, shape) in shapes.iter().enumerate() {
        if shape.as_object().is_some_and(|shape| !shape.is_empty()) {
            steps.push(vec![json!({ "configure": shape, "c": index })]);
        }
        steps.push(vec![json!({ "addTools": ["a", "b"], "c": index })]);
        steps.push(vec![json!({ "addTools": ["b", "c"], "c": index })]);
        steps.push(vec![json!({ "addTools": [], "c": index })]);
    }
    json!({ "name": "agent addTools", "steps": steps })
}

/// `createAgent` of a task-owned conversation copies its owner's agent in the owner's key order; an owner without
/// an agent gives an empty one.
fn agent_create() -> Value {
    json!({
        "name": "agent createAgent",
        "steps": [
            [{ "conversation": {} }, { "conversation": {} }, { "conversation": {} }, { "conversation": {} }],
            [{ "configure": { "cwd": "/w", "model": { "provider": "p", "modelId": "m" } }, "c": 0 }],
            [{ "configure": { "tools": { "remove": ["bash"] }, "maxTurns": 2 }, "c": 0 }],
            [{ "configure": { "cwd": null }, "c": 0 }, { "configure": { "cwd": "/v" }, "c": 0 }],
            [{ "createAgent": { "owner": 0 }, "c": 1 }],
            [{ "createAgent": { "owner": 3 }, "c": 2 }],
            [{ "configure": { "thinkingLevel": "low" }, "c": 1 }],
        ],
    })
}

/// A `pi.agent` a host wrote with its members, and the members of its `model` and `compaction`, in orders other than
/// the struct's, with keys the types do not name: read as `Conversation.agent()` and `Harness.snapshot()` read it,
/// serialized, and copied with `configure()` to an empty conversation, to one that has some fields already, and from
/// an empty one.
fn agent_copy() -> Value {
    json!({
        "name": "agent copy",
        "steps": [
            [{ "conversation": {} }, { "conversation": {} }, { "conversation": {} }, { "conversation": {} }, { "conversation": {} }],
            [{
                "write": {
                    "cwd": "/w",
                    "tools": [],
                    "model": { "modelId": "m", "provider": "p", "label": "Mine" },
                    "maxTurns": 4,
                    "cacheRetention": "long",
                    "compaction": {
                        "modelOverrides": { "p/m": { "keepRecentTokens": 5, "enabled": true, "note": 1 }, "10": {} },
                        "reserveTokens": 100,
                        "note": "x",
                        "enabled": false,
                    },
                    "thinkingLevel": "high",
                    "instructions": "Be brief.",
                },
                "c": 0,
            }],
            [{ "copyAgent": { "from": 0 }, "c": 1 }],
            [{ "configure": { "cwd": "/v", "model": { "provider": "a", "modelId": "b" } }, "c": 2 }],
            [{ "copyAgent": { "from": 0 }, "c": 2 }],
            [{ "write": { "model": { "modelId": "m2", "provider": "p2" }, "cwd": "/x" }, "c": 3 }],
            [{ "copyAgent": { "from": 3 }, "c": 0 }],
            [{ "copyAgent": { "from": 4 }, "c": 3 }],
        ],
    })
}

/// Usages with and without each optional counter, in the key orders providers build them, recorded into both
/// buckets and then added to; keys that are array indexes, which JavaScript orders first.
fn usage() -> Value {
    let cost = json!({ "input": 0.1, "output": 0.2, "cacheRead": 0.000_001_5, "cacheWrite": 1e-7, "total": 0.300_001_6 });
    let usages = [
        json!({ "input": 1, "output": 2, "cacheRead": 0, "cacheWrite": 0, "totalTokens": 3, "cost": cost }),
        json!({
            "input": 10, "output": 20, "cacheRead": 30, "cacheWrite": 40, "totalTokens": 100, "cost": cost,
            "cacheWrite1h": 5, "reasoning": 7,
        }),
        json!({
            "input": 10, "output": 20, "cacheRead": 30, "cacheWrite": 40, "reasoning": 0, "totalTokens": 100,
            "cost": { "input": 0.1, "output": 0.2, "cacheRead": 0, "cacheWrite": 0, "total": 0.3, "totalFromProvider": true },
        }),
        json!({
            "input": 1e21, "output": 2, "cacheRead": 0, "cacheWrite": 0, "imageOutput": 1, "totalTokens": 3,
            "cost": { "input": 1.5e-9, "output": 123456789.125, "cacheRead": 0, "cacheWrite": 0, "total": 123456789.25, "totalFromProvider": false },
        }),
    ];
    let keys = ["b/model", "10", "a/model", "2", "toString", "__proto__"];
    let mut operations = Vec::new();
    for (index, key) in keys.iter().enumerate() {
        for bucket in ["models", "tools"] {
            operations.push(json!({
                "recordUsage": { "bucket": bucket, "key": key, "usage": usages[index % usages.len()] },
                "c": 0,
            }));
        }
    }
    let added: Vec<Value> = keys
        .iter()
        .enumerate()
        .map(|(index, key)| {
            json!({
                "recordUsage": { "bucket": "models", "key": key, "usage": usages[(index + 1) % usages.len()] },
                "c": 0,
            })
        })
        .collect();
    json!({
        "name": "usage",
        "steps": [[{ "conversation": {} }], operations, added, added],
    })
}

/// Entries of every built-in kind with their optional fields, as their writers draft them, in plain and task-scoped
/// commits.
fn entries() -> Value {
    let usage = json!({
        "input": 3, "output": 4, "cacheRead": 0, "cacheWrite": 0, "totalTokens": 7,
        "cost": { "input": 0.000_003, "output": 0.000_06, "cacheRead": 0, "cacheWrite": 0, "total": 0.000_063 },
    });
    let assistant = json!({
        "role": "assistant",
        "content": [
            { "type": "thinking", "thinking": "Hmm \u{1F914}", "thinkingSignature": "sig" },
            { "type": "text", "text": "Reading.", "textSignature": "{\"v\":1}" },
            { "type": "toolCall", "id": "call-1", "name": "read", "arguments": { "path": "a.txt", "10": 1, "2": [1.5, -0.0, 1e21] } },
        ],
        "api": "anthropic-messages",
        "provider": "anthropic",
        "model": "claude-opus-5-5",
        "responseId": "msg_1",
        "usage": usage,
        "stopReason": "toolUse",
        "timestamp": 1767225600000_u64,
    });
    let failed = json!({
        "role": "assistant", "content": [], "api": "faux", "provider": "faux", "model": "faux-1", "usage": usage,
        "stopReason": "error", "errorMessage": "overloaded \"529\"", "timestamp": 1767225600001_u64,
    });
    let user = json!({ "role": "user", "content": "Hi \u{2028} </script>", "timestamp": 1767225600002_u64 });
    let user_blocks = json!({
        "role": "user",
        "content": [
            { "type": "text", "text": "Look:" },
            { "type": "image", "data": "aGVsbG8=", "mimeType": "image/png" },
            { "type": "file", "name": "a.pdf", "data": "JVBERg==" },
        ],
        "timestamp": 1767225600003_u64,
    });
    let tool_result = json!({
        "role": "toolResult", "toolCallId": "call-1", "toolName": "read",
        "content": [{ "type": "text", "text": "hello\n<diagnostics>\nwarning: x\n</diagnostics>" }],
        "details": { "lines": 1, "truncated": false }, "isError": false, "timestamp": 1767225600004_u64,
    });
    let system = json!({ "role": "system", "content": [], "timestamp": 1767225600005_u64 });
    let drafts = [
        json!({ "model": [user], "kind": "pi.user" }),
        json!({ "model": [user_blocks], "kind": "pi.user" }),
        json!({ "model": [assistant], "kind": "pi.assistant" }),
        json!({ "model": [failed], "kind": "pi.assistant" }),
        json!({
            "model": [tool_result],
            "data": { "diagnostics": [{ "severity": "warning", "message": "x", "code": "W1" }] },
            "kind": "pi.tool-result",
        }),
        json!({ "model": [tool_result], "data": { "diagnostics": [] }, "kind": "pi.tool-result" }),
        json!({ "model": [system], "kind": "pi.system" }),
        json!({
            "model": [system],
            "edits": [
                { "target": 1, "action": "omit" },
                { "target": 2, "action": "replace", "messages": [user] },
            ],
            "kind": "pi.system",
        }),
        json!({ "head": "self", "kind": "pi.reset" }),
        json!({ "head": "self", "model": [user], "kind": "pi.reset" }),
        json!({ "model": [user], "head": 3, "data": { "reason": "threshold" }, "kind": "pi.compaction" }),
        json!({ "model": [user], "head": 3, "data": { "reason": "manual", "durationMs": 1234.5 }, "kind": "pi.compaction" }),
    ];
    let appended: Vec<Value> = drafts
        .iter()
        .map(|draft| json!({ "appendEntry": draft, "c": 0 }))
        .collect();
    json!({
        "name": "entries",
        "steps": [
            [{ "conversation": {} }],
            appended,
            { "taskId": 7, "operations": appended },
        ],
    })
}

#[cfg(test)]
mod tests {
    use pi_oracle::Oracle;
    use pretty_assertions::assert_eq;

    use super::*;

    /// The adapter module of the oracle runner, relative to `oracle/`.
    const ADAPTER: &str = "./adapters/golden-write.mjs";

    /// TypeScript's lines for `program`.
    async fn typescript(path: &Path, program: &Value) -> Vec<String> {
        let args = vec![
            Value::String(path.to_str().unwrap().to_owned()),
            Value::String(pi_js::stringify(&json!([program]))),
        ];
        let text =
            tokio::task::spawn_blocking(move || Oracle::shared().call(ADAPTER, "run", &args))
                .await
                .unwrap()
                .unwrap_or_else(|error| panic!("TypeScript failed: {error}"));
        serde_json::from_str(text.as_str().expect("JSON text")).unwrap()
    }

    /// Rust stores the bytes TypeScript stores for `name`'s program.
    async fn check(name: &str) {
        let program = programs()
            .into_iter()
            .find(|program| program["name"] == name)
            .unwrap();
        let directory = tempfile::Builder::new()
            .prefix("pi-durable-golden-write-")
            .tempdir()
            .unwrap();
        let expected = typescript(&directory.path().join("typescript.sqlite"), &program).await;
        let actual = run_program(&directory.path().join("rust.sqlite"), &program).await;
        assert!(!expected.is_empty());
        assert_eq!(actual, expected);
    }

    #[tokio::test]
    async fn agent_fields() {
        check("agent fields").await;
    }

    #[tokio::test]
    async fn agent_add_tools() {
        check("agent addTools").await;
    }

    #[tokio::test]
    async fn agent_create_agent() {
        check("agent createAgent").await;
    }

    #[tokio::test]
    async fn agent_copy() {
        check("agent copy").await;
    }

    #[tokio::test]
    async fn usage() {
        check("usage").await;
    }

    #[tokio::test]
    async fn entries() {
        check("entries").await;
    }
}
