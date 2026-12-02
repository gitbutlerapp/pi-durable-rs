//! The storage check: Rust's SQLite storage applies the batches of `commits.jsonl` to a fresh file, one
//! `Storage::commit` call per recorded `call`, gets the recorded seqs, and the file's normalized dump
//! (`crate::normalize_dump`) equals `dump.json`.
//!
//! A scenario with `crash.afterCommit` closes the storage once that many batches are stored and opens a new one on the
//! same file for the rest, as the recorded run reopened the Harness. The dump is made as `dumpDatabase` in
//! oracle/run-scenario.mjs makes it, and compared as `JSON.stringify` text, so the key order of stored JSON counts.

use std::path::Path;

use chord::context::BACKGROUND_CONTEXT;
use pi_durable::storage::sqlite::SqliteStorage;
use pi_durable::storage::sqlite::node::{NodeSqliteStorageOptions, open_node_sqlite_storage};
use pi_durable::types::{CommitResult, Storage, StorageWrite};
use rusqlite::types::ValueRef;
use serde_json::{Map, Value, json};

use crate::{Outcome, Scenario, normalize_dump};

/// Columns that hold JSON text, per table, as `JSON_COLUMNS` in oracle/run-scenario.mjs. The dump holds their parsed
/// value as `{"$json": value}`.
const JSON_COLUMNS: [(&str, &str); 6] = [
    ("conversations", "record"),
    ("document_revisions", "content"),
    ("documents", "record"),
    ("entries", "record"),
    ("submissions", "record"),
    ("tasks", "record"),
];

/// One `Storage::commit` call of the recorded run: its index and its batches with their recorded seqs.
struct Call {
    index: u64,
    batches: Vec<(u64, Vec<StorageWrite>)>,
}

pub fn check(scenario: &Scenario) -> Outcome {
    let calls = match calls(scenario) {
        Ok(calls) => calls,
        Err(problem) => return Outcome::Failed(problem),
    };
    let crash_after = scenario.spec["crash"]["afterCommit"].as_u64();
    let directory = match tempfile::tempdir() {
        Ok(directory) => directory,
        Err(error) => return Outcome::Failed(format!("tempdir: {error}")),
    };
    let path = directory.path().join("scenario.sqlite");
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => return Outcome::Failed(format!("tokio runtime: {error}")),
    };
    if let Err(difference) = runtime.block_on(replay(&path, &calls, crash_after)) {
        return Outcome::Differs(difference);
    }
    let dump = match dump_database(&path) {
        Ok(dump) => dump,
        Err(problem) => return Outcome::Differs(format!("dump: {problem}")),
    };
    match first_difference(&scenario.dump, &dump) {
        None => Outcome::Ok,
        Some(difference) => Outcome::Differs(difference),
    }
}

/// The recorded commits grouped by `call`, with their writes parsed.
fn calls(scenario: &Scenario) -> Result<Vec<Call>, String> {
    let mut calls: Vec<Call> = Vec::new();
    for (line, commit) in scenario.commits.iter().enumerate() {
        let (Some(index), Some(seq)) = (commit["call"].as_u64(), commit["seq"].as_u64()) else {
            return Err(format!("commits.jsonl line {}: no call or seq", line + 1));
        };
        let writes: Vec<StorageWrite> = serde_json::from_value(commit["writes"].clone())
            .map_err(|error| format!("commits.jsonl line {}: writes: {error}", line + 1))?;
        match calls.last_mut() {
            Some(call) if call.index == index => call.batches.push((seq, writes)),
            _ => calls.push(Call {
                index,
                batches: vec![(seq, writes)],
            }),
        }
    }
    Ok(calls)
}

async fn open(path: &Path) -> Result<SqliteStorage, String> {
    open_node_sqlite_storage(path, NodeSqliteStorageOptions::default())
        .await
        .map_err(|error| format!("open: {error}"))
}

/// Applies every call in order. Returns the first difference from the recorded run.
async fn replay(path: &Path, calls: &[Call], crash_after: Option<u64>) -> Result<(), String> {
    let mut storage = open(path).await?;
    let mut stored = 0u64;
    let mut reopened = false;
    for call in calls {
        if !reopened && crash_after.is_some_and(|after| stored >= after) {
            storage
                .close(&BACKGROUND_CONTEXT)
                .await
                .map_err(|error| format!("close before the reopen: {error}"))?;
            storage = open(path).await?;
            reopened = true;
        }
        let batches: Vec<Vec<StorageWrite>> = call
            .batches
            .iter()
            .map(|(_, writes)| writes.clone())
            .collect();
        let mut seqs: Vec<(usize, u64)> = Vec::new();
        let result = storage
            .commit(
                &batches,
                &mut |index, seq| seqs.push((index, seq.0)),
                &BACKGROUND_CONTEXT,
            )
            .await
            .map_err(|error| format!("call {}: commit failed: {error}", call.index))?;
        if let CommitResult::Refused { stored, refused } = &result {
            return Err(format!(
                "call {}: refused batch {stored} (seq {}): {refused}",
                call.index, call.batches[*stored].0
            ));
        }
        let expected: Vec<(usize, u64)> = call
            .batches
            .iter()
            .enumerate()
            .map(|(index, (seq, _))| (index, *seq))
            .collect();
        if seqs != expected {
            return Err(format!(
                "call {}: receipts (index, seq) {seqs:?}, recorded {expected:?}",
                call.index
            ));
        }
        stored += call.batches.len() as u64;
    }
    storage
        .close(&BACKGROUND_CONTEXT)
        .await
        .map_err(|error| format!("close: {error}"))
}

/// `dumpDatabase` of oracle/run-scenario.mjs: every table's columns and rows, JSON columns parsed, blobs as
/// `{"$blob": base64}`, the schema rows of `sqlite_master` other than SQLite's own, and `user_version`, normalized.
fn dump_database(path: &Path) -> Result<Value, String> {
    use base64::Engine as _;
    let fail = |error: rusqlite::Error| error.to_string();
    let db =
        rusqlite::Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .map_err(fail)?;
    let mut schema = Vec::new();
    let mut names = Vec::new();
    {
        let mut statement = db
            .prepare("SELECT type, name, tbl_name, sql FROM sqlite_master WHERE name NOT LIKE 'sqlite_%'")
            .map_err(fail)?;
        let mut rows = statement.query([]).map_err(fail)?;
        while let Some(row) = rows.next().map_err(fail)? {
            let text = |index: usize| -> Result<Value, String> {
                Ok(match row.get_ref(index).map_err(fail)? {
                    ValueRef::Text(text) => {
                        Value::String(String::from_utf8_lossy(text).into_owned())
                    }
                    _ => Value::Null,
                })
            };
            let (kind, name) = (text(0)?, text(1)?);
            if kind == "table" {
                names.push(name.as_str().unwrap_or_default().to_owned());
            }
            schema
                .push(json!({ "type": kind, "name": name, "tbl_name": text(2)?, "sql": text(3)? }));
        }
    }
    names.sort();
    let mut tables = Map::new();
    for name in names {
        let columns: Vec<String> = {
            let mut statement = db
                .prepare(&format!("PRAGMA table_info(\"{name}\")"))
                .map_err(fail)?;
            statement
                .query_map([], |row| row.get::<_, String>("name"))
                .map_err(fail)?
                .collect::<Result<_, _>>()
                .map_err(fail)?
        };
        let json_columns: Vec<&str> = JSON_COLUMNS
            .iter()
            .filter(|(table, _)| *table == name)
            .map(|(_, column)| *column)
            .collect();
        let mut statement = db
            .prepare(&format!("SELECT * FROM \"{name}\""))
            .map_err(fail)?;
        let mut rows = statement.query([]).map_err(fail)?;
        let mut out_rows = Vec::new();
        while let Some(row) = rows.next().map_err(fail)? {
            let mut out = Map::new();
            for (index, column) in columns.iter().enumerate() {
                let value = match row.get_ref(index).map_err(fail)? {
                    ValueRef::Null => Value::Null,
                    ValueRef::Integer(integer) => json!(integer),
                    ValueRef::Real(real) => js_number(real),
                    ValueRef::Text(text) => {
                        let text = String::from_utf8_lossy(text).into_owned();
                        if json_columns.contains(&column.as_str()) {
                            let parsed: Value = serde_json::from_str(&text)
                                .map_err(|error| format!("{name}.{column}: {error}"))?;
                            json!({ "$json": js_key_order(parsed) })
                        } else {
                            Value::String(text)
                        }
                    }
                    ValueRef::Blob(blob) => {
                        json!({ "$blob": base64::engine::general_purpose::STANDARD.encode(blob) })
                    }
                };
                out.insert(column.clone(), value);
            }
            out_rows.push(Value::Object(out));
        }
        tables.insert(name, json!({ "columns": columns, "rows": out_rows }));
    }
    let user_version: i64 = db
        .query_row("PRAGMA user_version", [], |row| row.get(0))
        .map_err(fail)?;
    Ok(normalize_dump(
        &json!({ "userVersion": user_version, "schema": schema, "tables": tables }),
    ))
}

/// A REAL column's value as a JavaScript number reads in JSON: an integral value has no fraction.
fn js_number(value: f64) -> Value {
    if value.fract() == 0.0 && value.abs() < 9_007_199_254_740_992.0 {
        json!(value as i64)
    } else {
        json!(value)
    }
}

/// The key order `JSON.parse` gives an object: keys that are array indices first, ascending, then the others in
/// their order in the text.
fn js_key_order(value: Value) -> Value {
    fn index(key: &str) -> Option<u32> {
        if key == "0" || (!key.starts_with('0') && !key.is_empty()) {
            key.parse::<u32>().ok().filter(|index| *index != u32::MAX)
        } else {
            None
        }
    }
    match value {
        Value::Array(items) => Value::Array(items.into_iter().map(js_key_order).collect()),
        Value::Object(object) => {
            let mut indices: Vec<(u32, String, Value)> = Vec::new();
            let mut others = Map::new();
            for (key, value) in object {
                match index(&key) {
                    Some(number) => indices.push((number, key, js_key_order(value))),
                    None => {
                        others.insert(key, js_key_order(value));
                    }
                }
            }
            indices.sort_by_key(|(number, _, _)| *number);
            let mut out = Map::new();
            for (_, key, value) in indices {
                out.insert(key, value);
            }
            out.extend(others);
            Value::Object(out)
        }
        other => other,
    }
}

/// The first place where Rust's dump differs from TypeScript's, comparing `JSON.stringify` text.
fn first_difference(expected: &Value, actual: &Value) -> Option<String> {
    if pi_js::stringify(expected) == pi_js::stringify(actual) {
        return None;
    }
    if expected["userVersion"] != actual["userVersion"] {
        return Some(format!(
            "userVersion {}, expected {}",
            actual["userVersion"], expected["userVersion"]
        ));
    }
    if pi_js::stringify(&expected["schema"]) != pi_js::stringify(&actual["schema"]) {
        return Some(rows_difference(
            "schema",
            &expected["schema"],
            &actual["schema"],
        ));
    }
    let empty = Map::new();
    let expected_tables = expected["tables"].as_object().unwrap_or(&empty);
    let actual_tables = actual["tables"].as_object().unwrap_or(&empty);
    let names = |tables: &Map<String, Value>| tables.keys().cloned().collect::<Vec<_>>();
    if names(expected_tables) != names(actual_tables) {
        return Some(format!(
            "tables {:?}, expected {:?}",
            names(actual_tables),
            names(expected_tables)
        ));
    }
    for (name, table) in expected_tables {
        let actual_table = &actual_tables[name];
        if table["columns"] != actual_table["columns"] {
            return Some(format!(
                "{name} columns {}, expected {}",
                actual_table["columns"], table["columns"]
            ));
        }
        if pi_js::stringify(&table["rows"]) != pi_js::stringify(&actual_table["rows"]) {
            return Some(rows_difference(name, &table["rows"], &actual_table["rows"]));
        }
    }
    Some("dumps differ".into())
}

/// The first row of `expected` that Rust's dump lacks, and the first row Rust has that TypeScript's lacks.
fn rows_difference(what: &str, expected: &Value, actual: &Value) -> String {
    let texts = |rows: &Value| -> Vec<String> {
        rows.as_array()
            .map(|rows| rows.iter().map(pi_js::stringify).collect())
            .unwrap_or_default()
    };
    let (expected, actual) = (texts(expected), texts(actual));
    let missing = expected.iter().find(|row| !actual.contains(row));
    let extra = actual.iter().find(|row| !expected.contains(row));
    format!(
        "{what}: {} rows, expected {}; first expected row Rust lacks: {}; first Rust row TypeScript lacks: {}",
        actual.len(),
        expected.len(),
        missing.map_or("none", String::as_str),
        extra.map_or("none", String::as_str)
    )
}
