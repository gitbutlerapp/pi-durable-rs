//! Port of packages/durable/src/signals.ts at upstream 0b251093e.
//!
//! Signals: typed JSON values delivered to a live task from outside, kept in its memos until a wake uses them.
//!
//! Deviations from upstream:
//! - A token keeps its compiled schema and migration itself instead of in a `WeakMap`, so every token was built by
//!   `define_signal` and `internalsOf`'s check has nothing to refuse. [`SignalToken::to_any`] erases a token's value
//!   type for the trait methods that take any signal.
//! - `defineSignal` and `key()` return the `TypeError` instead of throwing it; a schema pi-schema cannot compile is
//!   refused with its compile error's message.
//! - A typed `migrate` returns `T`; the token serializes it to check it against the schema. `readSignal` deserializes
//!   the stored value into `T`, where upstream casts it.
//! - `checkSleep`, `sleepDue` and `sleepWake` take a `TaskState` and read its `sleeping` fields; a state of another
//!   status has neither `until` nor `signals`.
//! - Errors upstream throws as plain `Error`s are [`SignalError`] in an [`AbortReason`].

use std::fmt;
use std::marker::PhantomData;
use std::sync::{Arc, LazyLock};

use chord::json::{CopyJsonError, JsonValue, TypeError, copy_json};
use pi_js::AbortReason;
use pi_schema::builders::{Property, Schema, int, lit, obj, opt, str, union, unsafe_};
use pi_schema::{CompileOptions, Validator, compile};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::harness::types::SettledSubmissionRecord;
use crate::types::{
    Memos, SubmissionRecord, SubmissionStatus, TaskId, TaskRecord, TaskState, WakeReason,
};

/// The key of one wait for a signal: JSON, used in sleeps and parks. `T` is a phantom type.
#[derive(Serialize, Deserialize)]
#[serde(bound = "")]
pub struct SignalKey<T = JsonValue> {
    pub signal: String,
    pub key: String,
    #[serde(skip)]
    pub _value: PhantomData<fn() -> T>,
}

impl<T> SignalKey<T> {
    pub fn new(signal: impl Into<String>, key: impl Into<String>) -> Self {
        Self {
            signal: signal.into(),
            key: key.into(),
            _value: PhantomData,
        }
    }
}

impl<T> Clone for SignalKey<T> {
    fn clone(&self) -> Self {
        Self::new(self.signal.clone(), self.key.clone())
    }
}

impl<T> PartialEq for SignalKey<T> {
    fn eq(&self, other: &Self) -> bool {
        self.signal == other.signal && self.key == other.key
    }
}

impl<T> Eq for SignalKey<T> {}

impl<T> fmt::Debug for SignalKey<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SignalKey")
            .field("signal", &self.signal)
            .field("key", &self.key)
            .finish()
    }
}

/// A migration of a stored value to the token's shape, on JSON: `None` when the migrated value is not JSON. A value
/// nested deeper than upstream's `isJsonValue` recursion has stack for fails with its RangeError.
type JsonMigrate =
    Arc<dyn Fn(JsonValue, f64) -> Result<Option<JsonValue>, AbortReason> + Send + Sync>;

/// What only Durable reads of a token: its compiled schema and migration.
struct SignalInternals {
    validator: Validator,
    migrate: Option<JsonMigrate>,
}

/// A signal kind, built by `define_signal()`: values of type `T` delivered under keys.
pub struct SignalToken<T = JsonValue> {
    pub name: String,
    pub version: u32,
    internals: Arc<SignalInternals>,
    _value: PhantomData<fn() -> T>,
}

impl<T> Clone for SignalToken<T> {
    fn clone(&self) -> Self {
        Self {
            name: self.name.clone(),
            version: self.version,
            internals: self.internals.clone(),
            _value: PhantomData,
        }
    }
}

impl<T> fmt::Debug for SignalToken<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SignalToken")
            .field("name", &self.name)
            .field("version", &self.version)
            .finish()
    }
}

impl<T> SignalToken<T> {
    /// The key of one wait; refuses an empty key.
    pub fn key(&self, key: &str) -> Result<SignalKey<T>, TypeError> {
        if key.is_empty() {
            return Err(TypeError {
                message: format!("Signal {} key must be non-empty", self.name),
            });
        }
        Ok(SignalKey::new(self.name.clone(), key))
    }

    /// The same token with its values read as JSON.
    pub fn to_any(&self) -> SignalToken<JsonValue> {
        SignalToken {
            name: self.name.clone(),
            version: self.version,
            internals: self.internals.clone(),
            _value: PhantomData,
        }
    }
}

/// A value stored by an older version, to the current shape.
pub type SignalMigrate<T> = Arc<dyn Fn(JsonValue, f64) -> Result<T, AbortReason> + Send + Sync>;

/// What `define_signal()` takes.
pub struct SignalDefinition<T> {
    /// Unique like a task or document kind; must not contain "/".
    pub name: String,
    /// Positive integer version of the value shape.
    pub version: u32,
    /// A pi-schema schema of a JSON value; the value type is `T`.
    pub schema: Schema<T>,
    /// A value stored by an older version, to the current shape.
    pub migrate: Option<SignalMigrate<T>>,
}

/// A key's state: the value delivered under it, or expired because its sleep's deadline came first.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum SignalState<T = JsonValue> {
    Value { value: T },
    Expired,
}

/// What a delivery did: `delivered` (durably accepted, not necessarily consumed), `duplicate` (the key holds a
/// value), `invalid` (not JSON, or not matching the schema), `closed` (the task ended, holds its outcome, is
/// abort-marked, or the key expired), `not_found` (no such task).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SignalResult {
    Delivered,
    Duplicate,
    Invalid,
    Closed,
    NotFound,
}

/// A failure reading or sleeping on a signal, with upstream's message.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct SignalError {
    pub message: String,
}

fn signal_error(message: String) -> AbortReason {
    AbortReason::error(SignalError { message })
}

/// Stored state of one key, in the task's memo `pi.signal.<name>/<key>`, told apart by `expired`: the stored shape
/// stays as records already hold it.
enum SignalMemo<'a> {
    /// A stored key that holds a value: its version, and whether a wake used it.
    Value {
        version: f64,
        value: &'a JsonValue,
        consumed: bool,
    },
    Expired,
}

/// Define a signal kind. Refuses a name with "/", a version that is not a positive integer, or a non-JSON schema.
pub fn define_signal<T>(definition: SignalDefinition<T>) -> Result<SignalToken<T>, TypeError>
where
    T: Serialize + 'static,
{
    let SignalDefinition {
        name,
        version,
        schema,
        migrate,
    } = definition;
    if name.is_empty() || name.contains('/') {
        let quoted = pi_js::stringify(&JsonValue::String(name.clone()));
        return Err(TypeError {
            message: format!("Signal name {quoted} must be non-empty, without \"/\""),
        });
    }
    if version < 1 {
        return Err(TypeError {
            message: format!("Signal {name} version must be a positive integer"),
        });
    }
    if let Some(non_json) = non_json_type(schema.as_value()) {
        return Err(TypeError {
            message: format!("Signal {name} schema admits non-JSON values ({non_json})"),
        });
    }
    let validator =
        compile(schema.as_value(), &CompileOptions::default()).map_err(|error| TypeError {
            message: error.to_string(),
        })?;
    let migrate = migrate.map(|migrate| -> JsonMigrate {
        Arc::new(move |value, from_version| {
            let migrated = migrate(value, from_version)?;
            match copy_json(&migrated, None) {
                Ok(migrated) => Ok(Some(migrated)),
                Err(CopyJsonError::Type(_)) => Ok(None),
                Err(overflow @ CopyJsonError::StackOverflow(_)) => {
                    Err(overflow.into_abort_reason())
                }
            }
        })
    });
    Ok(SignalToken {
        name,
        version,
        internals: Arc::new(SignalInternals { validator, migrate }),
        _value: PhantomData,
    })
}

/// Keywords whose value is a schema or an array of schemas. Annotations (`examples`, `default`) are not walked.
const SCHEMA_KEYWORDS: [&str; 15] = [
    "items",
    "prefixItems",
    "additionalItems",
    "unevaluatedItems",
    "contains",
    "anyOf",
    "oneOf",
    "allOf",
    "not",
    "if",
    "then",
    "else",
    "additionalProperties",
    "unevaluatedProperties",
    "propertyNames",
];

/// Keywords whose value maps names to schemas; draft 7's `dependencies` may also map to name arrays, which hold none.
const SCHEMA_MAP_KEYWORDS: [&str; 6] = [
    "properties",
    "patternProperties",
    "dependentSchemas",
    "dependencies",
    "$defs",
    "definitions",
];

/// A non-JSON type a schema accepts anywhere (pi-schema's `bytes`, `bigint`, TypeBox's `undefined`), if any.
fn non_json_type(schema: &JsonValue) -> Option<String> {
    let node = schema.as_object()?;
    let types: Vec<&JsonValue> = match node.get("type") {
        Some(JsonValue::Array(types)) => types.iter().collect(),
        Some(other) => vec![other],
        None => Vec::new(),
    };
    if let Some(found) = types.iter().find_map(|type_| {
        type_
            .as_str()
            .filter(|type_| matches!(*type_, "bytes" | "bigint" | "undefined"))
    }) {
        return Some(found.to_owned());
    }
    let mut children: Vec<&JsonValue> = Vec::new();
    for keyword in SCHEMA_KEYWORDS {
        match node.get(keyword) {
            Some(JsonValue::Array(values)) => children.extend(values),
            Some(value) => children.push(value),
            None => {}
        }
    }
    for keyword in SCHEMA_MAP_KEYWORDS {
        if let Some(JsonValue::Object(map)) = node.get(keyword) {
            children.extend(map.values());
        }
    }
    children.into_iter().find_map(non_json_type)
}

/// A settled record of `type_` and `status` with `fields` besides the common ones; other fields are allowed.
fn settled(type_: &str, status: &str, fields: Vec<(&str, Property)>) -> JsonValue {
    let mut properties: Vec<(String, Property)> = vec![
        ("id".to_owned(), int().into()),
        ("conversationId".to_owned(), int().into()),
        ("requestId".to_owned(), opt(str()).into()),
        (
            "notify".to_owned(),
            opt(obj([("taskId", int().into()), ("key", str().into())])).into(),
        ),
        ("type".to_owned(), lit(type_).into()),
        ("status".to_owned(), lit(status).into()),
    ];
    properties.extend(
        fields
            .into_iter()
            .map(|(name, property)| (name.to_owned(), property)),
    );
    obj(properties).open().into_value()
}

/// Built in: delivered to `SubmissionDraft.notify` when the submission settles, in the settling commit. Its value is
/// the settled record, what `Submission.wait()` resolves to; its schema checks each variant's required fields, so
/// another delivery cannot take the key with something else.
pub static SUBMISSION_SETTLED: LazyLock<SignalToken<SettledSubmissionRecord>> =
    LazyLock::new(|| {
        define_signal(SignalDefinition {
            name: "pi.submission-settled".to_owned(),
            version: 1,
            schema: unsafe_::<SettledSubmissionRecord>(union([
                settled(
                    "input",
                    "done",
                    vec![("entry", int().into()), ("answer", int().into())],
                ),
                settled("write", "done", vec![("entry", int().into())]),
                settled("continue", "done", vec![("answer", int().into())]),
                settled(
                    "input",
                    "unanswered",
                    vec![("entry", opt(int()).into()), ("reason", str().into())],
                ),
                settled("write", "unanswered", vec![("reason", str().into())]),
                settled("continue", "unanswered", vec![("reason", str().into())]),
            ])),
            migrate: None,
        })
        .expect("the built-in signal is valid")
    });

/// Whether a submission settled: answered (`done`) or not (`unanswered`).
pub fn is_settled(record: &SubmissionRecord) -> bool {
    matches!(
        record.status,
        SubmissionStatus::Done | SubmissionStatus::Unanswered
    )
}

/// The memo holding a key's state. Signal names contain no "/", so names never collide.
fn signal_memo_name(signal: &str, key: &str) -> String {
    format!("pi.signal.{signal}/{key}")
}

/// What `deliver_signal` decided: the result, and the record to write when it changes.
#[derive(Debug, Clone, PartialEq)]
pub struct Delivery {
    pub result: SignalResult,
    pub record: Option<TaskRecord>,
}

impl Delivery {
    fn result(result: SignalResult) -> Self {
        Self {
            result,
            record: None,
        }
    }
}

/// Decide a delivery to `record` (spec suspendable §3.2): the result, and the record to write when it changes, with
/// the value stored, or the key marked expired when the task sleeps on it past its deadline.
pub fn deliver_signal<T: Serialize>(
    record: Option<&TaskRecord>,
    token: &SignalToken<T>,
    key: &str,
    value: &T,
    now: f64,
) -> Result<Delivery, AbortReason> {
    let Some(record) = record else {
        return Ok(Delivery::result(SignalResult::NotFound));
    };
    let state = &record.state;
    if matches!(
        state,
        TaskState::Terminal { .. } | TaskState::Completing { .. }
    ) || record.abort_requested
    {
        return Ok(Delivery::result(SignalResult::Closed));
    }
    // Values come from outside: the trust boundary of the signal's schema.
    // A schema check that recurses past pi-schema's depth limit fails the delivery, as upstream's RangeError does, and
    // so does a value nested too deeply for `isJsonValue`'s recursion.
    let copied = if key.is_empty() {
        None
    } else {
        Some(copy_json(value, None))
    };
    let value = match copied {
        Some(Err(overflow @ CopyJsonError::StackOverflow(_))) => {
            return Err(overflow.into_abort_reason());
        }
        Some(Ok(value))
            if token
                .internals
                .validator
                .check(&value)
                .map_err(AbortReason::error)? =>
        {
            value
        }
        _ => return Ok(Delivery::result(SignalResult::Invalid)),
    };
    let name = signal_memo_name(&token.name, key);
    if let Some(stored) = memo_of(record.memos.as_ref(), &name) {
        return Ok(Delivery::result(match stored {
            SignalMemo::Expired => SignalResult::Closed,
            SignalMemo::Value { .. } => SignalResult::Duplicate,
        }));
    }
    if let TaskState::Sleeping {
        until: Some(until),
        signals,
        ..
    } = state
        && *until <= now
        && signals.as_ref().is_some_and(|signals| {
            signals
                .iter()
                .any(|listed| listed.signal == token.name && listed.key == key)
        })
    {
        let mut memos = Memos::new();
        memos.insert(name, serde_json::json!({ "expired": true }));
        return Ok(Delivery {
            result: SignalResult::Closed,
            record: Some(with_memos(record, memos)),
        });
    }
    let mut memo = serde_json::Map::new();
    memo.insert("version".to_owned(), JsonValue::from(token.version));
    memo.insert("value".to_owned(), value);
    let mut memos = Memos::new();
    memos.insert(name, JsonValue::Object(memo));
    Ok(Delivery {
        result: SignalResult::Delivered,
        record: Some(with_memos(record, memos)),
    })
}

/// A key's state in `memos`, the value migrated to the token's version; `None` while nothing came. Fails for a
/// stored version newer than the token's, a missing or failing `migrate`, or a migrated value the schema rejects.
pub fn read_signal<T: DeserializeOwned>(
    memos: Option<&Memos>,
    token: &SignalToken<T>,
    key: &str,
) -> Result<Option<SignalState<T>>, AbortReason> {
    let Some(stored) = memo_of(memos, &signal_memo_name(&token.name, key)) else {
        return Ok(None);
    };
    let SignalMemo::Value { version, value, .. } = stored else {
        return Ok(Some(SignalState::Expired));
    };
    let current = f64::from(token.version);
    if version == current {
        return typed(token, value.clone()).map(|value| Some(SignalState::Value { value }));
    }
    if version > current {
        return Err(signal_error(format!(
            "Signal {} value has version {}, newer than {}",
            token.name,
            pi_js::number_to_string(version),
            token.version
        )));
    }
    let from = pi_js::number_to_string(version);
    let Some(migrate) = &token.internals.migrate else {
        return Err(signal_error(format!(
            "Signal {} has no migration from version {from}",
            token.name
        )));
    };
    match migrate(value.clone(), version)? {
        Some(migrated)
            if token
                .internals
                .validator
                .check(&migrated)
                .map_err(AbortReason::error)? =>
        {
            typed(token, migrated).map(|value| Some(SignalState::Value { value }))
        }
        _ => Err(signal_error(format!(
            "Signal {} migration from version {from} returned an invalid value",
            token.name
        ))),
    }
}

/// A stored JSON value as the token's `T`.
fn typed<T: DeserializeOwned>(token: &SignalToken<T>, value: JsonValue) -> Result<T, AbortReason> {
    pi_js::from_value(value).map_err(|error| {
        signal_error(format!(
            "Signal {} value does not match its type: {error}",
            token.name
        ))
    })
}

/// The `until` and `signals` of a `sleeping` state; neither for another status.
fn sleeping<S, R>(state: &TaskState<S, R>) -> (Option<f64>, &[SignalKey]) {
    match state {
        TaskState::Sleeping { until, signals, .. } => (*until, signals.as_deref().unwrap_or(&[])),
        _ => (None, &[]),
    }
}

/// Fails unless a sleep waits for something (`until` or a non-empty `signals`) and none of its keys served a wait.
pub fn check_sleep<S, R>(
    state: &TaskState<S, R>,
    memos: Option<&Memos>,
    task: TaskId,
) -> Result<(), AbortReason> {
    let (until, signals) = sleeping(state);
    if until.is_none() && signals.is_empty() {
        return Err(signal_error(format!(
            "Task {task} cannot sleep without until or signals"
        )));
    }
    for SignalKey { signal, key, .. } in signals {
        match memo_of(memos, &signal_memo_name(signal, key)) {
            None => {}
            Some(SignalMemo::Expired) => {
                return Err(signal_error(format!(
                    "Task {task} cannot sleep on signal {signal} key {key}: it expired"
                )));
            }
            Some(SignalMemo::Value { consumed: true, .. }) => {
                return Err(signal_error(format!(
                    "Task {task} cannot sleep on signal {signal} key {key}: it already woke a wait"
                )));
            }
            Some(SignalMemo::Value { .. }) => {}
        }
    }
    Ok(())
}

/// Whether a sleep can wake now: a listed key holds a value no wake used, or its deadline came.
pub fn sleep_due<S, R>(state: &TaskState<S, R>, memos: Option<&Memos>, now: f64) -> bool {
    let (until, _) = sleeping(state);
    ready_key(state, memos).is_some() || until.is_some_and(|until| until <= now)
}

/// The wake of a sleep that can wake now, and the memos the waking reservation writes.
#[derive(Debug, Clone, PartialEq)]
pub struct SleepWake {
    pub wake: WakeReason,
    pub memos: Memos,
}

/// The wake of a sleep that can wake now, and the memos the waking reservation writes: the first listed key holding
/// a value no wake used, marked consumed; otherwise the deadline, with every listed key that holds nothing marked
/// expired. `None` when the sleep cannot wake yet.
pub fn sleep_wake<S, R>(
    state: &TaskState<S, R>,
    memos: Option<&Memos>,
    now: f64,
) -> Option<SleepWake> {
    if let Some(ready) = ready_key(state, memos) {
        let name = signal_memo_name(&ready.signal, &ready.key);
        // `ready_key()` found a value there.
        let mut consumed = memos
            .and_then(|memos| memos.get(&name))
            .and_then(JsonValue::as_object)
            .cloned()
            .unwrap_or_default();
        consumed.insert("consumed".to_owned(), JsonValue::Bool(true));
        let mut written = Memos::new();
        written.insert(name, JsonValue::Object(consumed));
        return Some(SleepWake {
            wake: WakeReason::Signal {
                signal: ready.signal.clone(),
                key: ready.key.clone(),
            },
            memos: written,
        });
    }
    let (until, signals) = sleeping(state);
    match until {
        Some(until) if until <= now => {}
        _ => return None,
    }
    if signals.is_empty() {
        return Some(SleepWake {
            wake: WakeReason::Time,
            memos: Memos::new(),
        });
    }
    let mut expired = Memos::new();
    for SignalKey { signal, key, .. } in signals {
        let name = signal_memo_name(signal, key);
        if memo_of(memos, &name).is_none() {
            expired.insert(name, serde_json::json!({ "expired": true }));
        }
    }
    Some(SleepWake {
        wake: WakeReason::Expired,
        memos: expired,
    })
}

/// The first listed key, in `signals` order, holding a value no wake used.
fn ready_key<'a, S, R>(state: &'a TaskState<S, R>, memos: Option<&Memos>) -> Option<&'a SignalKey> {
    let (_, signals) = sleeping(state);
    signals.iter().find(|SignalKey { signal, key, .. }| {
        matches!(
            memo_of(memos, &signal_memo_name(signal, key)),
            Some(SignalMemo::Value {
                consumed: false,
                ..
            })
        )
    })
}

/// `record` with `memos` added; signal memos are written only to live records.
fn with_memos(record: &TaskRecord, memos: Memos) -> TaskRecord {
    let mut record = record.clone();
    let merged = record.memos.get_or_insert_with(Memos::new);
    for (name, value) in memos {
        merged.insert(name, value);
    }
    record
}

/// The memo named `name`, read as a signal memo: `expired: true`, or a value with its version.
fn memo_of<'a>(memos: Option<&'a Memos>, name: &str) -> Option<SignalMemo<'a>> {
    let stored = memos?.get(name)?;
    if stored.get("expired") == Some(&JsonValue::Bool(true)) {
        return Some(SignalMemo::Expired);
    }
    Some(SignalMemo::Value {
        version: stored
            .get("version")
            .and_then(JsonValue::as_f64)
            .unwrap_or(f64::NAN),
        value: stored.get("value").unwrap_or(&JsonValue::Null),
        consumed: stored.get("consumed") == Some(&JsonValue::Bool(true)),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{ConversationId, TaskOutcome};
    use pi_schema::builders::bytes;
    use pretty_assertions::assert_eq;
    use serde_json::json;

    fn approval() -> SignalToken<JsonValue> {
        define_signal(SignalDefinition {
            name: "scenario.approval".to_owned(),
            version: 2,
            schema: obj([("approved", pi_schema::builders::bool().into())]).typed(),
            migrate: Some(Arc::new(|value: JsonValue, _from| {
                Ok(json!({ "approved": value == json!("yes") }))
            })),
        })
        .unwrap()
    }

    fn sleeping_task(until: Option<f64>, memos: Option<Memos>) -> TaskRecord {
        pi_js::from_value(json!({
            "id": 12, "conversationId": 1, "kind": "pi.tool", "version": 4, "input": {},
            "background": false, "abortRequested": false,
            "state": { "status": "sleeping", "checkpoint": { "phase": "parked" },
                       "signals": [{ "signal": "scenario.approval", "key": "decision" }] },
        }))
        .map(|mut record: TaskRecord| {
            if let TaskState::Sleeping { until: slot, .. } = &mut record.state {
                *slot = until;
            }
            record.memos = memos;
            record
        })
        .unwrap()
    }

    #[test]
    fn define_signal_checks_its_definition() {
        let error = define_signal(SignalDefinition {
            name: "a/b".to_owned(),
            version: 1,
            schema: str(),
            migrate: None,
        })
        .unwrap_err();
        assert_eq!(
            error.message,
            "Signal name \"a/b\" must be non-empty, without \"/\""
        );
        let error = define_signal(SignalDefinition {
            name: "s".to_owned(),
            version: 0,
            schema: str(),
            migrate: None,
        })
        .unwrap_err();
        assert_eq!(error.message, "Signal s version must be a positive integer");
        let error = define_signal(SignalDefinition {
            name: "s".to_owned(),
            version: 1,
            schema: obj([("data", bytes().into())]).typed::<JsonValue>(),
            migrate: None,
        })
        .unwrap_err();
        assert_eq!(
            error.message,
            "Signal s schema admits non-JSON values (bytes)"
        );
        assert_eq!(
            approval().key("").unwrap_err().message,
            "Signal scenario.approval key must be non-empty"
        );
        assert_eq!(
            approval().key("k").unwrap(),
            SignalKey::new("scenario.approval", "k")
        );
    }

    /// Upstream's `deliverSignal` and `readSignal` of a value nested 1,000 and 100,000 levels deep (`{approved,
    /// deep}`, which the closed schema rejects): the result, or the error thrown as `name: message`.
    const DEEP_SIGNAL_SCRIPT: &str = r#"(async () => {
        const { defineSignal } = await import("@earendil-works/pi-durable");
        const { deliverSignal, readSignal } = await import(SIGNALS_MODULE);
        const { obj, bool } = await import("@earendil-works/pi-schema");
        const nested = (depth) => {
            let deep = [];
            for (let level = 2; level < depth; level++) deep = [deep];
            return { approved: true, deep };
        };
        const outcome = (run) => {
            try {
                return run();
            } catch (error) {
                return `${error.name}: ${error.message}`;
            }
        };
        const task = TASK;
        return [1000, 100000].map((depth) => {
            const token = defineSignal({
                name: "scenario.approval", version: 2, schema: obj({ approved: bool() }), migrate: () => nested(depth),
            });
            const value = nested(depth);
            return {
                deliver: outcome(() => deliverSignal(task, token, "decision", value, 0).result),
                emptyKey: outcome(() => deliverSignal(task, token, "", value, 0).result),
                read: outcome(() => readSignal(MEMOS, token, "decision").kind),
            };
        });
    })()"#;

    /// `{approved: true, deep}` with `depth` levels in all, built without recursion.
    fn deep_approval(depth: usize) -> JsonValue {
        let mut deep = json!([]);
        for _ in 2..depth {
            deep = JsonValue::Array(vec![deep]);
        }
        let mut value = serde_json::Map::new();
        value.insert("approved".to_owned(), json!(true));
        value.insert("deep".to_owned(), deep);
        JsonValue::Object(value)
    }

    /// A delivery of a value nested 100,000 levels deep fails with upstream's RangeError from `isJsonValue`, unless
    /// the key is empty, and one nested 1,000 levels deep is checked against the schema, as upstream's are; a migration
    /// that returns a value nested 1,000 levels deep is checked too. Run on a thread with a 2 MiB stack.
    #[test]
    fn deeply_nested_signal_values_are_refused_as_upstream() {
        let memos =
            json!({ "pi.signal.scenario.approval/decision": { "version": 1, "value": "yes" } });
        let task = sleeping_task(None, None);
        let oracle = pi_oracle::Oracle::shared();
        let module = oracle.cache().join("packages/durable/dist/signals.js");
        let module = format!("file://{}", module.display());
        let script = DEEP_SIGNAL_SCRIPT
            .replace("SIGNALS_MODULE", &pi_js::stringify(&json!(module)))
            .replace("TASK", &pi_js::to_string(&task).unwrap())
            .replace("MEMOS", &pi_js::stringify(&memos));
        let expected = oracle
            .call("", "eval", &[JsonValue::String(script)])
            .unwrap();
        let actual = std::thread::Builder::new()
            .stack_size(2 * 1024 * 1024)
            .spawn(move || {
                let memos: Memos = pi_js::from_value(memos).unwrap();
                let outcome = |result: Result<String, AbortReason>| match result {
                    Ok(result) => result,
                    Err(error) => {
                        assert!(
                            error.downcast_ref::<pi_js::StackOverflow>().is_some(),
                            "{error}"
                        );
                        format!("RangeError: {error}")
                    }
                };
                let result = |delivery: Result<Delivery, AbortReason>| {
                    delivery.map(|delivery| {
                        serde_json::to_value(delivery.result)
                            .unwrap()
                            .as_str()
                            .unwrap()
                            .to_owned()
                    })
                };
                [1_000, 100_000]
                    .map(|depth| {
                        let token = define_signal(SignalDefinition {
                            name: "scenario.approval".to_owned(),
                            version: 2,
                            schema: obj([("approved", pi_schema::builders::bool().into())])
                                .typed::<JsonValue>(),
                            migrate: Some(Arc::new(move |_: JsonValue, _| {
                                Ok(deep_approval(depth))
                            })),
                        })
                        .unwrap();
                        let value = deep_approval(depth);
                        let deliver =
                            result(deliver_signal(Some(&task), &token, "decision", &value, 0.0));
                        let empty_key =
                            result(deliver_signal(Some(&task), &token, "", &value, 0.0));
                        pi_js::drop_deep(value);
                        // A migrated value nested 100,000 levels deep is dropped recursively, as a `T` of any type is.
                        let read = (depth == 1_000).then(|| {
                            match read_signal(Some(&memos), &token, "decision") {
                                Ok(_) => "value".to_owned(),
                                Err(error) => format!("Error: {error}"),
                            }
                        });
                        json!({
                            "deliver": outcome(deliver),
                            "emptyKey": outcome(empty_key),
                            "read": read,
                        })
                    })
                    .to_vec()
            })
            .unwrap()
            .join()
            .unwrap();
        let expected = expected.as_array().unwrap();
        assert_eq!(actual[0], expected[0]);
        assert_eq!(actual[1]["deliver"], expected[1]["deliver"]);
        assert_eq!(actual[1]["emptyKey"], expected[1]["emptyKey"]);
        assert_eq!(
            actual[1]["deliver"],
            json!("RangeError: Maximum call stack size exceeded")
        );
        assert_eq!(
            expected[1]["read"],
            json!("RangeError: Maximum call stack size exceeded")
        );
        assert_eq!(actual[0]["deliver"], json!("invalid"));
    }

    #[test]
    fn deliveries_store_values_once() {
        let token = approval();
        let task = sleeping_task(None, None);
        let delivered = deliver_signal(
            Some(&task),
            &token,
            "decision",
            &json!({ "approved": true }),
            0.0,
        )
        .unwrap();
        assert_eq!(delivered.result, SignalResult::Delivered);
        let record = delivered.record.unwrap();
        assert_eq!(
            JsonValue::Object(record.memos.clone().unwrap()),
            json!({ "pi.signal.scenario.approval/decision": { "version": 2, "value": { "approved": true } } })
        );
        let again = deliver_signal(
            Some(&record),
            &token,
            "decision",
            &json!({ "approved": false }),
            0.0,
        )
        .unwrap();
        assert_eq!(again, Delivery::result(SignalResult::Duplicate));
        assert_eq!(
            deliver_signal(
                Some(&task),
                &token,
                "decision",
                &json!({ "approved": 1 }),
                0.0
            )
            .unwrap()
            .result,
            SignalResult::Invalid
        );
        assert_eq!(
            deliver_signal(Some(&task), &token, "", &json!({ "approved": true }), 0.0)
                .unwrap()
                .result,
            SignalResult::Invalid
        );
        assert_eq!(
            deliver_signal(None, &token, "decision", &json!({ "approved": true }), 0.0)
                .unwrap()
                .result,
            SignalResult::NotFound
        );
        let mut ended = task.clone();
        ended.state = TaskState::Terminal {
            outcome: TaskOutcome::Completed {
                result: json!(null),
            },
        };
        assert_eq!(
            deliver_signal(
                Some(&ended),
                &token,
                "decision",
                &json!({ "approved": true }),
                0.0
            )
            .unwrap()
            .result,
            SignalResult::Closed
        );
        let late = sleeping_task(Some(5.0), None);
        let expired = deliver_signal(
            Some(&late),
            &token,
            "decision",
            &json!({ "approved": true }),
            5.0,
        )
        .unwrap();
        assert_eq!(expired.result, SignalResult::Closed);
        assert_eq!(
            JsonValue::Object(expired.record.unwrap().memos.unwrap()),
            json!({ "pi.signal.scenario.approval/decision": { "expired": true } })
        );
    }

    #[test]
    fn reads_and_migrates_values() {
        let token = approval();
        let mut memos = Memos::new();
        memos.insert(
            "pi.signal.scenario.approval/a".to_owned(),
            json!({ "version": 2, "value": { "approved": true } }),
        );
        memos.insert(
            "pi.signal.scenario.approval/b".to_owned(),
            json!({ "version": 1, "value": "yes" }),
        );
        memos.insert(
            "pi.signal.scenario.approval/c".to_owned(),
            json!({ "version": 3, "value": 1 }),
        );
        memos.insert(
            "pi.signal.scenario.approval/d".to_owned(),
            json!({ "expired": true }),
        );
        assert_eq!(
            read_signal(Some(&memos), &token, "a").unwrap(),
            Some(SignalState::Value {
                value: json!({ "approved": true })
            })
        );
        assert_eq!(
            read_signal(Some(&memos), &token, "b").unwrap(),
            Some(SignalState::Value {
                value: json!({ "approved": true })
            })
        );
        assert_eq!(
            read_signal(Some(&memos), &token, "c")
                .unwrap_err()
                .to_string(),
            "Signal scenario.approval value has version 3, newer than 2"
        );
        assert_eq!(
            read_signal(Some(&memos), &token, "d").unwrap(),
            Some(SignalState::Expired)
        );
        assert_eq!(read_signal(Some(&memos), &token, "e").unwrap(), None);
    }

    #[test]
    fn sleeps_wake_on_values_or_deadlines() {
        let mut memos = Memos::new();
        memos.insert(
            "pi.signal.scenario.approval/decision".to_owned(),
            json!({ "version": 1, "value": { "approved": true } }),
        );
        let task = sleeping_task(Some(10.0), Some(memos));
        assert!(sleep_due(&task.state, task.memos.as_ref(), 0.0));
        let woke = sleep_wake(&task.state, task.memos.as_ref(), 0.0).unwrap();
        assert_eq!(
            woke.wake,
            WakeReason::Signal {
                signal: "scenario.approval".to_owned(),
                key: "decision".to_owned()
            }
        );
        assert_eq!(
            JsonValue::Object(woke.memos.clone()),
            json!({ "pi.signal.scenario.approval/decision":
                    { "version": 1, "value": { "approved": true }, "consumed": true } })
        );
        assert_eq!(
            check_sleep(&task.state, Some(&woke.memos), TaskId(12))
                .unwrap_err()
                .to_string(),
            "Task 12 cannot sleep on signal scenario.approval key decision: it already woke a wait"
        );

        let waiting = sleeping_task(Some(10.0), None);
        assert!(!sleep_due(&waiting.state, None, 9.0));
        assert_eq!(sleep_wake(&waiting.state, None, 9.0), None);
        let expired = sleep_wake(&waiting.state, None, 10.0).unwrap();
        assert_eq!(expired.wake, WakeReason::Expired);
        assert_eq!(
            JsonValue::Object(expired.memos.clone()),
            json!({ "pi.signal.scenario.approval/decision": { "expired": true } })
        );
        assert_eq!(
            check_sleep(&waiting.state, Some(&expired.memos), TaskId(12))
                .unwrap_err()
                .to_string(),
            "Task 12 cannot sleep on signal scenario.approval key decision: it expired"
        );

        let timer: TaskState = TaskState::Sleeping {
            checkpoint: json!({}),
            until: Some(1.0),
            signals: None,
        };
        assert_eq!(
            sleep_wake(&timer, None, 1.0),
            Some(SleepWake {
                wake: WakeReason::Time,
                memos: Memos::new()
            })
        );
        let nothing: TaskState = TaskState::Sleeping {
            checkpoint: json!({}),
            until: None,
            signals: Some(vec![]),
        };
        assert_eq!(
            check_sleep(&nothing, None, TaskId(3))
                .unwrap_err()
                .to_string(),
            "Task 3 cannot sleep without until or signals"
        );
    }

    #[test]
    fn submission_settled_checks_settled_records() {
        let token = &*SUBMISSION_SETTLED;
        assert_eq!(token.name, "pi.submission-settled");
        let task: TaskRecord = pi_js::from_value(json!({
            "id": 3, "conversationId": 1, "kind": "k", "version": 1, "input": {},
            "background": false, "abortRequested": false,
            "state": { "status": "running", "checkpoint": {} }
        }))
        .unwrap();
        let done: SubmissionRecord = pi_js::from_value(json!({
            "conversationId": 1, "type": "input", "status": "done", "entry": 7, "id": 8, "answer": 20
        }))
        .unwrap();
        assert!(is_settled(&done));
        assert_eq!(
            deliver_signal(Some(&task), token, "k", &done, 0.0)
                .unwrap()
                .result,
            SignalResult::Delivered
        );
        let mut placed = done.clone();
        placed.status = SubmissionStatus::Placed;
        placed.answer = None;
        assert!(!is_settled(&placed));
        assert_eq!(
            deliver_signal(Some(&task), token, "k", &placed, 0.0)
                .unwrap()
                .result,
            SignalResult::Invalid
        );
        let _ = ConversationId(1);
    }
}
