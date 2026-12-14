use std::fmt;
use std::marker::PhantomData;
use std::sync::Arc;

use async_trait::async_trait;
use futures::future::BoxFuture;
use indexmap::IndexMap;
use pi_durable_rs_ai::models::Models;
use pi_durable_rs_ai::types::Message;
use pi_durable_rs_chord::context::Context;
use pi_durable_rs_chord::delta::{Draft, Json, Op};
use pi_durable_rs_chord::json::JsonValue;
use pi_durable_rs_chord::watch::{WatchCall, WatchEnd, WatchHandle};
use pi_durable_rs_js::{AbortReason, AbortSignal};
use pi_durable_rs_telemetry::TelemetryCarrier;
use serde::{Deserialize, Deserializer, Serialize};

use crate::env::ExecutionEnv;
use crate::harness::types::{
    Agent, ContextView, ConversationHandle, RegistrySnapshot, Settings, SettledTask,
};
use crate::signals::{SignalKey, SignalResult, SignalState, SignalToken};

/// JSON object used as the root of every durable document: a [`Json::Object`].
pub type JsonObject = Json;

/// Deserializes a present field, `null` included, as `Some`: the field is `undefined` only when it is absent.
pub(crate) fn present<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    T::deserialize(deserializer).map(Some)
}

/// The order of a stored record's keys, as the object that was stored had them.
///
/// JavaScript objects keep their keys in insertion order, and the TypeScript pi-durable builds records with spreads, so
/// one record type is stored with its keys in more than one order. A typed `Tx.appendEntry()` puts `kind` after the
/// draft's fields and an untyped one keeps the draft's order. A submission created with its `entry` has it before `id`,
/// and one placed later has it after `id`. A record read from storage keeps the order it was read with, and the code
/// that makes a record sets its order.
///
/// A record writes the keys its order lists first, in that order, then its other keys in the record type's default
/// order, as JavaScript appends keys an object did not have. Without an order a record writes the default order.
/// Equality ignores the order, as `toEqual` does.
#[derive(Debug, Clone, Default)]
pub struct KeyOrder(Option<Arc<[String]>>);

impl KeyOrder {
    /// The order `keys` give.
    pub fn new<'a>(keys: impl IntoIterator<Item = &'a str>) -> Self {
        Self(Some(keys.into_iter().map(str::to_owned).collect()))
    }

    /// The keys in order; empty without an order.
    pub fn keys(&self) -> impl Iterator<Item = &str> {
        self.0
            .iter()
            .flat_map(|keys| keys.iter().map(String::as_str))
    }

    /// Whether an order was set or read.
    pub(crate) fn is_set(&self) -> bool {
        self.0.is_some()
    }

    /// `object` with its keys in this order, then the keys this order does not list in `default` order, then any
    /// others as they are.
    fn arrange(
        &self,
        mut object: serde_json::Map<String, JsonValue>,
        default: &[&str],
    ) -> serde_json::Map<String, JsonValue> {
        let mut arranged = serde_json::Map::with_capacity(object.len());
        for key in self.keys().chain(default.iter().copied()) {
            if let Some(value) = object.remove(key) {
                arranged.insert(key.to_owned(), value);
            }
        }
        arranged.extend(object);
        arranged
    }
}

impl PartialEq for KeyOrder {
    /// Always equal: key order is not part of a record's value.
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}

impl Eq for KeyOrder {}

/// Writes the JSON object a record's derived serializer made with its keys in `order`, else in `default` order.
pub(crate) fn serialize_in_order<S: serde::Serializer>(
    fields: Result<JsonValue, serde_json::Error>,
    order: &KeyOrder,
    default: &[&str],
    serializer: S,
) -> Result<S::Ok, S::Error> {
    match fields.map_err(serde::ser::Error::custom)? {
        JsonValue::Object(object) => order.arrange(object, default).serialize(serializer),
        other => other.serialize(serializer),
    }
}

/// Reads a JSON object with a record's derived deserializer, and the order of its keys.
pub(crate) fn deserialize_in_order<'de, D, T>(
    deserializer: D,
    fields: impl FnOnce(JsonValue) -> Result<T, serde_json::Error>,
) -> Result<(T, KeyOrder), D::Error>
where
    D: Deserializer<'de>,
{
    let object = serde_json::Map::<String, JsonValue>::deserialize(deserializer)?;
    let order = KeyOrder::new(object.keys().map(String::as_str));
    let record = fields(JsonValue::Object(object)).map_err(serde::de::Error::custom)?;
    Ok((record, order))
}

/// Implements `Serialize` and `Deserialize` for a record whose derived impls are generated with
/// `#[serde(remote = "Self")]` and whose `key_order` field holds its [`KeyOrder`].
macro_rules! keep_key_order {
    ($record:ident $(<$($param:ident),*>)?, $default:expr) => {
        impl$(<$($param: serde::Serialize),*>)? serde::Serialize for $record$(<$($param),*>)? {
            fn serialize<Ser: serde::Serializer>(&self, serializer: Ser) -> Result<Ser::Ok, Ser::Error> {
                let fields = $record::serialize(self, serde_json::value::Serializer);
                $crate::types::serialize_in_order(fields, &self.key_order, $default, serializer)
            }
        }

        impl<'de $($(, $param: serde::de::DeserializeOwned)*)?> serde::Deserialize<'de> for $record$(<$($param),*>)? {
            fn deserialize<De: serde::Deserializer<'de>>(deserializer: De) -> Result<Self, De::Error> {
                let (mut record, order) = $crate::types::deserialize_in_order(deserializer, $record::deserialize)?;
                record.key_order = order;
                Ok(record)
            }
        }
    };
}
pub(crate) use keep_key_order;

/// Erased nominal number identifying one durable record kind.
pub trait Id: Copy + Eq + Ord + std::hash::Hash + fmt::Debug + Send + Sync + 'static {
    /// The record kind the brand names, such as `conversation`.
    const KIND: &'static str;
    /// Apply the brand to a number.
    fn from_number(value: u64) -> Self;
    /// The number under the brand.
    fn get(self) -> u64;
}

macro_rules! define_id {
    ($(#[$meta:meta])* $name:ident, $kind:literal) => {
        $(#[$meta])*
        #[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
        #[serde(transparent)]
        pub struct $name(pub u64);

        impl Id for $name {
            const KIND: &'static str = $kind;

            fn from_number(value: u64) -> Self {
                Self(value)
            }

            fn get(self) -> u64 {
                self.0
            }
        }

        impl fmt::Debug for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                fmt::Debug::fmt(&self.0, f)
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                fmt::Display::fmt(&self.0, f)
            }
        }
    };
}

define_id!(ConversationId, "conversation");
define_id!(EntryId, "entry");
define_id!(TaskId, "task");
define_id!(SubmissionId, "submission");
define_id!(DocumentId, "document");

/// Strictly increasing sequence assigned to one atomic storage commit; gaps are permitted.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Seq(pub u64);

impl fmt::Debug for Seq {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&self.0, f)
    }
}

impl fmt::Display for Seq {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

/// The root conversation always uses this reserved ID.
pub const ROOT_CONVERSATION_ID: ConversationId = ConversationId(1);

/// How a conversation document keeps history: only its current state, or history addressable for as-of reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum DocumentHistory {
    Latest,
    Rewindable,
}

/// How a fork initializes a conversation document: at its cutoff (`asOf`, rewindable only), from current source
/// state, or from the definition's initial value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum DocumentFork {
    AsOf,
    Current,
    Initial,
}

/// Ownership and lifetime of a document; only conversation documents declare history and fork behavior.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DocumentSemantics {
    Session,
    Conversation {
        history: DocumentHistory,
        fork: DocumentFork,
    },
    Task,
}

impl DocumentSemantics {
    /// The `scope` field: `session`, `conversation` or `task`.
    pub fn scope(&self) -> &'static str {
        match self {
            Self::Session => "session",
            Self::Conversation { .. } => "conversation",
            Self::Task => "task",
        }
    }

    /// The `history` field; `None` outside conversation documents.
    pub fn history(&self) -> Option<DocumentHistory> {
        match self {
            Self::Conversation { history, .. } => Some(*history),
            _ => None,
        }
    }

    /// The `fork` field; `None` outside conversation documents.
    pub fn fork(&self) -> Option<DocumentFork> {
        match self {
            Self::Conversation { fork, .. } => Some(*fork),
            _ => None,
        }
    }
}

/// Stored replay state supplied to a document's checkpoint predicate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CheckpointInfo {
    /// Deltas already stored after the newest base, excluding the change being evaluated.
    pub deltas_since_base: usize,
}

/// `initial()` of a singleton document.
pub type DocInitial = Arc<dyn Fn() -> Result<JsonObject, AbortReason> + Send + Sync>;
/// `initial(seed)` of a document family.
pub type DocFamilyInitial =
    Arc<dyn Fn(&JsonValue) -> Result<JsonObject, AbortReason> + Send + Sync>;
/// `migrate(value, fromVersion)`.
pub type DocMigrate = Arc<dyn Fn(JsonObject, u32) -> Result<JsonObject, AbortReason> + Send + Sync>;
/// `checkpointWhen(value, ops, info)`: return true to store the change as a complete base instead of a delta. An
/// `Err` fails the commit with it.
pub type CheckpointWhen =
    Arc<dyn Fn(&JsonObject, &[Op], CheckpointInfo) -> Result<bool, AbortReason> + Send + Sync>;

/// Definition fields shared by singleton documents and document families.
#[derive(Clone)]
pub struct CommonDocDefinition {
    /// Stable persisted kind; part of the public protocol.
    pub kind: String,
    /// Positive integer version of the stored value shape.
    pub version: u32,
    pub migrate: Option<DocMigrate>,
    /// Required policy: return true to store this ordinary change as a complete base instead of a delta.
    pub checkpoint_when: CheckpointWhen,
}

/// Singleton document definition. `T` names the value's shape for readers; values are [`JsonObject`].
pub struct DocDefinition<T = JsonObject> {
    pub common: CommonDocDefinition,
    pub semantics: DocumentSemantics,
    pub initial: DocInitial,
    pub _value: PhantomData<fn() -> T>,
}

/// Keyed document family definition; `initial(seed)` runs only when a member is absent.
pub struct DocFamilyDefinition<T = JsonObject, I = JsonValue> {
    pub common: CommonDocDefinition,
    pub semantics: DocumentSemantics,
    pub initial: DocFamilyInitial,
    pub _value: PhantomData<fn(I) -> T>,
}

/// Typed singleton document token passed explicitly to typed access.
pub struct DocToken<T = JsonObject> {
    pub definition: Arc<crate::documents::AnyDocDefinition>,
    pub _value: PhantomData<fn() -> T>,
}

impl<T> Clone for DocToken<T> {
    fn clone(&self) -> Self {
        Self {
            definition: self.definition.clone(),
            _value: PhantomData,
        }
    }
}

impl<T> DocToken<T> {
    /// The erased token the Session works with.
    pub fn erased(&self) -> crate::documents::AnyDocToken {
        crate::documents::AnyDocToken {
            definition: self.definition.clone(),
        }
    }
}

/// Typed document family token passed explicitly to typed access.
pub struct DocFamilyToken<T = JsonObject, I = JsonValue> {
    pub definition: Arc<crate::documents::AnyDocDefinition>,
    pub _value: PhantomData<fn(I) -> T>,
}

impl<T, I> Clone for DocFamilyToken<T, I> {
    fn clone(&self) -> Self {
        Self {
            definition: self.definition.clone(),
            _value: PhantomData,
        }
    }
}

impl<T, I> DocFamilyToken<T, I> {
    /// The erased token the Session works with.
    pub fn erased(&self) -> crate::documents::AnyDocToken {
        crate::documents::AnyDocToken {
            definition: self.definition.clone(),
        }
    }
}

pub type SessionDocToken<T> = DocToken<T>;
pub type ConversationDocToken<T> = DocToken<T>;
pub type RewindableConversationDocToken<T> = DocToken<T>;
pub type TaskDocToken<T> = DocToken<T>;

pub type SessionDocFamilyToken<T, I> = DocFamilyToken<T, I>;
pub type ConversationDocFamilyToken<T, I> = DocFamilyToken<T, I>;
pub type RewindableConversationDocFamilyToken<T, I> = DocFamilyToken<T, I>;
pub type TaskDocFamilyToken<T, I> = DocFamilyToken<T, I>;

/// The arguments of an overloaded document call between the token and the rest: the owner's ID (a conversation's or
/// a task's, by the token's scope) and a family member's key.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DocArgs {
    pub owner: Option<u64>,
    pub key: Option<String>,
}

impl DocArgs {
    /// A Session singleton: no owner, no key.
    pub fn session() -> Self {
        Self::default()
    }

    /// A singleton owned by a conversation or a task.
    pub fn owned(owner: impl Id) -> Self {
        Self {
            owner: Some(owner.get()),
            key: None,
        }
    }

    /// A member of a family in the Session scope.
    pub fn key(key: impl Into<String>) -> Self {
        Self {
            owner: None,
            key: Some(key.into()),
        }
    }

    /// A member of a family owned by a conversation or a task.
    pub fn owned_key(owner: impl Id, key: impl Into<String>) -> Self {
        Self {
            owner: Some(owner.get()),
            key: Some(key.into()),
        }
    }
}

/// The task a report is about.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReportTask {
    pub id: TaskId,
    /// The task's registered name.
    pub kind: String,
    pub conversation_id: ConversationId,
}

/// A host callback, by its `HarnessOptions` name; `env` is the environment builder, `models` a provider call, and
/// `telemetry` a telemetry adapter call made while a commit is published, which must not fail it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum HostCallback {
    Now,
    Settings,
    Registry,
    Env,
    Models,
    SetTimer,
    OnWake,
    Telemetry,
}

/// Why a task ended `faulted` (`ReportInfo::TaskFaulted`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskFaultedReason {
    Threw,
    RestartLimit,
}

/// Why crashes ended a task (`ReportInfo::TaskInterrupted`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskInterruptedReason {
    RestartLimit,
    Interrupted,
}

/// Why a running task keeps its old definition (`ReportInfo::TaskOutdated`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskOutdatedReason {
    MissingTask,
    TaskTooOld,
    MigrationFailed,
}

/// What a report to `HarnessOptions.onReport` is about, by `kind` (`Report` adds the error). `extension`, where
/// present, names the extension whose code failed, when known; for a task's own code, the one that installed the
/// definition the task ran.
/// - `storage_failed`: the error failed the Session, which closes: a Storage error, often a platform reset.
/// - `task_faulted`: the task ended `faulted`: its phase threw (`reason: "threw"`), or its abort handler was cut off
///   `settings.restartLimit` times (`reason: "restart_limit"`), as was a phase of a task of an extension's kind.
/// - `task_interrupted`: crashes ended the task: it ended itself after being cut off `settings.restartLimit` times in
///   a row (`reason: "restart_limit"`; a tool call, a compaction, a generation), or a generation's run ended because
///   the host kept stopping while the model answered (`reason: "interrupted"`). `restarts` is the task's count when it
///   ended.
/// - `migration_failed`: the task's stored state could not be migrated; it is blocked until the registry changes.
/// - `task_outdated`: a running task keeps running under its old definition, which was uninstalled (`missing_task`)
///   or replaced by one that cannot take over its state: older than the task (`task_too_old`), or newer without a
///   `migrate` (`migration_failed`).
/// - `task_error`: the task's own `runtime.report()`, or a failure in running it.
/// - `extension_error`: a hook, a section, a wrapper, a tool's invalid structured output, or a tool's `subject` that
///   failed or gave a subject the nested call could not keep; with the task that ran it, or, outside a task, the
///   conversation whose agent was resolved.
/// - `host_error`: a host callback threw; with the task that called it, if one did.
/// - `listener_error`: a commit, close, watch, view, or document listener threw.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ReportInfo {
    StorageFailed,
    TaskFaulted {
        task: ReportTask,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        extension: Option<String>,
        reason: TaskFaultedReason,
    },
    TaskInterrupted {
        task: ReportTask,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        extension: Option<String>,
        reason: TaskInterruptedReason,
        restarts: u32,
    },
    MigrationFailed {
        task: ReportTask,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        extension: Option<String>,
    },
    TaskOutdated {
        task: ReportTask,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        extension: Option<String>,
        reason: TaskOutdatedReason,
    },
    TaskError {
        task: ReportTask,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        extension: Option<String>,
    },
    ExtensionError {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        extension: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        task: Option<ReportTask>,
        #[serde(
            default,
            rename = "conversationId",
            skip_serializing_if = "Option::is_none"
        )]
        conversation_id: Option<ConversationId>,
    },
    HostError {
        callback: HostCallback,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        task: Option<ReportTask>,
    },
    ListenerError,
}

impl ReportInfo {
    /// The `kind` tag.
    pub fn kind(&self) -> &'static str {
        match self {
            Self::StorageFailed => "storage_failed",
            Self::TaskFaulted { .. } => "task_faulted",
            Self::TaskInterrupted { .. } => "task_interrupted",
            Self::MigrationFailed { .. } => "migration_failed",
            Self::TaskOutdated { .. } => "task_outdated",
            Self::TaskError { .. } => "task_error",
            Self::ExtensionError { .. } => "extension_error",
            Self::HostError { .. } => "host_error",
            Self::ListenerError => "listener_error",
        }
    }
}

/// One report to `HarnessOptions.onReport`: what it is about (`ReportInfo`, by `kind`) and the `error` reported.
#[derive(Debug, Clone)]
pub struct Report {
    pub info: ReportInfo,
    pub error: AbortReason,
}

/// Whose code a task's `runtime.report()` is about when not the task's own: an extension's, or a host callback.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum ReportFrom {
    Extension {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        extension: Option<String>,
    },
    Host {
        callback: HostCallback,
    },
}

/// The callback a host timer calls once.
pub type TimerCallback = Box<dyn FnOnce() + Send>;
/// Disarms a timer; calling it after the timer fired does nothing.
pub type Disarm = Box<dyn FnOnce() + Send>;

/// The options of one `SetTimer` call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SetTimerOptions {
    pub background: bool,
}

/// A host timer, given as `HarnessOptions.setTimer`: call `callback` once, about `delayMs` from now, and return
/// a function that disarms it. `background` timers only free memory, and a host may decline one by returning
/// `None`, for example where a pending timer keeps the process from hibernating; the Harness then frees that memory
/// at later commits. Other timers pace or resume work: one the host throws on (`Err`) or declines is armed with the
/// native timer. A timer should not fire early; callers check their clock again when it fires.
pub type SetTimer = Arc<
    dyn Fn(TimerCallback, f64, SetTimerOptions) -> Result<Option<Disarm>, AbortReason>
        + Send
        + Sync,
>;

/// Live task record reserved by one invocation: its `state` is `running`.
pub type RunningTask<I, S, R> = TaskRecord<I, S, R>;

/// Next state a task commits for itself: a replacement checkpoint, a wait on tasks, a sleep, or its outcome. A
/// returned `terminal` state is stored as `completing` while ordinary owned work below the task is live.
/// A task never writes its own `wake`: a commit of the same checkpoint keeps it, any other state drops it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "camelCase")]
pub enum NextTaskState<S = JsonValue, R = JsonValue> {
    Running {
        checkpoint: S,
    },
    Waiting {
        checkpoint: S,
        on: Vec<TaskId>,
        policy: JoinPolicy,
    },
    Sleeping {
        checkpoint: S,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        until: Option<f64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        signals: Option<Vec<SignalKey>>,
        /// The order of the stored state's keys, `status` included, as the task's own state object has them.
        #[serde(skip)]
        key_order: KeyOrder,
    },
    Terminal {
        outcome: TaskOutcome<R>,
    },
}

impl<S, R> NextTaskState<S, R> {
    /// A sleep until `until` or one of `signals`, stored with its keys in the declared order: `status`, `checkpoint`,
    /// `until`, `signals`.
    pub fn sleeping(
        checkpoint: S,
        until: Option<f64>,
        signals: Option<Vec<SignalKey>>,
    ) -> NextTaskState<S, R> {
        NextTaskState::Sleeping {
            checkpoint,
            until,
            signals,
            key_order: KeyOrder::default(),
        }
    }

    /// This state with its stored keys in `order`, `status` included, as the task's own state object has them. Only a
    /// sleep keeps an order: any other state is returned as it is.
    pub fn with_key_order(mut self, order: KeyOrder) -> NextTaskState<S, R> {
        if let NextTaskState::Sleeping { key_order, .. } = &mut self {
            *key_order = order;
        }
        self
    }
}

/// Runs one checkpoint phase. It must commit a changed checkpoint or a terminal outcome through `runtime.commit()`;
/// returning without durable progress faults the task.
pub type PhaseHandler<I, S, R, H> = Arc<
    dyn Fn(
            RunningTask<I, S, R>,
            Arc<dyn TaskRuntime<I, S, R, H>>,
            Context,
        ) -> BoxFuture<'static, Result<(), AbortReason>>
        + Send
        + Sync,
>;

/// One call of a hook handler set: the future of what the handler did.
pub type HookInvoke<'a, H> =
    Box<dyn FnMut(&H) -> BoxFuture<'static, Result<(), AbortReason>> + Send + 'a>;

/// One call of a hook handler set of any type: `None` skips a set of another type, else the future of what the
/// handler did.
pub type ErasedHookInvoke<'a> = Box<
    dyn FnMut(
            &(dyn std::any::Any + Send + Sync),
        ) -> Option<BoxFuture<'static, Result<(), AbortReason>>>
        + Send
        + 'a,
>;

/// Dispatches one hook of a task to every matching registered handler, in registry order of the phase snapshot.
pub trait HookRunner<H>: Send + Sync {
    /// `each` over handler sets of any type: what [`HookRunner::each`] and [`cast_hooks`] call.
    fn each_erased<'a>(
        &'a self,
        name: &'a str,
        invoke: ErasedHookInvoke<'a>,
        task: Option<&'a str>,
    ) -> BoxFuture<'a, Result<(), AbortReason>>;

    /// Call `invoke` with each handler set that has a handler named `name`. An ordinary error from `invoke` is
    /// reported and the next handler runs; once the invocation is signalled, the error propagates. Composition happens
    /// inside `invoke`. `task` names another task whose hooks run instead, such as the generation's for a request a
    /// compaction sends.
    fn each<'a>(
        &'a self,
        name: &'a str,
        mut invoke: HookInvoke<'a, H>,
        task: Option<&'a str>,
    ) -> BoxFuture<'a, Result<(), AbortReason>>
    where
        H: Send + Sync + 'static,
    {
        // A handler set of another type has no handler of these hooks; `invoke` skips a set without `name`.
        self.each_erased(
            name,
            Box::new(move |handlers| handlers.downcast_ref::<H>().map(&mut invoke)),
            task,
        )
    }
}

/// The same runner, dispatching to handler sets of type `G`, such as a compaction's runner calling the generation's
/// hooks with `task`.
pub fn cast_hooks<H, G>(hooks: Arc<dyn HookRunner<H>>) -> Arc<dyn HookRunner<G>>
where
    H: 'static,
    G: 'static,
{
    struct Cast<H, G> {
        hooks: Arc<dyn HookRunner<H>>,
        _types: PhantomData<fn() -> G>,
    }
    impl<H, G> HookRunner<G> for Cast<H, G> {
        fn each_erased<'a>(
            &'a self,
            name: &'a str,
            invoke: ErasedHookInvoke<'a>,
            task: Option<&'a str>,
        ) -> BoxFuture<'a, Result<(), AbortReason>> {
            self.hooks.each_erased(name, invoke, task)
        }
    }
    Arc::new(Cast {
        hooks,
        _types: PhantomData,
    })
}

/// The change callback of `TaskRuntime::commit`: what the task commits with the transaction, and its next state.
pub type TaskCommitChange<'a, I, S, R> = Box<
    dyn for<'t> FnOnce(
            &'t dyn Tx,
            RunningTask<I, S, R>,
        ) -> BoxFuture<'t, Result<Option<NextTaskState<S, R>>, AbortReason>>
        + Send
        + 'a,
>;

/// Operations of one task invocation. Every operation rejects after the invocation ends; watches acquired through it
/// stop at invocation end.
pub trait TaskRuntime<I, S, R, H>: DocumentObserver + DocumentReader + Send + Sync {
    fn task_id(&self) -> TaskId;
    fn conversation_id(&self) -> ConversationId;
    /// Aborted when the run is signalled by `abortTask()`, the Harness closes, or the invocation ends. Work still
    /// using it after the invocation ended, such as a detached wait, is cancelled; it could not write anything anyway.
    fn signal(&self) -> AbortSignal;
    /// Registry snapshot of the current phase; refreshed at every phase boundary.
    fn registry(&self) -> Arc<dyn RegistrySnapshot>;
    /// The task's conversation's agent, resolved at most once per phase, at first use, and fixed for the phase.
    fn agent(&self, context: &Context) -> BoxFuture<'static, Result<Agent, AbortReason>>;
    /// `HarnessOptions.settings`, resolved at each access.
    fn settings(&self) -> Settings;
    /// `HarnessOptions.models`, resolved at each access.
    fn models(&self) -> Arc<dyn Models>;
    /// Calls `HarnessOptions.env` for the task's conversation; rejects with its error.
    fn env(
        &self,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<Arc<dyn ExecutionEnv>>, AbortReason>>;
    /// Handlers of this task's name from the extensions its conversation selects, in extension order.
    fn hooks(&self) -> Arc<dyn HookRunner<H>>;

    /// Commit on the Session line after rereading the task. Rejects when the task is terminal, the invocation ended,
    /// the Harness is closing, or, in a run invocation, the task carries an abort mark. A returned state replaces the
    /// task's state in the same commit; returning nothing leaves it unchanged. `tx.createTask()` defaults to the task's
    /// conversation. Inside the callback read only through `tx`: `snapshot()`, `watchDoc()`, `getTask()`, and the
    /// other Session and runtime reads may queue on the line the callback holds, and then never resolve.
    /// `options.persistence` may defer storing a commit that changes only documents (`CommitPersistence`); one that
    /// returns a state is immediate.
    /// The commit takes its place on the line at the call, not at the first poll, as `Session::commit` does.
    fn commit(
        &self,
        change: TaskCommitChange<'static, I, S, R>,
        context: &Context,
        options: Option<CommitOptions>,
    ) -> BoxFuture<'static, Result<(), AbortReason>>;
    /// Read a durable memo of this task.
    fn memo(
        &self,
        name: &str,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<JsonValue>, AbortReason>>;
    /// Store `candidate` unless a memo already exists; return the durable winner.
    fn memo_or(
        &self,
        name: &str,
        candidate: JsonValue,
        context: &Context,
    ) -> BoxFuture<'static, Result<JsonValue, AbortReason>>;
    /// A signal key's committed state, the value migrated to the token's version; `None` while nothing came. Fails
    /// when the stored value cannot be migrated or the migrated value does not match the schema.
    fn read_signal(
        &self,
        token: &SignalToken,
        key: &str,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<SignalState>, AbortReason>>;
    /// Committed task record.
    fn get_task(
        &self,
        id: TaskId,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<TaskRecord>, AbortReason>>;
    /// Resolve with the task's terminal receipt; rejects when the invocation ends.
    fn wait_for_task(
        &self,
        id: TaskId,
        context: &Context,
    ) -> BoxFuture<'static, Result<SettledTask, AbortReason>>;
    /// Abort a task this task owns, as `Harness.abortTask()` does, and resolve once it is terminal. Rejects for a task
    /// another owns; resolves at once for a terminal one.
    fn abort_owned(
        &self,
        id: TaskId,
        context: &Context,
    ) -> BoxFuture<'static, Result<(), AbortReason>>;
    /// Live tasks this task owns directly, in ID order: also those an earlier invocation created, before a restart.
    /// Tasks in conversations it owns are not included. Copies of the committed records.
    fn owned_tasks(
        &self,
        context: &Context,
    ) -> BoxFuture<'static, Result<Vec<TaskRecord>, AbortReason>>;
    /// Outcomes of terminal tasks, in order; rejects when one is missing or not terminal. Used after a wait.
    fn outcomes(
        &self,
        ids: &[TaskId],
        context: &Context,
    ) -> BoxFuture<'static, Result<Vec<TaskOutcome>, AbortReason>>;
    /// Invocation-bound handle of an existing conversation, for example one this task owns; `None` when absent. Its
    /// operations and the submissions it returns reject after the invocation ends; admitted work stays durable.
    fn conversation(
        &self,
        id: ConversationId,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<Arc<dyn ConversationHandle>>, AbortReason>>;
    /// Committed entry visible from the task's conversation.
    fn entry(
        &self,
        id: EntryId,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<EntryRecord>, AbortReason>>;
    /// Committed raw history of the task's conversation, fork-aware, as `Conversation.entries()`: every entry, also
    /// those a compaction summary or reset left behind. Entries never change, so a range bounded by entry IDs reads the
    /// same before and after a compaction, and in a rerun after a crash. `query.conversation_id` is ignored.
    fn entries(
        &self,
        query: EntryQuery,
        limit: usize,
        cursor: Option<Cursor>,
        context: &Context,
    ) -> BoxFuture<'static, Result<Page<EntryRecord, Cursor>, AbortReason>>;
    /// Committed raw active transcript and model context, optionally cut off at the visible entry `at`.
    fn context(
        &self,
        conversation_id: ConversationId,
        context: &Context,
        at: Option<EntryId>,
    ) -> BoxFuture<'static, Result<ContextView, AbortReason>>;
    /// The Harness clock. Fails once the invocation ended.
    fn now(&self) -> Result<f64, AbortReason>;
    /// Call `callback` once after about `delay_ms` on the Harness's timer (`HarnessOptions.setTimer`), for pacing
    /// work inside a phase, such as throttled progress commits. Not durable: the invocation's end disarms it, and after
    /// its end nothing is armed. Returns a function that disarms it. Wait for time between phases with
    /// `sleep_until()`.
    fn set_timer(&self, callback: TimerCallback, delay_ms: f64) -> Disarm;
    /// Forward a non-fatal failure to `HarnessOptions.onReport`, with this task in its info: a `task_error` about the
    /// task's own code, or, with `from`, an `extension_error` about extension code it called, such as a section, or a
    /// `host_error` about a host callback, such as the environment builder. Fails once the invocation ended.
    fn report(&self, error: AbortReason, from: Option<ReportFrom>) -> Result<(), AbortReason>;
    /// Commit a sleep: the task holds no invocation until the Harness clock reaches `until`, then resumes at
    /// `checkpoint`. Resolves once the sleep is stored, not when the time comes; the phase returns right after.
    /// Returning `Sleeping { until, checkpoint }` from `commit()` is the same sleep, for one that must commit together
    /// with other writes.
    fn sleep_until(
        &self,
        until: f64,
        checkpoint: S,
        context: &Context,
    ) -> BoxFuture<'static, Result<(), AbortReason>>;
}

/// `initial(input)` of a task definition.
pub type TaskInitial<I, S> = Arc<dyn Fn(&I) -> Result<S, AbortReason> + Send + Sync>;

/// What a task definition's `migrate` returns.
#[derive(Debug, Clone, PartialEq)]
pub struct TaskMigration<I, S> {
    pub input: I,
    pub checkpoint: S,
}

/// `migrate(input, checkpoint, fromVersion)` of a task definition.
pub type TaskMigrate<I, S> = Arc<
    dyn Fn(JsonValue, JsonValue, u32) -> Result<TaskMigration<I, S>, AbortReason> + Send + Sync,
>;

/// Executable durable state machine definition, registered in the registry by `name`.
pub struct TaskDefinition<I, S, R, H> {
    /// Registered task kind persisted in `TaskRecord.kind`.
    pub name: String,
    /// Definition version persisted with live input and checkpoints.
    pub version: u32,
    /// First durable checkpoint for a newly created task.
    pub initial: TaskInitial<I, S>,
    /// Exhaustive phase map, by the checkpoint's `phase`.
    pub phases: IndexMap<String, PhaseHandler<I, S, R, H>>,
    /// Runs in a fresh invocation after an abort mark and must commit a terminal outcome.
    pub abort: PhaseHandler<I, S, R, H>,
    /// Convert a record stored by any older supported version; runs at reservation.
    pub migrate: Option<TaskMigrate<I, S>>,
    pub hooks: Option<H>,
}

impl<I, S, R, H: Clone> Clone for TaskDefinition<I, S, R, H> {
    fn clone(&self) -> Self {
        Self {
            name: self.name.clone(),
            version: self.version,
            initial: self.initial.clone(),
            phases: self.phases.clone(),
            abort: self.abort.clone(),
            migrate: self.migrate.clone(),
            hooks: self.hooks.clone(),
        }
    }
}

/// Typed executable task definition.
pub struct Task<I, S, R, H> {
    pub definition: Arc<TaskDefinition<I, S, R, H>>,
}

impl<I, S, R, H> Clone for Task<I, S, R, H> {
    fn clone(&self) -> Self {
        Self {
            definition: self.definition.clone(),
        }
    }
}

/// What `Tx::create_task` needs of a task: its kind, version and first checkpoint, on JSON. Rust's erased form of
/// `createTask<I, S, R, H>(task, input, options)`.
pub trait CreatableTask: Send + Sync {
    fn name(&self) -> &str;
    fn version(&self) -> u32;
    /// The task's input as stored, and its first checkpoint from `initial(input)`.
    fn initial_json(&self, input: &JsonValue) -> Result<JsonValue, AbortReason>;
}

impl<I, S, R, H> CreatableTask for Task<I, S, R, H>
where
    I: serde::de::DeserializeOwned + Send + Sync,
    S: Serialize + Send + Sync,
    R: Send + Sync,
    H: Send + Sync,
{
    fn name(&self) -> &str {
        &self.definition.name
    }

    fn version(&self) -> u32 {
        self.definition.version
    }

    fn initial_json(&self, input: &JsonValue) -> Result<JsonValue, AbortReason> {
        let input: I = pi_durable_rs_js::from_value(input.clone()).map_err(AbortReason::error)?;
        let checkpoint = (self.definition.initial)(&input)?;
        serde_json::to_value(checkpoint).map_err(AbortReason::error)
    }
}

/// Who owns a task: its conversation (a top-level task) or another task of the same conversation (a child task).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum TaskOwnership {
    Conversation,
    Task {
        #[serde(rename = "taskId")]
        task_id: TaskId,
    },
}

/// How a waiting task treats the tasks it waits on: `allSettled` resumes once every task in `on` is
/// terminal, `failFast` too but aborts the others once one fails, `any` once at least one is terminal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum JoinPolicy {
    FailFast,
    AllSettled,
    Any,
}

/// Why parked work runs again, as the reservation that woke it recorded: `time` (the sleep's `until`, no signals
/// listed), `expired` (`until` came before any listed signal), `signal` (the key whose value woke it; read the value
/// with `readSignal()`), `tasks` (the terminal tasks of the wait's `on` at the reservation). Kept until the task
/// commits another checkpoint, parks, or ends.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "reason", rename_all = "camelCase")]
pub enum WakeReason {
    Time,
    Expired,
    Signal { signal: String, key: String },
    Tasks { ended: Vec<TaskId> },
}

/// `TaskOptions.trace`: a carrier, or `"root"` to start at the adapter root without a stored carrier.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TaskTrace {
    Carrier(TelemetryCarrier),
    Root,
}

/// Creation options for a durable task.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskOptions {
    /// Omitted: inherit the creator's carrier. `Root`: start at the adapter root without a stored carrier.
    pub trace: Option<TaskTrace>,
    /// Immutable creation-time links, attached to the spans of this task's first invocation.
    pub links: Option<Vec<TelemetryCarrier>>,
    /// Required: a task always names its owner.
    pub ownership: TaskOwnership,
    /// Default: the owner task's conversation, or the transaction's bound conversation; required for
    /// conversation-owned tasks created by Session commits that are not bound to a conversation.
    pub conversation_id: Option<ConversationId>,
    /// Conversation-owned tasks only: excluded from ordinary idle waits, conversation aborts, and cascades.
    pub background: Option<bool>,
    /// Its creator awaits it only in memory and does not resume after a restart, so it is pointless once the Harness
    /// that created it is gone. When scheduling starts in a later Harness, the task, if still live, is abort-marked
    /// with reason `restart`, and the mark cascades to its ordinary owned work, before any of it runs again.
    pub abandon_on_restart: Option<bool>,
}

impl TaskOptions {
    /// Options with only the required `ownership`.
    pub fn new(ownership: TaskOwnership) -> Self {
        Self {
            trace: None,
            links: None,
            ownership,
            conversation_id: None,
            background: None,
            abandon_on_restart: None,
        }
    }
}

/// Ownership selected explicitly whenever a conversation is created.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum ConversationOwnership {
    Ownerless,
    Task {
        #[serde(rename = "taskId")]
        task_id: TaskId,
    },
}

/// Fork source and inclusive parent entry through which history is inherited.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConversationParent {
    pub conversation_id: ConversationId,
    pub at: EntryId,
}

/// Creator edge used for attribution, subtree abort, and subtree idle waits.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConversationOwner {
    pub conversation_id: ConversationId,
    pub task_id: TaskId,
}

/// Immutable identity, history ancestry, and task ownership of a transcript scope.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConversationRecord {
    pub id: ConversationId,
    /// Fork source and inclusive parent entry through which history is inherited.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent: Option<ConversationParent>,
    /// Creator edge used for attribution, subtree abort, and subtree idle waits.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<ConversationOwner>,
}

/// What a context edit does to its target: omit its model messages, or replace them.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "camelCase")]
pub enum ContextEditAction {
    Omit,
    Replace {
        /// Messages contributed instead of the target entry's model messages.
        messages: Vec<Message>,
    },
}

/// An immutable override of one visible entry's contribution to model context.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ContextEdit {
    /// Entry whose model messages are omitted or replaced.
    pub target: EntryId,
    #[serde(flatten)]
    pub action: ContextEditAction,
}

/// Immutable transcript event with separate model-facing and application-facing payloads.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(remote = "Self", rename_all = "camelCase")]
pub struct EntryRecord {
    pub id: EntryId,
    pub conversation_id: ConversationId,
    /// Application-defined entry discriminator.
    pub kind: String,
    /// Messages contributed to model context; absent for display or bookkeeping entries.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<Vec<Message>>,
    /// JSON payload consumed by views, extensions, or bookkeeping logic.
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub data: Option<JsonValue>,
    /// First entry in the active context selected by this entry.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head: Option<EntryId>,
    /// Context-only overrides of earlier visible entries.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub edits: Option<Vec<ContextEdit>>,
    /// Task that appended this entry, when it was produced by durable work.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub by_task_id: Option<TaskId>,
    /// The order of the stored keys: the draft's, then `id`, `conversationId`, `head` and `byTaskId`.
    #[serde(skip)]
    pub key_order: KeyOrder,
}

/// An append writes the draft's fields, then `id`, `conversationId`, `head` and `byTaskId`. A typed append's draft is
/// `{ ...draft, kind }`, so `kind` follows the content fields.
const ENTRY_KEY_ORDER: &[&str] = &[
    "model",
    "data",
    "edits",
    "kind",
    "id",
    "conversationId",
    "head",
    "byTaskId",
];

keep_key_order!(EntryRecord, ENTRY_KEY_ORDER);

/// `EntryDraft.head`: an earlier entry, or `"self"` to start active context at the newly assigned entry ID.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DraftHead {
    Entry(EntryId),
    SelfEntry,
}

impl Serialize for DraftHead {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Entry(id) => id.serialize(serializer),
            Self::SelfEntry => serializer.serialize_str("self"),
        }
    }
}

impl<'de> Deserialize<'de> for DraftHead {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Raw {
            Id(EntryId),
            Text(String),
        }
        match Raw::deserialize(deserializer)? {
            Raw::Id(id) => Ok(Self::Entry(id)),
            Raw::Text(text) if text == "self" => Ok(Self::SelfEntry),
            Raw::Text(text) => Err(serde::de::Error::custom(format!(
                "expected an entry ID or \"self\", got {text:?}"
            ))),
        }
    }
}

/// Entry content supplied before the Session assigns identity and task attribution.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(remote = "Self", rename_all = "camelCase")]
pub struct EntryDraft {
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<Vec<Message>>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub data: Option<JsonValue>,
    /// `"self"` starts active context at the newly assigned entry ID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head: Option<DraftHead>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub edits: Option<Vec<ContextEdit>>,
    /// The order of the draft's keys, which the entry record keeps.
    #[serde(skip)]
    pub key_order: KeyOrder,
}

/// An untyped draft's keys in the order its type declares them.
const ENTRY_DRAFT_KEY_ORDER: &[&str] = &["kind", "model", "data", "head", "edits"];

keep_key_order!(EntryDraft, ENTRY_DRAFT_KEY_ORDER);

impl EntryDraft {
    /// A draft of `kind` with nothing else.
    pub fn new(kind: impl Into<String>) -> Self {
        Self {
            kind: kind.into(),
            model: None,
            data: None,
            head: None,
            edits: None,
            key_order: KeyOrder::default(),
        }
    }

    /// The record an append makes of the draft: its fields in its order, then `id`,
    /// `conversationId`, `head` (`"self"` is `id`) and `byTaskId`.
    pub fn into_record(
        self,
        id: EntryId,
        conversation_id: ConversationId,
        by_task_id: Option<TaskId>,
    ) -> EntryRecord {
        let content = self
            .key_order
            .keys()
            .chain(ENTRY_DRAFT_KEY_ORDER.iter().copied());
        let tail = ["id", "conversationId", "head", "byTaskId"];
        let key_order = KeyOrder::new(content.filter(|key| *key != "head").chain(tail));
        EntryRecord {
            id,
            conversation_id,
            kind: self.kind,
            model: self.model,
            data: self.data,
            head: self.head.map(|head| match head {
                DraftHead::Entry(head) => head,
                DraftHead::SelfEntry => id,
            }),
            edits: self.edits,
            by_task_id,
            key_order,
        }
    }
}

/// A kind that carries no data.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum NoData {}

/// Entry whose `data` has type `D`; `NoData` means the kind carries no data.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TypedEntry<D> {
    pub id: EntryId,
    pub conversation_id: ConversationId,
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<Vec<Message>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<D>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head: Option<EntryId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub edits: Option<Vec<ContextEdit>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub by_task_id: Option<TaskId>,
}

/// Entry content of a typed kind; the token supplies `kind`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TypedEntryDraft<D> {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<Vec<Message>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<D>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head: Option<DraftHead>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub edits: Option<Vec<ContextEdit>>,
}

impl<D: Serialize> TypedEntryDraft<D> {
    /// The untyped draft a typed `Tx.appendEntry()` appends, `{ ...draft, kind }`:
    /// `kind` comes after the draft's fields.
    pub fn with_kind(self, kind: &str) -> Result<EntryDraft, serde_json::Error> {
        Ok(EntryDraft {
            kind: kind.to_owned(),
            model: self.model,
            data: self.data.map(serde_json::to_value).transpose()?,
            head: self.head,
            edits: self.edits,
            key_order: KeyOrder::new(["model", "data", "head", "edits", "kind"]),
        })
    }
}

/// Typed entry kind with a narrowing guard.
pub struct Entry<D = NoData> {
    pub kind: String,
    pub _data: PhantomData<fn() -> D>,
}

impl<D> Clone for Entry<D> {
    fn clone(&self) -> Self {
        Self {
            kind: self.kind.clone(),
            _data: PhantomData,
        }
    }
}

impl<D> fmt::Debug for Entry<D> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Entry").field("kind", &self.kind).finish()
    }
}

impl<D> Entry<D> {
    /// Whether `entry` is of this kind.
    pub fn is(&self, entry: Option<&EntryRecord>) -> bool {
        entry.is_some_and(|entry| entry.kind == self.kind)
    }
}

/// Where a settling submission delivers `SubmissionSettled`: a task, and the key it sleeps on.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubmissionNotify {
    pub task_id: TaskId,
    pub key: String,
}

/// What a submission is: an admitted user input, a passive entry write, or a continue (a run started without a user
/// message; it places no entry and is never queued).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SubmissionType {
    Input,
    Write,
    Continue,
}

/// Where a submission is in its lifecycle.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SubmissionStatus {
    /// Admitted but not yet represented in the transcript (inputs and writes).
    Queued,
    /// Added to the transcript and owned by an active run (inputs), or owned by an active run (continues).
    Placed,
    /// Answered (inputs and continues), or appended (writes).
    Done,
    /// Terminal without an answer.
    Unanswered,
}

impl SubmissionStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Placed => "placed",
            Self::Done => "done",
            Self::Unanswered => "unanswered",
        }
    }
}

/// Durable lifecycle of one admitted user input, passive entry write, or continue.
///
/// A union by `type` and `status`, flat as stored. Which fields a combination holds:
/// - input: `queued` none; `placed` `entry`; `done` `entry` and `answer`; `unanswered` `reason`, maybe `entry` and
///   `detail`.
/// - write: `queued` none; `done` `entry`; `unanswered` `reason`, maybe `detail`.
/// - continue: `placed` none; `done` `answer`; `unanswered` `reason`, maybe `detail`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(remote = "Self", rename_all = "camelCase")]
pub struct SubmissionRecord {
    /// Adapter-owned context of the admission span; absent without propagation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace: Option<TelemetryCarrier>,
    pub id: SubmissionId,
    pub conversation_id: ConversationId,
    /// Host-provided deduplication key, scoped to the conversation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    /// The task to deliver `SubmissionSettled` to under `key` when the submission settles.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notify: Option<SubmissionNotify>,
    #[serde(rename = "type")]
    pub type_: SubmissionType,
    pub status: SubmissionStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entry: Option<EntryId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub answer: Option<EntryId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub detail: Option<JsonValue>,
    /// The order of the stored keys: the create's, then `id`, then the fields placement and settlement add.
    #[serde(skip)]
    pub key_order: KeyOrder,
}

/// A created submission is `{ ...create, id }`, and admissions' creates start with `conversationId`, `requestId`,
/// `trace` and `notify`. Placement adds `entry` after `id`, and settlement `answer`, or `reason` and `detail`.
const SUBMISSION_KEY_ORDER: &[&str] = &[
    "conversationId",
    "requestId",
    "trace",
    "notify",
    "type",
    "status",
    "entry",
    "id",
    "answer",
    "reason",
    "detail",
];

keep_key_order!(SubmissionRecord, SUBMISSION_KEY_ORDER);

/// Terminal status staged for a submission; identity, type, and entry come from its current record.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "camelCase")]
pub enum SubmissionSettlement {
    Done {
        answer: EntryId,
    },
    Unanswered {
        reason: String,
        #[serde(
            default,
            deserialize_with = "present",
            skip_serializing_if = "Option::is_none"
        )]
        detail: Option<JsonValue>,
    },
}

/// Submission fields supplied before the Session assigns an ID.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubmissionCreate {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace: Option<TelemetryCarrier>,
    pub conversation_id: ConversationId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notify: Option<SubmissionNotify>,
    #[serde(rename = "type")]
    pub type_: SubmissionType,
    pub status: SubmissionStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entry: Option<EntryId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub answer: Option<EntryId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub detail: Option<JsonValue>,
}

impl SubmissionCreate {
    /// The record with `id`, `{ ...create, id }`: `id` follows the create's fields.
    pub fn with_id(self, id: SubmissionId) -> SubmissionRecord {
        // The keys of an admission's creates, `{ ...fields, type, status, entry }`, that this one has.
        let present = [
            ("conversationId", true),
            ("requestId", self.request_id.is_some()),
            ("trace", self.trace.is_some()),
            ("notify", self.notify.is_some()),
            ("type", true),
            ("status", true),
            ("entry", self.entry.is_some()),
            ("answer", self.answer.is_some()),
            ("reason", self.reason.is_some()),
            ("detail", self.detail.is_some()),
        ];
        let created = present
            .into_iter()
            .filter_map(|(key, present)| present.then_some(key));
        let key_order = KeyOrder::new(created.chain(["id"]));
        SubmissionRecord {
            trace: self.trace,
            id,
            conversation_id: self.conversation_id,
            request_id: self.request_id,
            notify: self.notify,
            type_: self.type_,
            status: self.status,
            entry: self.entry,
            answer: self.answer,
            reason: self.reason,
            detail: self.detail,
            key_order,
        }
    }
}

/// JSON-safe error snapshot persisted instead of a runtime `Error` object.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TaskOutcomeError {
    pub message: String,
    /// Optional structured diagnostic data for inspection or recovery.
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub detail: Option<JsonValue>,
}

/// Durable reason and optional result recorded when a task becomes terminal.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "camelCase")]
pub enum TaskOutcome<R = JsonValue> {
    Completed {
        result: R,
    },
    /// Expected task or domain failure explicitly committed by its implementation.
    Failed {
        error: TaskOutcomeError,
        #[serde(
            default = "none",
            deserialize_with = "present",
            skip_serializing_if = "Option::is_none"
        )]
        result: Option<R>,
    },
    /// Explicit cancellation handled by the task's abort protocol.
    Aborted {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
        #[serde(
            default = "none",
            deserialize_with = "present",
            skip_serializing_if = "Option::is_none"
        )]
        result: Option<R>,
    },
    /// Task that cannot resume because its definition or migration is unavailable.
    Orphaned {
        reason: String,
    },
    /// Runtime-detected contract failure, such as an uncaught throw or no durable progress.
    Faulted {
        error: TaskOutcomeError,
    },
}

fn none<T>() -> Option<T> {
    None
}

impl<R> TaskOutcome<R> {
    /// The `status` tag.
    pub fn status(&self) -> &'static str {
        match self {
            Self::Completed { .. } => "completed",
            Self::Failed { .. } => "failed",
            Self::Aborted { .. } => "aborted",
            Self::Orphaned { .. } => "orphaned",
            Self::Faulted { .. } => "faulted",
        }
    }
}

/// A task state's `status`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum TaskStatus {
    Pending,
    Running,
    Waiting,
    Sleeping,
    Completing,
    Terminal,
}

impl TaskStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Running => "running",
            Self::Waiting => "waiting",
            Self::Sleeping => "sleeping",
            Self::Completing => "completing",
            Self::Terminal => "terminal",
        }
    }
}

/// Complete durable execution state of a task.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(remote = "Self", tag = "status", rename_all = "camelCase")]
pub enum TaskState<S = JsonValue, R = JsonValue> {
    /// Eligible for scheduling.
    Pending {
        /// Complete durable state from which execution resumes.
        checkpoint: S,
        /// Why the task woke from its last wait or sleep, kept while it runs at the checkpoint it woke at.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        wake: Option<WakeReason>,
    },
    /// Reserved by one in-memory task invocation.
    Running {
        /// Complete durable state from which execution resumes.
        checkpoint: S,
        /// Why the task woke from its last wait or sleep, kept while it runs at the checkpoint it woke at.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        wake: Option<WakeReason>,
    },
    /// Parked without an invocation until every task in `on` is terminal; then resumes at `checkpoint`.
    Waiting {
        checkpoint: S,
        on: Vec<TaskId>,
        policy: JoinPolicy,
    },
    /// Parked without an invocation until the Harness clock reaches `until`, in milliseconds on the
    /// `HarnessOptions.now` clock, or one of `signals` holds a value no wake used, whichever comes first; then resumes
    /// at `checkpoint`. Needs `until` or a non-empty `signals`. An abort mark does not wait for it.
    Sleeping {
        checkpoint: S,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        until: Option<f64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        signals: Option<Vec<SignalKey>>,
        /// The order of the stored keys, `status` included: the committing task's, or the order it was read with.
        #[serde(skip)]
        key_order: KeyOrder,
    },
    /// Outcome decided; becomes terminal once no ordinary owned work below is live. Runs no more code.
    Completing { outcome: TaskOutcome<R> },
    /// Permanently settled durable result receipt.
    Terminal { outcome: TaskOutcome<R> },
}

/// The declared order of a sleeping state's keys.
const SLEEPING_KEY_ORDER: &[&str] = &["status", "checkpoint", "until", "signals"];

/// A sleeping state with a key order writes its keys in it; every other state writes the declared order.
impl<S: Serialize, R: Serialize> Serialize for TaskState<S, R> {
    fn serialize<Ser: serde::Serializer>(&self, serializer: Ser) -> Result<Ser::Ok, Ser::Error> {
        match self {
            Self::Sleeping { key_order, .. } if key_order.is_set() => serialize_in_order(
                TaskState::serialize(self, serde_json::value::Serializer),
                key_order,
                SLEEPING_KEY_ORDER,
                serializer,
            ),
            _ => TaskState::serialize(self, serializer),
        }
    }
}

/// A sleeping state keeps the order its keys were read in.
impl<'de, S: Deserialize<'de>, R: Deserialize<'de>> Deserialize<'de> for TaskState<S, R> {
    fn deserialize<De: Deserializer<'de>>(deserializer: De) -> Result<Self, De::Error> {
        let object = serde_json::Map::<String, JsonValue>::deserialize(deserializer)?;
        let order = sleeping_key_order(&object);
        let state =
            TaskState::deserialize(JsonValue::Object(object)).map_err(serde::de::Error::custom)?;
        Ok(state.read_in_order(order))
    }
}

/// The order of a stored state's keys when it is a sleep, the only state that keeps one.
fn sleeping_key_order(state: &serde_json::Map<String, JsonValue>) -> Option<KeyOrder> {
    let sleeping = state.get("status").and_then(JsonValue::as_str) == Some("sleeping");
    sleeping.then(|| KeyOrder::new(state.keys().map(String::as_str)))
}

impl<S, R> TaskState<S, R> {
    /// This state, a sleep with the key `order` it was read with.
    fn read_in_order(mut self, order: Option<KeyOrder>) -> TaskState<S, R> {
        if let (TaskState::Sleeping { key_order, .. }, Some(order)) = (&mut self, order) {
            *key_order = order;
        }
        self
    }
}

impl<S, R> TaskState<S, R> {
    /// The `status` tag.
    pub fn status(&self) -> TaskStatus {
        match self {
            Self::Pending { .. } => TaskStatus::Pending,
            Self::Running { .. } => TaskStatus::Running,
            Self::Waiting { .. } => TaskStatus::Waiting,
            Self::Sleeping { .. } => TaskStatus::Sleeping,
            Self::Completing { .. } => TaskStatus::Completing,
            Self::Terminal { .. } => TaskStatus::Terminal,
        }
    }

    /// The checkpoint of a live state.
    pub fn checkpoint(&self) -> Option<&S> {
        match self {
            Self::Pending { checkpoint, .. }
            | Self::Running { checkpoint, .. }
            | Self::Waiting { checkpoint, .. }
            | Self::Sleeping { checkpoint, .. } => Some(checkpoint),
            Self::Completing { .. } | Self::Terminal { .. } => None,
        }
    }

    /// The outcome of a `completing` or `terminal` state.
    pub fn outcome(&self) -> Option<&TaskOutcome<R>> {
        match self {
            Self::Completing { outcome } | Self::Terminal { outcome } => Some(outcome),
            _ => None,
        }
    }
}

/// `TaskRecord.abortReason`: the mark was set for a task abandoned after a restart, or below one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum AbortReasonKind {
    Restart,
}

/// Complete replacement record for one durable task state machine.
///
/// `memos` is one field; a `completing` or `terminal` record holds none.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(remote = "Self", rename_all = "camelCase")]
pub struct TaskRecord<I = JsonValue, S = JsonValue, R = JsonValue> {
    /// Adapter-owned context that created this task; phase invocations extract it as their parent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace: Option<TelemetryCarrier>,
    /// Immutable creation-time links for the task's first invocation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub links: Option<Vec<TelemetryCarrier>>,
    pub id: TaskId,
    pub conversation_id: ConversationId,
    /// Registered task definition name.
    pub kind: String,
    /// Definition version used to migrate live input and checkpoints.
    pub version: u32,
    /// Original task input retained while the task is live or terminal.
    pub input: I,
    /// Owning task of a child task; absent for a task its conversation owns. Immutable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<TaskId>,
    /// Whether this conversation-owned task is excluded from ordinary idle waits, conversation aborts, and cascades.
    pub background: bool,
    /// Durable abort mark checked before run-mode progress is committed.
    pub abort_requested: bool,
    /// Why the mark was set when not by an abort request: `restart` for a task abandoned after a restart
    /// (`TaskOptions.abandonOnRestart`) or below one. Such a task waits for its definition instead of becoming
    /// `orphaned`. A later abort request clears it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub abort_reason: Option<AbortReasonKind>,
    /// Set from `TaskOptions.abandonOnRestart`, always `true` when present. Immutable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub abandon_on_restart: Option<bool>,
    // The record's `Deserialize` reads the state's key order from the object it already holds, so this is the
    // derived deserializer that `#[serde(remote = "Self")]` generates, which doesn't buffer the state again.
    #[serde(
        deserialize_with = "TaskState::deserialize",
        bound(deserialize = "S: Deserialize<'de>, R: Deserialize<'de>")
    )]
    pub state: TaskState<S, R>,
    /// Wall-clock milliseconds of the first change to `running`, stamped by the Session. Kept through waits and
    /// recovery, so the span to `endedAt` includes them. Absent before the task first runs, and on records written by
    /// earlier versions.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<f64>,
    /// Wall-clock milliseconds of the change to `terminal`, stamped by the Session; absent while live.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended_at: Option<f64>,
    /// How many times in a row a crash, eviction, or reset cut the task off while it ran, without the task changing
    /// its state since; open counts them, and a close does not. At `HarnessSettings.restartLimit` the task ends (the
    /// built-in tasks end themselves, visibly; the scheduler faults any other kind), and a generation reads it to
    /// charge an interrupted model request as a failed attempt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restarts: Option<u32>,
    /// Small first-writer-wins values retained while the task can run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memos: Option<Memos>,
    /// The order of the stored keys, as creation and later replacements left them.
    #[serde(skip)]
    pub key_order: KeyOrder,
}

/// `Tx.createTask` writes `id`, `conversationId`, `kind`, `version`, `input`, `trace`, `links`, `owner`,
/// `background`, `abortRequested`, `abandonOnRestart` and `state`. Replacements add `startedAt` and `endedAt`,
/// `restarts` and `memos`, and `abortReason` last (`with_abort_mark`).
const TASK_KEY_ORDER: &[&str] = &[
    "id",
    "conversationId",
    "kind",
    "version",
    "input",
    "trace",
    "links",
    "owner",
    "background",
    "abortRequested",
    "abandonOnRestart",
    "state",
    "startedAt",
    "endedAt",
    "restarts",
    "memos",
    "abortReason",
];

impl<I: Serialize, S: Serialize, R: Serialize> Serialize for TaskRecord<I, S, R> {
    fn serialize<Ser: serde::Serializer>(&self, serializer: Ser) -> Result<Ser::Ok, Ser::Error> {
        let fields = TaskRecord::serialize(self, serde_json::value::Serializer);
        serialize_in_order(fields, &self.key_order, TASK_KEY_ORDER, serializer)
    }
}

/// A record keeps the order its keys were read in, and a sleeping state the order of its own.
impl<'de, I, S, R> Deserialize<'de> for TaskRecord<I, S, R>
where
    I: serde::de::DeserializeOwned,
    S: serde::de::DeserializeOwned,
    R: serde::de::DeserializeOwned,
{
    fn deserialize<De: Deserializer<'de>>(deserializer: De) -> Result<Self, De::Error> {
        let object = serde_json::Map::<String, JsonValue>::deserialize(deserializer)?;
        let order = KeyOrder::new(object.keys().map(String::as_str));
        let state_order = object
            .get("state")
            .and_then(JsonValue::as_object)
            .and_then(sleeping_key_order);
        let mut record =
            TaskRecord::deserialize(JsonValue::Object(object)).map_err(serde::de::Error::custom)?;
        record.key_order = order;
        record.state = record.state.read_in_order(state_order);
        Ok(record)
    }
}

/// A task's memos: name to JSON value.
pub type Memos = serde_json::Map<String, JsonValue>;

/// A document's scope: the Session, a conversation, or a task.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum DocumentScope {
    Session,
    Conversation {
        #[serde(rename = "conversationId")]
        conversation_id: ConversationId,
    },
    Task {
        #[serde(rename = "taskId")]
        task_id: TaskId,
    },
}

impl DocumentScope {
    /// The `kind` tag.
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Session => "session",
            Self::Conversation { .. } => "conversation",
            Self::Task { .. } => "task",
        }
    }
}

/// Persisted lifecycle record for one create-to-retire document incarnation.
///
/// A union by scope, flat as stored: `history` and `fork` are present exactly for conversation documents.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DocumentRecord {
    /// Unique incarnation ID; never reused when the same logical document is recreated.
    pub id: DocumentId,
    /// Stable document definition kind.
    pub kind: String,
    /// Family member key; absent for singleton documents.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    pub scope: DocumentScope,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history: Option<DocumentHistory>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fork: Option<DocumentFork>,
    /// Commit that created the incarnation, stamped by storage.
    pub created_at: Seq,
    /// Commit that retired the incarnation; absent while it is current.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retired_at: Option<Seq>,
}

/// Fields supplied when storage creates and stamps a new `DocumentRecord`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DocumentCreate {
    pub id: DocumentId,
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    pub scope: DocumentScope,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history: Option<DocumentHistory>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fork: Option<DocumentFork>,
}

impl DocumentCreate {
    /// The record storage stamps with the creating commit.
    pub fn stamp(self, created_at: Seq) -> DocumentRecord {
        DocumentRecord {
            id: self.id,
            kind: self.kind,
            key: self.key,
            scope: self.scope,
            history: self.history,
            fork: self.fork,
            created_at,
            retired_at: None,
        }
    }
}

/// One ordered scan result and its optional continuation state.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Page<T, C = Cursor> {
    pub items: Vec<T>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next: Option<C>,
}

/// Backend-owned JSON continuation state that callers only round-trip to the same scan. It carries the scan's order: a
/// scan given a cursor continues in that order, and rejects a different `order` in its query.
pub type Cursor = serde_json::Map<String, JsonValue>;

/// ID order of a scan: `ascending` is oldest first, `descending` newest first.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ScanOrder {
    Ascending,
    Descending,
}

/// Optional filters for an ordered conversation scan.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConversationQuery {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_conversation_id: Option<ConversationId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_task_id: Option<TaskId>,
    /// Default `ascending`; with a cursor, the cursor's order.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub order: Option<ScanOrder>,
}

/// Inclusive ID bounds for a scan of one conversation's fork-aware history.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EntryQuery {
    pub conversation_id: ConversationId,
    /// Oldest entry ID that may be returned.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_entry_id: Option<EntryId>,
    /// Newest entry ID that may be returned.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_entry_id: Option<EntryId>,
    /// Default `descending`; with a cursor, the cursor's order.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub order: Option<ScanOrder>,
}

impl EntryQuery {
    /// Every entry of the conversation, in the default order.
    pub fn new(conversation_id: ConversationId) -> Self {
        Self {
            conversation_id,
            min_entry_id: None,
            max_entry_id: None,
            order: None,
        }
    }
}

/// Optional filters for an ordered scan of durable task records.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskQuery {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub conversation_id: Option<ConversationId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<TaskStatus>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub abort_requested: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub background: Option<bool>,
    /// Default `ascending`; with a cursor, the cursor's order.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub order: Option<ScanOrder>,
}

/// Optional filters for an ordered scan of submission records.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubmissionQuery {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub conversation_id: Option<ConversationId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<SubmissionStatus>,
    /// Default `ascending`; with a cursor, the cursor's order.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub order: Option<ScanOrder>,
}

/// Current state or one historical commit sequence used for document membership and content reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DocumentPoint {
    Seq(Seq),
    Current,
}

impl Serialize for DocumentPoint {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Seq(seq) => seq.serialize(serializer),
            Self::Current => serializer.serialize_str("current"),
        }
    }
}

impl<'de> Deserialize<'de> for DocumentPoint {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Raw {
            Seq(Seq),
            Text(String),
        }
        match Raw::deserialize(deserializer)? {
            Raw::Seq(seq) => Ok(Self::Seq(seq)),
            Raw::Text(text) if text == "current" => Ok(Self::Current),
            Raw::Text(text) => Err(serde::de::Error::custom(format!(
                "expected a seq or \"current\", got {text:?}"
            ))),
        }
    }
}

/// Exact logical identity of a singleton or one keyed family member.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct DocumentAddress {
    pub kind: String,
    pub scope: DocumentScope,
    /// Absent selects the singleton; present selects one family member.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
}

/// Ordered scan of document incarnations alive in one exact scope at one point.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DocumentQuery {
    pub scope: DocumentScope,
    pub at: DocumentPoint,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
}

/// Complete checkpoint or Chord operation batch selected by the owning Session.
///
/// Written as the Session writes it, `{ version, kind, value }` and
/// `{ version, kind, ops }`, with `version` before the tag.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum DocumentContent {
    Base { version: u32, value: JsonObject },
    Delta { version: u32, ops: Vec<Op> },
}

impl Serialize for DocumentContent {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let mut map = serializer.serialize_map(Some(3))?;
        match self {
            Self::Base { version, value } => {
                map.serialize_entry("version", version)?;
                map.serialize_entry("kind", "base")?;
                map.serialize_entry("value", value)?;
            }
            Self::Delta { version, ops } => {
                map.serialize_entry("version", version)?;
                map.serialize_entry("kind", "delta")?;
                map.serialize_entry("ops", ops)?;
            }
        }
        map.end()
    }
}

impl DocumentContent {
    /// The definition version of the content.
    pub fn version(&self) -> u32 {
        match self {
            Self::Base { version, .. } | Self::Delta { version, .. } => *version,
        }
    }
}

/// Exact persisted source selected for a definition-free document copy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct DocumentCopySource {
    pub id: DocumentId,
    pub at: DocumentPoint,
}

/// Detached materialized value and stored definition version at a selected point.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StoredDocument {
    pub record: DocumentRecord,
    pub version: u32,
    pub value: JsonObject,
    /// Deltas replayed after the selected base to materialize `value`.
    pub deltas_since_base: usize,
}

/// One record or document mutation in an atomic storage commit.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum StorageWrite {
    #[serde(rename = "conversation")]
    Conversation { value: ConversationRecord },
    #[serde(rename = "entry")]
    Entry { value: EntryRecord },
    #[serde(rename = "task")]
    Task { value: Box<TaskRecord> },
    #[serde(rename = "submission")]
    Submission { value: SubmissionRecord },
    /// `content` is always a base.
    #[serde(rename = "document.create")]
    DocumentCreate {
        record: DocumentCreate,
        content: DocumentContent,
    },
    #[serde(rename = "document.copy")]
    DocumentCopy {
        record: DocumentCreate,
        source: DocumentCopySource,
    },
    #[serde(rename = "document.change")]
    DocumentChange {
        id: DocumentId,
        content: DocumentContent,
    },
    #[serde(rename = "document.retire")]
    DocumentRetire { id: DocumentId },
}

/// Committed change of one document incarnation: `type: "document"` with `kind: "change"` (a creation or an update)
/// or `kind: "retire"` (this commit retired the incarnation), or a `document.copy`.
#[derive(Debug, Clone, PartialEq)]
pub enum DocumentCommitChange {
    /// `{ type: "document", kind: "change" }`.
    Change {
        record: DocumentRecord,
        /// Conversation owning the document; task documents derive it from their task record. `None` only for
        /// Session documents.
        conversation_id: Option<ConversationId>,
        /// Definition version of `value`.
        version: u32,
        /// Exact adopted immutable revision.
        value: JsonObject,
        /// Exact adopted operations for an ordinary update; empty for creation.
        ops: Arc<[Op]>,
    },
    /// `{ type: "document", kind: "retire" }`.
    Retire {
        record: DocumentRecord,
        /// Conversation owning the document; task documents derive it from their task record. `None` only for
        /// Session documents.
        conversation_id: Option<ConversationId>,
    },
    /// `{ type: "document.copy" }`: definition-free child initialization; consumers hydrate through watch acquisition.
    Copy {
        record: DocumentRecord,
        conversation_id: ConversationId,
        source: DocumentCopySource,
    },
}

/// Complete table record committed without another publication copy.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum TableCommitChange {
    #[serde(rename = "conversation")]
    Conversation { value: ConversationRecord },
    #[serde(rename = "entry")]
    Entry { value: EntryRecord },
    #[serde(rename = "task")]
    Task { value: Box<TaskRecord> },
    #[serde(rename = "submission")]
    Submission { value: SubmissionRecord },
}

#[derive(Debug, Clone, PartialEq)]
pub enum CommitChange {
    Table(TableCommitChange),
    Document(DocumentCommitChange),
}

/// Every immutable change one Session storage transaction stored, with its `seq`. Change order is unspecified. A
/// commit held in memory (`CommitPersistence`) is published once it is stored: by the next commit that reads or writes
/// its document, alone (`seq` of its own), or with that commit, whose document change then carries the held
/// operations followed by its own.
#[derive(Debug, Clone, PartialEq)]
pub struct CommitPublication {
    pub seq: Seq,
    pub changes: Vec<CommitChange>,
}

/// `Tx.latestHeadMarker()` and `Storage.findLatestHeadMarker()`: an entry whose `head` is set.
pub type HeadMarker = EntryRecord;

/// Transaction surface of one Session commit callback.
/// Table reads and creation results are trusted immutable values and may be shared with internal commit state; the
/// Session may freeze them (its caches and context ranges keep them).
/// Every method does its checks and takes its place in the transaction at the call, and returns a future that
/// borrows nothing: calls started together, as in `Promise.all()`, see the
/// transaction as it was at each call. A failed check is the future's error.
pub trait Tx: Send + Sync {
    fn conversation(
        &self,
        id: ConversationId,
    ) -> BoxFuture<'static, Result<Option<ConversationRecord>, AbortReason>>;
    fn entry(&self, id: EntryId) -> BoxFuture<'static, Result<Option<EntryRecord>, AbortReason>>;
    fn task(&self, id: TaskId) -> BoxFuture<'static, Result<Option<TaskRecord>, AbortReason>>;
    fn scan_conversations(
        &self,
        query: ConversationQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> BoxFuture<'static, Result<Page<ConversationRecord, Cursor>, AbortReason>>;
    fn scan_entries(
        &self,
        query: EntryQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> BoxFuture<'static, Result<Page<EntryRecord, Cursor>, AbortReason>>;
    /// Newest visible entry of the conversation that carries a `head`.
    fn latest_head_marker(
        &self,
        conversation_id: ConversationId,
    ) -> BoxFuture<'static, Result<Option<HeadMarker>, AbortReason>>;
    /// ID of the newest entry visible from the conversation; `None` when it has none.
    fn latest_entry_id(
        &self,
        conversation_id: ConversationId,
    ) -> BoxFuture<'static, Result<Option<EntryId>, AbortReason>>;
    fn scan_tasks(
        &self,
        query: TaskQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> BoxFuture<'static, Result<Page<TaskRecord, Cursor>, AbortReason>>;
    /// Committed submission record, such as one of `pi.live.run.inputs`; a placed input's `entry` is its transcript
    /// entry.
    fn submission(
        &self,
        id: SubmissionId,
    ) -> BoxFuture<'static, Result<Option<SubmissionRecord>, AbortReason>>;
    /// Committed submission with a conversation-scoped request ID.
    fn submission_by_request(
        &self,
        conversation_id: ConversationId,
        request_id: &str,
    ) -> BoxFuture<'static, Result<Option<SubmissionRecord>, AbortReason>>;

    /// Create a conversation with explicitly selected ownership.
    fn create_conversation(
        &self,
        ownership: ConversationOwnership,
    ) -> BoxFuture<'static, Result<ConversationRecord, AbortReason>>;
    /// Create a history fork at one concrete visible entry with explicitly selected ownership.
    fn fork_conversation(
        &self,
        parent_conversation_id: ConversationId,
        at: EntryId,
        ownership: ConversationOwnership,
    ) -> BoxFuture<'static, Result<ConversationRecord, AbortReason>>;
    /// Returned records are Session-owned immutable values and may be shared with commit listeners.
    fn append_entry(
        &self,
        conversation_id: ConversationId,
        value: EntryDraft,
    ) -> BoxFuture<'static, Result<EntryRecord, AbortReason>>;
    fn create_task(
        &self,
        task: &dyn CreatableTask,
        input: JsonValue,
        options: TaskOptions,
    ) -> BoxFuture<'static, Result<TaskId, AbortReason>>;
    /// Create a raw submission record with a fresh ID. No admission rules apply: no busy check, no inbox queueing, no
    /// placement. Use `Conversation.submit()` or a conversation handle unless the caller implements admission itself.
    fn create_submission(
        &self,
        create: SubmissionCreate,
    ) -> BoxFuture<'static, Result<SubmissionRecord, AbortReason>>;
    /// Settle a queued or placed submission; only a placed input or continue can be answered, and a settled
    /// submission stays unchanged. Resolved against this transaction's latest record of the submission, so it works
    /// after table writes. Run tasks settle the inputs they answer.
    fn settle_submission(&self, id: SubmissionId, settlement: SubmissionSettlement);
    /// Place a queued submission at `entry`: an input becomes `placed`, a write `done`. Resolved like
    /// `settle_submission()`. Inbox boundaries place the submissions they select.
    fn place_submission(&self, id: SubmissionId, entry: EntryId);
    /// Deliver `value` to task `task_id` under `key`: stored in the task until a sleep on the key wakes on it, also
    /// when the task does not sleep on it yet. Reads the task, so it fails with `ReadAfterWrite` after the commit's
    /// first table write; the result is provisional until the commit is stored. Checks nothing about the caller.
    /// Deliveries started together, as in `Promise.all()`, are all reads, each deciding against the keys the others
    /// staged.
    fn signal(
        &self,
        task_id: TaskId,
        token: &SignalToken,
        key: &str,
        value: JsonValue,
    ) -> BoxFuture<'static, Result<SignalResult, AbortReason>>;

    /// The document at the token's address, created from `seed` (families) or `initial()` when absent.
    fn doc(
        &self,
        token: &crate::documents::AnyDocToken,
        args: DocArgs,
        seed: Option<JsonValue>,
    ) -> BoxFuture<'static, Result<Draft, AbortReason>>;
    fn retire_doc(
        &self,
        token: &crate::documents::AnyDocToken,
        args: DocArgs,
    ) -> BoxFuture<'static, Result<(), AbortReason>>;

    /// The transaction as `Any`, so the Session can tell its own (`SessionImpl::owns_transaction`).
    fn as_any(&self) -> &dyn std::any::Any;
}

/// Watch of one document address (kind, scope, and key), from the incarnation found at acquisition on. A retirement
/// is a call with `retired` set, the last value the watch was given and no ops (a change made in the retiring commit
/// itself is not shown: that commit publishes the retirement only); the watch goes on, and a document created at the
/// address later arrives as `[["r", value]]`, folded with what is pending. It ends `ended` when its scope's owner
/// ends: a task document's watch once the retirement call of the commit that makes its task terminal returned, every
/// watch at Session close (a pending retirement dropped); `failed` with the error that failed the Session.
pub type DocumentWatch = Arc<dyn WatchHandle<JsonObject>>;

/// A synchronous observer of committed Durable state, for adapters such as a Chord source (`observeDoc()`,
/// `Harness.observeConversation()`, `Harness.observeTaskGraph()`), with the shapes of Chord's watch: `advance` gets a
/// `WatchCall`, `end` a `WatchEnd`. `advance` gets every change, unfolded, as memory adopts it: for a stored commit at
/// its publication once Storage stored it, for a deferred one before it is stored. A view or the graph gets at most one
/// call per commit, a document observer one per change at its address (two for a commit that retires and recreates it);
/// the task graph also advances outside any commit's publication, on the Session line, when a registry change or a
/// failed migration changes a `blocked` reason. Durable's failures are final, so every call is a `value` call; a
/// failure ends the observer. Calls may come before the attaching future resolves; their ops apply from
/// `Observation.value`. `advance` must only record the call, synchronously and quickly, never await, call the Session,
/// or fail. An error is reported as `listener_error`, detaches the observer, and ends it `listener_error` with the
/// error. `end` is called once: `ended` when the observed scope's owner ends (a task document's task, after its
/// retirement change, inside that commit's `adopt`), `failed` with "session closed" when the Session closes (an adapter
/// follows the next Session) or with the error that failed the Session; never after `detach()`. Like
/// `CommitObserver`'s, `advance` may return work it goes on with ([`ObserverWork`]): an `Err` that work resolves to is
/// reported the same way, after the fact, and until then the observer keeps getting calls.
pub trait Observer<T>: Send + Sync {
    fn advance(&self, call: WatchCall<T>, context: &Context) -> ObserverAdvance;
    /// `Err` is its throw, which is reported.
    fn end(&self, end: WatchEnd) -> Result<(), AbortReason>;
}

/// Work an observer's `advance` goes on with after it returned. The Session
/// runs it on its core and does not wait for it; an `Err` it resolves to is the observer's throw, after the fact. It does
/// not keep the Session alive: once the Session is dropped and its core stops, work still pending is dropped.
pub type ObserverWork = BoxFuture<'static, Result<(), AbortReason>>;

/// What an observer's `advance` returns: `Ok(None)` when it is done, `Ok(Some(work))` for work it goes on with,
/// `Err` for its throw.
pub type ObserverAdvance = Result<Option<ObserverWork>, AbortReason>;

/// A synchronous observer of stored commits (`Session.observeCommits()`): `advance` gets each `CommitPublication`,
/// `end` the Session's close (`failed` with "session closed", or with the error that failed the Session). `advance` may
/// return work it goes on with ([`ObserverWork`]); an `Err` that work resolves to is reported with the publication's
/// context, detaches the observer and ends it `listener_error`, and until then it keeps getting commits.
pub trait CommitObserver: Send + Sync {
    fn advance(&self, publication: &CommitPublication, context: &Context) -> ObserverAdvance;
    /// `Err` is its throw, which is reported.
    fn end(&self, end: WatchEnd) -> Result<(), AbortReason>;
}

/// Detaches an observer.
pub type Detach = Arc<dyn Fn() + Send + Sync>;

/// A listener of a Session's close (`subscribeClose`); `Err` is its throw, which is reported.
pub type CloseListener = dyn Fn() -> Result<(), AbortReason> + Send + Sync;

/// An attached `CommitObserver`: how to detach it. Idempotent: no `advance` or `end` follows it.
#[derive(Clone)]
pub struct CommitObservation {
    pub detach: Detach,
}

impl CommitObservation {
    pub fn detach(&self) {
        (self.detach)();
    }
}

/// An attached `Observer`: the value at attachment, which every later `advance` starts from, and how to detach it.
#[derive(Clone)]
pub struct Observation<T> {
    pub value: T,
    /// Idempotent: no `advance` or `end` follows it, not even for the rest of a commit underway.
    pub detach: Detach,
}

impl<T> Observation<T> {
    pub fn detach(&self) {
        (self.detach)();
    }
}

/// Committed document reads: `Session.snapshot` and `Session.snapshotAsOf`. A read takes its place on the Session
/// line at the call, not at the first poll: a read called before a commit sees the state
/// before it, whenever its future is polled.
pub trait DocumentReader: Send + Sync {
    fn snapshot(
        &self,
        token: &crate::documents::AnyDocToken,
        args: DocArgs,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<JsonObject>, AbortReason>>;
    /// A rewindable conversation document as of the visible entry `at`.
    fn snapshot_as_of(
        &self,
        token: &crate::documents::AnyDocToken,
        args: DocArgs,
        at: EntryId,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<JsonObject>, AbortReason>>;
}

/// Non-creating document watch acquisition shared by Session and later invocation APIs. The watch takes its place on
/// the Session line at the call, not at the first poll.
pub trait DocumentObserver: Send + Sync {
    fn watch_doc(
        &self,
        token: &crate::documents::AnyDocToken,
        args: DocArgs,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<DocumentWatch>, AbortReason>>;
}

/// Why a Session ended, by `kind`: `close()`, or a failed Storage call, whose error it carries.
#[derive(Debug, Clone)]
pub enum SessionEnd {
    Closed,
    Failed { error: AbortReason },
}

/// When a commit reaches Storage. `immediate`, the default: before `commit()` resolves. `deferred`: when every write
/// of the commit changes an existing conversation document with `history: "latest"` and `fork: "initial"` (no
/// creation, migration, or retirement), the Session adopts it in memory, shows it to watches and views, and resolves,
/// but stores it later: with the next commit that reads (`tx.doc()`) or writes that document, before the document
/// leaves memory or retires, at `close()`, and at the latest about `withinMs` after the commit (default
/// `settings.progress.persistWithinMs`, 1,000 ms; `Infinity` waits for one of the others). A commit that writes
/// anything else is immediate. A crash loses what is held, so only state whose loss is acceptable, such as streamed
/// progress, should be deferred, and nothing durable may depend on it without reading it in a commit.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum CommitPersistence {
    Immediate,
    Deferred { within_ms: Option<f64> },
}

/// Options of one Session commit.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct CommitOptions {
    pub persistence: Option<CommitPersistence>,
}

/// The change callback of `Session::commit`.
pub type CommitChangeFn<'a, T> =
    Box<dyn for<'t> FnOnce(&'t dyn Tx) -> BoxFuture<'t, Result<T, AbortReason>> + Send + 'a>;

/// Owner of one mutation line, its records, and its tracked documents.
pub trait Session: DocumentObserver + DocumentReader + Send + Sync {
    /// Run one atomic transaction on the Session mutation line. Inside the callback read only through `tx`:
    /// `snapshot()`, `watchDoc()`, `getTask()`, and the other Session and runtime reads may queue on the line the
    /// callback holds, and then never resolve. `options.persistence` may defer storing it (`CommitPersistence`). The
    /// callback may run while an earlier commit is being stored: at its first read or write of what an unpublished
    /// commit wrote, it waits until that commit is stored and published; code before that runs early, so act on what
    /// it computes only once the commit resolves. Resolves once the commit is stored and published, after every
    /// earlier commit's outcome. The commit takes its place on the line at the call, not at the first poll, and runs
    /// whether or not the returned future is polled; dropping it does not withdraw the commit.
    fn commit<T: Send + 'static>(
        &self,
        change: CommitChangeFn<'static, T>,
        context: &Context,
        options: Option<CommitOptions>,
    ) -> BoxFuture<'static, Result<T, AbortReason>>
    where
        Self: Sized;
    /// Seal admission, settle admitted commits, then close storage. Admission is sealed at the call, and the close
    /// runs whether or not the returned future is polled.
    fn close(&self, context: &Context) -> BoxFuture<'static, Result<(), AbortReason>>;
    /// Settles once the Session has closed, Storage included: after `close()`, or after the first failed Storage
    /// call, which closes the Session itself. A failed Session is reopened from Storage; nothing else is left to clean
    /// up.
    fn closed(&self) -> BoxFuture<'static, SessionEnd>;
    /// Attach a synchronous `Observer` to one document address, atomically on the Session line, as `watchDoc()`
    /// acquires a watch: the observation's value includes every commit before it, and `advance` gets every later one,
    /// retirements and later incarnations included. `None` when the address is absent. `context` governs only the
    /// attachment: cancelled while attaching, the future fails and nothing stays attached. The attachment takes its
    /// place on the line at the call, not at the first poll.
    fn observe_doc(
        &self,
        token: &crate::documents::AnyDocToken,
        args: DocArgs,
        observer: Arc<dyn Observer<JsonObject>>,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<Observation<JsonObject>>, AbortReason>>;
    /// Observe stored commits, each with exactly what it stored, except that a document the commit retires is
    /// published as its retirement only; a commit held in memory is published when it is stored (`CommitPublication`).
    /// Commits are published in line order once Storage stored them. `advance` runs synchronously and must not block
    /// or call Session APIs; an error is reported as `listener_error`, detaches the observer, and ends it
    /// `listener_error`. `end` is called once, when the Session closes (`ended`, after its last publication) or fails
    /// (`failed`), never after `detach()`. Attaches synchronously; the observation has no `value`: commits are events,
    /// not a state, and the Session does not know Storage's newest `seq` before its own first commit.
    fn observe_commits(&self, observer: Arc<dyn CommitObserver>) -> CommitObservation;
    /// Observe close synchronously when it begins, also when a failed Storage call closes the Session. The listener
    /// must not block or call Session APIs. Returns the unsubscribe function.
    fn subscribe_close(&self, listener: Box<CloseListener>) -> Detach;
}

/// What `Storage.commit()` stored: the number of durable batches (`stored`: every one), and, when one was refused
/// (`refused`), why.
#[derive(Debug, Clone)]
pub enum CommitResult {
    Stored { stored: usize },
    Refused { stored: usize, refused: AbortReason },
}

/// What `Storage.entry()` found: the entry and the sequence of the commit that persisted it.
#[derive(Debug, Clone, PartialEq)]
pub struct StoredEntry {
    pub entry: EntryRecord,
    pub commit_seq: Seq,
}

/// Atomic persistence boundary for Session records.
///
/// Storage trusts the owning Session to supply semantically valid records, references, ancestry, and transitions.
/// Task kinds, request IDs, document kinds and keys, written or read, are well-formed text without NUL, and request
/// IDs and document keys are not empty (the Session checks them where they come in, `identity_problem`), so backends
/// keep them as plain text. Implementations enforce atomicity, global ID ownership, immutable conversation/entry
/// creation, document record consistency, and detached values; Session serializes commits.
///
/// An error a method returns is final: it fails the Session, which nothing retries, so retry transient failures
/// inside the method. Two errors of a read fail only that read: a `StorageRequestError` for an invalid request (an
/// unknown conversation, a foreign or malformed cursor, history a document does not keep), which must have no durable
/// effect, and a rejection because its caller's context was aborted. Any error from `commit()` or `mint_id()` is
/// fatal.
#[async_trait]
pub trait Storage: Send + Sync {
    /// Persist `batches` in order, each as one ordinary atomic commit with its own seq, checked against the state the
    /// earlier ones left, in as few round trips as the backend can. Every batch has at least one write: a commit
    /// without writes never reaches Storage, so the Session never sends an empty batch. Stops at the first batch
    /// Durable's own checks refuse (global IDs, document actions, copy resolution): the batches before it are durable,
    /// it and the ones after are not. Calls `receive(index, seq)` once per durable batch, in order, synchronously,
    /// after all of them are durable and before the next commit starts. Resolves with the number of durable batches
    /// and the refusal, if any. Fails for an unknown outcome (connection lost, statement or commit failed); `receive`
    /// calls made before the failure still stand. `receive` is a durability receipt, not publication: the Session
    /// publishes later. Once it resolved, later reads through this storage observe the stored batches.
    async fn commit(
        &self,
        batches: &[Vec<StorageWrite>],
        receive: &mut (dyn FnMut(usize, Seq) + Send),
        context: &Context,
    ) -> Result<CommitResult, AbortReason>;

    /// Optional. Run `publish`, the Session's publication of one stored or held commit (its cache write-through,
    /// adoption, and observers), inside this storage's own scope, such as a store's attached host batch, so what the
    /// publication marks lands together. Call `publish` exactly once, now or soon after; the Session publishes the
    /// next commit only once it ran. The default publishes directly, as the Session does without it. `Err` is the
    /// scope's throw: the Session reports it and publishes directly, unless `publish` ran.
    fn publishing(
        &self,
        publish: Box<dyn FnOnce() + Send>,
        _context: &Context,
    ) -> Result<(), AbortReason> {
        publish();
        Ok(())
    }

    /// Return a fresh candidate from the Session-global numeric ID namespace, greater than every ID minted since this
    /// storage was opened and every ID stored, also across reopen: scans order by ID as creation order, and the
    /// Harness relies on it. Brand it with `id_from_number`.
    async fn mint_id(&self) -> Result<u64, AbortReason>;

    /// Look up one conversation by exact ID.
    async fn conversation(
        &self,
        id: ConversationId,
        context: &Context,
    ) -> Result<Option<ConversationRecord>, AbortReason>;

    /// Scan conversations in `query.order` (default ascending) by ID.
    async fn scan_conversations(
        &self,
        query: &ConversationQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        context: &Context,
    ) -> Result<Page<ConversationRecord, Cursor>, AbortReason>;

    /// Look up one global entry and the sequence of the commit that persisted it.
    async fn entry(
        &self,
        id: EntryId,
        context: &Context,
    ) -> Result<Option<StoredEntry>, AbortReason>;
    /// Look up one entry only when it is visible through the requested conversation's ancestry.
    async fn entry_in(
        &self,
        conversation_id: ConversationId,
        id: EntryId,
        context: &Context,
    ) -> Result<Option<StoredEntry>, AbortReason>;

    /// Return the newest visible entry with a `head` at or below the optional inclusive cutoff.
    /// The returned entry is the marker; its `head` value is the range's actual lower bound.
    async fn find_latest_head_marker(
        &self,
        conversation_id: ConversationId,
        at_or_before_entry_id: Option<EntryId>,
        context: &Context,
    ) -> Result<Option<HeadMarker>, AbortReason>;

    /// Scan the inclusive visible range in `query.order` (default descending), returning at most `limit` entries.
    async fn scan_entries(
        &self,
        query: &EntryQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        context: &Context,
    ) -> Result<Page<EntryRecord, Cursor>, AbortReason>;

    /// Look up the latest complete record for one task.
    async fn task(&self, id: TaskId, context: &Context) -> Result<Option<TaskRecord>, AbortReason>;

    /// Scan task records matching every supplied filter in `query.order` (default ascending) by ID.
    async fn scan_tasks(
        &self,
        query: &TaskQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        context: &Context,
    ) -> Result<Page<TaskRecord, Cursor>, AbortReason>;

    /// Look up the latest complete record for one admitted submission.
    async fn submission(
        &self,
        id: SubmissionId,
        context: &Context,
    ) -> Result<Option<SubmissionRecord>, AbortReason>;

    /// Scan submissions matching every supplied filter in `query.order` (default ascending) by ID.
    async fn scan_submissions(
        &self,
        query: &SubmissionQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        context: &Context,
    ) -> Result<Page<SubmissionRecord, Cursor>, AbortReason>;

    /// Find a submission by its conversation-scoped host deduplication key.
    async fn submission_by_request(
        &self,
        conversation_id: ConversationId,
        request_id: &str,
        context: &Context,
    ) -> Result<Option<SubmissionRecord>, AbortReason>;

    /// Resolve the incarnation occupying one exact logical address at the selected point.
    async fn find_document(
        &self,
        address: &DocumentAddress,
        at: DocumentPoint,
        context: &Context,
    ) -> Result<Option<DocumentRecord>, AbortReason>;

    /// Materialize one specific incarnation by ID at the selected point without following a replacement at its
    /// address.
    async fn document(
        &self,
        id: DocumentId,
        at: DocumentPoint,
        context: &Context,
    ) -> Result<Option<StoredDocument>, AbortReason>;

    /// Scan incarnations alive in one exact scope at the selected point.
    async fn scan_documents(
        &self,
        query: &DocumentQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        context: &Context,
    ) -> Result<Page<DocumentRecord, Cursor>, AbortReason>;

    /// Release backend resources; all later operations must fail.
    async fn close(&self, context: &Context) -> Result<(), AbortReason>;
}

// Collections with JavaScript's iteration order and costs, for the Session's and the scheduler's indexes.

/// A JavaScript `Map`: iterates in insertion order, an insert of a present key keeps its place, and a delete costs
/// O(1) amortized, as V8's ordered hash tables do. `IndexMap::shift_remove` keeps the order too but moves every later
/// entry, which made reserving the 20,000 candidates of a long chain quadratic. A delete leaves a tombstone; once the
/// tombstones outnumber the live entries (and 16), the entries are compacted, so iterating visits at most twice the
/// live entries plus 16 slots, and `start` skips the tombstones in front, so a set that deletes from its front, as a
/// queue does, does not visit them again.
#[derive(Clone)]
pub(crate) struct JsMap<K, V> {
    slots: Vec<Option<(K, V)>>,
    index: std::collections::HashMap<K, usize>,
    /// No live entry is before it.
    start: usize,
}

/// Tombstones a [`JsMap`] keeps at least before it compacts.
const JS_MAP_SLACK: usize = 16;

#[cfg(feature = "test-hooks")]
thread_local! {
    /// Steps of index upkeep on this thread ([`count_work`]). A Session's core has a thread of its own,
    /// so on a core thread this counts that Session's work.
    static INDEX_WORK: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Count `steps` of index upkeep, for tests ([`index_work`]): candidates a reservation pass visits,
/// and slots a [`JsMap`] empties, moves or skips.
pub(crate) fn count_work(steps: usize) {
    #[cfg(feature = "test-hooks")]
    INDEX_WORK.with(|work| work.set(work.get() + steps));
    #[cfg(not(feature = "test-hooks"))]
    let _ = steps;
}

/// The steps [`count_work`] counted on this thread so far.
#[cfg(feature = "test-hooks")]
pub(crate) fn index_work() -> usize {
    INDEX_WORK.with(std::cell::Cell::get)
}

impl<K, V> Default for JsMap<K, V> {
    fn default() -> Self {
        JsMap {
            slots: Vec::new(),
            index: std::collections::HashMap::new(),
            start: 0,
        }
    }
}

impl<K: std::fmt::Debug, V: std::fmt::Debug> std::fmt::Debug for JsMap<K, V> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_map().entries(self.iter()).finish()
    }
}

impl<K, V> JsMap<K, V> {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn len(&self) -> usize {
        self.index.len()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.index.is_empty()
    }

    pub(crate) fn iter(&self) -> impl DoubleEndedIterator<Item = (&K, &V)> + Clone {
        self.slots[self.start..]
            .iter()
            .filter_map(|slot| slot.as_ref().map(|(key, value)| (key, value)))
    }

    pub(crate) fn keys(&self) -> impl DoubleEndedIterator<Item = &K> + Clone {
        self.iter().map(|(key, _)| key)
    }

    pub(crate) fn values(&self) -> impl DoubleEndedIterator<Item = &V> + Clone {
        self.iter().map(|(_, value)| value)
    }

    pub(crate) fn clear(&mut self) {
        self.slots.clear();
        self.index.clear();
        self.start = 0;
    }

    /// Take every entry, in order.
    pub(crate) fn drain(&mut self, _: std::ops::RangeFull) -> impl Iterator<Item = (K, V)> {
        let slots = std::mem::take(&mut self.slots);
        let start = std::mem::take(&mut self.start);
        self.index.clear();
        slots.into_iter().skip(start).flatten()
    }
}

impl<K: Clone + Eq + std::hash::Hash, V> JsMap<K, V> {
    pub(crate) fn contains_key<Q: ?Sized + Eq + std::hash::Hash>(&self, key: &Q) -> bool
    where
        K: std::borrow::Borrow<Q>,
    {
        self.index.contains_key(key)
    }

    pub(crate) fn get<Q: ?Sized + Eq + std::hash::Hash>(&self, key: &Q) -> Option<&V>
    where
        K: std::borrow::Borrow<Q>,
    {
        let at = *self.index.get(key)?;
        self.slots[at].as_ref().map(|(_, value)| value)
    }

    pub(crate) fn get_mut<Q: ?Sized + Eq + std::hash::Hash>(&mut self, key: &Q) -> Option<&mut V>
    where
        K: std::borrow::Borrow<Q>,
    {
        let at = *self.index.get(key)?;
        self.slots[at].as_mut().map(|(_, value)| value)
    }

    /// Set `key` to `value`: a present key keeps its place, as `Map.prototype.set` keeps it.
    pub(crate) fn insert(&mut self, key: K, value: V) -> Option<V> {
        if let Some(&at) = self.index.get(&key) {
            let slot = self.slots[at].as_mut().expect("an indexed slot is live");
            return Some(std::mem::replace(&mut slot.1, value));
        }
        self.index.insert(key.clone(), self.slots.len());
        self.slots.push(Some((key, value)));
        None
    }

    /// Delete `key`, keeping the order of the others, in O(1) amortized.
    pub(crate) fn shift_remove<Q: ?Sized + Eq + std::hash::Hash>(&mut self, key: &Q) -> Option<V>
    where
        K: std::borrow::Borrow<Q>,
    {
        let at = self.index.remove(key)?;
        let (_, value) = self.slots[at].take().expect("an indexed slot is live");
        count_work(1);
        if self.index.is_empty() {
            self.slots.clear();
            self.start = 0;
        } else if at == self.start {
            while self.slots[self.start].is_none() {
                self.start += 1;
                count_work(1);
            }
        }
        let tombstones = self.slots.len() - self.index.len();
        if tombstones > JS_MAP_SLACK && tombstones > self.index.len() {
            self.compact();
        }
        Some(value)
    }

    /// Sort the entries by `compare`, stably, as `IndexMap::sort_by` does.
    pub(crate) fn sort_by(
        &mut self,
        mut compare: impl FnMut(&K, &V, &K, &V) -> std::cmp::Ordering,
    ) {
        self.compact();
        self.slots.sort_by(|a, b| {
            let (a, b) = (
                a.as_ref().expect("compacted"),
                b.as_ref().expect("compacted"),
            );
            compare(&a.0, &a.1, &b.0, &b.1)
        });
        self.reindex();
    }

    /// Drop the tombstones.
    fn compact(&mut self) {
        let slots = std::mem::take(&mut self.slots);
        count_work(slots.len() - self.start);
        self.slots = slots
            .into_iter()
            .skip(self.start)
            .flatten()
            .map(Some)
            .collect();
        self.start = 0;
        self.reindex();
    }

    fn reindex(&mut self) {
        for (at, slot) in self.slots.iter().enumerate() {
            let (key, _) = slot.as_ref().expect("compacted");
            *self.index.get_mut(key).expect("a live key is indexed") = at;
        }
    }
}

impl<K: Clone + Eq + std::hash::Hash, V> std::ops::Index<&K> for JsMap<K, V> {
    type Output = V;

    fn index(&self, key: &K) -> &V {
        self.get(key).expect("JsMap: key not found")
    }
}

impl<K: Clone + Eq + std::hash::Hash, V> Extend<(K, V)> for JsMap<K, V> {
    fn extend<I: IntoIterator<Item = (K, V)>>(&mut self, entries: I) {
        for (key, value) in entries {
            self.insert(key, value);
        }
    }
}

impl<K: Clone + Eq + std::hash::Hash, V> FromIterator<(K, V)> for JsMap<K, V> {
    fn from_iter<I: IntoIterator<Item = (K, V)>>(entries: I) -> Self {
        let mut map = JsMap::new();
        map.extend(entries);
        map
    }
}

impl<'a, K, V> IntoIterator for &'a JsMap<K, V> {
    type Item = (&'a K, &'a V);
    type IntoIter = Box<dyn DoubleEndedIterator<Item = (&'a K, &'a V)> + 'a>;

    fn into_iter(self) -> Self::IntoIter {
        Box::new(self.iter())
    }
}

/// A JavaScript `Set`: a [`JsMap`] without values.
#[derive(Clone)]
pub(crate) struct JsSet<T> {
    map: JsMap<T, ()>,
}

impl<T> Default for JsSet<T> {
    fn default() -> Self {
        JsSet {
            map: JsMap::default(),
        }
    }
}

impl<T: std::fmt::Debug> std::fmt::Debug for JsSet<T> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_set().entries(self.iter()).finish()
    }
}

impl<T> JsSet<T> {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn len(&self) -> usize {
        self.map.len()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    pub(crate) fn iter(&self) -> impl DoubleEndedIterator<Item = &T> + Clone {
        self.map.keys()
    }

    pub(crate) fn clear(&mut self) {
        self.map.clear();
    }

    /// Take every value, in order.
    pub(crate) fn drain(&mut self, range: std::ops::RangeFull) -> impl Iterator<Item = T> {
        self.map.drain(range).map(|(value, ())| value)
    }
}

impl<T: Clone + Eq + std::hash::Hash> JsSet<T> {
    pub(crate) fn contains(&self, value: &T) -> bool {
        self.map.contains_key(value)
    }

    /// Add `value`; a present value keeps its place. Whether it was absent.
    pub(crate) fn insert(&mut self, value: T) -> bool {
        self.map.insert(value, ()).is_none()
    }

    /// Delete `value`, keeping the order of the others, in O(1) amortized. Whether it was present.
    pub(crate) fn shift_remove(&mut self, value: &T) -> bool {
        self.map.shift_remove(value).is_some()
    }
}

impl<T: Clone + Eq + std::hash::Hash> Extend<T> for JsSet<T> {
    fn extend<I: IntoIterator<Item = T>>(&mut self, values: I) {
        for value in values {
            self.insert(value);
        }
    }
}

impl<T: Clone + Eq + std::hash::Hash> FromIterator<T> for JsSet<T> {
    fn from_iter<I: IntoIterator<Item = T>>(values: I) -> Self {
        let mut set = JsSet::new();
        set.extend(values);
        set
    }
}

impl<'a, T> IntoIterator for &'a JsSet<T> {
    type Item = &'a T;
    type IntoIter = Box<dyn DoubleEndedIterator<Item = &'a T> + 'a>;

    fn into_iter(self) -> Self::IntoIter {
        Box::new(self.iter())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pretty_assertions::assert_eq;
    use serde_json::json;

    #[test]
    fn js_map_iterates_in_insertion_order_and_keeps_a_reinserted_key_in_place() {
        let mut map = JsMap::new();
        for key in ["a", "b", "c", "d"] {
            map.insert(key.to_owned(), key.len());
        }
        assert_eq!(map.insert("b".to_owned(), 7), Some(1));
        assert_eq!(map.shift_remove("a"), Some(1));
        assert_eq!(map.shift_remove("c"), Some(1));
        assert_eq!(map.shift_remove("c"), None);
        map.insert("a".to_owned(), 2);
        let entries: Vec<(String, usize)> = map.iter().map(|(k, v)| (k.clone(), *v)).collect();
        assert_eq!(
            entries,
            vec![
                ("b".to_owned(), 7),
                ("d".to_owned(), 1),
                ("a".to_owned(), 2)
            ]
        );
        assert_eq!(map.get("d"), Some(&1));
        assert_eq!(map.len(), 3);
    }

    #[test]
    fn js_set_deletes_in_constant_amortized_steps_from_either_end_and_the_middle() {
        const N: usize = 20_000;
        let before = index_work();
        let mut set: JsSet<usize> = (0..N).collect();
        for value in 0..N / 2 {
            assert!(set.shift_remove(&value));
            assert_eq!(set.iter().next(), Some(&(value + 1)));
        }
        for value in (N / 2..N).rev().step_by(2) {
            assert!(set.shift_remove(&value));
        }
        assert_eq!(set.len(), N / 4);
        assert!(set.iter().copied().eq((N / 2..N).step_by(2)));
        set.extend(0..3);
        assert!(set.iter().rev().take(3).copied().eq([2, 1, 0]));
        // A delete empties one slot; compaction moves each live slot once per halving.
        assert!(
            index_work() - before <= 4 * N,
            "{} steps",
            index_work() - before
        );
    }

    /// Parses `sample`, writes the record as TypeScript's `JSON.stringify` would, and checks the text is the
    /// sample's, key order included.
    fn round_trip<T: Serialize + serde::de::DeserializeOwned>(sample: JsonValue) {
        let record: T = pi_durable_rs_js::from_value(sample.clone()).expect("the sample parses");
        assert_eq!(
            pi_durable_rs_js::to_string(&record).unwrap(),
            pi_durable_rs_js::stringify(&sample)
        );
    }

    // Samples are records from the scenarios' TypeScript runs (crates/pi-durable-rs/tests/scenarios/fixtures/expected) and
    // the TypeScript pi-durable's tests.

    #[test]
    fn conversation_records_round_trip() {
        round_trip::<ConversationRecord>(json!({ "id": 1 }));
        round_trip::<ConversationRecord>(
            json!({ "id": 15, "parent": { "conversationId": 1, "at": 10 } }),
        );
        round_trip::<ConversationRecord>(
            json!({ "id": 20, "owner": { "conversationId": 1, "taskId": 9 } }),
        );
    }

    #[test]
    fn entry_records_round_trip() {
        round_trip::<EntryRecord>(json!({
            "model": [{ "role": "user", "content": "Wait a minute", "timestamp": 1767225600000_u64 }],
            "kind": "pi.user", "id": 7, "conversationId": 1
        }));
        round_trip::<EntryRecord>(json!({
            "model": [{
                "role": "toolResult", "toolCallId": "call-1", "toolName": "wait",
                "content": [{ "type": "text", "text": "<harness>\n[error] Tool wait was aborted\n</harness>" }],
                "isError": true, "durationMs": 0, "timestamp": 1767225600000_u64
            }],
            "data": { "diagnostics": [{ "severity": "error", "code": "aborted", "message": "Tool wait was aborted" }] },
            "kind": "pi.tool-result", "id": 13, "conversationId": 1, "byTaskId": 12
        }));
        round_trip::<EntryRecord>(json!({
            "kind": "pi.reset",
            "model": [{ "role": "user", "content": "We were talking about capitals.", "timestamp": 1767225600000_u64 }],
            "id": 11, "conversationId": 1, "head": 11
        }));
        round_trip::<EntryRecord>(
            json!({ "kind": "scenario.note", "data": null, "id": 7, "conversationId": 1 }),
        );
        round_trip::<EntryRecord>(json!({
            "kind": "edit", "id": 9, "conversationId": 1,
            "edits": [
                { "target": 3, "action": "omit" },
                { "target": 4, "action": "replace", "messages": [{ "role": "user", "content": "x", "timestamp": 1 }] }
            ]
        }));
        let draft: EntryDraft =
            pi_durable_rs_js::from_value(json!({ "kind": "pi.reset", "head": "self" })).unwrap();
        assert_eq!(draft.head, Some(DraftHead::SelfEntry));
        assert_eq!(
            serde_json::to_value(&draft).unwrap(),
            json!({ "kind": "pi.reset", "head": "self" })
        );
    }

    /// `stringify` of `value`, which is in the order TypeScript wrote it.
    fn text(value: JsonValue) -> String {
        pi_durable_rs_js::stringify(&value)
    }

    fn user_message() -> Vec<Message> {
        pi_durable_rs_js::from_value(json!([{ "role": "user", "content": "hi", "timestamp": 1 }]))
            .unwrap()
    }

    #[test]
    fn entry_records_keep_the_order_their_draft_gives() {
        // A typed append: `{ ...draft, kind }`.
        let typed = TypedEntryDraft::<JsonValue> {
            model: Some(user_message()),
            data: Some(json!({ "diagnostics": [] })),
            head: None,
            edits: None,
        };
        let record = typed.with_kind("pi.tool-result").unwrap().into_record(
            EntryId(13),
            ConversationId(1),
            Some(TaskId(12)),
        );
        assert_eq!(
            pi_durable_rs_js::to_string(&record).unwrap(),
            text(json!({
                "model": [{ "role": "user", "content": "hi", "timestamp": 1 }], "data": { "diagnostics": [] },
                "kind": "pi.tool-result", "id": 13, "conversationId": 1, "byTaskId": 12
            }))
        );
        let reset = TypedEntryDraft::<NoData> {
            model: Some(user_message()),
            data: None,
            head: Some(DraftHead::SelfEntry),
            edits: None,
        };
        let record = reset.with_kind("pi.reset").unwrap().into_record(
            EntryId(11),
            ConversationId(1),
            Some(TaskId(9)),
        );
        assert_eq!(
            pi_durable_rs_js::to_string(&record).unwrap(),
            text(json!({
                "model": [{ "role": "user", "content": "hi", "timestamp": 1 }],
                "kind": "pi.reset", "id": 11, "conversationId": 1, "head": 11, "byTaskId": 9
            }))
        );
        // An untyped append keeps the draft's order: the declared one for a draft Rust makes.
        let draft = EntryDraft {
            model: Some(user_message()),
            head: Some(DraftHead::SelfEntry),
            ..EntryDraft::new("pi.reset")
        };
        let record = draft.into_record(EntryId(11), ConversationId(1), None);
        assert_eq!(
            pi_durable_rs_js::to_string(&record).unwrap(),
            text(json!({
                "kind": "pi.reset", "model": [{ "role": "user", "content": "hi", "timestamp": 1 }],
                "id": 11, "conversationId": 1, "head": 11
            }))
        );
        // And the order of a draft read as JSON, such as `{ ...pickInputEntry(entry), model }`.
        let draft: EntryDraft = pi_durable_rs_js::from_value(json!({
            "kind": "app.input", "data": { "x": 1 }, "model": [{ "role": "user", "content": "hi", "timestamp": 1 }]
        }))
        .unwrap();
        let record = draft.into_record(EntryId(7), ConversationId(1), None);
        assert_eq!(
            pi_durable_rs_js::to_string(&record).unwrap(),
            text(json!({
                "kind": "app.input", "data": { "x": 1 },
                "model": [{ "role": "user", "content": "hi", "timestamp": 1 }], "id": 7, "conversationId": 1
            }))
        );
    }

    #[test]
    fn key_order_is_not_part_of_equality() {
        let first: EntryRecord = pi_durable_rs_js::from_value(
            json!({ "kind": "k", "data": 1, "id": 7, "conversationId": 1 }),
        )
        .unwrap();
        let second: EntryRecord = pi_durable_rs_js::from_value(
            json!({ "id": 7, "conversationId": 1, "kind": "k", "data": 1 }),
        )
        .unwrap();
        assert_eq!(first, second);
        assert_ne!(
            pi_durable_rs_js::to_string(&first).unwrap(),
            pi_durable_rs_js::to_string(&second).unwrap()
        );
    }

    #[test]
    fn submission_records_add_fields_after_their_creation() {
        let create = |status, entry, reason: Option<&str>| SubmissionCreate {
            trace: None,
            conversation_id: ConversationId(1),
            request_id: None,
            notify: None,
            type_: SubmissionType::Input,
            status,
            entry,
            answer: None,
            reason: reason.map(str::to_owned),
            detail: None,
        };
        // Created placed at its entry, then answered.
        let mut record =
            create(SubmissionStatus::Placed, Some(EntryId(7)), None).with_id(SubmissionId(8));
        record.status = SubmissionStatus::Done;
        record.answer = Some(EntryId(20));
        assert_eq!(
            pi_durable_rs_js::to_string(&record).unwrap(),
            text(
                json!({ "conversationId": 1, "type": "input", "status": "done", "entry": 7, "id": 8, "answer": 20 })
            )
        );
        // Created queued, then placed and answered: `entry` follows `id`.
        let mut record = create(SubmissionStatus::Queued, None, None).with_id(SubmissionId(8));
        record.status = SubmissionStatus::Placed;
        record.entry = Some(EntryId(9));
        record.status = SubmissionStatus::Done;
        record.answer = Some(EntryId(20));
        assert_eq!(
            pi_durable_rs_js::to_string(&record).unwrap(),
            text(
                json!({ "conversationId": 1, "type": "input", "status": "done", "id": 8, "entry": 9, "answer": 20 })
            )
        );
        // Created unanswered: `reason` precedes `id`.
        let mut stale = create(SubmissionStatus::Unanswered, None, Some("stale"));
        stale.type_ = SubmissionType::Write;
        assert_eq!(
            pi_durable_rs_js::to_string(&stale.with_id(SubmissionId(4))).unwrap(),
            text(
                json!({ "conversationId": 1, "type": "write", "status": "unanswered", "reason": "stale", "id": 4 })
            )
        );
        // A record read from storage writes a field it did not have last.
        let mut record: SubmissionRecord = pi_durable_rs_js::from_value(
            json!({ "conversationId": 1, "type": "input", "status": "placed", "id": 8, "entry": 7 }),
        )
        .unwrap();
        record.status = SubmissionStatus::Unanswered;
        record.reason = Some("aborted".to_owned());
        assert_eq!(
            pi_durable_rs_js::to_string(&record).unwrap(),
            text(
                json!({ "conversationId": 1, "type": "input", "status": "unanswered", "id": 8, "entry": 7,
                         "reason": "aborted" })
            )
        );
    }

    #[test]
    fn a_sleeping_state_writes_the_order_its_task_gave() {
        let state: TaskState = TaskState::Sleeping {
            checkpoint: json!({ "phase": "end" }),
            until: Some(5.0),
            signals: None,
            key_order: KeyOrder::new(["status", "until", "signals", "checkpoint"]),
        };
        assert_eq!(
            pi_durable_rs_js::to_string(&state).unwrap(),
            r#"{"status":"sleeping","until":5,"checkpoint":{"phase":"end"}}"#
        );
    }

    #[test]
    fn a_sleeping_state_without_an_order_writes_the_declared_order() {
        let state: TaskState = TaskState::Sleeping {
            checkpoint: json!({ "phase": "end" }),
            until: Some(5.0),
            signals: None,
            key_order: KeyOrder::default(),
        };
        assert_eq!(
            pi_durable_rs_js::to_string(&state).unwrap(),
            r#"{"status":"sleeping","checkpoint":{"phase":"end"},"until":5}"#
        );
    }

    #[test]
    fn a_sleeping_state_read_from_storage_writes_the_order_it_was_read_with() {
        let stored = r#"{"status":"sleeping","until":5,"checkpoint":{"phase":"end"}}"#;
        let state: TaskState = serde_json::from_str(stored).unwrap();
        assert_eq!(pi_durable_rs_js::to_string(&state).unwrap(), stored);
    }

    #[test]
    fn a_task_record_read_from_storage_writes_its_sleeping_states_order() {
        let stored = r#"{"id":9,"conversationId":1,"kind":"pi.codemode.deadline","version":1,"input":{"until":5},"background":false,"abortRequested":false,"owner":3,"state":{"status":"sleeping","until":5,"checkpoint":{"phase":"end"}}}"#;
        let record: TaskRecord = serde_json::from_str(stored).unwrap();
        assert_eq!(pi_durable_rs_js::to_string(&record).unwrap(), stored);
    }

    #[test]
    fn a_running_state_read_from_storage_writes_the_declared_order() {
        let stored = r#"{"checkpoint":{"phase":"end"},"status":"running"}"#;
        let state: TaskState = serde_json::from_str(stored).unwrap();
        assert_eq!(
            pi_durable_rs_js::to_string(&state).unwrap(),
            r#"{"status":"running","checkpoint":{"phase":"end"}}"#
        );
    }

    #[test]
    fn task_records_write_creation_order() {
        let carrier = |value: &str| {
            TelemetryCarrier::from_iter([("traceparent".to_owned(), value.to_owned())])
        };
        let mut record: TaskRecord = TaskRecord {
            trace: Some(carrier("00-1-2-01")),
            links: Some(vec![carrier("00-3-4-01")]),
            id: TaskId(9),
            conversation_id: ConversationId(1),
            kind: "pi.generation".to_owned(),
            version: 3,
            input: json!({}),
            owner: None,
            background: false,
            abort_requested: false,
            abort_reason: None,
            abandon_on_restart: None,
            state: TaskState::Pending {
                checkpoint: json!({ "phase": "prepare" }),
                wake: None,
            },
            started_at: None,
            ended_at: None,
            restarts: None,
            memos: None,
            key_order: KeyOrder::default(),
        };
        assert_eq!(
            pi_durable_rs_js::to_string(&record).unwrap(),
            text(json!({
                "id": 9, "conversationId": 1, "kind": "pi.generation", "version": 3, "input": {},
                "trace": { "traceparent": "00-1-2-01" }, "links": [{ "traceparent": "00-3-4-01" }],
                "background": false, "abortRequested": false,
                "state": { "status": "pending", "checkpoint": { "phase": "prepare" } }
            }))
        );
        // `with_abort_mark` adds `abortReason` last.
        record.abort_requested = true;
        record.abort_reason = Some(AbortReasonKind::Restart);
        record.started_at = Some(5.0);
        record.trace = None;
        record.links = None;
        assert_eq!(
            pi_durable_rs_js::to_string(&record).unwrap(),
            text(json!({
                "id": 9, "conversationId": 1, "kind": "pi.generation", "version": 3, "input": {},
                "background": false, "abortRequested": true,
                "state": { "status": "pending", "checkpoint": { "phase": "prepare" } },
                "startedAt": 5, "abortReason": "restart"
            }))
        );
        // A record read from storage keeps its order and writes new fields last.
        let mut record: TaskRecord = pi_durable_rs_js::from_value(json!({
            "id": 12, "conversationId": 1, "kind": "pi.tool", "version": 4, "input": {}, "owner": 9,
            "background": false, "abortRequested": false,
            "state": { "status": "running", "checkpoint": { "phase": "parked" } },
            "startedAt": 1, "memos": {}
        }))
        .unwrap();
        record.restarts = Some(1);
        assert_eq!(
            pi_durable_rs_js::to_string(&record).unwrap(),
            text(json!({
                "id": 12, "conversationId": 1, "kind": "pi.tool", "version": 4, "input": {}, "owner": 9,
                "background": false, "abortRequested": false,
                "state": { "status": "running", "checkpoint": { "phase": "parked" } },
                "startedAt": 1, "memos": {}, "restarts": 1
            }))
        );
    }

    #[test]
    fn document_content_writes_version_before_kind() {
        let base = DocumentContent::Base {
            version: 3,
            value: Json::from(json!({ "a": 1 })),
        };
        assert_eq!(
            pi_durable_rs_js::to_string(&base).unwrap(),
            text(json!({ "version": 3, "kind": "base", "value": { "a": 1 } }))
        );
        let delta: DocumentContent = pi_durable_rs_js::from_value(
            json!({ "kind": "delta", "version": 1, "ops": [["d", ["x"]]] }),
        )
        .unwrap();
        assert_eq!(
            pi_durable_rs_js::to_string(&delta).unwrap(),
            text(json!({ "version": 1, "kind": "delta", "ops": [["d", ["x"]]] }))
        );
    }

    #[test]
    fn submission_records_round_trip() {
        for sample in [
            json!({ "conversationId": 1, "type": "input", "status": "queued", "id": 13 }),
            json!({ "conversationId": 1, "type": "input", "status": "placed", "entry": 7, "id": 8 }),
            json!({ "conversationId": 1, "type": "input", "status": "done", "entry": 7, "id": 8, "answer": 20 }),
            json!({ "conversationId": 1, "type": "input", "status": "unanswered", "entry": 7, "id": 8,
                    "reason": "model_error", "detail": "overloaded" }),
            json!({ "conversationId": 1, "requestId": "compaction:11", "type": "write", "status": "done",
                    "entry": 12, "id": 13 }),
            json!({ "conversationId": 1, "type": "continue", "status": "placed", "id": 4,
                    "notify": { "taskId": 3, "key": "k" } }),
        ] {
            round_trip::<SubmissionRecord>(sample);
        }
    }

    #[test]
    fn task_records_round_trip() {
        for sample in [
            json!({ "id": 9, "conversationId": 1, "kind": "pi.generation", "version": 3, "input": {},
                    "background": false, "abortRequested": false,
                    "state": { "status": "pending", "checkpoint": { "phase": "prepare", "attempt": 1 } } }),
            json!({ "id": 12, "conversationId": 1, "kind": "pi.tool", "version": 4,
                    "input": { "kind": "model", "assistant": 11, "callId": "call-1" }, "owner": 9,
                    "background": false, "abortRequested": false,
                    "state": { "status": "running", "checkpoint": { "phase": "parked" }, "wake": { "reason": "time" } },
                    "startedAt": 1767225600000_u64, "memos": {} }),
            json!({ "id": 9, "conversationId": 1, "kind": "pi.generation", "version": 3, "input": {},
                    "background": false, "abortRequested": false,
                    "state": { "status": "running", "checkpoint": { "phase": "tools" },
                               "wake": { "reason": "tasks", "ended": [12] } },
                    "startedAt": 1767225600000_u64, "memos": {} }),
            json!({ "id": 9, "conversationId": 1, "kind": "pi.generation", "version": 3, "input": {},
                    "background": false, "abortRequested": false,
                    "state": { "status": "waiting", "checkpoint": { "phase": "tools" }, "on": [14],
                               "policy": "allSettled" },
                    "startedAt": 1767225600000_u64 }),
            json!({ "id": 12, "conversationId": 1, "kind": "pi.tool", "version": 4, "input": {}, "owner": 9,
                    "background": false, "abortRequested": false,
                    "state": { "status": "sleeping", "checkpoint": { "phase": "parked" }, "until": 1767225660000_u64,
                               "signals": [{ "signal": "scenario.approval", "key": "decision" }] },
                    "startedAt": 1767225600000_u64,
                    "memos": { "pi.signal.scenario.approval/decision": { "version": 1, "value": { "approved": true } } } }),
            json!({ "id": 14, "conversationId": 1, "kind": "pi.tool", "version": 4, "input": {}, "owner": 12,
                    "background": false, "abortRequested": true, "abortReason": "restart", "abandonOnRestart": true,
                    "state": { "status": "completing", "outcome": { "status": "aborted", "reason": "restart" } },
                    "restarts": 2 }),
            json!({ "id": 12, "conversationId": 1, "kind": "pi.tool", "version": 4, "input": {}, "owner": 9,
                    "background": false, "abortRequested": false,
                    "state": { "status": "terminal", "outcome": { "status": "completed",
                               "result": { "kind": "model", "entryId": 18 } } },
                    "startedAt": 1767225600000_u64, "endedAt": 1767225600000_u64 }),
            json!({ "id": 12, "conversationId": 1, "kind": "pi.tool", "version": 4, "input": {}, "owner": 9,
                    "background": false, "abortRequested": false,
                    "state": { "status": "terminal", "outcome": { "status": "failed",
                               "error": { "message": "Tool deploy was interrupted and may have partially run" },
                               "result": { "kind": "model", "entryId": 13 } } } }),
            json!({ "id": 2, "conversationId": 1, "kind": "x", "version": 1, "input": null,
                    "background": true, "abortRequested": false,
                    "state": { "status": "terminal", "outcome": { "status": "faulted",
                               "error": { "message": "boom", "detail": { "reason": "restart_limit" } } } } }),
            json!({ "id": 3, "conversationId": 1, "kind": "x", "version": 1, "input": 1,
                    "background": false, "abortRequested": false,
                    "state": { "status": "terminal", "outcome": { "status": "orphaned", "reason": "missing_task" } } }),
            json!({ "id": 4, "conversationId": 1, "kind": "x", "version": 1, "input": 1,
                    "background": false, "abortRequested": true,
                    "state": { "status": "terminal", "outcome": { "status": "aborted", "result": null } },
                    "trace": { "traceparent": "00-1-2-01" }, "links": [{ "traceparent": "00-3-4-01" }] }),
        ] {
            round_trip::<TaskRecord>(sample);
        }
    }

    #[test]
    fn document_records_round_trip() {
        round_trip::<DocumentRecord>(json!({
            "id": 2, "kind": "pi.live", "scope": { "kind": "conversation", "conversationId": 1 },
            "history": "latest", "fork": "initial", "createdAt": 1
        }));
        round_trip::<DocumentRecord>(json!({
            "id": 6, "kind": "pi.agent", "scope": { "kind": "conversation", "conversationId": 1 },
            "history": "rewindable", "fork": "asOf", "createdAt": 1, "retiredAt": 9
        }));
        round_trip::<DocumentRecord>(json!({
            "id": 13, "kind": "pi.tool.nested-call", "key": "call-1", "scope": { "kind": "task", "taskId": 12 },
            "createdAt": 4
        }));
        round_trip::<DocumentRecord>(
            json!({ "id": 3, "kind": "app.settings", "scope": { "kind": "session" },
                                             "createdAt": 2 }),
        );
    }

    #[test]
    fn storage_writes_round_trip() {
        for sample in [
            json!({ "type": "conversation", "value": { "id": 1 } }),
            json!({ "type": "document.create",
                    "record": { "id": 2, "kind": "pi.live", "scope": { "kind": "conversation", "conversationId": 1 },
                                "history": "latest", "fork": "initial" },
                    "content": { "version": 3, "kind": "base", "value": {} } }),
            json!({ "type": "document.change", "id": 2,
                    "content": { "version": 3, "kind": "delta", "ops": [["s", ["run"], 1], ["d", ["x"]]] } }),
            json!({ "type": "document.copy",
                    "record": { "id": 16, "kind": "pi.agent",
                                "scope": { "kind": "conversation", "conversationId": 15 },
                                "history": "rewindable", "fork": "asOf" },
                    "source": { "id": 6, "at": 5 } }),
            json!({ "type": "document.copy",
                    "record": { "id": 16, "kind": "pi.agent",
                                "scope": { "kind": "conversation", "conversationId": 15 },
                                "history": "latest", "fork": "current" },
                    "source": { "id": 6, "at": "current" } }),
            json!({ "type": "document.retire", "id": 13 }),
        ] {
            round_trip::<StorageWrite>(sample);
        }
    }

    /// Every write of every recorded scenario run reads as a `StorageWrite` and writes back to the same JSON.
    #[test]
    fn recorded_scenario_writes_round_trip() {
        let expected = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/scenarios/fixtures/expected");
        let mut writes = 0;
        for scenario in std::fs::read_dir(expected).unwrap() {
            let commits = scenario.unwrap().path().join("commits.jsonl");
            let Ok(text) = std::fs::read_to_string(commits) else {
                continue;
            };
            for line in text.lines() {
                let commit: JsonValue = serde_json::from_str(line).unwrap();
                for write in commit["writes"].as_array().into_iter().flatten() {
                    round_trip::<StorageWrite>(write.clone());
                    writes += 1;
                }
            }
        }
        assert!(writes > 100, "only {writes} writes found");
    }

    #[test]
    fn report_info_serializes_by_kind() {
        let info = ReportInfo::HostError {
            callback: HostCallback::SetTimer,
            task: None,
        };
        assert_eq!(
            serde_json::to_value(&info).unwrap(),
            json!({ "kind": "host_error", "callback": "setTimer" })
        );
        assert_eq!(info.kind(), "host_error");
        round_trip::<ReportInfo>(json!({
            "kind": "task_interrupted", "task": { "id": 3, "kind": "pi.tool", "conversationId": 1 },
            "reason": "restart_limit", "restarts": 5
        }));
        round_trip::<ReportInfo>(
            json!({ "kind": "extension_error", "extension": "e", "conversationId": 1 }),
        );
    }

    #[test]
    fn root_conversation_is_one() {
        assert_eq!(ROOT_CONVERSATION_ID, ConversationId(1));
        assert_eq!(ConversationId::KIND, "conversation");
        assert_eq!(TaskId::from_number(5).get(), 5);
    }
}
