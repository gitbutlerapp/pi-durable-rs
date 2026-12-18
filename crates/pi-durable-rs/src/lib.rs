//! Durable agent sessions: a Rust implementation of [pi-durable](https://github.com/earendil-works/pi), the
//! TypeScript package of the pi coding agent. It has the harness that runs an agent's turns, tools and tasks, the
//! scheduler, storage in SQLite or in memory, and the execution environments tools run in. It reads and writes the same
//! SQLite databases as the TypeScript version.
//!
//! The public API is the modules below, and re-exports of their main items at the crate root.
//!
//! # Features
//!
//! - `test-hooks`: unstable, and only for the tests of this workspace. It adds test hooks, such as `spy_adopt`,
//!   `spy_adopt_held`, `spy_published` and `flush`, which these docs hide. It has no semver guarantee and may change or
//!   go away in any release. It also turns on the `test-hooks` feature of pi-durable-rs-chord.

pub mod codemode;
pub mod documents;
pub mod entries;
pub mod env;
pub mod errors;
pub mod harness;
pub mod ids;
pub mod images;
pub mod session;
pub mod signals;
pub mod storage;
pub mod tasks;
pub mod testing;
pub mod timers;
pub mod tool_search;
pub mod tools;
pub mod truncate;
pub mod types;

pub use documents::{define_doc, define_doc_family};
pub use entries::{
    ASSISTANT_ENTRY, COMPACTION_ENTRY, RESET_ENTRY, SYSTEM_ENTRY, TOOL_RESULT_ENTRY, USER_ENTRY,
    define_entry,
};
pub use errors::{
    ConversationBusy, ConversationIdle, ReadAfterWrite, ReadOnlySession, SessionFailed,
    StorageRequestError,
};
pub use harness::agent::{
    AGENT_DOC, DEFAULT_COMPACTION_POLICY, DEFAULT_PROGRESS_POLICY, DEFAULT_RESTART_LIMIT,
    DEFAULT_RETRY_POLICY, configure,
};
pub use harness::compaction::{
    COMPACTION_TASK, CompactionCheckpoint, CompactionInput, SummaryRequest,
};
pub use harness::define::{
    define_extension, define_tool, hook, hook_task, section, wrap_section, wrap_tool,
};
pub use harness::generation::{
    GENERATION_TASK, GenerationCheckpoint, GenerationInput, GenerationResult,
};
pub use harness::harness::{DEFAULT_HARNESS_IDENTITY, HarnessImpl};
pub use harness::inbox::{INBOX_DOC, InboxItem, InboxState, WithdrawnInput};
pub use harness::live::{
    CompactionFailure, CompactionStatus, LIVE_DOC, LiveRun, LiveState, NestedToolSlot,
    NestedToolSummary, RunFailure, RunFailureReason, ToolSlot,
};
pub use harness::provider::{PROVIDER_DOC, ProviderState};
pub use harness::registry::create_registry;
pub use harness::registry_reader::registry_reader;
pub use harness::scheduler::BlockedReason;
pub use harness::task_graph::{TaskGraph, TaskGraphNode, TaskGraphState, TaskGraphWatch};
pub use harness::telemetry::DURABLE_TELEMETRY_SCHEMA;
pub use harness::tool::{
    NESTED_CALL_DOC, NestedCallState, TOOL_TASK, ToolTaskCheckpoint, ToolTaskInput, ToolTaskResult,
};
pub use harness::transcript::{
    ConversationTranscript, ConversationTranscriptOptions, EntryLoader, TranscriptItem,
    TranscriptView,
};
pub use harness::types::{
    AfterFailedRun, AfterToolsDecision, Agent, AgentChange, AgentState, AnyTask, CompactionHooks,
    CompactionPolicy, CompactionReason, CompactionResult, CompactionSettings, ContextView,
    Conversation, ConversationAbortOptions, ConversationAbortResult, ConversationCreateOptions,
    ConversationHandle, ConversationInit, ConversationRetryPolicy, ConversationStreamOptions,
    ConversationWatch, EnvTarget, Extension, GenerationHooks, Harness, HarnessCompactionSettings,
    HarnessInspection, HarnessOptions, HarnessSettings, HookApi, HookRegistration, HookResult,
    HookTask, InputEntry, InputSubmissionDraft, ModelOverrides, ModelRef, NestedCallOptions,
    NestedToolCall, NestedToolExecutionResult, ProgressPolicy, PromptInput, PromptSection,
    QueueMode, Registry, RegistryReader, RegistrySnapshot, RunCut, RunEnd, RunEndApi, RunSummary,
    Settings, SettledSubmissionRecord, SettledTask, Submission, SubmissionDraft, Summarized,
    SummaryNote, TaskInspection, ToolControl, ToolDiagnostic, ToolExecutionApi, ToolExecutionMode,
    ToolExecutionResult, ToolHookCall, ToolHooks, ToolNamespace, ToolOutcome, ToolPark,
    ToolRegistration, UserInput, Wake, Wrap, YieldDecision,
};
pub use harness::usage::{USAGE_DOC, UsageBucket, UsageState, record_usage};
pub use harness::view::{ConversationView, ConversationWindow};
pub use pi_durable_rs_chord::watch::{NativeWatchCall, WatchCall, WatchEnd, WatchHandle};
pub use session::session::create_session;
pub use signals::{
    SUBMISSION_SETTLED, SignalDefinition, SignalKey, SignalResult, SignalState, SignalToken,
    define_signal,
};
pub use storage::memory::MemoryStorage;
pub use tasks::define_task;
pub use types::ROOT_CONVERSATION_ID;
pub use types::{
    CheckpointInfo, CommitChange, CommitObservation, CommitObserver, CommitOptions,
    CommitPersistence, CommitPublication, CommitResult, CommonDocDefinition, ContextEdit,
    ConversationDocFamilyToken, ConversationDocToken, ConversationId, ConversationOwnership,
    ConversationQuery, ConversationRecord, Cursor, DocDefinition, DocFamilyDefinition,
    DocFamilyToken, DocToken, DocumentAddress, DocumentCommitChange, DocumentContent,
    DocumentCopySource, DocumentCreate, DocumentId, DocumentObserver, DocumentPoint, DocumentQuery,
    DocumentReader, DocumentRecord, DocumentSemantics, DocumentWatch, Entry, EntryDraft, EntryId,
    EntryQuery, EntryRecord, HookRunner, HostCallback, Id, JoinPolicy, JsonObject, NextTaskState,
    Observation, Observer, Page, PhaseHandler, Report, ReportFrom, ReportInfo, ReportTask,
    RewindableConversationDocFamilyToken, RewindableConversationDocToken, RunningTask, ScanOrder,
    Seq, Session, SessionDocFamilyToken, SessionDocToken, SessionEnd, SetTimer, Storage,
    StorageWrite, StoredDocument, SubmissionCreate, SubmissionId, SubmissionNotify,
    SubmissionQuery, SubmissionRecord, SubmissionSettlement, TableCommitChange, Task,
    TaskDefinition, TaskDocFamilyToken, TaskDocToken, TaskId, TaskOptions, TaskOutcome,
    TaskOutcomeError, TaskOwnership, TaskQuery, TaskRecord, TaskRuntime, TaskState, Tx, TypedEntry,
    TypedEntryDraft, WakeReason,
};
