use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};

use futures::FutureExt;
use futures::future::{BoxFuture, Shared};
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_durable_rs_ai::models::Models;
use pi_durable_rs_ai::types::{
    AssistantContent, Message, TextContent, TextOrImageContent, ToolCall, ToolCallType,
    ToolResultMessage, ToolResultRole,
};
use pi_durable_rs_ai::utils::validation::validate_tool_argument_value;
use pi_durable_rs_chord::context::{
    Context, await_with_context, with_abort_signal, without_abort_signal,
};
use pi_durable_rs_chord::delta::{Draft, Json, TypeError, overlap, owned_slice};
use pi_durable_rs_chord::json::JsonValue;
use pi_durable_rs_chord::output::{
    BoundedOutput, OutputBuffer, OutputLimits, PROGRESS_BYTES_PER_SECOND, Progress, ProgressClock,
    ProgressOnError, ProgressWaiter, ProgressWrite, Retain, bound_output, utf8_byte_length,
};
use pi_durable_rs_chord::watch::{PlainError, Spawn};
use pi_durable_rs_codemode::find_tool_named;
use pi_durable_rs_js::AbortReason;
use pi_durable_rs_schema::formats::FORMATS;
use pi_durable_rs_schema::types::{CompileOptions, UnresolvedRefs};
use pi_durable_rs_telemetry::SpanAttributes;
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::documents::{AnyDocToken, define_doc_family};
use crate::entries::{TOOL_RESULT_ENTRY, ToolResultData};
use crate::env::{ExecutionEnv, ShellOutputSkip, ShellOutputWindow};
use crate::errors::error_message;
use crate::harness::agent::tool_extension;
use crate::harness::json::assign_json;
use crate::harness::live::{
    FoundSlot, LIVE_DOC, NestedToolSummary, PROGRESS_COMMIT, SlotProgress, clear_output,
    clear_progress, cut_off_count, cut_off_too_often, find_slot, finish_slot, remove_nested_slots,
    salvageable, tool_slot,
};
use crate::harness::namespaces::pending_namespaces;
use crate::harness::parks::{BaseParks, ParkCarrier, park_error};
use crate::harness::scheduler::{close_signal, too_deep_to_copy};
use crate::harness::types::{
    Agent, CommitValue, ConversationHandle, GateSleep, HookApi, JsonMap, NestedCallOptions,
    NestedToolCall, NestedToolExecutionResult, OutputChunk, OutputRetain, RegistrySnapshot,
    RetainedOutput, SettledTask, ToolCallParent, ToolCaller, ToolControl, ToolDiagnostic,
    ToolDiagnosticSeverity, ToolExecutionApi, ToolExecutionResult, ToolHookCall, ToolHooks,
    ToolOutcome, ToolPark, ToolRegistration, ToolReplay, ToolReturn, ToolSubject, ToolTaskOptions,
};
use crate::harness::usage::{UsageBucket, record_usage};
use crate::harness::util::optional_extension;
use crate::session::core_thread::{
    CoreHandle, Returned, adopted, microtask, promise, spawn_on_core, start_now,
};
use crate::signals::{SignalState, SignalToken};
use crate::tasks::define_task;
use crate::truncate::{DEFAULT_MAX_BYTES, DEFAULT_MAX_LINES};
use crate::types::{
    CheckpointWhen, CommitChangeFn, CommitOptions, CommonDocDefinition, ConversationId,
    CreatableTask, DocArgs, DocFamilyDefinition, DocumentObserver, DocumentReader,
    DocumentSemantics, DocumentWatch, EntryDraft, EntryId, EntryRecord, JsonObject, NextTaskState,
    ReportFrom, RunningTask, Task, TaskDefinition, TaskDocFamilyToken, TaskId, TaskMigration,
    TaskOptions, TaskOutcome, TaskOutcomeError, TaskOwnership, TaskRecord, TaskRuntime, TaskState,
    Tx, TypedEntry, TypedEntryDraft, WakeReason,
};

/// A model-issued call, read from its assistant entry, or a nested call a running tool made through `executeTool()`,
/// whose call the input carries because no entry holds it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
#[allow(clippy::large_enum_variant, reason = "values are passed by value")]
pub enum ToolTaskInput {
    #[serde(rename_all = "camelCase")]
    Model {
        assistant: EntryId,
        call_id: String,
        /// A call to a tool its request did not offer: settles `tool_unavailable` without resolving the name.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        unoffered: Option<bool>,
    },
    #[serde(rename_all = "camelCase")]
    Nested {
        parent: TaskId,
        parent_call_id: String,
        key: String,
        call: NestedCallInput,
        /// `false`: commit no running output, details, or diagnostics to the slot; the result still gets them.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        progress: Option<bool>,
        /// The call names a tool of this namespace that may still arrive (`NestedCallOptions::namespace`): it
        /// resolves among the namespace's tools by `find_tool_named`, and waits while the namespace is pending.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        namespace: Option<String>,
    },
}

/// The call of a nested call's task input: a `ToolCall` with the arguments the caller passed, stored
/// unchecked, so they may be any JSON value (a code mode script's `tools.read("a.txt")`). Validation refuses arguments
/// that are not an object.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NestedCallInput {
    pub r#type: ToolCallType,
    pub id: String,
    pub name: String,
    pub arguments: JsonValue,
}

impl NestedCallInput {
    pub fn new(id: impl Into<String>, name: impl Into<String>, arguments: JsonValue) -> Self {
        Self {
            r#type: ToolCallType::ToolCall,
            id: id.into(),
            name: name.into(),
            arguments,
        }
    }

    /// The call as hooks see it: arguments that are not an object are `{}`, since a `ToolCall` holds an object.
    pub fn tool_call(&self) -> ToolCall {
        let arguments = match &self.arguments {
            JsonValue::Object(arguments) => arguments.clone(),
            _ => JsonMap::new(),
        };
        ToolCall::new(self.id.clone(), self.name.clone(), arguments)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "camelCase")]
pub enum ToolTaskCheckpoint {
    Call,
    /// Durable intent: the final arguments and the replay policy recorded before execution, and for a run after a
    /// park, why it woke and what it parked with. `execute()` runs in the phase that commits it; this phase is
    /// reached only by recovery. `tool`: the tool the call resolved to, when it is not the name the call was made
    /// with (a namespace's tool the call spelled otherwise), so later phases run that tool.
    Execute {
        arguments: JsonMap,
        replay: ToolReplay,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        wake: Option<WakeReason>,
        #[serde(
            default,
            deserialize_with = "crate::types::present",
            skip_serializing_if = "Option::is_none"
        )]
        checkpoint: Option<JsonValue>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        tool: Option<String>,
    },
    /// The call is parked: the `sleeping` or `waiting` state holds this checkpoint.
    Parked {
        arguments: JsonMap,
        replay: ToolReplay,
        #[serde(
            default,
            deserialize_with = "crate::types::present",
            skip_serializing_if = "Option::is_none"
        )]
        checkpoint: Option<JsonValue>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        tool: Option<String>,
    },
}

impl ToolTaskCheckpoint {
    /// The name the call runs under, when it is not the one it was made with.
    fn resolved_tool(&self) -> Option<&str> {
        match self {
            ToolTaskCheckpoint::Call => None,
            ToolTaskCheckpoint::Execute { tool, .. } | ToolTaskCheckpoint::Parked { tool, .. } => {
                tool.as_deref()
            }
        }
    }
}

/// A model-issued call's result is its transcript entry; a nested call's result is in its caller's `NestedCallDoc`,
/// so the receipt stays small and the result retires with the caller. A version 1 task that was already holding its
/// outcome as `completing` when the Harness upgraded finishes with a version 1 result, `{ entryId, control? }`
/// without `kind`; treat a result without `kind` as a model-issued call's.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase", remote = "Self")]
pub enum ToolTaskResult {
    #[serde(rename_all = "camelCase")]
    Model {
        entry_id: EntryId,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        control: Option<ToolControl>,
    },
    Nested,
}

impl Serialize for ToolTaskResult {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        ToolTaskResult::serialize(self, serializer)
    }
}

impl<'de> Deserialize<'de> for ToolTaskResult {
    /// A result without `kind` is a version 1 result, `{ entryId, control? }`: a model-issued call's.
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let mut value = JsonValue::deserialize(deserializer)?;
        if let JsonValue::Object(object) = &mut value
            && !object.contains_key("kind")
        {
            object.insert("kind".into(), JsonValue::String("model".into()));
        }
        ToolTaskResult::deserialize(value).map_err(serde::de::Error::custom)
    }
}

/// Memo of a tool task that made a nested call, in any attempt, committed before the first admission of each
/// attempt: only then can `pi.live` hold slots below it, which settling removes. A crash between the two only costs a
/// scan.
const MADE_NESTED_CALLS: &str = "pi.tool.madeNestedCalls";

/// `NestedCallState.kind`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum NestedCallKind {
    Nested,
    Task,
}

/// One key of a running tool: a nested call, its task and once it ended its result, or a task created under the key
/// (`createTask()` with `key`). A member without `kind`, written before keyed tasks, is a nested call's.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NestedCallState {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<NestedCallKind>,
    /// Absent only inside the commit that creates the member; a creation that fails leaves no member.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<TaskId>,
    /// Exactly what `executeTool()` returns; absent while running, and for a call the scheduler faulted or orphaned.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<NestedToolExecutionResult>,
}

/// The nested calls of a tool call, a task-scoped family of the calling task keyed by the nested call's key: so a
/// rerun finds the calls it already made, and the caller reads each result. Created with the nested task; the nested
/// call's terminal commit adds its result. One document per call, so no commit rewrites the others. Retires with the
/// caller.
pub static NESTED_CALL_DOC: LazyLock<TaskDocFamilyToken<NestedCallState, ()>> =
    LazyLock::new(|| {
        let never: CheckpointWhen = Arc::new(|_, _, _| Ok(false));
        define_doc_family(DocFamilyDefinition {
            common: CommonDocDefinition {
                kind: "pi.tool.nested-call".into(),
                version: 1,
                migrate: None,
                // The document retires with its task.
                checkpoint_when: never,
            },
            semantics: DocumentSemantics::Task,
            initial: Arc::new(|_| Ok(Json::object(pi_durable_rs_chord::delta::JsonObject::new()))),
            _value: std::marker::PhantomData,
        })
        .expect("a valid document family")
    });

type Runtime = Arc<dyn TaskRuntime<ToolTaskInput, ToolTaskCheckpoint, ToolTaskResult, ToolHooks>>;
type Running = RunningTask<ToolTaskInput, ToolTaskCheckpoint, ToolTaskResult>;
type Content = Vec<TextOrImageContent>;
type Next = NextTaskState<ToolTaskCheckpoint, ToolTaskResult>;

/// Built-in tool task (`pi.tool`, v5): resolves the called tool among its phase agent's tools, validates, runs
/// `beforeTool`, records intent, executes, runs `afterTool`, and settles the result, all in one `call` handler so
/// nothing separates resolution from settlement. A call that parks runs again in `parked`, which resolves the tool,
/// records intent, and executes in one handler too. `execute` is reached only by recovery and applies the replay
/// rule. A model-issued call settles by appending its result entry; a nested call by writing its result to its
/// caller's `NestedCallDoc`.
pub static TOOL_TASK: LazyLock<Task<ToolTaskInput, ToolTaskCheckpoint, ToolTaskResult, ToolHooks>> =
    LazyLock::new(|| {
        let mut phases: IndexMap<String, crate::types::PhaseHandler<_, _, _, _>> = IndexMap::new();
        phases.insert(
            "call".into(),
            Arc::new(|task, runtime, context| call_phase(task, runtime, context).boxed()),
        );
        phases.insert(
            "parked".into(),
            Arc::new(|task, runtime, context| parked_phase(task, runtime, context).boxed()),
        );
        phases.insert(
            "execute".into(),
            Arc::new(|task, runtime, context| execute_phase(task, runtime, context).boxed()),
        );
        define_task(TaskDefinition {
            name: "pi.tool".into(),
            version: 5,
            initial: Arc::new(|_| Ok(ToolTaskCheckpoint::Call)),
            phases,
            abort: Arc::new(|task, runtime, context| abort_phase(task, runtime, context).boxed()),
            // Version 1 had only model-issued calls, without `kind`; version 3 added `unoffered`, absent in version 2
            // inputs; version 4 added `parked` and the optional fields of `execute`, absent in older checkpoints;
            // version 5 added the nested input's `namespace` and the checkpoints' `tool`, absent in older ones.
            migrate: Some(Arc::new(migrate)),
            hooks: None,
        })
        .expect("a valid task kind")
    });

fn migrate(
    input: JsonValue,
    checkpoint: JsonValue,
    from_version: u32,
) -> Result<TaskMigration<ToolTaskInput, ToolTaskCheckpoint>, AbortReason> {
    let input = if from_version == 1 {
        let mut migrated = serde_json::Map::new();
        migrated.insert("kind".into(), JsonValue::String("model".into()));
        if let JsonValue::Object(fields) = input {
            migrated.extend(fields);
        }
        JsonValue::Object(migrated)
    } else {
        input
    };
    Ok(TaskMigration {
        input: pi_durable_rs_js::from_value(input).map_err(AbortReason::error)?,
        checkpoint: pi_durable_rs_js::from_value(checkpoint).map_err(AbortReason::error)?,
    })
}

async fn call_phase(task: Running, runtime: Runtime, context: Context) -> Result<(), AbortReason> {
    let made = read_call(&runtime, &task.input, &context)
        .returned()
        .await?;
    if cut_off_too_often(task.restarts, || runtime.settings().restart_limit) {
        return end_cut_off(&runtime, &task, &made, &context)
            .returned()
            .await;
    }
    let tool = if is_unoffered(&task.input) {
        None
    } else {
        resolve_tool(&runtime, &task.input, &made.call.name, &context)
            .returned()
            .await?
    };
    let Some(tool) = tool else {
        match missing_tool(&runtime, &task.input, &made.call.name, &context)
            .returned()
            .await?
        {
            MissingTool::Wait { until } => {
                let sleep = GateSleep {
                    until: Some(until),
                    signals: None,
                };
                return park_at_gate(&runtime, &task.input, &made, None, sleep, &context)
                    .returned()
                    .await;
            }
            MissingTool::Unavailable { message } => {
                let error = harness_error("tool_unavailable", &message);
                return reject(&runtime, &task.input, &made, None, error, &context)
                    .returned()
                    .await;
            }
        }
    };
    let call = resolved_call(made, Some(&tool.name), &context);
    let checked = match prepare(&tool, call_arguments(&task.input, &call.call)) {
        Err(error) => Checked::Invalid { error },
        Ok(args) => {
            let checked = validate(&tool, &call.call, &args);
            // A repair may return arguments nested deeper than a recursive drop has stack for (edits parsed from a
            // string); the schema check refuses those.
            pi_durable_rs_js::drop_deep(args);
            checked
        }
    };
    let args = match checked {
        Checked::Invalid { error } => {
            return reject(
                &runtime,
                &task.input,
                &call,
                Some(&tool),
                invalid(&error),
                &context,
            )
            .returned()
            .await;
        }
        Checked::Valid { args } => args,
    };
    #[derive(Default)]
    struct Gate {
        args: JsonMap,
        block: Option<String>,
        sleep: Option<GateSleep>,
    }
    let gate = Arc::new(Mutex::new(Gate {
        args,
        ..Gate::default()
    }));
    let hook_api: Arc<dyn HookApi> = crate::harness::scheduler::hook_api(&runtime);
    {
        let gate = gate.clone();
        let call = call.clone();
        let runtime = runtime.clone();
        let context = context.clone();
        runtime
            .clone()
            .hooks()
            .each(
                "beforeTool",
                Box::new(move |hooks: &ToolHooks| {
                    let Some(hook) = hooks.before_tool.clone() else {
                        return futures::future::ready(Ok(())).boxed();
                    };
                    let gate = gate.clone();
                    let mut call = call.clone();
                    let runtime = runtime.clone();
                    let hook_api = hook_api.clone();
                    let context = context.clone();
                    async move {
                        {
                            let gate = gate.lock();
                            if gate.block.is_some() || gate.sleep.is_some() {
                                return Ok(());
                            }
                            call.call.arguments = gate.args.clone().into();
                        }
                        match hook(call, hook_api, context).await {
                            Ok(decision) => {
                                let mut gate = gate.lock();
                                if let Some(decision) = decision {
                                    if let Some(block) = decision.block {
                                        gate.block = Some(block);
                                    } else if let Some(sleep) = decision.sleep {
                                        gate.sleep = Some(sleep);
                                    } else if let Some(arguments) = decision.arguments {
                                        gate.args = arguments;
                                    }
                                }
                            }
                            Err(error) => {
                                if runtime.signal().aborted() {
                                    return Err(error);
                                }
                                gate.lock().block = Some(error_message(&error));
                            }
                        }
                        Ok(())
                    }
                    .boxed()
                }),
                None,
            )
            .await?;
    }
    let Gate { args, block, sleep } = std::mem::take(&mut *gate.lock());
    if let Some(block) = block {
        let blocked = harness_error("blocked", &format!("Tool call blocked: {block}"));
        return reject(&runtime, &task.input, &call, Some(&tool), blocked, &context)
            .returned()
            .await;
    }
    if let Some(sleep) = sleep {
        return park_at_gate(&runtime, &task.input, &call, Some(&tool), sleep, &context)
            .returned()
            .await;
    }
    let final_args = match validate(&tool, &call.call, &JsonValue::Object(args)) {
        Checked::Invalid { error } => {
            return reject(
                &runtime,
                &task.input,
                &call,
                Some(&tool),
                invalid(&error),
                &context,
            )
            .returned()
            .await;
        }
        // Strict JSON: repair may set optional properties to undefined, which the slot and checkpoint cannot hold.
        Checked::Valid { args } => args,
    };
    commit_intent(
        &runtime,
        ToolTaskCheckpoint::Execute {
            arguments: final_args.clone(),
            replay: tool.replay.unwrap_or(ToolReplay::Unsafe),
            wake: None,
            checkpoint: None,
            tool: renamed(&task.input, &call),
        },
        &context,
    )
    .returned()
    .await?;
    run(
        &runtime,
        &task.input,
        &call,
        &tool,
        final_args,
        Resumed::default(),
        &context,
    )
    .returned()
    .await
}

/// Woken from a park: resolve the tool again, record intent with the wake, and run `execute()` again. A tool that no
/// longer resolves cannot run or clean up; the call ends `failed`, so what it owns is aborted.
async fn parked_phase(
    task: Running,
    runtime: Runtime,
    context: Context,
) -> Result<(), AbortReason> {
    let (args, checkpoint, resolved, wake) = match &task.state {
        TaskState::Running {
            checkpoint:
                ToolTaskCheckpoint::Parked {
                    arguments,
                    checkpoint,
                    tool,
                    ..
                },
            wake,
        } => (
            arguments.clone(),
            checkpoint.clone(),
            tool.clone(),
            wake.clone(),
        ),
        _ => return Err(plain_error("The parked phase runs at a parked checkpoint")),
    };
    let made = read_call(&runtime, &task.input, &context)
        .returned()
        .await?;
    let call = resolved_call(made, resolved.as_deref(), &context);
    if cut_off_too_often(task.restarts, || runtime.settings().restart_limit) {
        return end_cut_off(&runtime, &task, &call, &context)
            .returned()
            .await;
    }
    let Some(tool) = resolve_tool(&runtime, &task.input, &call.call.name, &context)
        .returned()
        .await?
    else {
        let message = format!("Tool {} is not available", call.call.name);
        runtime.report(
            plain_error(format!(
                "{message}: its parked call {} cannot run again",
                call.call.id
            )),
            None,
        )?;
        let ending = Ending::Failed {
            message: message.clone(),
            reason: None,
        };
        return settle_from_slot(
            &runtime,
            &task.input,
            &call,
            Some(None),
            ending,
            "tool_unavailable",
            &message,
            None,
            &context,
        )
        .returned()
        .await;
    };
    let intent = ToolTaskCheckpoint::Execute {
        arguments: args.clone(),
        replay: tool.replay.unwrap_or(ToolReplay::Unsafe),
        wake: wake.clone(),
        checkpoint: checkpoint.clone(),
        tool: resolved,
    };
    commit_intent(&runtime, intent, &context).returned().await?;
    run(
        &runtime,
        &task.input,
        &call,
        &tool,
        args,
        Resumed {
            wake,
            checkpoint: checkpoint.map(pi_durable_rs_js::DropDeep),
        },
        &context,
    )
    .returned()
    .await
}

/// Recovery after intent: rerun only when the stored and the current policy both say `safe`.
async fn execute_phase(
    task: Running,
    runtime: Runtime,
    context: Context,
) -> Result<(), AbortReason> {
    let (args, replay, wake, checkpoint, resolved) = match task.state.checkpoint() {
        Some(ToolTaskCheckpoint::Execute {
            arguments,
            replay,
            wake,
            checkpoint,
            tool,
        }) => (
            arguments.clone(),
            *replay,
            wake.clone(),
            checkpoint.clone(),
            tool.clone(),
        ),
        _ => {
            return Err(plain_error(
                "The execute phase runs at an execute checkpoint",
            ));
        }
    };
    let made = read_call(&runtime, &task.input, &context)
        .returned()
        .await?;
    let call = resolved_call(made, resolved.as_deref(), &context);
    // Also before an interruption result: its `afterTool` hooks may be what cut the task off.
    if cut_off_too_often(task.restarts, || runtime.settings().restart_limit) {
        return end_cut_off(&runtime, &task, &call, &context)
            .returned()
            .await;
    }
    let tool = resolve_tool(&runtime, &task.input, &call.call.name, &context)
        .returned()
        .await?;
    if let Some(tool) = tool.as_ref()
        && replay == ToolReplay::Safe
        && tool.replay == Some(ToolReplay::Safe)
    {
        // The rerun reports from scratch: clear what the interrupted attempt published, and show the slot running with
        // the arguments it runs with again, as the deferred commit that showed them may have been lost with the crash.
        // A woken run keeps the details and diagnostics earlier runs left, as a park does.
        let task_id = runtime.task_id();
        let conversation_id = runtime.conversation_id();
        let woken = wake.is_some();
        let arguments = args.clone();
        runtime
            .commit(
                Box::new(move |tx, _| {
                    async move {
                        let live = live_doc(tx, conversation_id).await?;
                        if let Some(found) = find_slot(&live, task_id)? {
                            let slot = found_draft(&found);
                            if woken {
                                clear_output(slot)?;
                            } else {
                                clear_progress(slot)?;
                            }
                            slot.set("status", Json::from("running"))
                                .map_err(draft_error)?;
                            if let FoundSlot::Nested { slot } = &found {
                                slot.set("arguments", object_json(&arguments))
                                    .map_err(draft_error)?;
                            }
                        }
                        Ok(None)
                    }
                    .boxed()
                }),
                &context,
                None,
            )
            .await?;
        return run(
            &runtime,
            &task.input,
            &call,
            tool,
            args,
            Resumed {
                wake,
                checkpoint: checkpoint.map(pi_durable_rs_js::DropDeep),
            },
            &context,
        )
        .returned()
        .await;
    }
    // Not cut off too often (checked above), so the hooks and `subject` run.
    let intended = intended_at(&task.input, tool.as_ref(), task.state.checkpoint());
    // A woken run may have restarted external work that nothing will collect now.
    if wake.is_some()
        && let Some(tool) = tool.as_ref()
    {
        cancel(
            &runtime,
            &task.input,
            &call,
            tool,
            &args,
            checkpoint.map(pi_durable_rs_js::DropDeep),
            &context,
        )
        .returned()
        .await?;
    }
    let message = format!(
        "Tool {} was interrupted and may have partially run",
        call.call.name
    );
    // `failed` records cancellation intent, so the call's owned conversations, left unsupervised, are aborted.
    let ending = Ending::Failed {
        message: message.clone(),
        reason: None,
    };
    settle_from_slot(
        &runtime,
        &task.input,
        &call,
        Some(tool.as_ref()),
        ending,
        "interrupted",
        &message,
        intended.as_ref(),
        &context,
    )
    .returned()
    .await
}

async fn abort_phase(task: Running, runtime: Runtime, context: Context) -> Result<(), AbortReason> {
    let checkpoint = task.state.checkpoint().cloned();
    let resolved = checkpoint
        .as_ref()
        .and_then(ToolTaskCheckpoint::resolved_tool);
    let made = read_call(&runtime, &task.input, &context)
        .returned()
        .await?;
    let call = resolved_call(made, resolved, &context);
    let name = &call.call.name;
    // Abandoned after a restart (`TaskOptions.abandonOnRestart`): say whether the call may have run. An unoffered call
    // could not run in any case, and its result says so.
    let (code, message) = if is_unoffered(&task.input) {
        ("tool_unavailable", format!("Tool {name} is not available"))
    } else if task.abort_reason != Some(crate::types::AbortReasonKind::Restart) {
        ("aborted", format!("Tool {name} was aborted"))
    } else {
        match &checkpoint {
            Some(ToolTaskCheckpoint::Execute { .. }) => (
                "interrupted",
                format!("Tool {name} was interrupted by a restart and may have partially run"),
            ),
            Some(ToolTaskCheckpoint::Parked { .. }) => (
                "abandoned",
                format!("Tool {name} was parked: its caller ended with a restart"),
            ),
            _ => (
                "abandoned",
                format!("Tool {name} was not started: its caller ended with a restart"),
            ),
        }
    };
    let tool = tool_for_limits(&runtime, &task.input, name, &context)
        .returned()
        .await;
    // The scheduler faults the task without a result when its last abort attempt is cut off. That attempt skips the
    // hooks, which may be what cuts it off, and `subject` with them.
    let hooks = if f64::from(task.restarts.unwrap_or(0)) < runtime.settings().restart_limit - 1.0 {
        Some(tool.as_ref())
    } else {
        None
    };
    let intended = intended_at(&task.input, hooks.flatten(), checkpoint.as_ref());
    // External work may be live while no code of the tool runs: parked, or woken and cut off before it parked again.
    // The scheduler ends an abort handler cut off `restartLimit` times itself, so `cancel` cannot keep it from ending.
    let parked = match &checkpoint {
        Some(ToolTaskCheckpoint::Parked {
            arguments,
            checkpoint,
            ..
        }) => Some((arguments.clone(), checkpoint.clone())),
        Some(ToolTaskCheckpoint::Execute {
            arguments,
            wake: Some(_),
            checkpoint,
            ..
        }) => Some((arguments.clone(), checkpoint.clone())),
        _ => None,
    };
    if let Some((arguments, parked_checkpoint)) = parked {
        if let Some(tool) = tool.as_ref() {
            cancel(
                &runtime,
                &task.input,
                &call,
                tool,
                &arguments,
                parked_checkpoint.map(pi_durable_rs_js::DropDeep),
                &context,
            )
            .returned()
            .await?;
        } else {
            runtime.report(
                plain_error(format!(
                    "Tool {name} is not available: its parked call {} was not cancelled",
                    call.call.id
                )),
                None,
            )?;
        }
    }
    settle_from_slot(
        &runtime,
        &task.input,
        &call,
        hooks,
        Ending::Aborted,
        code,
        &message,
        intended.as_ref(),
        &context,
    )
    .returned()
    .await
}

/// Park the call at its gates, before it runs: the task sleeps at `call`, its slot
/// `sleeping`, and every wake runs the whole phase again. A sleep the commit refuses (no `until` or signals, a used
/// key, a bad deadline) ends the call `invalid_park`, through `afterTool`.
async fn park_at_gate(
    runtime: &Runtime,
    input: &ToolTaskInput,
    call: &ToolHookCall,
    tool: Option<&ToolRegistration>,
    GateSleep { until, signals }: GateSleep,
    context: &Context,
) -> Result<(), AbortReason> {
    let task_id = runtime.task_id();
    let conversation_id = runtime.conversation_id();
    let committed = runtime
        .commit(
            Box::new(move |tx, _| {
                async move {
                    let live = live_doc(tx, conversation_id).await?;
                    if let Some(slot) = tool_slot(&live, task_id)? {
                        slot.set("status", Json::from("sleeping"))
                            .map_err(draft_error)?;
                    }
                    Ok(Some(NextTaskState::sleeping(
                        ToolTaskCheckpoint::Call,
                        until,
                        signals,
                    )))
                }
                .boxed()
            }),
            context,
            None,
        )
        .await;
    if let Err(error) = committed {
        // A close seals the Session before it signals the run.
        if runtime.signal().aborted() || close_signal(&runtime.signal()).aborted() {
            return Err(error);
        }
        let invalid = harness_error(
            "invalid_park",
            &format!(
                "Tool call {} cannot wait at its gates: {}",
                call.call.id,
                error_message(&error)
            ),
        );
        return reject(runtime, input, call, tool, invalid, context)
            .returned()
            .await;
    }
    Ok(())
}

/// Whether a sleeping task is a tool call parked at its gates, before its intent: the
/// registry, and every open, wake it, so the gates installed then decide.
pub fn gated_call(record: &TaskRecord) -> bool {
    record.kind == TOOL_TASK.definition.name
        && matches!(&record.state, TaskState::Sleeping { checkpoint, .. } if phase_of(checkpoint) == Some("call"))
}

/// Whether a task's `abandonOnRestart` children survive a restart: it is a tool call that was
/// not cut off while running, parked or not started yet, whatever its status.
pub fn keeps_children(record: &TaskRecord) -> bool {
    if record.kind != TOOL_TASK.definition.name {
        return false;
    }
    // A tool task's checkpoint; absent once it holds or has its outcome.
    let phase = record.state.checkpoint().and_then(phase_of);
    matches!(phase, Some("call" | "parked"))
}

fn phase_of(checkpoint: &JsonValue) -> Option<&str> {
    checkpoint.get("phase").and_then(JsonValue::as_str)
}

/// Record intent: the slot shows the call `running` (and a nested call the arguments it runs with), stored like
/// progress (`PROGRESS_COMMIT`), so parallel calls of one round share no immediate write to `pi.live`; then the
/// `execute` checkpoint, durable before the tool runs.
async fn commit_intent(
    runtime: &Runtime,
    intent: ToolTaskCheckpoint,
    context: &Context,
) -> Result<(), AbortReason> {
    let task_id = runtime.task_id();
    let conversation_id = runtime.conversation_id();
    let (arguments, renamed) = match &intent {
        ToolTaskCheckpoint::Execute {
            arguments, tool, ..
        } => (arguments.clone(), tool.clone()),
        _ => (JsonMap::new(), None),
    };
    runtime
        .commit(
            Box::new(move |tx, _| {
                async move {
                    let live = live_doc(tx, conversation_id).await?;
                    if let Some(found) = find_slot(&live, task_id)? {
                        found_draft(&found)
                            .set("status", Json::from("running"))
                            .map_err(draft_error)?;
                        // Assigned whole: an equal value records no change, and a rerun corrects what an earlier attempt
                        // showed.
                        if let FoundSlot::Nested { slot } = &found {
                            slot.set("arguments", object_json(&arguments))
                                .map_err(draft_error)?;
                            if let Some(name) = &renamed {
                                slot.set("name", Json::from(name.as_str()))
                                    .map_err(draft_error)?;
                            }
                        }
                    }
                    Ok(None)
                }
                .boxed()
            }),
            context,
            Some(PROGRESS_COMMIT),
        )
        .await?;
    runtime
        .commit(
            Box::new(move |_, _| {
                futures::future::ready(Ok(Some(NextTaskState::Running { checkpoint: intent })))
                    .boxed()
            }),
            context,
            None,
        )
        .await
}

/// End a call cut off `settings.restartLimit` times in a row with an error result, built from the slot
/// like an interrupted call's, instead of running it again. `failed`, like an interruption, so its owned work is
/// aborted.
async fn end_cut_off(
    runtime: &Runtime,
    task: &Running,
    call: &ToolHookCall,
    context: &Context,
) -> Result<(), AbortReason> {
    let message = format!(
        "Tool {} was interrupted {}; it is not run again",
        call.call.name,
        cut_off_count(task.restarts)
    );
    let ending = Ending::Failed {
        message: message.clone(),
        reason: Some("restart_limit".into()),
    };
    // Past the limit the hooks may be what keeps cutting the task off (`salvageable`), and so may the tool's own code:
    // no `subject` then either.
    let tool = if salvageable(task.restarts, runtime.settings().restart_limit) {
        Some(
            tool_for_limits(runtime, &task.input, &call.call.name, context)
                .returned()
                .await,
        )
    } else {
        None
    };
    let hooks = tool.as_ref().map(Option::as_ref);
    let intended = intended_at(&task.input, hooks.flatten(), task.state.checkpoint());
    settle_from_slot(
        runtime,
        &task.input,
        call,
        hooks,
        ending,
        "restart_limit",
        &message,
        intended.as_ref(),
        context,
    )
    .returned()
    .await
}

/// What a nested call settling from its checkpoint was to run ([`intended_of`]); none before intent (`call`).
fn intended_at(
    input: &ToolTaskInput,
    tool: Option<&ToolRegistration>,
    checkpoint: Option<&ToolTaskCheckpoint>,
) -> Option<Intended> {
    match checkpoint? {
        ToolTaskCheckpoint::Call => None,
        ToolTaskCheckpoint::Execute { arguments, .. }
        | ToolTaskCheckpoint::Parked { arguments, .. } => intended_of(input, tool, arguments),
    }
}

/// What a nested call's tool's `subject()` reads: the tool's name and `subject`, and the call's final arguments (its
/// recorded intent). None for a model-issued call, without the tool, or for a tool without `subject`.
fn intended_of(
    input: &ToolTaskInput,
    tool: Option<&ToolRegistration>,
    args: &JsonMap,
) -> Option<Intended> {
    let tool = tool?;
    if !matches!(input, ToolTaskInput::Nested { .. }) {
        return None;
    }
    Some(Intended {
        name: tool.name.clone(),
        subject: tool.subject.clone()?,
        args: args.clone(),
    })
}

/// Settle a result the Harness decided in the `call` phase, without running the tool: the tool did not resolve, the
/// arguments are invalid, or `beforeTool` blocked the call. `afterTool` applies as to an executed call's result.
async fn reject(
    runtime: &Runtime,
    input: &ToolTaskInput,
    call: &ToolHookCall,
    tool: Option<&ToolRegistration>,
    result: ToolExecutionResult,
    context: &Context,
) -> Result<(), AbortReason> {
    let settled = after_harness_result(runtime, input, call, tool, result, None, context)
        .returned()
        .await?;
    // Before intent: nothing ran, so no subject.
    settle(
        runtime,
        input,
        call,
        Ending::Completed,
        settled,
        None,
        context,
        None,
    )
    .returned()
    .await
}

/// Settle an error result built from the call's slot (`fromSlot`): an interruption, the restart limit, or an abort.
/// The tool is not running, so the slot read before the commit is still current when it commits. With `hooks`, the
/// result passes `afterTool` and is bounded with the limits of the tool it holds (the defaults when it is `None`);
/// without, it is settled as built, when the hooks may be what cuts the task off.
#[allow(
    clippy::too_many_arguments,
    reason = "the call needs every one of them"
)]
async fn settle_from_slot(
    runtime: &Runtime,
    input: &ToolTaskInput,
    call: &ToolHookCall,
    hooks: Option<Option<&ToolRegistration>>,
    ending: Ending,
    code: &str,
    message: &str,
    intended: Option<&Intended>,
    context: &Context,
) -> Result<(), AbortReason> {
    let live = runtime
        .snapshot(
            &LIVE_DOC.erased(),
            DocArgs::owned(runtime.conversation_id()),
            context,
        )
        .await?;
    let slot = live
        .as_ref()
        .and_then(|live| snapshot_slot(live, runtime.task_id()));
    let FromSlot { result, truncation } = from_slot(slot.as_ref(), code, message);
    let settled = match hooks {
        Some(tool) => {
            after_harness_result(runtime, input, call, tool, result, truncation, context)
                .returned()
                .await?
        }
        None => match truncation {
            None => result,
            Some(truncation) => {
                let mut diagnostics = result.diagnostics.clone().unwrap_or_default();
                diagnostics.push(truncation);
                ToolExecutionResult {
                    diagnostics: Some(diagnostics),
                    ..result
                }
            }
        },
    };
    settle(
        runtime, input, call, ending, settled, intended, context, None,
    )
    .returned()
    .await
}

/// The tool whose output limits bound a hooks' result: the called tool, or none when it, or the agent, fails to
/// resolve, and for an unoffered call, which never resolves its name.
async fn tool_for_limits(
    runtime: &Runtime,
    input: &ToolTaskInput,
    name: &str,
    context: &Context,
) -> Option<ToolRegistration> {
    if is_unoffered(input) {
        return None;
    }
    // `return resolveTool(...).catch(() => undefined)`: the `catch` settles a microtask after `resolveTool()`, and this
    // function's promise adopts it a microtask after that, as `resolveTool()` awaits the agent before it settles.
    let tool = resolve_tool(runtime, input, name, context)
        .await
        .ok()
        .flatten();
    microtask().await;
    microtask().await;
    tool
}

/// A model-issued call to a tool its request did not offer.
fn is_unoffered(input: &ToolTaskInput) -> bool {
    matches!(
        input,
        ToolTaskInput::Model {
            unoffered: Some(true),
            ..
        }
    )
}

/// The called tool: among the tools the model is offered for a model-issued call, else among those tools may call, by
/// its exact name; for a call naming a namespace's tool that may still arrive (the input's `namespace`), among that
/// namespace's tools by `find_tool_named`, as code mode matches the members scripts write.
async fn resolve_tool(
    runtime: &Runtime,
    input: &ToolTaskInput,
    name: &str,
    context: &Context,
) -> Result<Option<ToolRegistration>, AbortReason> {
    let agent = runtime.agent(context).await?;
    Ok(match input {
        ToolTaskInput::Model { .. } => agent.tools.iter().find(|tool| tool.name == name),
        ToolTaskInput::Nested {
            namespace: None, ..
        } => agent.callable.iter().find(|tool| tool.name == name),
        ToolTaskInput::Nested {
            namespace: Some(namespace),
            ..
        } => find_tool_named(tools_under(&agent.callable, namespace), name, |tool| {
            tool.name.as_str()
        }),
    }
    .cloned())
}

/// The tools named `<namespace>__<tool>`.
fn tools_under<'a>(
    tools: &'a [ToolRegistration],
    namespace: &str,
) -> impl Iterator<Item = &'a ToolRegistration> {
    let prefix = format!("{namespace}__");
    tools
        .iter()
        .filter(move |tool| tool.name.starts_with(&prefix))
}

/// The call as it runs: named after the tool it resolved to, when that is not the name it was made with.
fn resolved_call(mut call: ToolHookCall, tool: Option<&str>, context: &Context) -> ToolHookCall {
    let Some(tool) = tool.filter(|tool| *tool != call.call.name) else {
        return call;
    };
    let mut attributes = SpanAttributes::new();
    attributes.insert("tool.name".into(), tool.into());
    context.telemetry().set_attributes(&attributes);
    call.call.name = tool.to_owned();
    call
}

/// A checkpoint's `tool`: the name the call runs under, when it is not the one the call was made with.
fn renamed(input: &ToolTaskInput, call: &ToolHookCall) -> Option<String> {
    match input {
        ToolTaskInput::Nested { call: made, .. } if made.name != call.call.name => {
            Some(call.call.name.clone())
        }
        _ => None,
    }
}

/// Why a call's tool did not resolve, or until when the call waits for it.
enum MissingTool {
    Wait { until: f64 },
    Unavailable { message: String },
}

/// How long a nested call waits for a pending namespace's tool, in ms.
const PENDING_TOOL_WAIT_MS: f64 = 60_000.0;

/// The memo of when a nested call stops waiting for its tool.
const PENDING_UNTIL: &str = "pi.tool.pendingUntil";

/// Tools a missing tool's message lists of its namespace.
const MISSING_TOOL_LIST: usize = 10;

/// Why a call's tool did not resolve, or until when the call waits for it: a call naming a tool of a pending namespace
/// (`ToolNamespace::pending`: its tools may still arrive) waits a minute at most from its first wait, waking at every
/// registry change to resolve again. The message tells a namespace still connecting from one without such a tool.
async fn missing_tool(
    runtime: &Runtime,
    input: &ToolTaskInput,
    name: &str,
    context: &Context,
) -> Result<MissingTool, AbortReason> {
    let unavailable = format!("Tool {name} is not available");
    let ToolTaskInput::Nested {
        namespace: Some(namespace),
        ..
    } = input
    else {
        return Ok(MissingTool::Unavailable {
            message: unavailable,
        });
    };
    let agent = runtime.agent(context).await?;
    if pending_namespaces(&agent.extensions).contains(namespace) {
        let candidate = runtime.now()? + PENDING_TOOL_WAIT_MS;
        let until = runtime
            .memo_or(PENDING_UNTIL, JsonValue::from(candidate), context)
            .await?
            .as_f64()
            .unwrap_or(candidate);
        if runtime.now()? < until {
            return Ok(MissingTool::Wait { until });
        }
        return Ok(MissingTool::Unavailable {
            message: format!("{unavailable}: {namespace} is still connecting after a minute"),
        });
    }
    let tools: Vec<&str> = tools_under(&agent.callable, namespace)
        .map(|tool| tool.name.as_str())
        .collect();
    if tools.is_empty() {
        return Ok(MissingTool::Unavailable {
            message: format!("{unavailable}: {namespace} has no tools"),
        });
    }
    let mut listed = tools[..tools.len().min(MISSING_TOOL_LIST)].join(", ");
    if tools.len() > MISSING_TOOL_LIST {
        listed.push_str(", ...");
    }
    Ok(MissingTool::Unavailable {
        message: format!("{unavailable}: {namespace} has no such tool. Its tools: {listed}"),
    })
}

/// The tool's output limits, the defaults filled in; all defaults when the tool did not resolve.
fn output_limits(tool: Option<&ToolRegistration>) -> OutputLimits {
    let limits = tool.and_then(|tool| tool.output_limits);
    OutputLimits {
        max_bytes: limits
            .and_then(|limits| limits.max_bytes)
            .map_or(DEFAULT_MAX_BYTES, limit),
        max_lines: limits
            .and_then(|limits| limits.max_lines)
            .map_or(DEFAULT_MAX_LINES, limit),
        retain: match limits.and_then(|limits| limits.retain) {
            Some(OutputRetain::Tail) => Retain::Tail,
            _ => Retain::Head,
        },
    }
}

/// A limit given as a JavaScript number: `Infinity` keeps everything.
fn limit(value: f64) -> usize {
    if value.is_finite() {
        value.max(0.0) as usize
    } else {
        usize::MAX / 2
    }
}

/// The call: from the input for a nested call, which hooks see with its parent, else from the assistant entry.
async fn read_call(
    runtime: &Runtime,
    input: &ToolTaskInput,
    context: &Context,
) -> Result<ToolHookCall, AbortReason> {
    let (assistant, call_id) = match input {
        ToolTaskInput::Nested {
            parent,
            parent_call_id,
            call,
            ..
        } => {
            let call = call.tool_call();
            set_call_attributes(context, &call);
            return Ok(ToolHookCall {
                call,
                parent: Some(ToolCallParent {
                    task_id: *parent,
                    call_id: parent_call_id.clone(),
                }),
            });
        }
        ToolTaskInput::Model {
            assistant, call_id, ..
        } => (*assistant, call_id),
    };
    let entry = runtime.entry(assistant, context).await?;
    let entry = entry.filter(|entry| entry.kind == "pi.assistant");
    let call = entry
        .as_ref()
        .and_then(|entry| entry.model.as_ref())
        .and_then(|model| model.first())
        .and_then(|message| match message {
            Message::Assistant(message) => {
                message.content.iter().find_map(|content| match content {
                    AssistantContent::ToolCall(call) if &call.id == call_id => Some(call.clone()),
                    _ => None,
                })
            }
            _ => None,
        });
    let Some(call) = call else {
        return Err(plain_error(format!(
            "Entry {assistant} has no tool call {call_id}"
        )));
    };
    set_call_attributes(context, &call);
    Ok(ToolHookCall { call, parent: None })
}

fn set_call_attributes(context: &Context, call: &ToolCall) {
    let mut attributes = SpanAttributes::new();
    attributes.insert("tool.name".into(), call.name.as_str().into());
    attributes.insert("tool.call_id".into(), call.id.as_str().into());
    context.telemetry().set_attributes(&attributes);
}

/// Arguments, or why they are invalid.
enum Checked {
    Valid { args: JsonMap },
    Invalid { error: String },
}

/// The arguments the call was made with: a nested call's as its caller passed them, which may be any JSON value.
fn call_arguments(input: &ToolTaskInput, call: &ToolCall) -> JsonValue {
    match input {
        ToolTaskInput::Nested { call, .. } => call.arguments.clone(),
        ToolTaskInput::Model { .. } => call.arguments.to_value(),
    }
}

/// The call's arguments as repaired by the tool; a throwing repair makes them invalid.
fn prepare(tool: &ToolRegistration, args: JsonValue) -> Result<JsonValue, String> {
    let Some(repair) = &tool.prepare_arguments else {
        return Ok(args);
    };
    let repaired = repair(&args).map_err(|error| error_message(&error));
    pi_durable_rs_js::drop_deep(args);
    repaired
}

/// Arguments validated and coerced against the implementation's schema.
fn validate(tool: &ToolRegistration, call: &ToolCall, args: &JsonValue) -> Checked {
    match validate_tool_argument_value(&tool.tool(), call, args) {
        Ok(JsonValue::Object(args)) => Checked::Valid { args },
        Ok(other) => Checked::Invalid {
            error: format!(
                "Tool {} arguments are not an object: {}",
                tool.name,
                pi_durable_rs_js::stringify(&other)
            ),
        },
        Err(error) => Checked::Invalid {
            error: error.to_string(),
        },
    }
}

fn invalid(message: &str) -> ToolExecutionResult {
    harness_error("invalid_arguments", message)
}

/// Takes the details and structured output that nest more than `MAX_DEPTH` levels deep out of the result `execute()`
/// returned, before anything clones it; `final_result` goes on with them. A park's checkpoint stays: `ToolPark` holds
/// it in a `pi_durable_rs_js::DropDeep`, and `park()` handles it.
fn take_too_deep(returned: &mut ToolReturn) -> DeepValues {
    let mut deep = DeepValues::default();
    if let ToolReturn::Result(result) = returned {
        deep.take_from(result);
    }
    deep
}

/// What a running tool reported through its api: output, the last details, and diagnostics.
struct Reported {
    output: OutputBuffer,
    limits: OutputLimits,
    diagnostics: Vec<ToolDiagnostic>,
    details: Option<JsonValue>,
    /// Counts `details()` calls, which tell a new details value from the last.
    details_version: u64,
}

/// What a run of `execute()` starts from after a park: why it woke, and what the call last parked with.
#[derive(Debug, Clone, Default)]
struct Resumed {
    wake: Option<WakeReason>,
    /// In a `DropDeep`: a cleanup `cancel` gets a checkpoint the park's commit could not copy.
    checkpoint: Option<pi_durable_rs_js::DropDeep>,
}

/// Execute with the resolved implementation, then settle its result or park the call.
async fn run(
    runtime: &Runtime,
    input: &ToolTaskInput,
    call: &ToolHookCall,
    tool: &ToolRegistration,
    args: JsonMap,
    resumed: Resumed,
    context: &Context,
) -> Result<(), AbortReason> {
    let intended = intended_of(input, Some(tool), &args);
    let attempt = start_attempt(runtime, input, call, tool, resumed, false, context)
        .returned()
        .await?;
    let mut ending = Ending::Completed;
    // Execution time of this attempt, for a record without `startedAt` (`settle()`).
    let mut measured: Option<f64> = None;
    let executed: Result<ToolReturn, AbortReason> = async {
        let env = runtime.env(context).await?;
        *attempt.env.lock() = env;
        let started_at = pi_durable_rs_js::globals::performance_now();
        let returned = (tool.execute)(
            JsonValue::Object(args.clone()),
            attempt.clone(),
            context.clone(),
        )
        .await;
        // Awaiting a finished future takes no turn, so take one microtask here: every tool (bash, read, code mode, a
        // scenario's tool) then resumes one microtask after its body returns or throws, the order the scenario
        // fixtures record. A microtask of the core,
        // not `yield_now`, which there waits for the core's whole queue.
        crate::session::core_thread::microtask().await;
        measured = Some((pi_durable_rs_js::globals::performance_now() - started_at).round());
        returned
    }
    .await;
    let mut returned = match executed {
        Ok(returned) => returned,
        Err(error) => {
            if runtime.signal().aborted() {
                attempt.ended.store(true, Ordering::SeqCst);
                // `await attempt.progress.stop()`: `stop()` settles a microtask after the call also with no commit in
                // flight, as its wait for the commit in flight takes one (`promise`), and the caller resumes a
                // microtask later.
                for waiter in promise(attempt.progress.stop()).returned().await? {
                    let _ = waiter.send(Err(error.clone()));
                }
                return Err(error);
            }
            // A throw, from `execute()` or from building the environment, ends the task `failed`, which cancels what
            // the call owned; it no longer supervises it. The error text is already in the result.
            ending = Ending::Failed {
                message: format!("Tool {} threw", call.call.name),
                reason: None,
            };
            ToolReturn::Result(ToolExecutionResult {
                is_error: Some(true),
                diagnostics: Some(vec![tool_diagnostic("tool_error", &error_message(&error))]),
                ..ToolExecutionResult::default()
            })
        }
    };
    // Values nested too deep to copy, taken out before anything clones them.
    let deep = take_too_deep(&mut returned);
    // Details still waiting for a progress commit settle with the next commit, the park's or the result's.
    let pending = attempt.end().await?;
    let settled: Result<bool, AbortReason> = async {
        if let ToolReturn::Park(park_value) = &returned {
            let invalid = park(
                runtime,
                input,
                call,
                tool,
                &args,
                park_value.clone(),
                &attempt,
                context,
            )
            .returned()
            .await?;
            let Some(invalid) = invalid else {
                return Ok(true);
            };
            returned = ToolReturn::Result(harness_error(
                "invalid_park",
                &format!(
                    "Tool {} returned an invalid park: {invalid}",
                    call.call.name
                ),
            ));
            ending = Ending::Failed {
                message: format!("Tool {} returned an invalid park", call.call.name),
                reason: None,
            };
        }
        let ToolReturn::Result(result) = returned.clone() else {
            unreachable!("a park was handled above")
        };
        let reported = attempt.reported.clone();
        let settled = final_result(runtime, input, call, tool, result, deep, &reported, context)
            .returned()
            .await?;
        settle(
            runtime,
            input,
            call,
            ending.clone(),
            settled,
            intended.as_ref(),
            context,
            Some(Executed {
                measured,
                structured: tool.structured_output_schema.is_some(),
            }),
        )
        .returned()
        .await?;
        Ok(false)
    }
    .await;
    match settled {
        Ok(_) => {
            for waiter in pending {
                let _ = waiter.send(Ok(()));
            }
            Ok(())
        }
        Err(error) => {
            for waiter in pending {
                let _ = waiter.send(Err(error.clone()));
            }
            Err(error)
        }
    }
}

/// A nested call admission in flight: the commit that creates or finds its task.
type Admission = Shared<BoxFuture<'static, Result<TaskId, AbortReason>>>;
/// The commit of the `MADE_NESTED_CALLS` memo in flight.
type MadeNestedMemo = Shared<BoxFuture<'static, Result<(), AbortReason>>>;

/// One run of a tool's code (`execute()` or `cancel`): its api, what it reported, and its progress commits.
pub struct Api {
    runtime: Runtime,
    call: ToolHookCall,
    caller: ToolCaller,
    resumed: Resumed,
    limits: OutputLimits,
    reported: Arc<Mutex<Reported>>,
    progress: Arc<Progress>,
    /// The core the attempt started on, where its progress commits start (`with_progress`).
    core: Option<CoreHandle>,
    /// Built for this run with `HarnessOptions.env`, so a rerun after recovery gets the conversation's at that time.
    env: Mutex<Option<Arc<dyn ExecutionEnv>>>,
    /// Set once the code returned: the api then throws, and no nested call is admitted.
    ended: AtomicBool,
    /// Nested call admissions this attempt started; its end waits for them, so settlement sees every nested call.
    admissions: Mutex<Vec<Admission>>,
    /// A caller that can rerun reattaches to its nested calls and child tasks after a restart; any other caller never
    /// resumes, so they are abandoned (`TaskOptions.abandonOnRestart`).
    resumes: bool,
    /// Default keys: the order of this attempt's calls, so a rerun that calls in the same order reattaches.
    sequence: AtomicU64,
    /// This attempt's commit of the `MADE_NESTED_CALLS` memo.
    made_nested_memo: Arc<Mutex<Option<MadeNestedMemo>>>,
    /// The parks the run's base returned (`[BASE_PARKS]`).
    base_parks: BaseParks,
    /// A `cancel` run: it starts no nested calls or tasks.
    in_cancel: bool,
}

impl Api {
    fn assert_live(&self) -> Result<(), AbortReason> {
        if self.ended.load(Ordering::SeqCst) {
            return Err(plain_error(format!(
                "Tool call {} has settled",
                self.call.call.id
            )));
        }
        Ok(())
    }

    fn refuse_in_cancel(&self) -> Result<(), AbortReason> {
        if self.in_cancel {
            return Err(plain_error(format!(
                "Tool {} cannot start nested calls or tasks in cancel",
                self.call.call.name
            )));
        }
        Ok(())
    }

    fn after_wake_error(&self) -> AbortReason {
        plain_error(format!(
            "Tool call {} needs explicit keys after a wake",
            self.call.call.id
        ))
    }

    /// The next position, for a nested call made without a key; after a wake a position may mean another call.
    fn default_key(&self) -> Result<String, AbortReason> {
        if self.resumed.wake.is_some() {
            return Err(self.after_wake_error());
        }
        Ok((self.sequence.fetch_add(1, Ordering::SeqCst) + 1).to_string())
    }

    /// Run a call into `progress` as the tool may make it, from any thread: a host's tool or environment may report
    /// output from a thread of its own. It marks on the Session's core: at once on the
    /// core, and from another thread as a call on the core that the caller waits for, so the commit and the timer a
    /// mark starts run on the core and never on the caller's runtime, which may have none. Once the core stopped, the
    /// mark runs on the caller's thread and its commit starts through the core's spawner, which drops it.
    fn with_progress<R: Send + 'static>(
        &self,
        call: impl FnOnce(&Arc<Progress>) -> R + Send + 'static,
    ) -> R {
        let progress = self.progress.clone();
        match &self.core {
            Some(core) => core.call_sync(move || call(&progress)),
            None => call(&progress),
        }
    }

    /// End the attempt: let admitted nested calls commit, end the output, and stop progress; returns its waiters.
    /// Fails when the last progress commit failed and reporting its error failed too.
    async fn end(&self) -> Result<Vec<ProgressWaiter>, AbortReason> {
        self.ended.store(true, Ordering::SeqCst);
        // No admission starts after `ended`; let those underway commit, so settlement aborts and lists their calls.
        let admissions = std::mem::take(&mut *self.admissions.lock());
        // `await Promise.allSettled(admissions)` takes a microtask also with none underway.
        promise(futures::future::join_all(admissions)).await;
        self.reported.lock().output.end();
        // `return progress.stop()`: `stop()` settles a microtask after the call also with no commit in flight, as its
        // wait for the commit in flight takes one (`promise`), and the caller resumes once `end()`'s promise adopted
        // it.
        adopted(promise(self.progress.stop()).returned()).await
    }

    /// Start or find nested call `name`, as `executeTool()` does before it waits.
    async fn start_nested(
        &self,
        name: &str,
        tool_args: JsonValue,
        call_context: &Context,
        options: NestedCallOptions,
    ) -> Result<Arc<NestedCall>, AbortReason> {
        self.refuse_in_cancel()?;
        self.assert_live()?;
        let key = match &options.key {
            Some(key) => key.clone(),
            None => self.default_key()?,
        };
        if let Some(key) = &options.key {
            check_key(key)?;
        }
        // The memo first, once per attempt; a failed one is tried again by the next call.
        let memo = {
            let mut slot = self.made_nested_memo.lock();
            slot.get_or_insert_with(|| {
                let runtime = self.runtime.clone();
                let context = call_context.clone();
                let slot = self.made_nested_memo.clone();
                spawn_on_core(async move {
                    let memo = runtime
                        .memo_or(MADE_NESTED_CALLS, JsonValue::Bool(true), &context)
                        .await;
                    match memo {
                        Ok(_) => Ok(()),
                        Err(error) => {
                            *slot.lock() = None;
                            Err(error)
                        }
                    }
                })
                .map(joined)
                .boxed()
                .shared()
            })
            .clone()
        };
        // Registered now, so the attempt's end waits for it.
        let admission = {
            let runtime = self.runtime.clone();
            let parent_call_id = self.call.call.id.clone();
            let name = name.to_owned();
            let key = key.clone();
            let progress = options.progress;
            let namespace = options.namespace.clone();
            let abandon_on_restart = !self.resumes;
            let context = call_context.clone();
            spawn_on_core(async move {
                memo.await?;
                start_nested_call(
                    &runtime,
                    &parent_call_id,
                    &name,
                    tool_args,
                    StartNestedCallOptions {
                        key,
                        progress,
                        namespace,
                        abandon_on_restart,
                    },
                    &context,
                )
                .await
            })
            .map(joined)
            .boxed()
            .shared()
        };
        self.admissions.lock().push(admission.clone());
        let id = admission.await?;
        Ok(Arc::new(NestedCall {
            runtime: self.runtime.clone(),
            task_id: id,
            name: name.to_owned(),
            key,
        }))
    }
}

/// The outcome of a spawned future, a panic as an error.
fn joined<T>(
    joined: Result<Result<T, AbortReason>, tokio::task::JoinError>,
) -> Result<T, AbortReason> {
    joined.unwrap_or_else(|error| Err(plain_error(error.to_string())))
}

/// A nested call `executeTool()` started.
struct NestedCall {
    runtime: Runtime,
    task_id: TaskId,
    name: String,
    key: String,
}

impl NestedToolCall for NestedCall {
    fn task_id(&self) -> TaskId {
        self.task_id
    }

    fn result<'a>(
        &'a self,
        context: &'a Context,
    ) -> BoxFuture<'a, Result<NestedToolExecutionResult, AbortReason>> {
        start_now(async move {
            let settled = self.runtime.wait_for_task(self.task_id, context).await?;
            let stored = self
                .runtime
                .snapshot(
                    &NESTED_CALL_DOC.erased(),
                    DocArgs {
                        owner: Some(crate::types::Id::get(self.runtime.task_id())),
                        key: Some(self.key.clone()),
                    },
                    context,
                )
                .await?
                .and_then(|state| state.get("result").map(Json::to_value));
            // A copy the tool may change; a nested call the scheduler faulted or orphaned stored none.
            match stored {
                None => Ok(fallback_result(
                    self.task_id,
                    &self.name,
                    settled.state.outcome(),
                )),
                Some(stored) => pi_durable_rs_js::from_value(stored).map_err(AbortReason::error),
            }
        })
    }
}

impl DocumentReader for Api {
    fn snapshot(
        &self,
        token: &AnyDocToken,
        args: DocArgs,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<JsonObject>, AbortReason>> {
        self.runtime.snapshot(token, args, context)
    }

    fn snapshot_as_of(
        &self,
        token: &AnyDocToken,
        args: DocArgs,
        at: EntryId,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<JsonObject>, AbortReason>> {
        self.runtime.snapshot_as_of(token, args, at, context)
    }
}

impl DocumentObserver for Api {
    fn watch_doc(
        &self,
        token: &AnyDocToken,
        args: DocArgs,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<DocumentWatch>, AbortReason>> {
        self.runtime.watch_doc(token, args, context)
    }
}

impl ParkCarrier for Api {
    fn base_parks(&self) -> Option<BaseParks> {
        Some(self.base_parks.clone())
    }
}

impl ToolExecutionApi for Api {
    fn task_id(&self) -> TaskId {
        self.runtime.task_id()
    }

    fn conversation_id(&self) -> ConversationId {
        self.runtime.conversation_id()
    }

    fn call_id(&self) -> &str {
        &self.call.call.id
    }

    fn caller(&self) -> ToolCaller {
        self.caller
    }

    fn wake(&self) -> Option<WakeReason> {
        self.resumed.wake.clone()
    }

    fn checkpoint(&self) -> Option<JsonValue> {
        self.resumed
            .checkpoint
            .as_deref()
            .map(pi_durable_rs_js::depth::clone_value)
    }

    fn registry(&self) -> Arc<dyn RegistrySnapshot> {
        self.runtime.registry()
    }

    fn agent<'a>(&'a self, context: &'a Context) -> BoxFuture<'a, Result<Agent, AbortReason>> {
        self.runtime.agent(context)
    }

    fn models(&self) -> Arc<dyn Models> {
        self.runtime.models()
    }

    fn env(&self) -> Option<Arc<dyn ExecutionEnv>> {
        self.env.lock().clone()
    }

    fn now(&self) -> Result<f64, AbortReason> {
        self.runtime.now()
    }

    fn output(
        &self,
        chunk: OutputChunk<'_>,
        skipped: Option<ShellOutputSkip>,
    ) -> Result<(), AbortReason> {
        self.assert_live()?;
        let chunk = match chunk {
            OutputChunk::Text(text) => pi_durable_rs_chord::output::OutputChunk::Text(text),
            OutputChunk::Bytes(bytes) => pi_durable_rs_chord::output::OutputChunk::Bytes(bytes),
        };
        let skipped = skipped.map(|skipped| pi_durable_rs_chord::output::OutputSkip {
            bytes: skipped.bytes as usize,
            newlines: skipped.newlines as usize,
            ends_with_newline: skipped.ends_with_newline,
        });
        let accepted = self
            .reported
            .lock()
            .output
            .push(chunk, skipped)
            .map_err(|error| plain_error(error.to_string()))?;
        if accepted {
            self.with_progress(|progress| progress.mark());
        }
        Ok(())
    }

    fn output_window(&self) -> Option<ShellOutputWindow> {
        (self.limits.retain == Retain::Tail).then(|| ShellOutputWindow {
            max_bytes: self.limits.max_bytes as f64,
            max_lines: self.limits.max_lines as f64,
            min_interval_ms: self.runtime.settings().progress.output_interval_ms,
            bytes_per_second: PROGRESS_BYTES_PER_SECOND,
        })
    }

    fn retained_output(&self) -> Result<RetainedOutput, AbortReason> {
        self.assert_live()?;
        let retained = self.reported.lock().output.snapshot();
        Ok(RetainedOutput {
            text: retained.text,
            truncated: retained.dropped_bytes > 0,
        })
    }

    fn diagnostic(&self, diagnostic: ToolDiagnostic) -> Result<(), AbortReason> {
        self.assert_live()?;
        self.reported.lock().diagnostics.push(diagnostic);
        self.with_progress(|progress| progress.mark());
        Ok(())
    }

    fn details<'a>(
        &'a self,
        value: JsonValue,
        context: &'a Context,
    ) -> BoxFuture<'a, Result<(), AbortReason>> {
        start_now(async move {
            self.assert_live()?;
            if let Some(signal) = context.abort_signal() {
                signal.throw_if_aborted()?;
            }
            // `copyJson(value)` throws for a value nested deeper than the stack holds.
            if let Err(overflow) = pi_durable_rs_js::depth::check_depth(&value) {
                pi_durable_rs_js::drop_deep(value);
                return Err(AbortReason::error(overflow));
            }
            {
                let mut reported = self.reported.lock();
                reported.details = Some(value);
                reported.details_version += 1;
            }
            // Cancelling the wait leaves the update in place; the commit's own outcome stays observed.
            let committed = self.with_progress(|progress| progress.mark_and_wait());
            await_with_context(committed, context).await
        })
    }

    fn commit(
        &self,
        change: CommitChangeFn<'static, CommitValue>,
        context: &Context,
        options: Option<CommitOptions>,
    ) -> BoxFuture<'static, Result<CommitValue, AbortReason>> {
        let result: Arc<Mutex<Option<CommitValue>>> = Arc::new(Mutex::new(None));
        let slot = result.clone();
        let committed = self.runtime.commit(
            Box::new(move |tx, _| {
                let changed = change(tx);
                async move {
                    *slot.lock() = Some(changed.await?);
                    Ok(None)
                }
                .boxed()
            }),
            context,
            options,
        );
        async move {
            committed.await?;
            let value = result.lock().take();
            value.ok_or_else(|| plain_error("The commit returned no value"))
        }
        .boxed()
    }

    fn memo<'a>(
        &'a self,
        name: &'a str,
        context: &'a Context,
    ) -> BoxFuture<'a, Result<Option<JsonValue>, AbortReason>> {
        self.runtime.memo(name, context)
    }

    fn memo_or<'a>(
        &'a self,
        name: &'a str,
        candidate: JsonValue,
        context: &'a Context,
    ) -> BoxFuture<'a, Result<JsonValue, AbortReason>> {
        self.runtime.memo_or(name, candidate, context)
    }

    fn read_signal<'a>(
        &'a self,
        token: &'a SignalToken,
        key: &'a str,
        context: &'a Context,
    ) -> BoxFuture<'a, Result<Option<SignalState>, AbortReason>> {
        self.runtime.read_signal(token, key, context)
    }

    fn create_task<'a>(
        &'a self,
        task: &'a dyn CreatableTask,
        input: JsonValue,
        options: ToolTaskOptions,
        context: &'a Context,
    ) -> BoxFuture<'a, Result<TaskId, AbortReason>> {
        start_now(async move {
            self.refuse_in_cancel()?;
            let ToolTaskOptions { key, task: options } = options;
            if let Some(key) = &key {
                check_key(key)?;
            } else if self.resumed.wake.is_some() {
                return Err(self.after_wake_error());
            }
            let mut child = TaskOptions {
                conversation_id: None,
                ..options
            };
            if matches!(child.ownership, TaskOwnership::Task { .. })
                && !self.resumes
                && child.abandon_on_restart.is_none()
            {
                child.abandon_on_restart = Some(true);
            }
            let prepared = PreparedTask {
                name: task.name().to_owned(),
                version: task.version(),
                checkpoint: task.initial_json(&input),
            };
            let task_id = self.runtime.task_id();
            let call_id = self.call.call.id.clone();
            let id: Arc<Mutex<Option<TaskId>>> = Arc::new(Mutex::new(None));
            let found = id.clone();
            self.runtime
                .commit(
                    Box::new(move |tx, _| {
                        async move {
                            let Some(key) = key else {
                                *found.lock() = Some(tx.create_task(&prepared, input, child).await?);
                                return Ok(None);
                            };
                            // Opened, or created empty for a key not used yet.
                            let member = nested_call_doc(tx, task_id, &key).await?;
                            let state: NestedCallState =
                                pi_durable_rs_js::from_value(member.value().map_err(draft_error)?.to_value())
                                    .map_err(AbortReason::error)?;
                            if let Some(existing_id) = state.task_id {
                                let existing = if state.kind == Some(NestedCallKind::Task) {
                                    tx.task(existing_id).await?
                                } else {
                                    None
                                };
                                let same = existing.is_some_and(|existing| {
                                    existing.kind == prepared.name && json_equal(&existing.input, &input)
                                });
                                if !same {
                                    return Err(plain_error(format!(
                                        "Key {key} of tool call {call_id} was already used for another call or task"
                                    )));
                                }
                                *found.lock() = Some(existing_id);
                                return Ok(None);
                            }
                            let created = tx.create_task(&prepared, input, child).await?;
                            member.set("kind", Json::from("task")).map_err(draft_error)?;
                            member
                                .set("taskId", Json::from(crate::types::Id::get(created) as f64))
                                .map_err(draft_error)?;
                            *found.lock() = Some(created);
                            Ok(None)
                        }
                        .boxed()
                    }),
                    context,
                    None,
                )
                .await?;
            let id = *id.lock();
            id.ok_or_else(|| plain_error("The task was not created"))
        })
    }

    fn get_task<'a>(
        &'a self,
        id: TaskId,
        context: &'a Context,
    ) -> BoxFuture<'a, Result<Option<TaskRecord>, AbortReason>> {
        self.runtime.get_task(id, context)
    }

    fn wait_for_task<'a>(
        &'a self,
        id: TaskId,
        context: &'a Context,
    ) -> BoxFuture<'a, Result<SettledTask, AbortReason>> {
        self.runtime.wait_for_task(id, context)
    }

    fn conversation<'a>(
        &'a self,
        id: ConversationId,
        context: &'a Context,
    ) -> BoxFuture<'a, Result<Option<Arc<dyn ConversationHandle>>, AbortReason>> {
        self.runtime.conversation(id, context)
    }

    fn execute_tool<'a>(
        &'a self,
        name: &'a str,
        args: JsonValue,
        context: &'a Context,
        options: Option<NestedCallOptions>,
    ) -> BoxFuture<'a, Result<NestedToolExecutionResult, AbortReason>> {
        start_now(async move {
            let nested = self
                .start_nested(name, args, context, options.unwrap_or_default())
                .await?;
            nested.result(context).await
        })
    }

    fn execute_tool_started<'a>(
        &'a self,
        name: &'a str,
        args: JsonValue,
        context: &'a Context,
        options: Option<NestedCallOptions>,
    ) -> BoxFuture<'a, Result<Arc<dyn NestedToolCall>, AbortReason>> {
        start_now(async move {
            let nested = self
                .start_nested(name, args, context, options.unwrap_or_default())
                .await?;
            Ok(nested as Arc<dyn NestedToolCall>)
        })
    }
}

/// A task `createTask()` creates, with its first checkpoint computed before the commit.
struct PreparedTask {
    name: String,
    version: u32,
    checkpoint: Result<JsonValue, AbortReason>,
}

impl CreatableTask for PreparedTask {
    fn name(&self) -> &str {
        &self.name
    }

    fn version(&self) -> u32 {
        self.version
    }

    fn initial_json(&self, _input: &JsonValue) -> Result<JsonValue, AbortReason> {
        self.checkpoint.clone()
    }
}

/// Start a run of the tool's code. A woken run adds to the details and diagnostics earlier runs left in the slot,
/// so it starts from them; a nested call without progress keeps none there.
async fn start_attempt(
    runtime: &Runtime,
    input: &ToolTaskInput,
    call: &ToolHookCall,
    tool: &ToolRegistration,
    resumed: Resumed,
    in_cancel: bool,
    context: &Context,
) -> Result<Arc<Api>, AbortReason> {
    let limits = output_limits(Some(tool));
    let streams = streams(input);
    let live = if resumed.wake.is_some() && streams {
        runtime
            .snapshot(
                &LIVE_DOC.erased(),
                DocArgs::owned(runtime.conversation_id()),
                context,
            )
            .await?
    } else {
        None
    };
    let kept = live
        .as_ref()
        .and_then(|live| snapshot_slot(live, runtime.task_id()));
    let reported = Arc::new(Mutex::new(Reported {
        output: OutputBuffer::new(limits),
        limits,
        diagnostics: kept
            .as_ref()
            .and_then(|kept| kept.diagnostics.clone())
            .unwrap_or_default(),
        details: kept.and_then(|kept| kept.details),
        details_version: 0,
    }));
    let progress = publish_progress(runtime, reported.clone(), streams, context);
    Ok(Arc::new(Api {
        runtime: runtime.clone(),
        call: call.clone(),
        caller: match input {
            ToolTaskInput::Nested { .. } => ToolCaller::Tools,
            ToolTaskInput::Model { .. } => ToolCaller::Model,
        },
        resumed,
        limits,
        reported,
        progress,
        core: CoreHandle::current(),
        env: Mutex::new(None),
        ended: AtomicBool::new(false),
        admissions: Mutex::new(Vec::new()),
        resumes: tool.replay == Some(ToolReplay::Safe),
        sequence: AtomicU64::new(0),
        made_nested_memo: Arc::new(Mutex::new(None)),
        base_parks: Arc::new(Mutex::new(Vec::new())),
        in_cancel,
    }))
}

/// Whether the call commits running output, details, and diagnostics to its slot.
fn streams(input: &ToolTaskInput) -> bool {
    match input {
        ToolTaskInput::Model { .. } => true,
        ToolTaskInput::Nested { progress, .. } => *progress != Some(false),
    }
}

/// Park the call. One commit persists the details and diagnostics the attempt reported, shows
/// the slot `sleeping` or `waiting` without output, and stores the `parked` checkpoint with the park's sleep or wait;
/// the call's live nested calls keep running. Returns why the park is invalid instead, when it is. When the commit is
/// refused because the call was abort-marked meanwhile, `cancel` cleans up what the run started before the error ends
/// the run.
///
/// A checkpoint nested more than `MAX_DEPTH` levels deep cannot be copied, so the commit runs without it and is marked
/// to fail with a RangeError once the scheduler checked the sleep or wait (`too_deep_to_copy`). A cleanup `cancel` gets
/// a copy of it, made without recursion.
#[allow(
    clippy::too_many_arguments,
    reason = "the call needs every one of them"
)]
async fn park(
    runtime: &Runtime,
    input: &ToolTaskInput,
    call: &ToolHookCall,
    tool: &ToolRegistration,
    args: &JsonMap,
    returned: Arc<ToolPark>,
    attempt: &Arc<Api>,
    context: &Context,
) -> Result<Option<String>, AbortReason> {
    if let Some(shape) = park_error(tool, &returned, &**attempt) {
        return Ok(Some(shape));
    }
    if let ToolPark::Wait { on, .. } = &*returned {
        for id in on {
            let owner = runtime
                .get_task(*id, context)
                .await?
                .and_then(|task| task.owner);
            if owner != Some(runtime.task_id()) {
                return Ok(Some(format!("task {id} is not owned by the call")));
            }
        }
    }
    // Past the identity check, the commit needs only the park's value. The park may be shared, with the base's park
    // list or with tool code, so its fields are copied, and its checkpoint only when it is not too deep to store.
    let (ToolPark::Sleep { checkpoint, .. } | ToolPark::Wait { checkpoint, .. }) = &*returned;
    let too_deep = checkpoint
        .as_deref()
        .is_some_and(|value| pi_durable_rs_js::depth::check_depth(value).is_err());
    let parked = ToolTaskCheckpoint::Parked {
        arguments: args.clone(),
        replay: tool.replay.unwrap_or(ToolReplay::Unsafe),
        checkpoint: if too_deep {
            None
        } else {
            checkpoint.as_deref().cloned()
        },
        tool: renamed(input, call),
    };
    let next = match &*returned {
        ToolPark::Sleep { until, signals, .. } => ToolPark::Sleep {
            checkpoint: None,
            until: *until,
            signals: signals.clone(),
        },
        ToolPark::Wait { on, policy, .. } => ToolPark::Wait {
            checkpoint: None,
            on: on.clone(),
            policy: *policy,
        },
    };
    let streams = streams(input);
    let (details, diagnostics) = {
        let reported = attempt.reported.lock();
        (reported.details.clone(), reported.diagnostics.clone())
    };
    let task_id = runtime.task_id();
    let conversation_id = runtime.conversation_id();
    let committed = runtime
        .commit(
            Box::new(move |tx, _| {
                async move {
                    let live = live_doc(tx, conversation_id).await?;
                    let sleeping = matches!(next, ToolPark::Sleep { .. });
                    if let Some(slot) = tool_slot(&live, task_id)? {
                        if streams && let Some(details) = &details {
                            assign_json(&slot, "details", &Json::from(details.clone()), None)
                                .map_err(draft_error)?;
                        }
                        if streams && !diagnostics.is_empty() {
                            assign_json(&slot, "diagnostics", &to_json(&diagnostics), None)
                                .map_err(draft_error)?;
                        }
                        clear_output(&slot)?;
                        slot.set(
                            "status",
                            Json::from(if sleeping { "sleeping" } else { "waiting" }),
                        )
                        .map_err(draft_error)?;
                    }
                    if too_deep {
                        too_deep_to_copy(pi_durable_rs_js::StackOverflow);
                    }
                    Ok(Some(match next {
                        ToolPark::Sleep { until, signals, .. } => {
                            NextTaskState::sleeping(parked, until, signals)
                        }
                        ToolPark::Wait { on, policy, .. } => NextTaskState::Waiting {
                            checkpoint: parked,
                            on,
                            policy,
                        },
                    }))
                }
                .boxed()
            }),
            context,
            None,
        )
        .await;
    let Err(error) = committed else {
        return Ok(None);
    };
    // The sleep or wait broke a rule the commit checks: a deadline, a used key, a missing task, a wait cycle. A close
    // seals the Session before it signals the run.
    if !runtime.signal().aborted() && !close_signal(&runtime.signal()).aborted() {
        return Ok(Some(error_message(&error)));
    }
    // Abort-marked meanwhile, unlike a close, which leaves the run to recovery: the park is not stored, so clean up with
    // its checkpoint now, in a context only the Harness's close cancels.
    let cleanup = with_abort_signal(
        &close_signal(&runtime.signal()),
        &without_abort_signal(context),
    );
    if runtime
        .get_task(task_id, &cleanup)
        .await?
        .is_some_and(|task| task.abort_requested)
    {
        let (ToolPark::Sleep { checkpoint, .. } | ToolPark::Wait { checkpoint, .. }) = &*returned;
        cancel(
            runtime,
            input,
            call,
            tool,
            args,
            checkpoint.clone(),
            &cleanup,
        )
        .returned()
        .await?;
    }
    Err(error)
}

/// Run the tool's `cancel`, if it has one, to clean up the external work of a call that parked:
/// `api.checkpoint` is the last park's, `api.wake` `None`, and the api starts no nested calls or tasks. A throw
/// is reported; the call ends either way.
async fn cancel(
    runtime: &Runtime,
    input: &ToolTaskInput,
    call: &ToolHookCall,
    tool: &ToolRegistration,
    args: &JsonMap,
    checkpoint: Option<pi_durable_rs_js::DropDeep>,
    context: &Context,
) -> Result<(), AbortReason> {
    let Some(cleanup) = tool.cancel.clone() else {
        return Ok(());
    };
    let resumed = Resumed {
        wake: None,
        checkpoint,
    };
    let attempt = start_attempt(runtime, input, call, tool, resumed, true, context)
        .returned()
        .await?;
    let cancelled: Result<(), AbortReason> = async {
        let env = runtime.env(context).await?;
        *attempt.env.lock() = env;
        let cancelled = cleanup(
            JsonValue::Object(args.clone()),
            attempt.clone(),
            context.clone(),
        )
        .await;
        // `await tool.cancel(...)` resumes a microtask after the tool's `cancel` returned or threw, as `run` does after
        // `execute`.
        crate::session::core_thread::microtask().await;
        cancelled
    }
    .await;
    if let Err(error) = cancelled {
        // Only the Harness's close cancels a cleanup.
        if context
            .abort_signal()
            .is_some_and(|signal| signal.aborted())
        {
            return Err(error);
        }
        report_tool_error(runtime, &tool.name, error, context)
            .returned()
            .await?;
    }
    for waiter in attempt.end().await? {
        let _ = waiter.send(Ok(()));
    }
    Ok(())
}

/// The Harness clock and timers for progress pacing. After the invocation ends nothing more commits, and the clock
/// answers with the last time it read.
fn progress_clock(runtime: &Runtime) -> ProgressClock {
    let now = runtime.clone();
    let last = Mutex::new(0.0);
    let timers = runtime.clone();
    ProgressClock {
        now: Arc::new(move || {
            let mut last = last.lock();
            // An error means the invocation ended.
            if let Ok(now) = now.now() {
                *last = now;
            }
            *last
        }),
        set_timer: Arc::new(move |callback, delay_ms| timers.set_timer(callback, delay_ms)),
    }
}

/// What the last progress commit wrote.
#[derive(Clone)]
struct Written {
    text: String,
    details_version: u64,
    diagnostics: usize,
}

/// Throttled commits of what the tool reported into its slot, in `pi.live.tools` or `pi.live.nestedTools`, each
/// writing only what changed since the last one, deferred (`PROGRESS_COMMIT`); none when `enabled` is false.
fn publish_progress(
    runtime: &Runtime,
    reported: Arc<Mutex<Reported>>,
    enabled: bool,
    context: &Context,
) -> Arc<Progress> {
    // The slot holds what the attempt started from (`startAttempt()`).
    let written = {
        let reported = reported.lock();
        Arc::new(Mutex::new(Written {
            text: String::new(),
            details_version: reported.details_version,
            diagnostics: reported.diagnostics.len(),
        }))
    };
    let write_runtime = runtime.clone();
    let context = context.clone();
    let report_runtime = runtime.clone();
    let write: ProgressWrite = Box::new(move || {
        if !enabled {
            return futures::future::ready(Ok(0)).boxed();
        }
        // Capture everything synchronously: the tool keeps reporting while the commit is in flight.
        let (snapshot, details, current) = {
            let mut reported = reported.lock();
            let snapshot = reported.output.snapshot();
            let current = Written {
                text: snapshot.text.clone(),
                details_version: reported.details_version,
                diagnostics: reported.diagnostics.len(),
            };
            (
                snapshot,
                (reported.details.clone(), reported.diagnostics.clone()),
                current,
            )
        };
        let (details, diagnostics) = details;
        let last = written.lock().clone();
        let added: Vec<ToolDiagnostic> = diagnostics
            .get(last.diagnostics.min(current.diagnostics)..current.diagnostics)
            .unwrap_or_default()
            .to_vec();
        let details_changed = current.details_version != last.details_version;
        // What the commit writes, as Chord diffs the string: an append, a trim plus an append of what follows the
        // shared part, or the whole window when its bounded overlap search finds nothing.
        let mut bytes = 0;
        if snapshot.text != last.text {
            let shared = if snapshot.text.starts_with(&last.text) {
                pi_durable_rs_js::utf16_len(&last.text)
            } else {
                overlap(&last.text, &snapshot.text, 65_536)
            };
            bytes += utf8_byte_length(&pi_durable_rs_js::utf16_slice(
                &snapshot.text,
                shared as isize,
                None,
            ));
        }
        if details_changed {
            bytes += utf8_byte_length(&pi_durable_rs_js::stringify(
                details.as_ref().unwrap_or(&JsonValue::Null),
            ));
        }
        if !added.is_empty() {
            bytes += utf8_byte_length(&pi_durable_rs_js::stringify(
                &serde_json::to_value(&added).expect("diagnostics serialize"),
            ));
        }
        let task_id = write_runtime.task_id();
        let conversation_id = write_runtime.conversation_id();
        let BoundedOutput {
            text,
            dropped_bytes,
            dropped_lines,
        } = snapshot;
        let committed = write_runtime.commit(
            Box::new(move |tx, _| {
                async move {
                    let live = live_doc(tx, conversation_id).await?;
                    let Some(slot) = tool_slot(&live, task_id)? else {
                        return Ok(None);
                    };
                    // REMINDER: assign `output` as one string field. Chord then diffs it into an append, or a trim
                    // plus an append for a sliding tail; replacing the slot object would record the whole window on
                    // every commit.
                    let output = slot.get("output").map_err(draft_error)?;
                    if output.as_ref().and_then(Json::as_str).unwrap_or("") != text {
                        slot.set("output", Json::from(text)).map_err(draft_error)?;
                    }
                    if dropped_bytes > 0 {
                        slot.set("droppedBytes", Json::from(dropped_bytes))
                            .map_err(draft_error)?;
                    }
                    if dropped_lines > 0 {
                        slot.set("droppedLines", Json::from(dropped_lines))
                            .map_err(draft_error)?;
                    }
                    // Diff details leaf by leaf and append new diagnostics, so each commit writes only what changed.
                    if details_changed && let Some(details) = details {
                        assign_json(&slot, "details", &Json::from(details), None)
                            .map_err(draft_error)?;
                    }
                    if !added.is_empty() {
                        if slot.get("diagnostics").map_err(draft_error)?.is_none() {
                            slot.set("diagnostics", Json::array(Vec::new()))
                                .map_err(draft_error)?;
                        }
                        let list = slot.at("diagnostics").map_err(draft_error)?;
                        list.push(added.iter().map(to_json)).map_err(draft_error)?;
                    }
                    Ok(None)
                }
                .boxed()
            }),
            &context,
            Some(PROGRESS_COMMIT),
        );
        let written = written.clone();
        async move {
            committed.await?;
            *written.lock() = current;
            Ok(bytes)
        }
        .boxed()
    });
    let on_error: ProgressOnError = Box::new(move |error| {
        // Rejections after an abort mark or close are expected; the committed state stays consistent.
        if !report_runtime.signal().aborted() {
            // Fails once the invocation ended; the error then fails the `stop()` that waits for this commit.
            report_runtime.report(error, None)?;
        }
        Ok(())
    });
    let interval = runtime.settings().progress.output_interval_ms;
    let clock = Some(progress_clock(runtime));
    // Commits start on the core, whatever thread marks; a stopped
    // core drops them. Off a core (a Harness used without one), on the runtime the attempt started on.
    let spawn: Option<Spawn> = match CoreHandle::current() {
        Some(core) => Some(core.watch_spawn()),
        None => tokio::runtime::Handle::try_current()
            .ok()
            .map(|runtime| -> Spawn { Arc::new(move |task| drop(runtime.spawn(task))) }),
    };
    match spawn {
        Some(spawn) => Progress::with_spawn(write, on_error, interval, clock, spawn),
        None => Progress::new(write, on_error, interval, clock),
    }
}

/// The settled result: the tool's result with the retained output and last details as fallbacks, its diagnostics
/// after those reported through the api, `afterTool` applied, explicit text bounded, and `structuredOutput` checked
/// against the tool's schema, with the Harness's diagnostics last. A nested call whose `structuredOutput` breaks the
/// contract gets an error result without it; a model-issued call only loses it, and the break is reported to the
/// host. `deep` holds the values of `result` nested too deep to clone ([`DeepValues`]).
#[allow(clippy::too_many_arguments)]
async fn final_result(
    runtime: &Runtime,
    input: &ToolTaskInput,
    call: &ToolHookCall,
    tool: &ToolRegistration,
    result: ToolExecutionResult,
    deep: DeepValues,
    reported: &Arc<Mutex<Reported>>,
    context: &Context,
) -> Result<ToolExecutionResult, AbortReason> {
    let mut harness: Vec<ToolDiagnostic> = Vec::new();
    let (retained, limits, reported_details, reported_diagnostics) = {
        let mut reported = reported.lock();
        let retained = result.output.is_none().then(|| reported.output.snapshot());
        (
            retained,
            reported.limits,
            reported.details.clone(),
            reported.diagnostics.clone(),
        )
    };
    let output: Arc<Content> = match &retained {
        None => result.output.clone().unwrap_or_default(),
        Some(retained) if retained.text.is_empty() => Arc::default(),
        Some(retained) => Arc::new(vec![text_content(&retained.text)]),
    };
    let mut diagnostics = reported_diagnostics;
    diagnostics.extend(result.diagnostics.clone().unwrap_or_default());
    let final_ = ToolExecutionResult {
        output: Some(Arc::clone(&output)),
        details: if result.details.is_none() && deep.details.is_none() {
            reported_details
        } else {
            result.details.clone()
        },
        diagnostics: Some(diagnostics),
        ..result
    };
    let (mut final_, mut deep) = run_after_tool(runtime, call, final_, deep, context).await?;
    // The retained output's truncation applies only while afterTool kept that output.
    if let Some(retained) = &retained
        && retained.dropped_bytes > 0
        && final_
            .output
            .as_ref()
            .is_some_and(|kept| Arc::ptr_eq(kept, &output))
    {
        harness.push(truncated(
            retained.dropped_lines,
            retained.dropped_bytes,
            Some(limits.retain),
        ));
    }
    let bounded = bound_content(
        final_.output.as_deref().cloned().unwrap_or_default(),
        &limits,
    );
    if bounded.dropped_bytes > 0 {
        harness.push(truncated(
            bounded.dropped_lines,
            bounded.dropped_bytes,
            Some(limits.retain),
        ));
    }
    // A deep structured output goes back for the check alone; pi-schema walks it within its depth limit.
    if let Some(structured_output) = deep.structured_output.take() {
        final_.structured_output = Some(structured_output.into_inner());
    }
    let broken = structured_output_error(tool, &final_);
    deep.structured_output = final_
        .structured_output
        .take_if(|value| too_deep(value))
        .map(pi_durable_rs_js::DropDeep);
    if let Some(broken) = broken? {
        final_.structured_output = None;
        deep.structured_output = None;
        if matches!(input, ToolTaskInput::Nested { .. }) {
            final_.is_error = Some(true);
            harness.push(tool_diagnostic("invalid_structured_output", &broken));
        } else {
            // The model never sees structured output, so its call stands; the host learns of the broken tool.
            report_tool_error(runtime, &tool.name, plain_error(broken), context)
                .returned()
                .await?;
        }
    }
    // Programs get the tool's own value: without a schema, its output. The model reads only `output`, so model-issued
    // calls skip both.
    if matches!(input, ToolTaskInput::Nested { .. }) && tool.structured_output_schema.is_none() {
        final_.structured_output = Some(output_value(&bounded.content));
        deep.structured_output = None;
    }
    // A schema tool's error result without structured output has its text only in the output, which programs never
    // get: it becomes an error diagnostic, as a thrown error's message does, unless one says what went wrong already.
    if matches!(input, ToolTaskInput::Nested { .. })
        && tool.structured_output_schema.is_some()
        && final_.is_error == Some(true)
        && final_.structured_output.is_none()
        && !final_
            .diagnostics
            .iter()
            .flatten()
            .chain(harness.iter())
            .any(|diagnostic| diagnostic.severity == ToolDiagnosticSeverity::Error)
    {
        let text = texts_of(&bounded.content).join("\n");
        if !text.is_empty() {
            harness.push(tool_diagnostic("tool_error", &text));
        }
    }
    // The settling commit fails with a RangeError for deep details, or for the deep structured output a nested call
    // stores; a model-issued call stores none, so its structured output is dropped.
    if deep.details.is_some()
        || (deep.structured_output.is_some() && matches!(input, ToolTaskInput::Nested { .. }))
    {
        return Err(AbortReason::error(pi_durable_rs_js::StackOverflow));
    }
    let mut diagnostics = final_.diagnostics.take().unwrap_or_default();
    diagnostics.extend(harness);
    Ok(ToolExecutionResult {
        output: Some(bounded.content.into()),
        diagnostics: Some(diagnostics),
        ..final_
    })
}

/// Whether `value` nests more than `MAX_DEPTH` levels deep, too deep to copy.
fn too_deep(value: &JsonValue) -> bool {
    pi_durable_rs_js::depth::check_depth(value).is_err()
}

/// The details and structured output of a result, from `execute()` or an `afterTool` hook, that nest more
/// than `MAX_DEPTH` levels deep. They are taken out of the result, so the hooks get the result without them, and
/// nothing clones or drops them with `Value`'s recursion. A later hook's details or structured output replaces them.
#[derive(Default)]
struct DeepValues {
    details: Option<pi_durable_rs_js::DropDeep>,
    structured_output: Option<pi_durable_rs_js::DropDeep>,
}

impl DeepValues {
    /// Take the deep values out of `result`, which replaces the result these were taken from: its details or
    /// structured output that are not too deep replace these.
    fn take_from(&mut self, result: &mut ToolExecutionResult) {
        for (value, kept) in [
            (&mut result.details, &mut self.details),
            (&mut result.structured_output, &mut self.structured_output),
        ] {
            if let Some(value) = value.take_if(|value| too_deep(value)) {
                *kept = Some(pi_durable_rs_js::DropDeep(value));
            } else if value.is_some() {
                *kept = None;
            }
        }
    }
}

/// Run the `afterTool` chain over `result`: each hook's result replaces it. `deep` holds the values of
/// `result` too deep to clone, and the chain returns them with those the hooks returned ([`DeepValues`]).
async fn run_after_tool(
    runtime: &Runtime,
    call: &ToolHookCall,
    result: ToolExecutionResult,
    deep: DeepValues,
    context: &Context,
) -> Result<(ToolExecutionResult, DeepValues), AbortReason> {
    let current = Arc::new(Mutex::new((result, deep)));
    let hook_api: Arc<dyn HookApi> = crate::harness::scheduler::hook_api(runtime);
    {
        let current = current.clone();
        let call = call.clone();
        let context = context.clone();
        runtime
            .hooks()
            .each(
                "afterTool",
                Box::new(move |hooks: &ToolHooks| {
                    let Some(hook) = hooks.after_tool.clone() else {
                        return futures::future::ready(Ok(())).boxed();
                    };
                    let current = current.clone();
                    let call = call.clone();
                    let hook_api = hook_api.clone();
                    let context = context.clone();
                    async move {
                        let result = current.lock().0.clone();
                        if let Some(mut replaced) = hook(call, result, hook_api, context).await? {
                            let mut current = current.lock();
                            current.1.take_from(&mut replaced);
                            current.0 = replaced;
                        }
                        Ok(())
                    }
                    .boxed()
                }),
                None,
            )
            .await?;
    }
    let taken = std::mem::take(&mut *current.lock());
    Ok(taken)
}

/// Whether `afterTool` kept the output it was given: the same array,
/// or both absent. An equal array the hook built is a different output.
fn same_output(
    output: Option<&Arc<Vec<TextOrImageContent>>>,
    original: Option<&Arc<Vec<TextOrImageContent>>>,
) -> bool {
    match (output, original) {
        (Some(output), Some(original)) => Arc::ptr_eq(output, original),
        (None, None) => true,
        _ => false,
    }
}

/// Report a failure of the code of the tool named `tool` as an `extension_error`, naming its extension when the agent
/// resolves.
async fn report_tool_error(
    runtime: &Runtime,
    tool: &str,
    error: AbortReason,
    context: &Context,
) -> Result<(), AbortReason> {
    let extension = runtime
        .agent(context)
        .await
        .ok()
        .and_then(|agent| tool_extension(&agent, tool));
    runtime.report(
        error,
        Some(ReportFrom::Extension {
            extension: optional_extension(extension.as_deref()),
        }),
    )
}

/// A result the Harness wrote itself, without executing the tool, after the `afterTool` chain, normalized like an
/// executed call's: the output bounded with the tool's limits (the defaults when it did not resolve), a truncation
/// diagnostic when that dropped something, and the hooks' `structuredOutput` dropped, since the tool never produced
/// one. A nested call that the hooks turned into a success gets the bounded output as its value, as a schema-less
/// tool's success does, unless the tool declares a schema. `usage` is kept and recorded; `control` applies only when
/// the task completes. `truncation` describes what the result's own output lost before (a slot's retained output);
/// it is kept only while the hooks keep that output.
async fn after_harness_result(
    runtime: &Runtime,
    input: &ToolTaskInput,
    call: &ToolHookCall,
    tool: Option<&ToolRegistration>,
    result: ToolExecutionResult,
    truncation: Option<ToolDiagnostic>,
    context: &Context,
) -> Result<ToolExecutionResult, AbortReason> {
    let original_output = result.output.clone();
    let (final_, deep) =
        run_after_tool(runtime, call, result, DeepValues::default(), context).await?;
    // The settling commit fails with a RangeError for deep details; the hooks' structured output is
    // dropped below.
    if deep.details.is_some() {
        return Err(AbortReason::error(pi_durable_rs_js::StackOverflow));
    }
    let mut harness: Vec<ToolDiagnostic> = Vec::new();
    if let Some(truncation) = truncation
        && same_output(final_.output.as_ref(), original_output.as_ref())
    {
        harness.push(truncation);
    }
    let limits = output_limits(tool);
    let bounded = bound_content(
        final_.output.as_deref().cloned().unwrap_or_default(),
        &limits,
    );
    if bounded.dropped_bytes > 0 {
        harness.push(truncated(
            bounded.dropped_lines,
            bounded.dropped_bytes,
            Some(limits.retain),
        ));
    }
    let structured_output = (matches!(input, ToolTaskInput::Nested { .. })
        && final_.is_error != Some(true)
        && tool.is_none_or(|tool| tool.structured_output_schema.is_none()))
    .then(|| output_value(&bounded.content));
    let mut diagnostics = final_.diagnostics.clone().unwrap_or_default();
    diagnostics.extend(harness);
    Ok(ToolExecutionResult {
        structured_output,
        output: Some(bounded.content.into()),
        diagnostics: Some(diagnostics),
        ..final_
    })
}

/// Why a result's `structuredOutput` breaks the tool's contract, or `None` when it keeps it.
fn structured_output_error(
    tool: &ToolRegistration,
    result: &ToolExecutionResult,
) -> Result<Option<String>, AbortReason> {
    let Some(schema) = &tool.structured_output_schema else {
        return Ok(result.structured_output.as_ref().map(|_| {
            format!(
                "Tool {} returned structuredOutput but declares no structuredOutputSchema",
                tool.name
            )
        }));
    };
    let Some(value) = &result.structured_output else {
        return Ok((result.is_error != Some(true))
            .then(|| format!("Tool {} returned no structuredOutput", tool.name)));
    };
    let options = CompileOptions {
        formats: Some(FORMATS.clone()),
        unresolved_refs: Some(UnresolvedRefs::Reject),
        ..CompileOptions::default()
    };
    let validator = pi_durable_rs_schema::compile(schema, &options).map_err(AbortReason::error)?;
    // A check that recurses past pi-schema's depth limit fails this function with a RangeError.
    if validator.check(value).map_err(AbortReason::error)? {
        return Ok(None);
    }
    let errors = validator.errors(value).map_err(AbortReason::error)?;
    let first = errors.first();
    let path = first
        .map(|first| {
            first
                .path
                .get(1..)
                .unwrap_or("")
                .split('/')
                .map(|segment| segment.replace("~1", "/").replace("~0", "~"))
                .collect::<Vec<_>>()
                .join(".")
        })
        .filter(|path| !path.is_empty())
        .unwrap_or_else(|| "root".to_owned());
    let message = first.map_or("invalid", |first| first.message.as_str());
    Ok(Some(format!(
        "Tool {} returned structuredOutput that does not match its schema: {path}: {message}",
        tool.name
    )))
}

/// That the tool ran: how long this attempt took and whether it declares `structuredOutputSchema`.
#[derive(Debug, Clone, Copy)]
struct Executed {
    measured: Option<f64>,
    structured: bool,
}

/// Commit the tool's terminal state and mark its slot done. A model-issued call appends its result entry and ends
/// with the entry ID; a nested call writes its result to the caller's `NestedCallDoc`, records its usage, and ends
/// with a small receipt. Nested calls this call left running are aborted first, so they report into their slots
/// before the slots below the call leave `pi.live`. `control` applies only when the task completes. `intended`: a
/// nested call that reached intent, with the tool and final arguments its `subject()` reads. `executed`: set when the
/// tool ran.
#[allow(
    clippy::too_many_arguments,
    reason = "the call needs every one of them"
)]
async fn settle(
    runtime: &Runtime,
    input: &ToolTaskInput,
    call: &ToolHookCall,
    ending: Ending,
    result: ToolExecutionResult,
    intended: Option<&Intended>,
    context: &Context,
    executed: Option<Executed>,
) -> Result<(), AbortReason> {
    // A crash in between leaves the call in `execute`: a safe rerun reattaches to the calls, an interruption ends
    // here. Every live nested call the task owns, also those an earlier attempt made and this one never called again.
    let nested_ids: Vec<TaskId> = runtime
        .owned_tasks(context)
        .await?
        .into_iter()
        .filter(|record| {
            record.kind == TOOL_TASK.definition.name
                && record.input.get("kind").and_then(JsonValue::as_str) == Some("nested")
        })
        .map(|record| record.id)
        .collect();
    // Read before the settling commit: no admission starts after `ended`, and those underway were awaited.
    let made_nested =
        runtime.memo(MADE_NESTED_CALLS, context).await? == Some(JsonValue::Bool(true));
    // Mark them all before waiting for any: one may run until a sibling is cancelled.
    let aborts: Vec<_> = nested_ids
        .iter()
        .map(|id| runtime.abort_owned(*id, context))
        .collect();
    let aborted = futures::future::join_all(aborts).await;
    // `await Promise.all(...)`: the combined promise settles a microtask after the last abort, and at once with none,
    // and the `await` resumes a microtask later.
    crate::session::core_thread::microtask().await;
    for aborted in aborted {
        aborted?;
    }
    // Tool code: outside the commit, once per settling attempt (an abort winning before the commit, or a crash, settles
    // again and calls it again; only the committed result counts).
    let listed = intended
        .map(|intended| listed_subject(intended, outcome_of(&ending, &result).as_ref()))
        .unwrap_or_default();
    // A tool's bug, as a broken `structuredOutput` is: reported as its extension's, so its author hears of it.
    if let (Some(intended), Some(dropped)) = (intended, &listed.dropped) {
        report_tool_error(
            runtime,
            &intended.name,
            plain_error(dropped.message.clone()),
            context,
        )
        .await?;
    }
    let task_id = runtime.task_id();
    let conversation_id = runtime.conversation_id();
    let now = {
        let runtime = runtime.clone();
        move || runtime.now()
    };
    let input = input.clone();
    let call = call.clone();
    runtime
        .commit(
            Box::new(move |tx, current| {
                async move {
                    // The call's whole span, parks, reruns, and downtime included; a record from
                    // before lifecycle times keeps the last attempt's execution time.
                    let duration_ms = match current.started_at {
                        None => executed.and_then(|executed| executed.measured),
                        Some(started_at) => Some(now()? - started_at),
                    };
                    let live = live_doc(tx, conversation_id).await?;
                    let found = find_slot(&live, task_id)?;
                    let settled = match &input {
                        ToolTaskInput::Nested { parent, key, .. } => {
                            let structured = executed.is_some_and(|executed| executed.structured);
                            let nested =
                                nested_result(task_id, &result, duration_ms, structured, listed);
                            if let Some(usage) = &nested.usage {
                                record_usage(
                                    tx,
                                    conversation_id,
                                    UsageBucket::Tools,
                                    &call.call.name,
                                    usage,
                                )
                                .await?;
                            }
                            // The caller is never terminal before its owned nested calls, so its document is open; another
                            // task in it is a bug, not a race.
                            let state = nested_call_doc(tx, *parent, key).await?;
                            let member = state.get("taskId").map_err(draft_error)?;
                            if member.as_ref().and_then(Json::as_f64)
                                != Some(crate::types::Id::get(task_id) as f64)
                            {
                                return Err(plain_error(format!(
                                    "Nested call {} is not in its caller's index",
                                    call.call.id
                                )));
                            }
                            state.set("result", to_json(&nested)).map_err(draft_error)?;
                            if let Some(FoundSlot::Nested { slot }) = &found {
                                finish_slot(slot)?;
                                let summary = summary_of(
                                    &nested,
                                    result.output.as_deref().map_or(&[], Vec::as_slice),
                                );
                                slot.set("summary", to_json(&summary))
                                    .map_err(draft_error)?;
                            }
                            ToolTaskResult::Nested
                        }
                        ToolTaskInput::Model { .. } => {
                            let timing = ToolResultMeta {
                                timestamp: now()?,
                                duration_ms,
                            };
                            // `await appendToolResult(...)`: `append_tool_result` takes the microtasks of its
                            // `return tx.appendEntry(...)` and of this `await`.
                            let entry = append_tool_result(
                                tx,
                                conversation_id,
                                &call.call,
                                &result,
                                timing,
                            )
                            .await?;
                            if let Some(FoundSlot::Model { slot }) = &found {
                                finish_slot(slot)?;
                                slot.set(
                                    "entry",
                                    Json::from(crate::types::Id::get(entry.id) as f64),
                                )
                                .map_err(draft_error)?;
                            }
                            // Tools build control objects freely; drop keys set to undefined so the task result is strict
                            // JSON.
                            let control = match ending {
                                Ending::Completed => result.control.clone(),
                                _ => None,
                            };
                            ToolTaskResult::Model {
                                entry_id: entry.id,
                                control,
                            }
                        }
                    };
                    // A call that made no nested calls, in any attempt, has no slots below it; skipping the scan keeps
                    // many leaves linear. Committed before the read: no nested call is admitted after `ended`.
                    if made_nested {
                        remove_nested_slots(&live, task_id)?;
                    }
                    let outcome = match ending {
                        Ending::Aborted => TaskOutcome::Aborted {
                            reason: None,
                            result: Some(settled),
                        },
                        Ending::Failed { message, reason } => TaskOutcome::Failed {
                            error: TaskOutcomeError {
                                message,
                                detail: reason.map(|reason| json!({ "reason": reason })),
                            },
                            result: Some(settled),
                        },
                        Ending::Completed => TaskOutcome::Completed { result: settled },
                    };
                    let next: Next = NextTaskState::Terminal { outcome };
                    Ok(Some(next))
                }
                .boxed()
            }),
            context,
            None,
        )
        .await
}

/// A nested call's tool's name and `subject`, with the call's final arguments, as recorded before the tool's code ran.
struct Intended {
    name: String,
    subject: ToolSubject,
    args: JsonMap,
}

/// What a nested call's result keeps of its tool's `subject()`: the subject, or why it was dropped.
#[derive(Default)]
struct Listed {
    subject: Option<JsonMap>,
    dropped: Option<ToolDiagnostic>,
}

/// The longest compact JSON of a nested call's subject, in UTF-16 code units: a caller listing its calls keeps every
/// subject whole (code mode in its result entry) and their number is not bounded, so each stays small, with room for a
/// long file path (1,024 is macOS's `PATH_MAX`) and its JSON quoting.
const MAX_NESTED_SUBJECT_CHARS: usize = 1024;

/// `intended.subject` of the call's final arguments and its `outcome` (a call that completed without error), as strict
/// JSON; an error, a value that is not strict JSON, or one longer than [`MAX_NESTED_SUBJECT_CHARS`] is dropped whole (a
/// cut would not be JSON), with a warning.
fn listed_subject(intended: &Intended, outcome: Option<&ToolOutcome>) -> Listed {
    let Intended {
        name,
        subject,
        args,
    } = intended;
    let subject = subject(args, outcome).and_then(|subject| {
        // A value nested too deep to copy is dropped without the recursion of `Value`'s drop.
        let subject = pi_durable_rs_js::DropDeep(JsonValue::Object(subject));
        pi_durable_rs_chord::json::copy_json(
            &subject.0,
            Some(pi_durable_rs_chord::json::CopyJsonOptions {
                omit_undefined_properties: true,
            }),
        )
        .map_err(|error| error.into_abort_reason())
    });
    let subject = match subject {
        Ok(subject) => subject,
        Err(error) => {
            return Listed {
                subject: None,
                dropped: Some(subject_dropped(format!(
                    "Tool {name}'s subject() failed: {}",
                    error_message(&error)
                ))),
            };
        }
    };
    let length = pi_durable_rs_js::utf16_len(&pi_durable_rs_js::stringify(&subject));
    if length <= MAX_NESTED_SUBJECT_CHARS {
        let JsonValue::Object(subject) = subject else {
            unreachable!("a copy of an object is an object");
        };
        return Listed {
            subject: Some(subject),
            dropped: None,
        };
    }
    Listed {
        subject: None,
        dropped: Some(subject_dropped(format!(
            "Tool {name}'s subject has {length} characters of JSON, more than {MAX_NESTED_SUBJECT_CHARS}: not kept"
        ))),
    }
}

/// What a call that completed without error came to, for its tool's `subject()`; none for any other ending.
fn outcome_of(ending: &Ending, result: &ToolExecutionResult) -> Option<ToolOutcome> {
    if !matches!(ending, Ending::Completed) || result.is_error == Some(true) {
        return None;
    }
    Some(ToolOutcome {
        structured_output: result.structured_output.clone(),
        details: result.details.clone(),
    })
}

/// The warning a dropped subject leaves in the nested result.
fn subject_dropped(message: String) -> ToolDiagnostic {
    ToolDiagnostic {
        severity: ToolDiagnosticSeverity::Warn,
        code: Some("subject_dropped".to_owned()),
        message,
        key_order: Default::default(),
    }
}

/// A nested call's result, as stored and returned: strict JSON, without `output`, which only the model reads, and
/// without `control`, which only model-issued calls apply; with what `listed` kept of its tool's `subject()`.
fn nested_result(
    task_id: TaskId,
    result: &ToolExecutionResult,
    duration_ms: Option<f64>,
    structured: bool,
    listed: Listed,
) -> NestedToolExecutionResult {
    let mut diagnostics = result.diagnostics.clone().unwrap_or_default();
    diagnostics.extend(listed.dropped);
    NestedToolExecutionResult {
        task_id,
        structured_output: result.structured_output.clone(),
        structured,
        is_error: result.is_error.unwrap_or(false),
        details: result.details.clone(),
        diagnostics,
        usage: result.usage.clone(),
        duration_ms,
        subject: listed.subject,
    }
}

/// The options of `startNestedCall()`.
struct StartNestedCallOptions {
    key: String,
    progress: Option<bool>,
    namespace: Option<String>,
    abandon_on_restart: bool,
}

/// Create nested call `key` of the call `parentCallId` in one commit: its tool task, owned by the calling task, its
/// slot, and its `NestedCallDoc`. A key already made returns that call's task when it names the same tool and
/// arguments.
async fn start_nested_call(
    runtime: &Runtime,
    parent_call_id: &str,
    name: &str,
    args: JsonValue,
    options: StartNestedCallOptions,
    context: &Context,
) -> Result<TaskId, AbortReason> {
    // `copyJson(args)` throws for arguments nested deeper than the stack holds.
    if let Err(overflow) = pi_durable_rs_js::depth::check_depth(&args) {
        pi_durable_rs_js::drop_deep(args);
        return Err(AbortReason::error(overflow));
    }
    let StartNestedCallOptions {
        key,
        progress,
        namespace,
        abandon_on_restart,
    } = options;
    let call = NestedCallInput::new(format!("{parent_call_id}/{key}"), name, args);
    let task_id = runtime.task_id();
    let conversation_id = runtime.conversation_id();
    let found: Arc<Mutex<Option<(TaskId, bool)>>> = Arc::new(Mutex::new(None));
    {
        let found = found.clone();
        let parent_call_id = parent_call_id.to_owned();
        let name = name.to_owned();
        runtime
            .commit(
                Box::new(move |tx, _| {
                    async move {
                        // Opened, or created empty for a key not made yet.
                        let state_draft = nested_call_doc(tx, task_id, &key).await?;
                        let state: NestedCallState = pi_durable_rs_js::from_value(
                            state_draft.value().map_err(draft_error)?.to_value(),
                        )
                        .map_err(AbortReason::error)?;
                        if let Some(existing) = state.task_id {
                            let input = if state.kind == Some(NestedCallKind::Task) {
                                None
                            } else {
                                tx.task(existing).await?.map(|task| task.input)
                            };
                            let same = input
                                .and_then(|input| pi_durable_rs_js::from_value::<ToolTaskInput>(input).ok())
                                .is_some_and(|input| match input {
                                    ToolTaskInput::Nested { call: made, .. } => {
                                        made.name == name
                                            && json_equal(&made.arguments, &call.arguments)
                                    }
                                    ToolTaskInput::Model { .. } => false,
                                });
                            if !same {
                                return Err(plain_error(format!(
                                    "Nested call {} was already made with another tool or other arguments",
                                    call.id
                                )));
                            }
                            *found.lock() = Some((existing, state.result.is_some()));
                            return Ok(None);
                        }
                        let input = ToolTaskInput::Nested {
                            parent: task_id,
                            parent_call_id: parent_call_id.clone(),
                            key: key.clone(),
                            call: call.clone(),
                            progress: (progress == Some(false)).then_some(false),
                            namespace: namespace.clone(),
                        };
                        let mut options = TaskOptions::new(TaskOwnership::Task { task_id });
                        options.abandon_on_restart = Some(abandon_on_restart);
                        let created = tx
                            .create_task(
                                &*TOOL_TASK,
                                serde_json::to_value(&input).map_err(AbortReason::error)?,
                                options,
                            )
                            .await?;
                        state_draft.set("kind", Json::from("nested")).map_err(draft_error)?;
                        state_draft
                            .set("taskId", Json::from(crate::types::Id::get(created) as f64))
                            .map_err(draft_error)?;
                        let live = live_doc(tx, conversation_id).await?;
                        if live.get("nestedTools").map_err(draft_error)?.is_none() {
                            live.set("nestedTools", Json::array(Vec::new())).map_err(draft_error)?;
                        }
                        let slot = json!({
                            "callId": call.id,
                            "parentCallId": parent_call_id,
                            "parentTaskId": crate::types::Id::get(task_id),
                            "name": name,
                            "taskId": crate::types::Id::get(created),
                            "arguments": call.arguments,
                            "status": "pending",
                        });
                        live.at("nestedTools")
                            .map_err(draft_error)?
                            .push([Json::from(slot)])
                            .map_err(draft_error)?;
                        *found.lock() = Some((created, false));
                        Ok(None)
                    }
                    .boxed()
                }),
                context,
                None,
            )
            .await?;
    }
    let Some((id, replayed)) = *found.lock() else {
        return Err(plain_error("The nested call was not created"));
    };
    if replayed {
        let mut attributes = SpanAttributes::new();
        attributes.insert("tool.name".into(), name.into());
        context
            .telemetry()
            .add_event("pi.durable.replay", Some(&attributes))?;
    }
    Ok(id)
}

/// What programs get of a tool's output when it declares no schema: one text item as its string, one image as
/// itself, nothing as `""`, and anything else as the content list.
fn output_value(output: &Content) -> JsonValue {
    match output.as_slice() {
        [] => JsonValue::String(String::new()),
        [TextOrImageContent::Text(text)] => JsonValue::String(text.text.to_string()),
        [only] => serde_json::to_value(only).expect("content serializes"),
        _ => serde_json::to_value(output).expect("content serializes"),
    }
}

/// What the caller gets for a nested call without a stored result: one the scheduler faulted or orphaned.
fn fallback_result<R>(
    task_id: TaskId,
    name: &str,
    outcome: Option<&TaskOutcome<R>>,
) -> NestedToolExecutionResult {
    let (status, message) = match outcome {
        Some(TaskOutcome::Faulted { error }) => {
            ("faulted", format!("Tool {name} failed: {}", error.message))
        }
        Some(TaskOutcome::Orphaned { reason }) => (
            "orphaned",
            format!("Tool {name} could not resume: {reason}"),
        ),
        Some(other) => (
            other.status(),
            format!("Tool {name} ended without a result"),
        ),
        None => ("unknown", format!("Tool {name} ended without a result")),
    };
    let error = harness_error(status, &message);
    NestedToolExecutionResult {
        task_id,
        structured_output: None,
        structured: false,
        is_error: true,
        details: None,
        diagnostics: error.diagnostics.unwrap_or_default(),
        usage: None,
        duration_ms: None,
        subject: None,
    }
}

/// How a tool task ends; the result entry is appended either way. `failed` (execution threw or was interrupted)
/// records cancellation intent for the conversations the call owns; a result with `isError` still completes.
#[derive(Debug, Clone, PartialEq)]
enum Ending {
    Completed,
    Aborted,
    Failed {
        message: String,
        reason: Option<String>,
    },
}

/// An error result from a slot, and the truncation of its output.
struct FromSlot {
    result: ToolExecutionResult,
    truncation: Option<ToolDiagnostic>,
}

/// An error result from the slot's durable partial output, details, and diagnostics, ending with `code`; and the
/// truncation diagnostic of that output, when its bounds dropped some, which the caller adds after `afterTool`.
fn from_slot(slot: Option<&SlotProgress>, code: &str, message: &str) -> FromSlot {
    let dropped_bytes = slot.and_then(|slot| slot.dropped_bytes).unwrap_or(0.0);
    let output = match slot.and_then(|slot| slot.output.as_deref()) {
        None | Some("") => Vec::new(),
        Some(output) => vec![text_content(output)],
    };
    let mut diagnostics = slot
        .and_then(|slot| slot.diagnostics.clone())
        .unwrap_or_default();
    diagnostics.push(tool_diagnostic(code, message));
    let result = ToolExecutionResult {
        output: Some(output.into()),
        is_error: Some(true),
        details: slot.and_then(|slot| slot.details.clone()),
        diagnostics: Some(diagnostics),
        ..ToolExecutionResult::default()
    };
    if dropped_bytes == 0.0 {
        return FromSlot {
            result,
            truncation: None,
        };
    }
    let dropped_lines = slot.and_then(|slot| slot.dropped_lines).unwrap_or(0.0);
    FromSlot {
        result,
        truncation: Some(truncated(
            dropped_lines as usize,
            dropped_bytes as usize,
            None,
        )),
    }
}

/// An error result the Harness writes itself: no content and one `error` diagnostic with `code`.
pub fn harness_error(code: &str, message: &str) -> ToolExecutionResult {
    ToolExecutionResult {
        output: Some(Vec::new().into()),
        is_error: Some(true),
        diagnostics: Some(vec![tool_diagnostic(code, message)]),
        ..ToolExecutionResult::default()
    }
}

fn tool_diagnostic(code: &str, message: &str) -> ToolDiagnostic {
    ToolDiagnostic {
        severity: ToolDiagnosticSeverity::Error,
        code: Some(code.to_owned()),
        message: message.to_owned(),
        key_order: Default::default(),
    }
}

/// The Harness's truncation diagnostic; `retain` is unknown when rebuilt from a slot after recovery.
fn truncated(dropped_lines: usize, dropped_bytes: usize, retain: Option<Retain>) -> ToolDiagnostic {
    let kept = match retain {
        None => "",
        Some(Retain::Head) => " to its beginning",
        Some(Retain::Tail) => " to its end",
    };
    ToolDiagnostic {
        severity: ToolDiagnosticSeverity::Warn,
        code: Some("truncated".into()),
        message: format!(
            "Output truncated{kept}: {dropped_lines} lines, {dropped_bytes} bytes dropped"
        ),
        key_order: Default::default(),
    }
}

/// Error text a nested call's summary keeps.
const MAX_SUMMARY_ERROR_CHARS: usize = 500;

/// How a nested call ended, for its slot: error text, from its diagnostics or else its `output`, bounded. The bound
/// is a copy, so the slot never keeps a large output alive through a slice of it.
fn summary_of(
    result: &NestedToolExecutionResult,
    output: &[TextOrImageContent],
) -> NestedToolSummary {
    let error = if result.is_error {
        owned_slice(
            &error_text_of(result, output),
            0,
            Some(MAX_SUMMARY_ERROR_CHARS),
        )
    } else {
        String::new()
    };
    NestedToolSummary {
        is_error: result.is_error,
        duration_ms: result.duration_ms,
        usage: result.usage.clone(),
        error: (!error.is_empty()).then_some(error),
    }
}

/// The error messages of a nested result, else the text items of its output, joined with newlines.
fn error_text_of(result: &NestedToolExecutionResult, output: &[TextOrImageContent]) -> String {
    let errors: Vec<&str> = result
        .diagnostics
        .iter()
        .filter(|diagnostic| diagnostic.severity == ToolDiagnosticSeverity::Error)
        .map(|diagnostic| diagnostic.message.as_str())
        .collect();
    if !errors.is_empty() {
        return errors.join("\n");
    }
    texts_of(output).join("\n")
}

fn texts_of(output: &[TextOrImageContent]) -> Vec<String> {
    output
        .iter()
        .filter_map(|item| match item {
            TextOrImageContent::Text(text) => Some(text.text.to_string()),
            TextOrImageContent::Image(_) | TextOrImageContent::Unknown(_) => None,
        })
        .collect()
}

/// The `meta` of `appendToolResult()`.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct ToolResultMeta {
    pub timestamp: f64,
    pub duration_ms: Option<f64>,
}

/// Append a `pi.tool-result` entry. The content ends with the rendered diagnostics, so the stored message is exactly
/// what the model sees; `data` keeps the structured list. A result's usage is added to `pi.usage` in the same commit.
/// It returns 2 microtasks after `append_entry` settled: await it plainly.
pub async fn append_tool_result(
    tx: &dyn Tx,
    conversation_id: ConversationId,
    call: &ToolCall,
    result: &ToolExecutionResult,
    meta: ToolResultMeta,
) -> Result<TypedEntry<ToolResultData>, AbortReason> {
    let ToolResultMeta {
        timestamp,
        duration_ms,
    } = meta;
    let diagnostics = result.diagnostics.clone().unwrap_or_default();
    let mut content: Content = result.output.as_deref().cloned().unwrap_or_default();
    if !diagnostics.is_empty() {
        content.push(text_content(&render_diagnostics(&diagnostics)));
    }
    let message = ToolResultMessage {
        role: ToolResultRole::ToolResult,
        tool_call_id: call.id.clone(),
        tool_name: call.name.clone(),
        content,
        details: result.details.clone(),
        usage: result.usage.clone(),
        nested_calls: None,
        is_error: result.is_error.unwrap_or(false),
        duration_ms,
        timestamp,
        json: Default::default(),
    };
    if let Some(usage) = &result.usage {
        record_usage(tx, conversation_id, UsageBucket::Tools, &call.name, usage).await?;
    }
    let draft: EntryDraft = TypedEntryDraft {
        model: Some(vec![Message::ToolResult(message)]),
        data: Some(ToolResultData { diagnostics }),
        head: None,
        edits: None,
    }
    .with_kind(&TOOL_RESULT_ENTRY.kind)
    .map_err(AbortReason::error)?;
    // `return tx.appendEntry(...)` of a pending promise: this function's promise adopts it a microtask after it settled,
    // and the caller's `await` resumes a microtask after that.
    let record =
        crate::session::core_thread::adopted(tx.append_entry(conversation_id, draft)).await?;
    typed_entry(record)
}

/// The typed view of an appended entry.
fn typed_entry(record: EntryRecord) -> Result<TypedEntry<ToolResultData>, AbortReason> {
    let data = record
        .data
        .map(pi_durable_rs_js::from_value)
        .transpose()
        .map_err(AbortReason::error)?;
    Ok(TypedEntry {
        id: record.id,
        conversation_id: record.conversation_id,
        kind: record.kind,
        model: record.model,
        data,
        head: record.head,
        edits: record.edits,
        by_task_id: record.by_task_id,
    })
}

fn render_diagnostics(diagnostics: &[ToolDiagnostic]) -> String {
    let lines: Vec<String> = diagnostics
        .iter()
        .map(|diagnostic| {
            let severity = match diagnostic.severity {
                ToolDiagnosticSeverity::Info => "info",
                ToolDiagnosticSeverity::Warn => "warn",
                ToolDiagnosticSeverity::Error => "error",
            };
            format!("[{severity}] {}", diagnostic.message)
        })
        .collect();
    format!("<harness>\n{}\n</harness>", lines.join("\n"))
}

/// Bounded result content and what bounding dropped.
struct BoundedContent {
    content: Content,
    dropped_bytes: usize,
    dropped_lines: usize,
}

/// Bound the text of result content. When the joined text exceeds the limits, the text items are replaced by one
/// bounded item at the position of the first (head) or last (tail) text item; other content is kept.
fn bound_content(content: Content, limits: &OutputLimits) -> BoundedContent {
    let texts: Vec<usize> = content
        .iter()
        .enumerate()
        .filter(|(_, item)| matches!(item, TextOrImageContent::Text(_)))
        .map(|(index, _)| index)
        .collect();
    let joined: String = texts_of(&content).concat();
    let bounded = bound_output(&joined, limits);
    if bounded.dropped_bytes == 0 {
        return BoundedContent {
            content,
            dropped_bytes: 0,
            dropped_lines: 0,
        };
    }
    let keep = match limits.retain {
        Retain::Head => texts.first().copied(),
        Retain::Tail => texts.last().copied(),
    };
    let mut result: Content = Vec::new();
    for (index, item) in content.into_iter().enumerate() {
        match item {
            TextOrImageContent::Text(text) => {
                if Some(index) == keep {
                    result.push(TextOrImageContent::Text(TextContent {
                        text: bounded.text.clone().into(),
                        ..text
                    }));
                }
            }
            other => result.push(other),
        }
    }
    BoundedContent {
        content: result,
        dropped_bytes: bounded.dropped_bytes,
        dropped_lines: bounded.dropped_lines,
    }
}

/// Explicit nested call keys are path segments of the call ID, so IDs of different nested calls never collide, and
/// are never plain positive integers, which default keys use. `__proto__` stays reserved, as it was when keys indexed
/// a JSON object.
fn check_key(key: &str) -> Result<(), AbortReason> {
    let positive_integer = key.starts_with(|c: char| ('1'..='9').contains(&c))
        && key.chars().all(|c| c.is_ascii_digit());
    if key.is_empty() || key.contains('/') || key == "__proto__" || positive_integer {
        return Err(plain_error(format!(
            "Nested call key {} must be non-empty, without \"/\", not \"__proto__\", and not a positive integer",
            pi_durable_rs_js::stringify(&JsonValue::String(key.to_owned()))
        )));
    }
    Ok(())
}

/// Structural JSON equality; object key order does not matter.
fn json_equal(a: &JsonValue, b: &JsonValue) -> bool {
    match (a, b) {
        (JsonValue::Number(a), JsonValue::Number(b)) => a.as_f64() == b.as_f64(),
        (JsonValue::Array(a), JsonValue::Array(b)) => {
            a.len() == b.len() && a.iter().zip(b).all(|(a, b)| json_equal(a, b))
        }
        (JsonValue::Object(a), JsonValue::Object(b)) => {
            a.len() == b.len()
                && a.iter()
                    .all(|(key, value)| b.get(key).is_some_and(|other| json_equal(value, other)))
        }
        _ => a == b,
    }
}

// ─── Helpers ──────────────────────────────────────────────────────────────

/// `tx.doc(LiveDoc, conversationId)`.
async fn live_doc(tx: &dyn Tx, conversation_id: ConversationId) -> Result<Draft, AbortReason> {
    tx.doc(&LIVE_DOC.erased(), DocArgs::owned(conversation_id), None)
        .await
}

/// `tx.doc(NestedCallDoc, taskId, key, null)`.
async fn nested_call_doc(tx: &dyn Tx, task_id: TaskId, key: &str) -> Result<Draft, AbortReason> {
    tx.doc(
        &NESTED_CALL_DOC.erased(),
        DocArgs {
            owner: Some(crate::types::Id::get(task_id)),
            key: Some(key.to_owned()),
        },
        Some(JsonValue::Null),
    )
    .await
}

fn found_draft(found: &FoundSlot) -> &Draft {
    match found {
        FoundSlot::Model { slot } | FoundSlot::Nested { slot } => slot,
    }
}

/// The slot of task `task_id` in a snapshot of `pi.live`, model-issued or nested.
fn snapshot_slot(live: &JsonObject, task_id: TaskId) -> Option<SlotProgress> {
    let id = crate::types::Id::get(task_id) as f64;
    ["tools", "nestedTools"].iter().find_map(|list| {
        live.get(*list)?
            .as_array()?
            .iter()
            .find(|slot| slot.get("taskId").and_then(Json::as_f64) == Some(id))
            .and_then(|slot| pi_durable_rs_js::from_value(slot.to_value()).ok())
    })
}

fn object_json(map: &JsonMap) -> Json {
    Json::from(JsonValue::Object(map.clone()))
}

fn to_json<T: Serialize>(value: &T) -> Json {
    Json::from(serde_json::to_value(value).expect("a value serializes"))
}

fn text_content(text: &str) -> TextOrImageContent {
    TextOrImageContent::Text(TextContent::new(text))
}

fn draft_error(error: TypeError) -> AbortReason {
    AbortReason::error(error)
}

fn plain_error(message: impl Into<String>) -> AbortReason {
    AbortReason::error(PlainError {
        message: message.into(),
    })
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use crate::types::{Cursor, EntryQuery, Page};

    use pi_durable_rs_ai::providers::model_schema::ModelThinkingLevel;
    use pi_durable_rs_chord::context::BACKGROUND_CONTEXT;
    use pi_durable_rs_js::AbortController;
    use pretty_assertions::assert_eq;
    use serde_json::json;

    use super::*;
    use crate::harness::agent::resolve_settings;
    use crate::harness::types::{
        BeforeToolDecision, ContextView, Settings, SettledTask as Settled, ToolExecute,
    };
    use crate::session::session::{SessionImpl, create_session};
    use crate::session::transaction::{Transaction, TransactionScope};
    use crate::storage::memory::MemoryStorage;
    use crate::types::{
        Disarm, ErasedHookInvoke, HookRunner, ROOT_CONVERSATION_ID, TaskCommitChange, TimerCallback,
    };

    fn text(text: &str) -> TextOrImageContent {
        text_content(text)
    }

    fn limits(max_bytes: usize, max_lines: usize, retain: Retain) -> OutputLimits {
        OutputLimits {
            max_bytes,
            max_lines,
            retain,
        }
    }

    #[test]
    fn an_output_is_kept_only_as_the_same_array() {
        let output = Arc::new(vec![text("a")]);
        let kept = ToolExecutionResult {
            output: Some(output.clone()),
            ..ToolExecutionResult::default()
        }
        .clone();
        assert!(same_output(kept.output.as_ref(), Some(&output)));
        let equal = Arc::new(vec![text("a")]);
        assert!(!same_output(Some(&equal), Some(&output)));
        assert!(!same_output(None, Some(&output)));
        assert!(!same_output(Some(&output), None));
        assert!(same_output(None, None));
        // Serialization does not see the identity.
        assert_eq!(
            serde_json::to_value(&kept).unwrap(),
            json!({ "output": [{ "type": "text", "text": "a" }] })
        );
    }

    #[test]
    fn tool_task_results_read_a_version_1_result_as_a_model_issued_calls() {
        let v1: ToolTaskResult =
            pi_durable_rs_js::from_value(json!({ "entryId": 4, "control": { "terminate": true } }))
                .unwrap();
        assert_eq!(
            serde_json::to_value(&v1).unwrap(),
            json!({ "kind": "model", "entryId": 4, "control": { "terminate": true } })
        );
        let model: ToolTaskResult =
            pi_durable_rs_js::from_value(json!({ "kind": "model", "entryId": 5 })).unwrap();
        assert_eq!(
            pi_durable_rs_js::stringify(&serde_json::to_value(&model).unwrap()),
            r#"{"kind":"model","entryId":5}"#
        );
        let nested: ToolTaskResult =
            pi_durable_rs_js::from_value(json!({ "kind": "nested" })).unwrap();
        assert_eq!(nested, ToolTaskResult::Nested);
        assert!(
            pi_durable_rs_js::from_value::<ToolTaskResult>(json!({ "kind": "other" })).is_err()
        );
        assert!(pi_durable_rs_js::from_value::<ToolTaskResult>(json!({})).is_err());
    }

    #[test]
    fn inputs_and_checkpoints_keep_typescripts_key_order() {
        let input = ToolTaskInput::Model {
            assistant: EntryId(11),
            call_id: "call-1".into(),
            unoffered: None,
        };
        assert_eq!(
            pi_durable_rs_js::stringify(&serde_json::to_value(&input).unwrap()),
            r#"{"kind":"model","assistant":11,"callId":"call-1"}"#
        );
        let intent = ToolTaskCheckpoint::Execute {
            arguments: json!({ "path": "a.txt" }).as_object().unwrap().clone(),
            replay: ToolReplay::Unsafe,
            wake: None,
            checkpoint: None,
            tool: None,
        };
        assert_eq!(
            pi_durable_rs_js::stringify(&serde_json::to_value(&intent).unwrap()),
            r#"{"phase":"execute","arguments":{"path":"a.txt"},"replay":"unsafe"}"#
        );
        let parked: ToolTaskCheckpoint = pi_durable_rs_js::from_value(
            json!({ "phase": "parked", "arguments": {}, "replay": "safe", "checkpoint": null }),
        )
        .unwrap();
        assert_eq!(
            parked,
            ToolTaskCheckpoint::Parked {
                arguments: JsonMap::new(),
                replay: ToolReplay::Safe,
                checkpoint: Some(JsonValue::Null),
                tool: None,
            }
        );
    }

    #[test]
    fn version_1_inputs_migrate_to_model_issued_calls() {
        let migrated = migrate(
            json!({ "assistant": 3, "callId": "c" }),
            json!({ "phase": "call" }),
            1,
        )
        .unwrap();
        assert_eq!(
            migrated.input,
            ToolTaskInput::Model {
                assistant: EntryId(3),
                call_id: "c".into(),
                unoffered: None,
            }
        );
        assert_eq!(migrated.checkpoint, ToolTaskCheckpoint::Call);
        let current = migrate(
            json!({ "kind": "model", "assistant": 3, "callId": "c", "unoffered": true }),
            json!({ "phase": "call" }),
            3,
        )
        .unwrap();
        assert!(is_unoffered(&current.input));
    }

    #[test]
    fn harness_errors_carry_one_error_diagnostic() {
        let error = harness_error("blocked", "Tool call blocked: no");
        assert_eq!(
            serde_json::to_value(&error).unwrap(),
            json!({
                "output": [],
                "isError": true,
                "diagnostics": [{ "severity": "error", "code": "blocked", "message": "Tool call blocked: no" }],
            })
        );
    }

    #[test]
    fn truncation_diagnostics_say_which_end_was_kept() {
        assert_eq!(
            truncated(2, 10, Some(Retain::Head)).message,
            "Output truncated to its beginning: 2 lines, 10 bytes dropped"
        );
        assert_eq!(
            truncated(2, 10, Some(Retain::Tail)).message,
            "Output truncated to its end: 2 lines, 10 bytes dropped"
        );
        assert_eq!(
            truncated(0, 1, None).message,
            "Output truncated: 0 lines, 1 bytes dropped"
        );
        assert_eq!(truncated(0, 1, None).severity, ToolDiagnosticSeverity::Warn);
    }

    #[test]
    fn diagnostics_render_as_a_harness_block() {
        let rendered =
            render_diagnostics(&[truncated(1, 2, None), tool_diagnostic("tool_error", "boom")]);
        assert_eq!(
            rendered,
            "<harness>\n[warn] Output truncated: 1 lines, 2 bytes dropped\n[error] boom\n</harness>"
        );
    }

    #[test]
    fn nested_call_keys_are_checked() {
        for good in ["a", "0", "01", "x1", "-1", "1.5"] {
            assert!(check_key(good).is_ok(), "{good}");
        }
        for bad in ["", "a/b", "__proto__", "1", "42"] {
            assert!(check_key(bad).is_err(), "{bad}");
        }
        assert_eq!(
            error_message(&check_key("7").unwrap_err()),
            "Nested call key \"7\" must be non-empty, without \"/\", not \"__proto__\", and not a positive integer"
        );
    }

    #[test]
    fn json_equality_ignores_key_order_and_number_spelling() {
        assert!(json_equal(
            &json!({ "a": 1, "b": [1.0] }),
            &json!({ "b": [1], "a": 1.0 })
        ));
        assert!(!json_equal(
            &json!({ "a": 1 }),
            &json!({ "a": 1, "b": null })
        ));
        assert!(!json_equal(&json!([1, 2]), &json!([2, 1])));
    }

    #[test]
    fn bound_content_keeps_one_text_item_at_the_retained_end() {
        let image = TextOrImageContent::Image(pi_durable_rs_ai::types::ImageContent::new(
            "data",
            "image/png",
        ));
        let content = vec![text("a\nb\n"), image.clone(), text("c\nd\n")];
        let head = bound_content(content.clone(), &limits(1000, 2, Retain::Head));
        assert_eq!(head.content, vec![text("a\nb\n"), image.clone()]);
        assert_eq!((head.dropped_lines, head.dropped_bytes), (2, 4));
        let tail = bound_content(content.clone(), &limits(1000, 2, Retain::Tail));
        assert_eq!(tail.content, vec![image.clone(), text("c\nd\n")]);
        let kept = bound_content(content.clone(), &limits(1000, 10, Retain::Head));
        assert_eq!((kept.content, kept.dropped_bytes), (content, 0));
    }

    #[test]
    fn output_values_are_what_programs_get_without_a_schema() {
        assert_eq!(output_value(&Vec::new()), json!(""));
        assert_eq!(output_value(&vec![text("hi")]), json!("hi"));
        assert_eq!(
            output_value(&vec![text("a"), text("b")]),
            json!([{ "type": "text", "text": "a" }, { "type": "text", "text": "b" }])
        );
    }

    fn record(kind: &str, state: JsonValue) -> TaskRecord {
        pi_durable_rs_js::from_value(json!({
            "id": 12,
            "conversationId": 1,
            "kind": kind,
            "version": 4,
            "input": { "kind": "model", "assistant": 11, "callId": "call-1" },
            "background": false,
            "abortRequested": false,
            "state": state,
        }))
        .unwrap()
    }

    #[test]
    fn gated_calls_sleep_at_the_call_phase() {
        let gated = record(
            "pi.tool",
            json!({ "status": "sleeping", "checkpoint": { "phase": "call" }, "signals": [] }),
        );
        assert!(gated_call(&gated));
        assert!(keeps_children(&gated));
        let parked = record(
            "pi.tool",
            json!({ "status": "sleeping", "checkpoint": { "phase": "parked", "arguments": {}, "replay": "safe" } }),
        );
        assert!(!gated_call(&parked));
        assert!(keeps_children(&parked));
        let executing = record(
            "pi.tool",
            json!({ "status": "running", "checkpoint": { "phase": "execute", "arguments": {}, "replay": "safe" } }),
        );
        assert!(!keeps_children(&executing));
        let other = record(
            "other",
            json!({ "status": "sleeping", "checkpoint": { "phase": "call" } }),
        );
        assert!(!gated_call(&other));
        assert!(!keeps_children(&other));
    }

    fn registration(name: &str, execute: ToolExecute) -> ToolRegistration {
        ToolRegistration {
            name: name.into(),
            description: format!("The {name} tool"),
            parameters: json!({
                "type": "object",
                "properties": { "path": { "type": "string" } },
                "required": ["path"],
            }),
            constrained_sampling: None,
            namespace: None,
            replay: None,
            execution_mode: None,
            prepare_arguments: None,
            structured_output_schema: None,
            subject: None,
            callers: None,
            deferred: false,
            output_limits: None,
            execute,
            cancel: None,
        }
    }

    fn echo() -> ToolExecute {
        Arc::new(|args, _, _| {
            async move {
                Ok(ToolReturn::Result(ToolExecutionResult {
                    output: Some(
                        vec![text(&format!(
                            "read {}",
                            pi_durable_rs_js::stringify(&args)
                        ))]
                        .into(),
                    ),
                    ..ToolExecutionResult::default()
                }))
            }
            .boxed()
        })
    }

    #[test]
    fn structured_output_is_checked_against_the_schema() {
        let mut tool = registration("read", echo());
        let result = |value: Option<JsonValue>| ToolExecutionResult {
            structured_output: value,
            ..ToolExecutionResult::default()
        };
        assert_eq!(
            structured_output_error(&tool, &result(Some(json!(1))))
                .unwrap()
                .as_deref(),
            Some("Tool read returned structuredOutput but declares no structuredOutputSchema")
        );
        assert_eq!(structured_output_error(&tool, &result(None)).unwrap(), None);
        tool.structured_output_schema = Some(json!({
            "type": "object",
            "properties": { "size": { "type": "number" } },
            "required": ["size"],
        }));
        assert_eq!(
            structured_output_error(&tool, &result(Some(json!({ "size": 3 })))).unwrap(),
            None
        );
        assert_eq!(
            structured_output_error(&tool, &result(None))
                .unwrap()
                .as_deref(),
            Some("Tool read returned no structuredOutput")
        );
        let broken = structured_output_error(&tool, &result(Some(json!({ "size": "big" }))))
            .unwrap()
            .unwrap();
        assert!(
            broken.starts_with(
                "Tool read returned structuredOutput that does not match its schema: size: "
            ),
            "{broken}"
        );
    }

    /// A Session over a fresh `MemoryStorage` with the root conversation created.
    async fn session_with_root() -> Arc<SessionImpl> {
        let session = create_session(Arc::new(MemoryStorage::new()), None);
        session
            .commit_with(
                Box::new(|tx: &Transaction| {
                    async move {
                        tx.create_root_conversation().await?;
                        Ok(())
                    }
                    .boxed()
                }),
                &BACKGROUND_CONTEXT,
                None,
                None,
            )
            .await
            .unwrap();
        session
    }

    /// The stored JSON text of entry `id`.
    async fn entry_text(session: &SessionImpl, id: EntryId) -> String {
        let entry = session
            .commit_with(
                Box::new(move |tx: &Transaction| async move { tx.entry(id).await }.boxed()),
                &BACKGROUND_CONTEXT,
                None,
                None,
            )
            .await
            .unwrap()
            .unwrap();
        pi_durable_rs_js::stringify(&serde_json::to_value(&entry).unwrap())
    }

    #[tokio::test]
    async fn tool_results_are_stored_in_typescripts_key_order() {
        let session = session_with_root().await;
        let call = ToolCall::new("call-1", "read", JsonMap::new());
        let result = ToolExecutionResult {
            output: Some(vec![text("read {\"path\":\"a.txt\"}")].into()),
            ..ToolExecutionResult::default()
        };
        let entry = session
            .commit_with(
                Box::new(move |tx: &Transaction| {
                    async move {
                        let meta = ToolResultMeta {
                            timestamp: 1767225601000.0,
                            duration_ms: Some(1000.0),
                        };
                        append_tool_result(tx, ROOT_CONVERSATION_ID, &call, &result, meta).await
                    }
                    .boxed()
                }),
                &BACKGROUND_CONTEXT,
                None,
                None,
            )
            .await
            .unwrap();
        // As crates/pi-durable-rs/tests/scenarios/fixtures/expected/crash-during-tool/commits.jsonl stores it, without the
        // task attribution.
        assert_eq!(
            entry_text(&session, entry.id).await,
            format!(
                r#"{{"model":[{{"role":"toolResult","toolCallId":"call-1","toolName":"read","content":[{{"type":"text","text":"read {{\"path\":\"a.txt\"}}"}}],"isError":false,"durationMs":1000,"timestamp":1767225601000}}],"data":{{"diagnostics":[]}},"kind":"pi.tool-result","id":{},"conversationId":1}}"#,
                crate::types::Id::get(entry.id)
            )
        );
    }

    /// Hook sets the fake runtime dispatches to, in order.
    struct Hooks(Vec<ToolHooks>);

    impl HookRunner<ToolHooks> for Hooks {
        fn each_erased<'a>(
            &'a self,
            name: &'a str,
            mut invoke: ErasedHookInvoke<'a>,
            _task: Option<&'a str>,
        ) -> BoxFuture<'a, Result<(), AbortReason>> {
            Box::pin(async move {
                for hooks in &self.0 {
                    let has = match name {
                        "beforeTool" => hooks.before_tool.is_some(),
                        "afterTool" => hooks.after_tool.is_some(),
                        _ => false,
                    };
                    if has && let Some(ran) = invoke(hooks) {
                        ran.await?;
                    }
                }
                Ok(())
            })
        }
    }

    /// A task runtime over a memory Session, for one tool task of the root conversation.
    struct FakeRuntime {
        session: Arc<SessionImpl>,
        task: Mutex<Running>,
        agent: Agent,
        hooks: Arc<Hooks>,
        controller: AbortController,
        memos: Mutex<HashMap<String, JsonValue>>,
        states: Arc<Mutex<Vec<Next>>>,
        reports: Mutex<Vec<String>>,
        /// What every commit fails with, when set.
        commit_error: Mutex<Option<AbortReason>>,
        /// What `report` fails with, when set, as it does once the invocation ended.
        report_error: Mutex<Option<AbortReason>>,
    }

    impl FakeRuntime {
        fn new(
            session: Arc<SessionImpl>,
            task: Running,
            tools: Vec<ToolRegistration>,
            hooks: Vec<ToolHooks>,
        ) -> Arc<Self> {
            Arc::new(Self {
                session,
                task: Mutex::new(task),
                agent: Agent {
                    model: None,
                    thinking_level: ModelThinkingLevel::Off,
                    extensions: Vec::new(),
                    tools,
                    callable: Vec::new(),
                    deferred: Vec::new(),
                    sections: Vec::new(),
                    instructions: None,
                    cwd: None,
                    max_turns: None,
                    compaction: None,
                    cache_retention: None,
                },
                hooks: Arc::new(Hooks(hooks)),
                controller: AbortController::new(),
                memos: Mutex::new(HashMap::new()),
                states: Arc::new(Mutex::new(Vec::new())),
                reports: Mutex::new(Vec::new()),
                commit_error: Mutex::new(None),
                report_error: Mutex::new(None),
            })
        }
    }

    impl DocumentReader for FakeRuntime {
        fn snapshot(
            &self,
            _token: &AnyDocToken,
            _args: DocArgs,
            _context: &Context,
        ) -> BoxFuture<'static, Result<Option<JsonObject>, AbortReason>> {
            futures::future::ready(Ok(None)).boxed()
        }

        fn snapshot_as_of(
            &self,
            _token: &AnyDocToken,
            _args: DocArgs,
            _at: EntryId,
            _context: &Context,
        ) -> BoxFuture<'static, Result<Option<JsonObject>, AbortReason>> {
            unreachable!("not used by these tests")
        }
    }

    impl DocumentObserver for FakeRuntime {
        fn watch_doc(
            &self,
            _token: &AnyDocToken,
            _args: DocArgs,
            _context: &Context,
        ) -> BoxFuture<'static, Result<Option<DocumentWatch>, AbortReason>> {
            unreachable!("not used by these tests")
        }
    }

    impl TaskRuntime<ToolTaskInput, ToolTaskCheckpoint, ToolTaskResult, ToolHooks> for FakeRuntime {
        fn task_id(&self) -> TaskId {
            self.task.lock().id
        }

        fn conversation_id(&self) -> ConversationId {
            ROOT_CONVERSATION_ID
        }

        fn signal(&self) -> pi_durable_rs_js::AbortSignal {
            self.controller.signal().clone()
        }

        fn registry(&self) -> Arc<dyn RegistrySnapshot> {
            unreachable!("not used by these tests")
        }

        fn agent(&self, _context: &Context) -> BoxFuture<'static, Result<Agent, AbortReason>> {
            futures::future::ready(Ok(self.agent.clone())).boxed()
        }

        fn settings(&self) -> Settings {
            resolve_settings(None)
        }

        fn models(&self) -> Arc<dyn Models> {
            unreachable!("not used by these tests")
        }

        fn env(
            &self,
            _context: &Context,
        ) -> BoxFuture<'static, Result<Option<Arc<dyn ExecutionEnv>>, AbortReason>> {
            futures::future::ready(Ok(None)).boxed()
        }

        fn hooks(&self) -> Arc<dyn HookRunner<ToolHooks>> {
            self.hooks.clone()
        }

        fn commit(
            &self,
            change: TaskCommitChange<'static, ToolTaskInput, ToolTaskCheckpoint, ToolTaskResult>,
            context: &Context,
            options: Option<CommitOptions>,
        ) -> BoxFuture<'static, Result<(), AbortReason>> {
            if let Some(error) = self.commit_error.lock().clone() {
                // It rejects a microtask later, not at the call.
                return async move {
                    crate::session::core_thread::microtask().await;
                    Err(error)
                }
                .boxed();
            }
            let task = self.task.lock().clone();
            let states = self.states.clone();
            let scope = TransactionScope {
                conversation_id: Some(ROOT_CONVERSATION_ID),
                task_id: None,
            };
            self.session.commit_with(
                Box::new(move |tx: &Transaction| {
                    async move {
                        if let Some(next) = change(tx, task).await? {
                            states.lock().push(next);
                        }
                        Ok(())
                    }
                    .boxed()
                }),
                context,
                Some(scope),
                options,
            )
        }

        fn memo(
            &self,
            name: &str,
            _context: &Context,
        ) -> BoxFuture<'static, Result<Option<JsonValue>, AbortReason>> {
            futures::future::ready(Ok(self.memos.lock().get(name).cloned())).boxed()
        }

        fn memo_or(
            &self,
            name: &str,
            candidate: JsonValue,
            _context: &Context,
        ) -> BoxFuture<'static, Result<JsonValue, AbortReason>> {
            futures::future::ready(Ok(self
                .memos
                .lock()
                .entry(name.to_owned())
                .or_insert(candidate)
                .clone()))
            .boxed()
        }

        fn read_signal(
            &self,
            _token: &SignalToken,
            _key: &str,
            _context: &Context,
        ) -> BoxFuture<'static, Result<Option<SignalState>, AbortReason>> {
            unreachable!("not used by these tests")
        }

        fn get_task(
            &self,
            _id: TaskId,
            _context: &Context,
        ) -> BoxFuture<'static, Result<Option<TaskRecord>, AbortReason>> {
            futures::future::ready(Ok(None)).boxed()
        }

        fn wait_for_task(
            &self,
            _id: TaskId,
            _context: &Context,
        ) -> BoxFuture<'static, Result<Settled, AbortReason>> {
            unreachable!("not used by these tests")
        }

        fn abort_owned(
            &self,
            _id: TaskId,
            _context: &Context,
        ) -> BoxFuture<'static, Result<(), AbortReason>> {
            futures::future::ready(Ok(())).boxed()
        }

        fn owned_tasks(
            &self,
            _context: &Context,
        ) -> BoxFuture<'static, Result<Vec<TaskRecord>, AbortReason>> {
            futures::future::ready(Ok(Vec::new())).boxed()
        }

        fn outcomes(
            &self,
            _ids: &[TaskId],
            _context: &Context,
        ) -> BoxFuture<'static, Result<Vec<TaskOutcome>, AbortReason>> {
            unreachable!("not used by these tests")
        }

        fn conversation(
            &self,
            _id: ConversationId,
            _context: &Context,
        ) -> BoxFuture<'static, Result<Option<Arc<dyn ConversationHandle>>, AbortReason>> {
            unreachable!("not used by these tests")
        }

        fn entry(
            &self,
            id: EntryId,
            context: &Context,
        ) -> BoxFuture<'static, Result<Option<EntryRecord>, AbortReason>> {
            self.session.commit_with(
                Box::new(move |tx: &Transaction| async move { tx.entry(id).await }.boxed()),
                context,
                None,
                None,
            )
        }

        fn entries(
            &self,
            _query: EntryQuery,
            _limit: usize,
            _cursor: Option<Cursor>,
            _context: &Context,
        ) -> BoxFuture<'static, Result<Page<EntryRecord, Cursor>, AbortReason>> {
            unreachable!("not used by these tests")
        }

        fn context(
            &self,
            _conversation_id: ConversationId,
            _context: &Context,
            _at: Option<EntryId>,
        ) -> BoxFuture<'static, Result<ContextView, AbortReason>> {
            unreachable!("not used by these tests")
        }

        fn now(&self) -> Result<f64, AbortReason> {
            Ok(1767225601000.0)
        }

        fn set_timer(&self, _callback: TimerCallback, _delay_ms: f64) -> Disarm {
            Box::new(|| {})
        }

        fn report(&self, error: AbortReason, _from: Option<ReportFrom>) -> Result<(), AbortReason> {
            if let Some(failure) = self.report_error.lock().clone() {
                return Err(failure);
            }
            self.reports.lock().push(error_message(&error));
            Ok(())
        }

        fn sleep_until(
            &self,
            _until: f64,
            _checkpoint: ToolTaskCheckpoint,
            _context: &Context,
        ) -> BoxFuture<'static, Result<(), AbortReason>> {
            unreachable!("not used by these tests")
        }
    }

    /// Off a core `Api.core` is `None`, and a mark from a tool's thread with no runtime runs on that thread: its commit
    /// starts on the runtime the attempt started on, so it does not panic, and the result gets what it reported.
    #[tokio::test]
    async fn a_tool_off_a_core_reports_from_a_thread_without_a_runtime() {
        let (session, task) = model_call(json!({ "path": "a.txt" })).await;
        let reporter: ToolExecute = Arc::new(|_args, api, _context| {
            async move {
                let reported = std::thread::spawn(move || {
                    api.output(
                        crate::harness::types::OutputChunk::Text("from a thread\n"),
                        None,
                    )
                });
                let reported = tokio::task::spawn_blocking(move || reported.join())
                    .await
                    .unwrap()
                    .expect("reporting from a thread does not panic");
                reported?;
                Ok(ToolReturn::Result(ToolExecutionResult::default()))
            }
            .boxed()
        });
        let runtime = FakeRuntime::new(
            session.clone(),
            task.clone(),
            vec![registration("read", reporter)],
            Vec::new(),
        );
        run_call_phase(&runtime, task).await;
        let stored = entry_text(&session, settled_entry(&runtime)).await;
        assert!(
            stored.contains(r#""content":[{"type":"text","text":"from a thread\n"}]"#),
            "{stored}"
        );
    }

    /// A Session with an assistant entry calling `read`, and the running tool task for that call.
    async fn model_call(arguments: JsonValue) -> (Arc<SessionImpl>, Running) {
        model_call_named("read", arguments).await
    }

    /// A Session with an assistant entry calling the tool `name`, and the running tool task for that call.
    async fn model_call_named(name: &str, arguments: JsonValue) -> (Arc<SessionImpl>, Running) {
        let session = session_with_root().await;
        let assistant: Message = pi_durable_rs_js::from_value(json!({
            "role": "assistant",
            "content": [{ "type": "toolCall", "id": "call-1", "name": name, "arguments": arguments }],
            "api": "openai-responses",
            "provider": "openai",
            "model": "test",
            "usage": {
                "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "totalTokens": 0,
                "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "total": 0 },
            },
            "stopReason": "toolUse",
            "timestamp": 0,
        }))
        .unwrap();
        let entry = session
            .commit_with(
                Box::new(move |tx: &Transaction| {
                    async move {
                        let mut draft = EntryDraft::new("pi.assistant");
                        draft.model = Some(vec![assistant]);
                        tx.append_entry(ROOT_CONVERSATION_ID, draft).await
                    }
                    .boxed()
                }),
                &BACKGROUND_CONTEXT,
                None,
                None,
            )
            .await
            .unwrap();
        let task: Running = pi_durable_rs_js::from_value(json!({
            "id": 12,
            "conversationId": 1,
            "kind": "pi.tool",
            "version": 4,
            "input": { "kind": "model", "assistant": entry.id, "callId": "call-1" },
            "background": false,
            "abortRequested": false,
            "state": { "status": "running", "checkpoint": { "phase": "call" } },
            "startedAt": 1767225600000.0,
        }))
        .unwrap();
        (session, task)
    }

    async fn run_call_phase(runtime: &Arc<FakeRuntime>, task: Running) {
        let phase = TOOL_TASK.definition.phases["call"].clone();
        phase(task, runtime.clone(), BACKGROUND_CONTEXT.clone())
            .await
            .unwrap();
    }

    /// The entry a model-issued call settled with.
    fn settled_entry(runtime: &FakeRuntime) -> EntryId {
        let states = runtime.states.lock();
        let Some(NextTaskState::Terminal {
            outcome:
                TaskOutcome::Completed {
                    result: ToolTaskResult::Model { entry_id, .. },
                },
        }) = states.last()
        else {
            panic!("the call did not complete: {states:?}");
        };
        *entry_id
    }

    #[tokio::test]
    async fn a_model_issued_call_records_intent_runs_and_appends_its_result() {
        let (session, task) = model_call(json!({ "path": "a.txt" })).await;
        let runtime = FakeRuntime::new(
            session.clone(),
            task.clone(),
            vec![registration("read", echo())],
            Vec::new(),
        );
        run_call_phase(&runtime, task).await;
        let first = runtime.states.lock().first().cloned();
        assert_eq!(
            first,
            Some(NextTaskState::Running {
                checkpoint: ToolTaskCheckpoint::Execute {
                    arguments: json!({ "path": "a.txt" }).as_object().unwrap().clone(),
                    replay: ToolReplay::Unsafe,
                    wake: None,
                    checkpoint: None,
                    tool: None,
                },
            })
        );
        let entry = settled_entry(&runtime);
        let stored = entry_text(&session, entry).await;
        assert!(
            stored.starts_with(
                r#"{"model":[{"role":"toolResult","toolCallId":"call-1","toolName":"read","content":[{"type":"text","text":"read {\"path\":\"a.txt\"}"}],"isError":false,"durationMs":1000,"timestamp":1767225601000}],"data":{"diagnostics":[]},"kind":"pi.tool-result""#
            ),
            "{stored}"
        );
    }

    /// The arguments of edit tool calls whose `edits` is a JSON string nested 1,000, 5,000 and 100,000 levels deep
    /// (counting the arguments object): an array of arrays, an object that is no edit, one edit with a deep member,
    /// and an array before a top-level `oldText`/`newText` pair.
    fn deep_edit_arguments() -> Vec<JsonValue> {
        let mut cases = Vec::new();
        for depth in [1_000, 5_000, 100_000] {
            let arrays = |levels: usize| format!("{}{}", "[".repeat(levels), "]".repeat(levels));
            let object = format!(
                "{}null{}",
                "{\"a\":".repeat(depth - 1),
                "}".repeat(depth - 1)
            );
            let edit = format!(
                "{{\"oldText\":\"x\",\"newText\":\"y\",\"deep\":{}}}",
                arrays(depth - 3)
            );
            cases.push(json!({ "path": "f", "edits": arrays(depth - 1) }));
            cases.push(json!({ "path": "f", "edits": object }));
            cases.push(json!({ "path": "f", "edits": edit }));
            cases.push(
                json!({ "path": "f", "edits": arrays(depth - 1), "oldText": "x", "newText": "y" }),
            );
        }
        cases
    }

    /// Edits sent as a JSON string nested deeply, repaired and checked on a thread with a 2 MiB stack. Repair never
    /// fails: an array or an edit becomes the edits and an object that is no edit leaves the string, which the schema
    /// check reports. The 5,000- and 100,000-level edits fail with
    /// "Maximum call stack size exceeded", and the 1,000-level ones pass or fail the check with its message.
    #[test]
    fn edits_sent_as_deeply_nested_json_strings_are_checked_as_typescript() {
        let cases = deep_edit_arguments();
        let actual = std::thread::Builder::new()
            .stack_size(2 * 1024 * 1024)
            .spawn(move || {
                let tool = crate::tools::edit::create_edit_tool();
                let call = ToolCall::new("call-1", "edit", JsonMap::new());
                cases
                    .into_iter()
                    .map(|args| match prepare(&tool, args) {
                        Err(error) => json!({ "invalid": error }),
                        Ok(prepared) => {
                            let checked = validate(&tool, &call, &prepared);
                            pi_durable_rs_js::drop_deep(prepared);
                            match checked {
                                Checked::Valid { args } => {
                                    pi_durable_rs_js::drop_deep(JsonValue::Object(args));
                                    json!({ "valid": true })
                                }
                                Checked::Invalid { error } => json!({ "invalid": error }),
                            }
                        }
                    })
                    .collect::<Vec<_>>()
            })
            .unwrap()
            .join()
            .unwrap();
        // The outcomes, by the first line of the message.
        let outcome = |index: usize| match &actual[index]["invalid"] {
            JsonValue::String(message) => message.lines().next().unwrap().to_owned(),
            _ => "valid".to_owned(),
        };
        let failed = "Validation failed for tool \"edit\":";
        let overflow = "Maximum call stack size exceeded";
        assert_eq!(
            (0..12).map(outcome).collect::<Vec<_>>(),
            [
                failed, failed, "valid", failed, overflow, failed, overflow, overflow, overflow,
                failed, overflow, overflow,
            ]
        );
    }

    /// An edit call whose `edits` is a JSON string of 100,000 nested arrays settles with `invalid_arguments` and
    /// the RangeError message, on a thread with a 2 MiB stack, without running the tool.
    #[test]
    fn an_edit_call_with_edits_nested_100_000_levels_deep_settles_invalid() {
        std::thread::Builder::new()
            .stack_size(2 * 1024 * 1024)
            .spawn(|| {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap()
                    .block_on(async {
                        let deep = format!("{}{}", "[".repeat(99_999), "]".repeat(99_999));
                        let (session, task) =
                            model_call_named("edit", json!({ "path": "f", "edits": deep })).await;
                        let runtime = FakeRuntime::new(
                            session.clone(),
                            task.clone(),
                            vec![crate::tools::edit::create_edit_tool()],
                            Vec::new(),
                        );
                        run_call_phase(&runtime, task).await;
                        assert_eq!(runtime.states.lock().len(), 1, "no intent was recorded");
                        let stored = entry_text(&session, settled_entry(&runtime)).await;
                        assert!(
                            stored.contains(
                                r#"{"severity":"error","code":"invalid_arguments","message":"Maximum call stack size exceeded"}"#
                            ),
                            "{stored}"
                        );
                    })
            })
            .unwrap()
            .join()
            .unwrap();
    }

    #[tokio::test]
    async fn invalid_arguments_and_unknown_tools_settle_without_running() {
        let (session, task) = model_call(json!({})).await;
        let runtime = FakeRuntime::new(
            session.clone(),
            task.clone(),
            vec![registration("read", echo())],
            Vec::new(),
        );
        run_call_phase(&runtime, task).await;
        assert_eq!(runtime.states.lock().len(), 1, "no intent was recorded");
        let stored = entry_text(&session, settled_entry(&runtime)).await;
        assert!(stored.contains(r#""code":"invalid_arguments""#), "{stored}");

        let (session, task) = model_call(json!({ "path": "a.txt" })).await;
        let runtime = FakeRuntime::new(session.clone(), task.clone(), Vec::new(), Vec::new());
        run_call_phase(&runtime, task).await;
        let stored = entry_text(&session, settled_entry(&runtime)).await;
        assert!(
            stored.contains(r#"{"severity":"error","code":"tool_unavailable","message":"Tool read is not available"}"#),
            "{stored}"
        );
        assert!(
            stored
                .contains(r#""text":"<harness>\n[error] Tool read is not available\n</harness>""#),
            "{stored}"
        );
    }

    #[tokio::test]
    async fn before_tool_blocks_and_after_tool_replaces_the_result() {
        let block = ToolHooks {
            before_tool: Some(Arc::new(|_, _, _| {
                async move {
                    Ok(Some(BeforeToolDecision {
                        arguments: None,
                        block: Some("not today".into()),
                        sleep: None,
                    }))
                }
                .boxed()
            })),
            ..ToolHooks::default()
        };
        let (session, task) = model_call(json!({ "path": "a.txt" })).await;
        let runtime = FakeRuntime::new(
            session.clone(),
            task.clone(),
            vec![registration("read", echo())],
            vec![block],
        );
        run_call_phase(&runtime, task).await;
        let stored = entry_text(&session, settled_entry(&runtime)).await;
        assert!(stored.contains("Tool call blocked: not today"), "{stored}");

        let replace = ToolHooks {
            after_tool: Some(Arc::new(|_, result, _, _| {
                async move {
                    Ok(Some(ToolExecutionResult {
                        output: Some(vec![text("replaced")].into()),
                        ..result
                    }))
                }
                .boxed()
            })),
            ..ToolHooks::default()
        };
        let (session, task) = model_call(json!({ "path": "a.txt" })).await;
        let runtime = FakeRuntime::new(
            session.clone(),
            task.clone(),
            vec![registration("read", echo())],
            vec![replace],
        );
        run_call_phase(&runtime, task).await;
        let stored = entry_text(&session, settled_entry(&runtime)).await;
        assert!(
            stored.contains(r#""content":[{"type":"text","text":"replaced"}]"#),
            "{stored}"
        );
    }

    #[tokio::test]
    async fn a_throwing_tool_fails_the_task_with_an_error_result() {
        let throws: ToolExecute =
            Arc::new(|_, _, _| async move { Err(plain_error("boom")) }.boxed());
        let (session, task) = model_call(json!({ "path": "a.txt" })).await;
        let runtime = FakeRuntime::new(
            session.clone(),
            task.clone(),
            vec![registration("read", throws)],
            Vec::new(),
        );
        run_call_phase(&runtime, task).await;
        let last = runtime.states.lock().last().cloned();
        let Some(NextTaskState::Terminal {
            outcome:
                TaskOutcome::Failed {
                    error,
                    result:
                        Some(ToolTaskResult::Model {
                            entry_id,
                            control: None,
                        }),
                },
        }) = last
        else {
            panic!("the call did not fail: {last:?}");
        };
        assert_eq!(error.message, "Tool read threw");
        let stored = entry_text(&session, entry_id).await;
        assert!(stored.contains(r#""isError":true"#), "{stored}");
        assert!(
            stored.contains(r#"{"severity":"error","code":"tool_error","message":"boom"}"#),
            "{stored}"
        );
    }

    #[tokio::test]
    async fn api_commits_take_their_place_on_the_line_at_the_call() {
        let (session, task) = model_call(json!({ "path": "a.txt" })).await;
        let tool = registration("read", echo());
        let runtime = FakeRuntime::new(session, task.clone(), vec![tool.clone()], Vec::new());
        let erased: Runtime = runtime.clone();
        let call = read_call(&erased, &task.input, &BACKGROUND_CONTEXT)
            .await
            .unwrap();
        let api = start_attempt(
            &erased,
            &task.input,
            &call,
            &tool,
            Resumed::default(),
            false,
            &BACKGROUND_CONTEXT,
        )
        .await
        .unwrap();
        let order = Arc::new(Mutex::new(Vec::new()));
        let commit = |name: &'static str| {
            let order = order.clone();
            api.commit(
                Box::new(move |_| {
                    async move {
                        order.lock().push(name);
                        Ok(Box::new(name) as CommitValue)
                    }
                    .boxed()
                }),
                &BACKGROUND_CONTEXT,
                None,
            )
        };
        let first = commit("first");
        let second = commit("second");
        // Polled in reverse order, they still run in call order.
        let name = |value: CommitValue| *value.downcast::<&str>().unwrap();
        assert_eq!(name(second.await.unwrap()), "second");
        assert_eq!(name(first.await.unwrap()), "first");
        assert_eq!(*order.lock(), vec!["first", "second"]);
        api.end().await.unwrap();
        assert!(api.assert_live().is_err());
    }

    #[tokio::test]
    async fn a_repair_to_a_non_object_fails_validation_with_typescripts_message() {
        let (session, task) = model_call(json!({ "path": "a.txt" })).await;
        let mut tool = registration("read", echo());
        tool.prepare_arguments = Some(Arc::new(|_| Ok(json!(["a.txt"]))));
        let runtime = FakeRuntime::new(session.clone(), task.clone(), vec![tool], Vec::new());
        run_call_phase(&runtime, task).await;
        let stored = entry_text(&session, settled_entry(&runtime)).await;
        let message = "Validation failed for tool \"read\":\n  - root: expected object, got array\n\nReceived arguments:\n[\n  \"a.txt\"\n]";
        assert!(
            stored.contains(&pi_durable_rs_js::stringify(&json!({
                "severity": "error",
                "code": "invalid_arguments",
                "message": message,
            }))),
            "{stored}"
        );
    }

    #[tokio::test]
    async fn output_throws_where_typescript_throws() {
        let (session, task) = model_call(json!({ "path": "a.txt" })).await;
        let tool = registration("read", echo());
        let runtime = FakeRuntime::new(session, task.clone(), vec![tool.clone()], Vec::new());
        let erased: Runtime = runtime.clone();
        let call = read_call(&erased, &task.input, &BACKGROUND_CONTEXT)
            .await
            .unwrap();
        let api = start_attempt(
            &erased,
            &task.input,
            &call,
            &tool,
            Resumed::default(),
            false,
            &BACKGROUND_CONTEXT,
        )
        .await
        .unwrap();
        let skipped = ShellOutputSkip {
            bytes: 2,
            newlines: 1,
            ends_with_newline: true,
        };
        // The tool keeps the head of its output, which cannot count a skip.
        let refused = api
            .output(OutputChunk::Text("b\n"), Some(skipped))
            .unwrap_err();
        assert_eq!(
            error_message(&refused),
            "Skipped output requires tail retention"
        );
        api.output(OutputChunk::Text("c\n"), None).unwrap();
        assert_eq!(api.retained_output().unwrap().text, "c\n");
        api.end().await.unwrap();
        let settled = api.output(OutputChunk::Text("d\n"), None).unwrap_err();
        assert_eq!(error_message(&settled), "Tool call call-1 has settled");
    }

    #[tokio::test]
    async fn ending_fails_when_a_failed_progress_commit_cannot_be_reported() {
        // `onError` throws when `runtime.report` does, which rejects the commit `stop()` waits for, so
        // `attempt.end()` and the run reject with that error.
        let (session, task) = model_call(json!({ "path": "a.txt" })).await;
        // On the Session's core: the progress commit starts there, and
        // `end()` reaches `stop()` while that commit is still in flight.
        session
            .clone()
            .run_on_core(move || async move {
                let tool = registration("read", echo());
                let runtime =
                    FakeRuntime::new(session, task.clone(), vec![tool.clone()], Vec::new());
                let erased: Runtime = runtime.clone();
                let call = read_call(&erased, &task.input, &BACKGROUND_CONTEXT)
                    .await
                    .unwrap();
                let api = start_attempt(
                    &erased,
                    &task.input,
                    &call,
                    &tool,
                    Resumed::default(),
                    false,
                    &BACKGROUND_CONTEXT,
                )
                .await
                .unwrap();
                let ended = plain_error("Task invocation ended");
                *runtime.commit_error.lock() = Some(plain_error("commit failed"));
                *runtime.report_error.lock() = Some(ended.clone());
                // The first change commits at once; ending waits for that commit.
                api.output(OutputChunk::Text("a\n"), None).unwrap();
                let error = api.end().await.unwrap_err();
                assert!(error.ptr_eq(&ended));
                assert!(runtime.reports.lock().is_empty());
            })
            .await;
    }

    /// Tool calls run by a Harness with the faux provider, its stored entries checked as JSON text.
    mod harness_runs {
        use std::sync::LazyLock;

        use futures::FutureExt;
        use parking_lot::Mutex;
        use pi_durable_rs_ai::providers::faux::{
            FauxAssistantMessageOptions, FauxToolCallOptions, faux_assistant_message,
            faux_tool_call,
        };
        use pi_durable_rs_ai::types::{AssistantMessage, StopReason, TextOrImageContent};
        use pi_durable_rs_chord::context::BACKGROUND_CONTEXT;
        use pretty_assertions::assert_eq;
        use serde_json::json;

        use crate::harness::harness::tests::{
            Opened, STEPS, entries_text, faux_agent, input, open_harness_with,
        };
        use crate::harness::types::{
            NestedCallOptions, RootOptions, ToolExecutionResult, ToolPark, ToolRegistration,
            ToolReturn, ToolTaskOptions,
        };
        use crate::types::{JoinPolicy, TaskId, TaskOptions, TaskOwnership};
        use pi_durable_rs_chord::json::JsonValue;

        fn text(text: &str) -> TextOrImageContent {
            TextOrImageContent::Text(pi_durable_rs_ai::types::TextContent::new(text))
        }

        fn result(output: &str) -> ToolReturn {
            ToolReturn::Result(ToolExecutionResult {
                output: Some(vec![text(output)].into()),
                ..ToolExecutionResult::default()
            })
        }

        fn tool(name: &str, execute: crate::harness::types::ToolExecute) -> ToolRegistration {
            ToolRegistration {
                name: name.to_owned(),
                description: format!("The {name} tool"),
                parameters: json!({ "type": "object" }),
                constrained_sampling: None,
                namespace: None,
                replay: None,
                execution_mode: None,
                prepare_arguments: None,
                structured_output_schema: None,
                subject: None,
                callers: None,
                deferred: false,
                output_limits: None,
                execute,
                cancel: None,
            }
        }

        fn answer(
            content: impl Into<pi_durable_rs_ai::providers::faux::FauxAssistantContent>,
            stop: StopReason,
        ) -> AssistantMessage {
            faux_assistant_message(
                content,
                FauxAssistantMessageOptions {
                    stop_reason: Some(stop),
                    ..FauxAssistantMessageOptions::default()
                },
            )
        }

        fn call(name: &str, id: &str) -> AssistantMessage {
            answer(
                faux_tool_call(
                    name,
                    serde_json::Map::new(),
                    FauxToolCallOptions {
                        id: Some(id.to_owned()),
                    },
                ),
                StopReason::ToolUse,
            )
        }

        /// The conversation's entries as JSON text, with what differs per run replaced: the faux provider's `api`,
        /// the answers' `timestamp`, and the results' `durationMs`.
        async fn stored(conversation: &dyn crate::harness::types::Conversation) -> Vec<String> {
            entries_text(conversation)
                .await
                .into_iter()
                .map(|text| {
                    let mut entry: JsonValue = serde_json::from_str(&text).unwrap();
                    if let Some(messages) = entry.get_mut("model").and_then(JsonValue::as_array_mut)
                    {
                        for message in messages {
                            if message["role"] == "assistant" {
                                message["api"] = json!("faux");
                                message["timestamp"] = json!(0);
                            }
                            if message["role"] == "toolResult" {
                                message["durationMs"] = json!(0);
                            }
                        }
                    }
                    pi_durable_rs_js::stringify(&entry)
                })
                .collect()
        }

        /// Run one input to idle on a root conversation with the faux model and `answers`. The calls run on the
        /// Harness's core, so each continuation comes in a fixed order and the counter clock's stamps do not depend on
        /// scheduling.
        async fn run(
            tools: Vec<ToolRegistration>,
            answers: Vec<AssistantMessage>,
        ) -> (
            Opened,
            std::sync::Arc<dyn crate::harness::types::Conversation>,
        ) {
            let opened = open_harness_with(tools).await;
            opened
                .faux
                .set_responses(answers.into_iter().map(Into::into).collect());
            // Run on the Harness's core: the clock reads, and so the timestamps,
            // do not depend on how the test's calls interleave with the core's work.
            let harness = opened.harness.clone();
            let root = opened
                .harness
                .run_on_core(move || async move {
                    let root = harness
                        .root(
                            &BACKGROUND_CONTEXT,
                            Some(RootOptions {
                                agent: Some(faux_agent()),
                                init: None,
                            }),
                        )
                        .await
                        .unwrap();
                    let submission = root.submit(input("go"), &BACKGROUND_CONTEXT).await.unwrap();
                    submission.wait(&BACKGROUND_CONTEXT).await.unwrap();
                    harness.wait_for_idle(&BACKGROUND_CONTEXT).await.unwrap();
                    root
                })
                .await;
            (opened, root)
        }

        #[tokio::test]
        async fn a_call_runs_a_nested_call_creates_keyed_tasks_and_commits_progress() {
            let seen: std::sync::Arc<Mutex<Vec<JsonValue>>> = Default::default();
            let record = seen.clone();
            let outer = tool(
                "outer",
                std::sync::Arc::new(move |_args, api, context| {
                    let record = record.clone();
                    async move {
                        let nested = api
                            .execute_tool(
                                "inner",
                                json!({}),
                                &context,
                                Some(NestedCallOptions {
                                    key: Some("a".to_owned()),
                                    progress: None,
                                    namespace: None,
                                }),
                            )
                            .await?;
                        record.lock().push(serde_json::to_value(&nested).unwrap());
                        let options = || ToolTaskOptions {
                            task: TaskOptions::new(TaskOwnership::Conversation),
                            key: Some("job".to_owned()),
                        };
                        let job = api
                            .create_task(&*STEPS, json!({ "n": 3 }), options(), &context)
                            .await?;
                        let again = api
                            .create_task(&*STEPS, json!({ "n": 3 }), options(), &context)
                            .await?;
                        let settled = api.wait_for_task(job, &context).await?;
                        record.lock().push(json!([job, again, settled.state]));
                        api.details(json!({ "step": 1 }), &context).await?;
                        Ok(result("outer done"))
                    }
                    .boxed()
                }),
            );
            let inner = tool(
                "inner",
                std::sync::Arc::new(|_args, _api, _context| {
                    async { Ok(result("inner done")) }.boxed()
                }),
            );
            let (opened, root) = run(
                vec![outer, inner],
                vec![
                    call("outer", "call-1"),
                    answer("finished", StopReason::Stop),
                ],
            )
            .await;
            let mut seen = seen.lock().clone();
            seen[0]["durationMs"] = json!(0);
            assert_eq!(
                pi_durable_rs_js::stringify(&json!(seen)),
                r#"[{"taskId":14,"structuredOutput":"inner done","isError":false,"diagnostics":[],"durationMs":0},[16,16,{"status":"terminal","outcome":{"status":"completed","result":{"n":3}}}]]"#
            );
            assert_eq!(
                stored(root.as_ref()).await,
                vec![
                    r#"{"model":[{"role":"user","content":"go","timestamp":19}],"kind":"pi.user","id":7,"conversationId":1}"#,
                    r#"{"model":[{"role":"system","content":"","toolsAdded":[{"name":"outer","description":"The outer tool","parameters":{"type":"object"}},{"name":"inner","description":"The inner tool","parameters":{"type":"object"}}],"timestamp":39}],"kind":"pi.system","id":10,"conversationId":1,"byTaskId":9}"#,
                    r#"{"model":[{"role":"assistant","content":[{"type":"toolCall","id":"call-1","name":"outer","arguments":{}}],"api":"faux","provider":"faux","model":"faux-1","usage":{"input":0,"output":2,"cacheRead":0,"cacheWrite":47,"totalTokens":49,"cost":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0,"total":0}},"stopReason":"toolUse","timestamp":0,"thinkingLevel":"off"}],"kind":"pi.assistant","id":11,"conversationId":1,"byTaskId":9}"#,
                    r#"{"kind":"app.step","data":"first","id":17,"conversationId":1,"byTaskId":16}"#,
                    r#"{"kind":"app.step","data":"second","id":18,"conversationId":1,"byTaskId":16}"#,
                    r#"{"model":[{"role":"toolResult","toolCallId":"call-1","toolName":"outer","content":[{"type":"text","text":"outer done"}],"details":{"step":1},"isError":false,"durationMs":0,"timestamp":170}],"data":{"diagnostics":[]},"kind":"pi.tool-result","id":19,"conversationId":1,"byTaskId":12}"#,
                    r#"{"model":[{"role":"assistant","content":[{"type":"text","text":"finished"}],"api":"faux","provider":"faux","model":"faux-1","usage":{"input":0,"output":2,"cacheRead":47,"cacheWrite":12,"totalTokens":61,"cost":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0,"total":0}},"stopReason":"stop","timestamp":0,"thinkingLevel":"off"}],"kind":"pi.assistant","id":21,"conversationId":1,"byTaskId":20}"#,
                ]
            );
            // The nested call is its own `pi.tool` task, owned by the outer call's task.
            let nested = opened
                .harness
                .get_task(TaskId(14), &BACKGROUND_CONTEXT)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                (nested.kind.as_str(), nested.owner),
                ("pi.tool", Some(TaskId(12)))
            );
            assert!(opened.reports.lock().is_empty());
            opened.harness.close(&BACKGROUND_CONTEXT).await.unwrap();
        }

        /// A tool may report from a thread of its own, which has no runtime: its marks run on the core
        /// (`Api::with_progress`), so the progress commits they start never need the caller's runtime, and the result
        /// gets what it reported.
        #[tokio::test]
        async fn a_tool_reports_output_and_details_from_a_thread_without_a_runtime() {
            let reporter = tool(
                "reporter",
                std::sync::Arc::new(|_args, api, context| {
                    async move {
                        let reported = std::thread::spawn(move || {
                            api.output(
                                crate::harness::types::OutputChunk::Text("from a thread\n"),
                                None,
                            )?;
                            futures::executor::block_on(
                                api.details(json!({ "from": "thread" }), &context),
                            )
                        });
                        let reported = tokio::task::spawn_blocking(move || reported.join())
                            .await
                            .unwrap()
                            .expect("reporting from a thread does not panic");
                        reported?;
                        Ok(ToolReturn::Result(ToolExecutionResult::default()))
                    }
                    .boxed()
                }),
            );
            let (opened, root) = run(
                vec![reporter],
                vec![
                    call("reporter", "call-1"),
                    answer("finished", StopReason::Stop),
                ],
            )
            .await;
            let result = stored(root.as_ref())
                .await
                .into_iter()
                .find(|entry| entry.contains(r#""kind":"pi.tool-result""#))
                .expect("the tool result");
            assert!(
                result.contains(r#""content":[{"type":"text","text":"from a thread\n"}],"details":{"from":"thread"}"#),
                "{result}"
            );
            assert!(opened.reports.lock().is_empty());
            opened.harness.close(&BACKGROUND_CONTEXT).await.unwrap();
        }

        /// A tool's thread with no runtime may report after the core stopped: the mark then runs on that thread
        /// (`CoreHandle::enter`), and the commit it starts goes to the stopped core, which drops it, as a stopped
        /// event loop runs nothing more. It does not panic.
        #[test]
        fn a_tool_thread_reports_without_a_runtime_after_the_core_stopped() {
            let (reported, reports) = std::sync::mpsc::channel();
            let (started, has_started) = tokio::sync::oneshot::channel();
            let started = std::sync::Arc::new(Mutex::new(Some(started)));
            let reported = std::sync::Arc::new(Mutex::new(reported));
            let reporter = tool(
                "reporter",
                std::sync::Arc::new(move |_args, api, _context| {
                    let reported = reported.lock().clone();
                    let started = started.lock().take();
                    async move {
                        // Dropped with the tool's future, which the stopped core drops after it took its last call.
                        let (core_stopped, stopping) = std::sync::mpsc::channel::<()>();
                        std::thread::spawn(move || {
                            let _ = stopping.recv();
                            let result =
                                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                                    api.output(
                                        crate::harness::types::OutputChunk::Text("late\n"),
                                        None,
                                    )
                                }));
                            let _ = reported.send(result.is_ok());
                        });
                        if let Some(started) = started {
                            let _ = started.send(());
                        }
                        let _core_stopped = core_stopped;
                        futures::future::pending::<()>().await;
                        Ok(result("never"))
                    }
                    .boxed()
                }),
            );
            let opener = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let opened = opener.block_on(async move {
                let opened = open_harness_with(vec![reporter]).await;
                opened
                    .faux
                    .set_responses(vec![call("reporter", "call-1").into()]);
                let harness = opened.harness.clone();
                let _submitted = opened
                    .harness
                    .run_on_core(move || async move {
                        let root = harness
                            .root(
                                &BACKGROUND_CONTEXT,
                                Some(RootOptions {
                                    agent: Some(faux_agent()),
                                    init: None,
                                }),
                            )
                            .await
                            .unwrap();
                        root.submit(input("go"), &BACKGROUND_CONTEXT).await.unwrap()
                    })
                    .await;
                has_started.await.unwrap();
                opened
            });
            // The core stops with the runtime its Session was opened on.
            drop(opener);
            assert_eq!(reports.recv(), Ok(true), "the late report did not panic");
            drop(opened);
        }

        /// `details()` sets the details before its first `await`, so a call the tool never awaits still
        /// sets them; `memo()` and `readSignal()` read at the call too.
        #[tokio::test]
        async fn tool_api_calls_do_their_work_at_the_call() {
            let seen = std::sync::Arc::new(Mutex::new(Vec::new()));
            let record = seen.clone();
            let detailer = tool(
                "detailer",
                std::sync::Arc::new(move |_args, api, context| {
                    let record = record.clone();
                    async move {
                        let memo = api.memo("absent", &context);
                        drop(api.details(json!({ "step": 1 }), &context));
                        let memo = memo.await?;
                        record.lock().push(json!(memo));
                        Ok(result("done"))
                    }
                    .boxed()
                }),
            );
            let (_opened, root) = run(
                vec![detailer],
                vec![
                    call("detailer", "call-1"),
                    answer("finished", StopReason::Stop),
                ],
            )
            .await;
            assert_eq!(*seen.lock(), vec![JsonValue::Null]);
            let stored = stored(root.as_ref()).await;
            let result = stored
                .iter()
                .find(|entry| entry.contains(r#""kind":"pi.tool-result""#))
                .unwrap();
            assert_eq!(
                result,
                r#"{"model":[{"role":"toolResult","toolCallId":"call-1","toolName":"detailer","content":[{"type":"text","text":"done"}],"details":{"step":1},"isError":false,"durationMs":0,"timestamp":86}],"data":{"diagnostics":[]},"kind":"pi.tool-result","id":13,"conversationId":1,"byTaskId":12}"#
            );
        }

        /// `readSignal()` reads the task's memos at the call: a read made before the tool delivers a signal to its own
        /// task finds nothing, though awaited after the delivery, and a read after it finds the value.
        #[tokio::test]
        async fn read_signal_reads_at_the_call() {
            let token = crate::signals::define_signal(crate::signals::SignalDefinition {
                name: "test.read".to_owned(),
                version: 1,
                schema: pi_durable_rs_schema::builders::obj([(
                    "approved",
                    pi_durable_rs_schema::builders::bool().into(),
                )])
                .typed(),
                migrate: None,
            })
            .unwrap();
            let seen = std::sync::Arc::new(Mutex::new(Vec::new()));
            let record = seen.clone();
            let reader = tool(
                "reader",
                std::sync::Arc::new(move |_args, api, context| {
                    let record = record.clone();
                    let token = token.clone();
                    async move {
                        let before = api.read_signal(&token, "k", &context);
                        let task_id = api.task_id();
                        let signalled = token.clone();
                        let delivered = api
                            .commit(
                                Box::new(move |tx| {
                                    async move {
                                        let result = tx
                                            .signal(
                                                task_id,
                                                &signalled,
                                                "k",
                                                json!({ "approved": true }),
                                            )
                                            .await?;
                                        Ok(Box::new(result) as crate::harness::types::CommitValue)
                                    }
                                    .boxed()
                                }),
                                &context,
                                None,
                            )
                            .await?;
                        let delivered = *delivered
                            .downcast::<crate::signals::SignalResult>()
                            .expect("a signal result");
                        let after = api.read_signal(&token, "k", &context);
                        let before = before.await?;
                        let after = after.await?;
                        record.lock().push(json!({
                            "before": before,
                            "delivered": delivered,
                            "after": after,
                        }));
                        Ok(result("done"))
                    }
                    .boxed()
                }),
            );
            let (opened, _root) = run(
                vec![reader],
                vec![
                    call("reader", "call-1"),
                    answer("finished", StopReason::Stop),
                ],
            )
            .await;
            assert_eq!(
                *seen.lock(),
                vec![json!({
                    "before": null,
                    "delivered": "delivered",
                    "after": { "kind": "value", "value": { "approved": true } },
                })]
            );
            assert!(opened.reports.lock().is_empty());
            opened.harness.close(&BACKGROUND_CONTEXT).await.unwrap();
        }

        /// The checkpoints `cancel` saw, by tool name.
        type Cancelled = (String, Option<JsonValue>);
        static CANCELLED: LazyLock<Mutex<Vec<Cancelled>>> = LazyLock::new(Default::default);

        #[tokio::test]
        async fn an_aborted_park_runs_cancel_with_its_checkpoint() {
            let mut parker = tool(
                "parker",
                std::sync::Arc::new(|_args, _api, _context| {
                    async {
                        Ok(ToolReturn::park(ToolPark::Sleep {
                            checkpoint: Some(json!({ "job": "j-1" }).into()),
                            until: Some(1e15),
                            signals: None,
                        }))
                    }
                    .boxed()
                }),
            );
            parker.cancel = Some(std::sync::Arc::new(|_args, api, _context| {
                async move {
                    CANCELLED
                        .lock()
                        .push(("parker".to_owned(), api.checkpoint()));
                    Ok(())
                }
                .boxed()
            }));
            let opened = open_harness_with(vec![parker]).await;
            opened.faux.set_responses(vec![
                call("parker", "call-p").into(),
                answer("never", StopReason::Stop).into(),
            ]);
            let root = opened
                .harness
                .root(
                    &BACKGROUND_CONTEXT,
                    Some(RootOptions {
                        agent: Some(faux_agent()),
                        init: None,
                    }),
                )
                .await
                .unwrap();
            root.submit(input("go"), &BACKGROUND_CONTEXT).await.unwrap();
            // Wait until the call parks. The wait reads tasks by id, which reads no clock: the counter clock stamps
            // the tool result, and a wait that reads it would stamp it by how often it polled the core.
            let start = std::time::Instant::now();
            let parked = 'parked: loop {
                for id in 1..=32 {
                    let Some(record) = opened
                        .harness
                        .get_task(TaskId(id), &BACKGROUND_CONTEXT)
                        .await
                        .unwrap()
                    else {
                        continue;
                    };
                    if record.kind == "pi.tool"
                        && record.state.status() == crate::types::TaskStatus::Sleeping
                    {
                        break 'parked record.id;
                    }
                }
                assert!(
                    start.elapsed() < std::time::Duration::from_secs(10),
                    "the call never parked: {:?}",
                    opened
                        .reports
                        .lock()
                        .iter()
                        .map(|r| r.error.to_string())
                        .collect::<Vec<_>>()
                );
                tokio::task::yield_now().await;
            };
            root.abort(&BACKGROUND_CONTEXT, None).await.unwrap();
            opened
                .harness
                .wait_for_idle(&BACKGROUND_CONTEXT)
                .await
                .unwrap();
            let settled = opened
                .harness
                .wait_for_task(parked, &BACKGROUND_CONTEXT)
                .await
                .unwrap();
            assert_eq!(
                pi_durable_rs_js::stringify(&serde_json::to_value(&settled.state).unwrap()),
                r#"{"status":"terminal","outcome":{"status":"aborted","result":{"kind":"model","entryId":13}}}"#
            );
            assert_eq!(
                *CANCELLED.lock(),
                vec![("parker".to_owned(), Some(json!({ "job": "j-1" })))]
            );
            // The test clock ticks once per read: 121 counts the read of `sleeps_on_signals()` when the parked call
            // leaves the conversation inactive.
            assert_eq!(
                stored(root.as_ref()).await[3],
                r#"{"model":[{"role":"toolResult","toolCallId":"call-p","toolName":"parker","content":[{"type":"text","text":"<harness>\n[error] Tool parker was aborted\n</harness>"}],"isError":true,"durationMs":0,"timestamp":121}],"data":{"diagnostics":[{"severity":"error","code":"aborted","message":"Tool parker was aborted"}]},"kind":"pi.tool-result","id":13,"conversationId":1,"byTaskId":12}"#
            );
            assert_eq!(stored(root.as_ref()).await.len(), 4);
            assert!(opened.reports.lock().is_empty());
            opened.harness.close(&BACKGROUND_CONTEXT).await.unwrap();
        }

        #[tokio::test]
        async fn a_park_on_a_missing_task_ends_the_call_with_an_error() {
            let waiter = tool(
                "waiter",
                std::sync::Arc::new(|_args, _api, _context| {
                    async {
                        Ok(ToolReturn::park(ToolPark::Wait {
                            checkpoint: None,
                            on: vec![TaskId(999)],
                            policy: JoinPolicy::AllSettled,
                        }))
                    }
                    .boxed()
                }),
            );
            let (opened, root) = run(
                vec![waiter],
                vec![call("waiter", "call-w"), answer("after", StopReason::Stop)],
            )
            .await;
            let stored = stored(root.as_ref()).await;
            assert_eq!(
                stored[3..],
                [
                    r#"{"model":[{"role":"toolResult","toolCallId":"call-w","toolName":"waiter","content":[{"type":"text","text":"<harness>\n[error] Tool waiter returned an invalid park: task 999 is not owned by the call\n</harness>"}],"isError":true,"durationMs":0,"timestamp":82}],"data":{"diagnostics":[{"severity":"error","code":"invalid_park","message":"Tool waiter returned an invalid park: task 999 is not owned by the call"}]},"kind":"pi.tool-result","id":13,"conversationId":1,"byTaskId":12}"#,
                    r#"{"model":[{"role":"assistant","content":[{"type":"text","text":"after"}],"api":"faux","provider":"faux","model":"faux-1","usage":{"input":0,"output":2,"cacheRead":26,"cacheWrite":35,"totalTokens":63,"cost":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0,"total":0}},"stopReason":"stop","timestamp":0,"thinkingLevel":"off"}],"kind":"pi.assistant","id":15,"conversationId":1,"byTaskId":14}"#,
                ]
            );
            assert!(opened.reports.lock().is_empty());
            opened.harness.close(&BACKGROUND_CONTEXT).await.unwrap();
        }

        #[tokio::test]
        async fn the_api_of_a_settled_call_refuses_the_clock_its_output_and_diagnostics() {
            type KeptApi = std::sync::Arc<dyn crate::harness::types::ToolExecutionApi>;
            let kept: std::sync::Arc<Mutex<Option<KeptApi>>> = Default::default();
            let keep = kept.clone();
            let keeper = tool(
                "keeper",
                std::sync::Arc::new(move |_args, api, _context| {
                    let keep = keep.clone();
                    async move {
                        // Live, each one answers.
                        api.now()?;
                        api.retained_output()?;
                        *keep.lock() = Some(api);
                        Ok(result("kept"))
                    }
                    .boxed()
                }),
            );
            let (opened, _root) = run(
                vec![keeper],
                vec![call("keeper", "call-k"), answer("after", StopReason::Stop)],
            )
            .await;
            let api = kept.lock().take().unwrap();
            assert_eq!(
                api.now().unwrap_err().to_string(),
                format!("Task {} invocation has ended", api.task_id())
            );
            assert_eq!(
                api.retained_output().unwrap_err().to_string(),
                "Tool call call-k has settled"
            );
            let diagnostic = crate::harness::types::ToolDiagnostic {
                severity: crate::harness::types::ToolDiagnosticSeverity::Info,
                code: None,
                message: "late".to_owned(),
                key_order: Default::default(),
            };
            assert_eq!(
                api.diagnostic(diagnostic).unwrap_err().to_string(),
                "Tool call call-k has settled"
            );
            assert!(opened.reports.lock().is_empty());
            opened.harness.close(&BACKGROUND_CONTEXT).await.unwrap();
        }

        /// Sends on its channel when dropped.
        struct DropSignal(std::sync::mpsc::Sender<()>);

        impl Drop for DropSignal {
            fn drop(&mut self) {
                let _ = self.0.send(());
            }
        }

        /// A call into a stopped core leaves its asynchronous result pending. `details()` of a call whose core stopped
        /// marks a progress commit the core drops unrun, so it stays pending instead of reporting a commit that never
        /// ran.
        #[tokio::test]
        async fn details_after_the_core_stopped_stay_pending() {
            type KeptApi = std::sync::Arc<dyn crate::harness::types::ToolExecutionApi>;
            let (keep, kept) = std::sync::mpsc::channel::<KeptApi>();
            let (dropped, drops) = std::sync::mpsc::channel();
            let keep = Mutex::new(keep);
            let dropped = Mutex::new(dropped);
            let keeper = tool(
                "keeper",
                std::sync::Arc::new(move |_args, api, _context| {
                    let keep = keep.lock().clone();
                    let signal = DropSignal(dropped.lock().clone());
                    async move {
                        let _signal = signal;
                        let _ = keep.send(api);
                        std::future::pending::<()>().await;
                        Ok(result("never"))
                    }
                    .boxed()
                }),
            );
            // The Harness opens on a runtime of its own; once it shuts down, the core stops with the call running.
            let (opened, api) = tokio::task::spawn_blocking(move || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                let opened = runtime.block_on(async move {
                    let opened = open_harness_with(vec![keeper]).await;
                    opened
                        .faux
                        .set_responses(vec![call("keeper", "call-k").into()]);
                    let harness = opened.harness.clone();
                    opened
                        .harness
                        .run_on_core(move || async move {
                            let root = harness
                                .root(
                                    &BACKGROUND_CONTEXT,
                                    Some(RootOptions {
                                        agent: Some(faux_agent()),
                                        init: None,
                                    }),
                                )
                                .await
                                .unwrap();
                            root.submit(input("go"), &BACKGROUND_CONTEXT).await.unwrap();
                        })
                        .await;
                    opened
                });
                let api = kept
                    .recv_timeout(std::time::Duration::from_secs(10))
                    .expect("the tool ran");
                drop(runtime);
                drops
                    .recv_timeout(std::time::Duration::from_secs(10))
                    .expect("the stopped core dropped the call");
                (opened, api)
            })
            .await
            .unwrap();
            let mut details = api.details(json!({ "step": 1 }), &BACKGROUND_CONTEXT);
            assert!((&mut details).now_or_never().is_none());
            let settled = tokio::time::timeout(std::time::Duration::from_millis(50), details).await;
            assert!(
                settled.is_err(),
                "details() into a stopped core never settles"
            );
            drop(opened);
        }
    }

    /// Values nested 100,000 levels deep: each run ends as the TypeScript pi-durable's run of the same tool and answers
    /// does. The expected values were recorded with its scenario runner, for copies of
    /// crates/pi-durable-rs/tests/scenarios/fixtures/tool-call.json and codemode-script.json whose tool (or script) does
    /// what each test's tool does: per tool task its input and last state, per tool result entry its JSON without `id`,
    /// `conversationId`, `byTaskId`, `timestamp` and `durationMs`, and the reports.
    mod deep_values {
        use std::sync::Arc;

        use futures::FutureExt;
        use pi_durable_rs_ai::providers::faux::{
            FauxAssistantMessageOptions, FauxToolCallOptions, faux_assistant_message,
            faux_tool_call,
        };
        use pi_durable_rs_ai::types::{AssistantMessage, StopReason, TextOrImageContent};
        use pi_durable_rs_chord::context::BACKGROUND_CONTEXT;
        use pretty_assertions::assert_eq;
        use serde_json::{Map, json};

        use crate::codemode::codemode::{
            CODEMODE_TOOL_NAME, CodemodeToolOptions, create_codemode_tool,
        };
        use crate::harness::harness::tests::{
            Opened, entries_text, faux_agent, input, open_harness_on,
        };
        use crate::harness::types::{
            RootOptions, ToolExecute, ToolExecutionResult, ToolPark, ToolRegistration, ToolReturn,
        };
        use crate::storage::memory::MemoryStorage;
        use crate::types::{Storage, TaskQuery};
        use pi_durable_rs_chord::json::JsonValue;

        const DEPTH: usize = 100_000;

        /// `DEPTH` arrays inside one another.
        fn deep() -> JsonValue {
            nested(DEPTH)
        }

        /// `depth` arrays inside one another, built without recursion.
        fn nested(depth: usize) -> JsonValue {
            let mut value = json!([]);
            for _ in 1..depth {
                value = JsonValue::Array(vec![value]);
            }
            value
        }

        fn tool(name: &str, execute: ToolExecute) -> ToolRegistration {
            ToolRegistration {
                name: name.to_owned(),
                description: format!("The {name} tool"),
                parameters: json!({ "type": "object" }),
                constrained_sampling: None,
                namespace: None,
                replay: None,
                execution_mode: None,
                prepare_arguments: None,
                structured_output_schema: None,
                subject: None,
                callers: None,
                deferred: false,
                output_limits: None,
                execute,
                cancel: None,
            }
        }

        fn answer(
            content: impl Into<pi_durable_rs_ai::providers::faux::FauxAssistantContent>,
            stop: StopReason,
        ) -> AssistantMessage {
            faux_assistant_message(
                content,
                FauxAssistantMessageOptions {
                    stop_reason: Some(stop),
                    ..FauxAssistantMessageOptions::default()
                },
            )
        }

        fn call(name: &str, arguments: Map<String, JsonValue>) -> AssistantMessage {
            answer(
                faux_tool_call(
                    name,
                    arguments,
                    FauxToolCallOptions {
                        id: Some("call-1".to_owned()),
                    },
                ),
                StopReason::ToolUse,
            )
        }

        /// What a run left, as the expected values are written.
        struct Ran {
            entries: Vec<JsonValue>,
            tool_tasks: Vec<String>,
            tool_results: Vec<String>,
            reports: Vec<String>,
        }

        /// Run one input to idle on a root conversation with the faux model and `answers`.
        async fn run(tools: Vec<ToolRegistration>, answers: Vec<AssistantMessage>) -> Ran {
            let storage = Arc::new(MemoryStorage::new());
            let Opened {
                harness,
                faux,
                reports,
                ..
            } = open_harness_on(storage.clone(), tools, None).await;
            faux.set_responses(answers.into_iter().map(Into::into).collect());
            let root = harness
                .root(
                    &BACKGROUND_CONTEXT,
                    Some(RootOptions {
                        agent: Some(faux_agent()),
                        init: None,
                    }),
                )
                .await
                .unwrap();
            let submission = root.submit(input("go"), &BACKGROUND_CONTEXT).await.unwrap();
            submission.wait(&BACKGROUND_CONTEXT).await.unwrap();
            harness.wait_for_idle(&BACKGROUND_CONTEXT).await.unwrap();
            let entries: Vec<JsonValue> = entries_text(root.as_ref())
                .await
                .iter()
                .map(|text| serde_json::from_str(text).unwrap())
                .collect();
            let tool_results = entries
                .iter()
                .filter(|entry| entry["kind"] == "pi.tool-result")
                .map(|entry| {
                    let mut entry = entry.clone();
                    let members = entry.as_object_mut().unwrap();
                    for key in ["id", "conversationId", "byTaskId"] {
                        members.remove(key);
                    }
                    for message in members["model"].as_array_mut().unwrap() {
                        let message = message.as_object_mut().unwrap();
                        message.remove("timestamp");
                        message.remove("durationMs");
                    }
                    // The test clock ticks once per read, where the scenario runner's stands still.
                    wall_time_zero(&pi_durable_rs_js::stringify(&entry))
                })
                .collect();
            let query = TaskQuery {
                kind: Some("pi.tool".to_owned()),
                ..TaskQuery::default()
            };
            let tasks = storage
                .scan_tasks(&query, 100, None, &BACKGROUND_CONTEXT)
                .await
                .unwrap();
            let tool_tasks = tasks
                .items
                .iter()
                .map(|task| {
                    let task = serde_json::to_value(task).unwrap();
                    pi_durable_rs_js::stringify(
                        &json!({ "input": task["input"], "state": task["state"] }),
                    )
                })
                .collect();
            let reports = reports
                .lock()
                .iter()
                .map(|report| {
                    format!(
                        "{} {}",
                        report.info.kind(),
                        crate::errors::error_message(&report.error)
                    )
                })
                .collect();
            harness.close(&BACKGROUND_CONTEXT).await.unwrap();
            Ran {
                entries,
                tool_tasks,
                tool_results,
                reports,
            }
        }

        /// `text` with a code mode script's "Wall time <n> seconds" as "Wall time 0.0 seconds".
        fn wall_time_zero(text: &str) -> String {
            let Some(start) = text.find("Wall time ") else {
                return text.to_owned();
            };
            let start = start + "Wall time ".len();
            let end = start + text[start..].find(" seconds").unwrap();
            format!("{}0.0{}", &text[..start], &text[end..])
        }

        fn returns(
            output: &str,
            details: impl Fn() -> JsonValue + Send + Sync + 'static,
        ) -> ToolExecute {
            let output = output.to_owned();
            let details = Arc::new(details);
            Arc::new(move |_args, _api, _context| {
                let output = output.clone();
                let details = details.clone();
                async move {
                    Ok(ToolReturn::Result(ToolExecutionResult {
                        output: Some(
                            vec![TextOrImageContent::Text(
                                pi_durable_rs_ai::types::TextContent::new(output),
                            )]
                            .into(),
                        ),
                        details: Some(details()),
                        ..ToolExecutionResult::default()
                    }))
                }
                .boxed()
            })
        }

        #[tokio::test]
        async fn a_call_whose_arguments_nest_100_000_levels_ends_the_turn_with_a_model_error() {
            // The faux provider fails when it estimates the answer's usage, before it streams anything; the error
            // becomes the answer, and the run fails with it.
            let mut arguments = Map::new();
            arguments.insert("path".to_owned(), deep());
            let ran = run(
                vec![tool("read", returns("line one\n", || json!(null)))],
                vec![call("read", arguments)],
            )
            .await;
            let answer = ran
                .entries
                .iter()
                .find(|entry| entry["kind"] == "pi.assistant")
                .expect("an answer");
            let message = &answer["model"][0];
            assert_eq!(message["content"], json!([]));
            assert_eq!(message["stopReason"], json!("error"));
            assert_eq!(
                message["errorMessage"],
                json!("Maximum call stack size exceeded")
            );
            assert_eq!(ran.tool_tasks, Vec::<String>::new());
            assert_eq!(ran.reports, Vec::<String>::new());
        }

        #[tokio::test]
        async fn a_result_whose_details_nest_100_000_levels_faults_the_call() {
            let ran = run(
                vec![tool("read", returns("x", deep))],
                vec![
                    call("read", Map::new()),
                    answer("The file says line one.", StopReason::Stop),
                ],
            )
            .await;
            assert_eq!(
                ran.tool_tasks,
                [
                    r#"{"input":{"kind":"model","assistant":11,"callId":"call-1"},"state":{"status":"terminal","outcome":{"status":"faulted","error":{"message":"Maximum call stack size exceeded"}}}}"#
                ]
            );
            assert_eq!(ran.tool_results, Vec::<String>::new());
            assert_eq!(
                ran.reports,
                ["task_faulted Maximum call stack size exceeded"]
            );
            // The run goes on to the next answer.
            assert_eq!(
                ran.entries.last().unwrap()["model"][0]["content"][0]["text"],
                json!("The file says line one.")
            );
        }

        /// What is stored for a call whose park is invalid with `why`: a failed task and an `invalid_park`
        /// result.
        fn invalid_park_typescript(name: &str, why: &str) -> [String; 2] {
            [
                format!(
                    r#"{{"input":{{"kind":"model","assistant":11,"callId":"call-1"}},"state":{{"status":"terminal","outcome":{{"status":"failed","error":{{"message":"Tool {name} returned an invalid park"}},"result":{{"kind":"model","entryId":13}}}}}}}}"#
                ),
                format!(
                    r#"{{"model":[{{"role":"toolResult","toolCallId":"call-1","toolName":"{name}","content":[{{"type":"text","text":"<harness>\n[error] Tool {name} returned an invalid park: {why}\n</harness>"}}],"isError":true}}],"data":{{"diagnostics":[{{"severity":"error","code":"invalid_park","message":"Tool {name} returned an invalid park: {why}"}}]}},"kind":"pi.tool-result"}}"#
                ),
            ]
        }

        fn parks(name: &str, park: fn() -> ToolPark) -> ToolRegistration {
            tool(
                name,
                Arc::new(move |_args, _api, _context| {
                    async move { Ok(ToolReturn::park(park())) }.boxed()
                }),
            )
        }

        #[tokio::test]
        async fn a_park_whose_checkpoint_nests_100_000_levels_ends_the_call_with_an_invalid_park() {
            // The park commit fails copying the checkpoint, and the park turns the refused commit into
            // an invalid park.
            let sleeper = parks("sleeper", || ToolPark::Sleep {
                checkpoint: Some(deep().into()),
                until: Some(1e15),
                signals: None,
            });
            let ran = run(
                vec![sleeper],
                vec![
                    call("sleeper", Map::new()),
                    answer("done", StopReason::Stop),
                ],
            )
            .await;
            let [task, result] =
                invalid_park_typescript("sleeper", "Maximum call stack size exceeded");
            assert_eq!(ran.tool_tasks, [task]);
            assert_eq!(ran.tool_results, [result]);
            assert_eq!(ran.reports, Vec::<String>::new());
        }

        #[tokio::test]
        async fn an_invalid_park_whose_checkpoint_nests_100_000_levels_says_why_it_is_invalid() {
            // The park is checked before its commit copies the checkpoint.
            let unowned = parks("unowned", || ToolPark::Wait {
                checkpoint: Some(deep().into()),
                on: vec![crate::types::TaskId(999)],
                policy: crate::types::JoinPolicy::Any,
            });
            let ran = run(
                vec![unowned],
                vec![
                    call("unowned", Map::new()),
                    answer("done", StopReason::Stop),
                ],
            )
            .await;
            let [task, result] =
                invalid_park_typescript("unowned", "task 999 is not owned by the call");
            assert_eq!(ran.tool_tasks, [task]);
            assert_eq!(ran.tool_results, [result]);
            assert_eq!(ran.reports, Vec::<String>::new());
        }

        /// The result of a call whose tool threw "Maximum call stack size exceeded".
        const THREW_TYPESCRIPT: [&str; 2] = [
            r#"{"input":{"kind":"model","assistant":11,"callId":"call-1"},"state":{"status":"terminal","outcome":{"status":"failed","error":{"message":"Tool read threw"},"result":{"kind":"model","entryId":13}}}}"#,
            r#"{"model":[{"role":"toolResult","toolCallId":"call-1","toolName":"read","content":[{"type":"text","text":"<harness>\n[error] Maximum call stack size exceeded\n</harness>"}],"isError":true}],"data":{"diagnostics":[{"severity":"error","code":"tool_error","message":"Maximum call stack size exceeded"}]},"kind":"pi.tool-result"}"#,
        ];

        #[tokio::test]
        async fn details_nested_100_000_levels_fail_the_call_as_a_throw() {
            // `api.details()` copies the value with `copyJson`, which throws; the tool lets the error through.
            let read = tool(
                "read",
                Arc::new(|_args, api, context| {
                    async move {
                        api.details(deep(), &context).await?;
                        Ok(ToolReturn::Result(ToolExecutionResult::default()))
                    }
                    .boxed()
                }),
            );
            let ran = run(
                vec![read],
                vec![
                    call("read", Map::new()),
                    answer("The file says line one.", StopReason::Stop),
                ],
            )
            .await;
            assert_eq!(ran.tool_tasks, [THREW_TYPESCRIPT[0]]);
            assert_eq!(ran.tool_results, [THREW_TYPESCRIPT[1]]);
            assert_eq!(ran.reports, Vec::<String>::new());
        }

        #[tokio::test]
        async fn a_nested_call_whose_arguments_nest_100_000_levels_fails_the_caller() {
            // `executeTool()` copies the arguments with `copyJson` after the memo, which throws; no nested task starts.
            let read = tool(
                "read",
                Arc::new(|_args, api, context| {
                    async move {
                        let mut args = Map::new();
                        args.insert("a".to_owned(), deep());
                        api.execute_tool(
                            "inner",
                            JsonValue::Object(args),
                            &context,
                            Some(crate::harness::types::NestedCallOptions {
                                key: Some("k".to_owned()),
                                ..Default::default()
                            }),
                        )
                        .await?;
                        Ok(ToolReturn::Result(ToolExecutionResult::default()))
                    }
                    .boxed()
                }),
            );
            let ran = run(
                vec![read, tool("inner", returns("in", || json!(null)))],
                vec![
                    call("read", Map::new()),
                    answer("The file says line one.", StopReason::Stop),
                ],
            )
            .await;
            assert_eq!(ran.tool_tasks, [THREW_TYPESCRIPT[0]]);
            assert_eq!(ran.tool_results, [THREW_TYPESCRIPT[1]]);
            assert_eq!(ran.reports, Vec::<String>::new());
        }

        fn codemode_call(code: &str) -> AssistantMessage {
            let mut args = Map::new();
            args.insert("code".to_owned(), json!(code));
            call(CODEMODE_TOOL_NAME, args)
        }

        fn codemode() -> ToolRegistration {
            let sandbox = pi_durable_rs_codemode::CodemodeSandbox::new(Default::default()).unwrap();
            let mut options = CodemodeToolOptions::new(Arc::new(sandbox));
            options.models = Some(false);
            create_codemode_tool(options)
        }

        #[tokio::test]
        async fn a_host_call_whose_result_nests_100_000_levels_faults_the_nested_call() {
            let ran = run(
                vec![codemode(), tool("read", returns("x", deep))],
                vec![
                    codemode_call("const r = await tools.read({ path: 1 });\nreturn 1;"),
                    answer("The script read the file.", StopReason::Stop),
                ],
            )
            .await;
            assert_eq!(
                ran.tool_tasks,
                [
                    r#"{"input":{"kind":"model","assistant":11,"callId":"call-1"},"state":{"status":"terminal","outcome":{"status":"completed","result":{"kind":"model","entryId":18}}}}"#,
                    r#"{"input":{"kind":"nested","parent":12,"parentCallId":"call-1","key":"c1","call":{"type":"toolCall","id":"call-1/c1","name":"read","arguments":{"path":1}}},"state":{"status":"terminal","outcome":{"status":"faulted","error":{"message":"Maximum call stack size exceeded"}}}}"#,
                ]
            );
            assert_eq!(
                ran.tool_results,
                [
                    r#"{"model":[{"role":"toolResult","toolCallId":"call-1","toolName":"codemode","content":[{"type":"text","text":"Script failed\nWall time 0.0 seconds\nOutput:\n"},{"type":"text","text":"Script error:\nError: Tool read failed: Maximum call stack size exceeded\n\nTool calls made before the failure (they are not undone): read (error)"}],"details":{"calls":[{"id":1,"name":"read","args":"{\"path\":1}","status":"error","error":"Tool read failed: Maximum call stack size exceeded"}]},"isError":true}],"data":{"diagnostics":[]},"kind":"pi.tool-result"}"#
                ]
            );
            assert_eq!(
                ran.reports,
                ["task_faulted Maximum call stack size exceeded"]
            );
        }

        #[tokio::test]
        async fn a_script_that_hands_a_host_call_100_000_levels_fails_in_the_sandbox() {
            let ran = run(
                vec![codemode(), tool("read", returns("x", || json!(null)))],
                vec![
                    codemode_call(
                        "let v = []; for (let i = 1; i < 100000; i++) v = [v];\nconst r = await tools.read({ path: v });\nreturn r;",
                    ),
                    answer("The script read the file.", StopReason::Stop),
                ],
            )
            .await;
            assert_eq!(
                ran.tool_tasks,
                [
                    r#"{"input":{"kind":"model","assistant":11,"callId":"call-1"},"state":{"status":"terminal","outcome":{"status":"completed","result":{"kind":"model","entryId":16}}}}"#
                ]
            );
            assert_eq!(
                ran.tool_results,
                [
                    r#"{"model":[{"role":"toolResult","toolCallId":"call-1","toolName":"codemode","content":[{"type":"text","text":"Script failed\nWall time 0.0 seconds\nOutput:\n"},{"type":"text","text":"Script error:\nScript sandbox failed: RangeError: Maximum call stack size exceeded\n\nNo tool calls were made."}],"details":{"calls":[]},"isError":true}],"data":{"diagnostics":[]},"kind":"pi.tool-result"}"#
                ]
            );
            assert_eq!(ran.reports, Vec::<String>::new());
        }

        /// Append an entry with `data` to the root conversation of `session`.
        async fn append(
            session: &crate::session::session::SessionImpl,
            data: impl FnOnce() -> JsonValue + Send + 'static,
        ) -> Result<crate::types::EntryRecord, pi_durable_rs_js::AbortReason> {
            session
                .commit_with(
                    Box::new(move |tx: &crate::session::transaction::Transaction| {
                        async move {
                            let mut draft = crate::types::EntryDraft::new("app.deep");
                            draft.data = Some(data());
                            tx.append_entry(crate::types::ROOT_CONVERSATION_ID, draft)
                                .await
                        }
                        .boxed()
                    }),
                    &BACKGROUND_CONTEXT,
                    None,
                    None,
                )
                .await
        }

        #[tokio::test]
        async fn an_entry_whose_data_nests_100_000_levels_is_refused_and_dropped() {
            // `appendEntry` copies the record with `copyJson`, which throws; the commit fails with it.
            let session = super::session_with_root().await;
            let error = append(&session, deep).await.unwrap_err();
            assert_eq!(
                crate::errors::error_message(&error),
                "Maximum call stack size exceeded"
            );
            // The commit stored nothing, and the next one works.
            let record = append(&session, || nested(3)).await.unwrap();
            assert_eq!(record.data, Some(json!([[[]]])));
        }

        #[tokio::test]
        async fn a_stored_value_nested_beyond_serde_jsons_limit_reads_back() {
            // SQLite's `json_valid` accepts at most 1,000 levels, and serde_json reads 128 unless told otherwise.
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("deep.sqlite");
            let open = || async {
                Arc::new(
                    crate::storage::sqlite::node::open_node_sqlite_storage(
                        &path,
                        Default::default(),
                    )
                    .await
                    .unwrap(),
                )
            };
            let session = crate::session::session::create_session(open().await, None);
            session
                .commit_with(
                    Box::new(|tx: &crate::session::transaction::Transaction| {
                        async move {
                            tx.create_root_conversation().await?;
                            Ok(())
                        }
                        .boxed()
                    }),
                    &BACKGROUND_CONTEXT,
                    None,
                    None,
                )
                .await
                .unwrap();
            let record = append(&session, || nested(500)).await.unwrap();
            let reread = open()
                .await
                .entry(record.id, &BACKGROUND_CONTEXT)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(reread.entry.data, Some(nested(500)));
        }

        #[test]
        fn stored_json_nested_100_000_levels_is_refused_when_parsed() {
            let text = format!("{}{}", "[".repeat(DEPTH), "]".repeat(DEPTH));
            let error = crate::storage::sqlite::rows::parse_json::<JsonValue>(&text).unwrap_err();
            assert_eq!(error.to_string(), "Maximum call stack size exceeded");
            let text = format!("{}{}", "[".repeat(1_000), "]".repeat(1_000));
            let parsed = crate::storage::sqlite::rows::parse_json::<JsonValue>(&text).unwrap();
            assert_eq!(parsed, nested(1_000));
        }
    }
}
