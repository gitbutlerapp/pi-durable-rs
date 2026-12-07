//! Port of packages/durable/src/harness/agent.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - `configure()` reports upstream's `RangeError` as an [`AbortReason`] holding a [`RangeError`] with the same
//!   message.
//! - `resolveSettings` spreads partial objects over the defaults. Rust partials have no explicitly undefined fields,
//!   so an absent field always keeps its default.
//! - `addTools` assigns `modelTools` whole, which upstream's draft records as no change for an equal value; Rust
//!   compares the values and skips the write instead.

use std::collections::HashSet;
use std::marker::PhantomData;
use std::sync::{Arc, LazyLock};

use chord::delta::{Draft, Json};
use chord::watch::PlainError;
use futures::FutureExt;
use indexmap::IndexMap;
use pi_ai::providers::model_schema::ModelThinkingLevel;
use pi_js::AbortReason;
use pi_js::number_to_string;
use serde::Serialize;

use crate::documents::define_doc;
use crate::harness::parks::wrap_composite;
use crate::harness::types::{
    AfterFailedRun, Agent, AgentChange, AgentState, AsToolRegistration, CompactionPolicy,
    CompactionSettings, ConversationRetryPolicy, Extension, ExtensionSelection, ExtensionsChange,
    HarnessSettings, ModelToolSelection, ModelToolsChange, PartialCompactionPolicy, ProgressPolicy,
    PromptSection, QueueMode, RegistrySnapshot, Settings, SettingsCompaction, ToolCaller,
    ToolExecutionMode, ToolSelection, ToolsChange, Wrap,
};
use crate::session::session::{document_retention, persist_within};
use crate::types::{
    CommonDocDefinition, ConversationDocToken, ConversationId, ConversationRecord, DocArgs,
    DocDefinition, DocumentFork, DocumentHistory, DocumentSemantics, Tx,
};

pub const DEFAULT_RETRY_POLICY: ConversationRetryPolicy = ConversationRetryPolicy {
    enabled: true,
    max_retries: 3.0,
    base_delay_ms: 2000.0,
    max_agent_delay_ms: Some(60000.0),
};

pub const DEFAULT_COMPACTION_POLICY: CompactionPolicy = CompactionPolicy {
    enabled: true,
    reserve_tokens: 16384.0,
    keep_recent_tokens: 20000.0,
    background_tokens: 32768.0,
};

pub const DEFAULT_PROGRESS_POLICY: ProgressPolicy = ProgressPolicy {
    partial_interval_ms: 100.0,
    output_interval_ms: 100.0,
    persist_within_ms: 1_000.0,
};

/// The reserved section key of the agent's `instructions`.
pub const INSTRUCTIONS_KEY: &str = "instructions";

/// Built-in agent document (`pi.agent`, v1); rewindable so forks start from the agent at their fork entry.
pub static AGENT_DOC: LazyLock<ConversationDocToken<AgentState>> = LazyLock::new(|| {
    define_doc(DocDefinition {
        common: CommonDocDefinition {
            kind: "pi.agent".to_owned(),
            version: 1,
            migrate: None,
            checkpoint_when: Arc::new(|_, _, _| Ok(true)),
        },
        semantics: DocumentSemantics::Conversation {
            history: DocumentHistory::Rewindable,
            fork: DocumentFork::AsOf,
        },
        initial: Arc::new(|| Ok(Json::from(serde_json::json!({})))),
        _value: PhantomData,
    })
    .expect("pi.agent is a valid document definition")
});

/// Default `settings.contextRetentionMs`: ten minutes.
const DEFAULT_CONTEXT_RETENTION_MS: f64 = 600_000.0;

/// Default `settings.restartLimit`.
pub const DEFAULT_RESTART_LIMIT: f64 = 5.0;

/// JavaScript's `RangeError`, which `configure()` throws for an invalid `maxTurns` or compaction token count.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct RangeError {
    pub message: String,
}

fn range_error(message: String) -> AbortReason {
    AbortReason::error(RangeError { message })
}

/// A restart limit as given when it is a number of restarts, `1` or more, rounded down (`Infinity`: no task ends for
/// restarts); else the default.
fn restart_limit(limit: Option<f64>) -> f64 {
    match limit {
        Some(limit) if limit >= 1.0 => limit.floor(),
        _ => DEFAULT_RESTART_LIMIT,
    }
}

/// Resolve the host settings: every field over its built-in default, object fields merged.
pub fn resolve_settings(settings: Option<&HarnessSettings>) -> Settings {
    let retry = settings
        .and_then(|settings| settings.retry)
        .unwrap_or_default();
    let compaction = settings
        .and_then(|settings| settings.compaction.clone())
        .unwrap_or_default();
    let progress = settings
        .and_then(|settings| settings.progress)
        .unwrap_or_default();
    Settings {
        extensions: settings.and_then(|settings| settings.extensions.clone()),
        stream: settings
            .and_then(|settings| settings.stream.clone())
            .unwrap_or_default(),
        retry: ConversationRetryPolicy {
            enabled: retry.enabled.unwrap_or(DEFAULT_RETRY_POLICY.enabled),
            max_retries: retry
                .max_retries
                .unwrap_or(DEFAULT_RETRY_POLICY.max_retries),
            base_delay_ms: retry
                .base_delay_ms
                .unwrap_or(DEFAULT_RETRY_POLICY.base_delay_ms),
            max_agent_delay_ms: retry
                .max_agent_delay_ms
                .or(DEFAULT_RETRY_POLICY.max_agent_delay_ms),
        },
        compaction: SettingsCompaction {
            enabled: compaction
                .enabled
                .unwrap_or(DEFAULT_COMPACTION_POLICY.enabled),
            reserve_tokens: compaction
                .reserve_tokens
                .unwrap_or(DEFAULT_COMPACTION_POLICY.reserve_tokens),
            keep_recent_tokens: compaction
                .keep_recent_tokens
                .unwrap_or(DEFAULT_COMPACTION_POLICY.keep_recent_tokens),
            background_tokens: compaction
                .background_tokens
                .unwrap_or(DEFAULT_COMPACTION_POLICY.background_tokens),
            model_overrides: compaction.settings.model_overrides,
            instructions: compaction.instructions,
            summary_note: compaction.summary_note,
        },
        // Field by field, so an explicitly undefined interval keeps its default.
        progress: ProgressPolicy {
            partial_interval_ms: progress
                .partial_interval_ms
                .unwrap_or(DEFAULT_PROGRESS_POLICY.partial_interval_ms),
            output_interval_ms: progress
                .output_interval_ms
                .unwrap_or(DEFAULT_PROGRESS_POLICY.output_interval_ms),
            persist_within_ms: persist_within(progress.persist_within_ms),
        },
        tool_execution: settings
            .and_then(|settings| settings.tool_execution)
            .unwrap_or(ToolExecutionMode::Parallel),
        steering_mode: settings
            .and_then(|settings| settings.steering_mode)
            .unwrap_or(QueueMode::OneAtATime),
        follow_up_mode: settings
            .and_then(|settings| settings.follow_up_mode)
            .unwrap_or(QueueMode::OneAtATime),
        context_retention_ms: settings
            .and_then(|settings| settings.context_retention_ms)
            .unwrap_or(DEFAULT_CONTEXT_RETENTION_MS),
        context_retention_bytes: settings
            .and_then(|settings| settings.context_retention_bytes)
            .unwrap_or(f64::INFINITY),
        document_retention_ms: document_retention(
            settings.and_then(|settings| settings.document_retention_ms),
        ),
        after_failed_run: settings
            .and_then(|settings| settings.after_failed_run)
            .unwrap_or(AfterFailedRun::Keep),
        restart_limit: restart_limit(settings.and_then(|settings| settings.restart_limit)),
    }
}

/// The draft of the conversation's `pi.agent`.
async fn agent_doc(tx: &dyn Tx, conversation_id: ConversationId) -> Result<Draft, AbortReason> {
    tx.doc(&AGENT_DOC.erased(), DocArgs::owned(conversation_id), None)
        .await
}

/// The stored agent state of a draft of `pi.agent`.
fn read_state(state: &Draft) -> Result<AgentState, AbortReason> {
    let value = state.value().map_err(AbortReason::error)?;
    pi_js::from_value(value.to_value()).map_err(AbortReason::error)
}

fn to_json(value: &impl Serialize) -> Json {
    Json::from(serde_json::to_value(value).expect("agent state serializes"))
}

/// Apply one change to `pi.agent`: a given field replaces the stored one, `null` clears it, `undefined` changes
/// nothing.
pub async fn configure(
    tx: &dyn Tx,
    conversation_id: ConversationId,
    change: &AgentChange,
) -> Result<(), AbortReason> {
    let state = agent_doc(tx, conversation_id).await?;
    apply_change(&state, change)
}

/// `addTools` of a tool round, applied to `tools` and `modelTools`, so the next request offers the tools: an array
/// gets each name it lacks appended, and `{ remove }` loses the names. An unset `tools` already enables every tool, so
/// nothing is written for it. An unset or object `modelTools` also gets each name appended to its `add`, which loads
/// deferred tools and has no effect for others. By name, without the registry: a tool that is not registered now,
/// such as one of an MCP server that is reconnecting, is offered once it is again.
pub async fn add_tools(
    tx: &dyn Tx,
    conversation_id: ConversationId,
    added: &[String],
) -> Result<(), AbortReason> {
    let state = agent_doc(tx, conversation_id).await?;
    let stored = read_state(&state)?;
    let is_added = |name: &String| added.contains(name);
    match &stored.tools {
        Some(ToolSelection::Exactly(tools)) => {
            let list = state.at("tools").map_err(AbortReason::error)?;
            let mut present = tools.clone();
            for name in added {
                if !present.contains(name) {
                    list.push([Json::from(name.as_str())])
                        .map_err(AbortReason::error)?;
                    present.push(name.clone());
                }
            }
        }
        Some(ToolSelection::Remove { remove }) if remove.iter().any(is_added) => {
            let remove = remove
                .iter()
                .filter(|name| !is_added(name))
                .cloned()
                .collect();
            state
                .set("tools", to_json(&ToolSelection::Remove { remove }))
                .map_err(AbortReason::error)?;
        }
        _ => {}
    }
    let (remove, add) = match &stored.model_tools {
        Some(ModelToolSelection::Exactly(model_tools)) => {
            let list = state.at("modelTools").map_err(AbortReason::error)?;
            let mut present = model_tools.clone();
            for name in added {
                if !present.contains(name) {
                    list.push([Json::from(name.as_str())])
                        .map_err(AbortReason::error)?;
                    present.push(name.clone());
                }
            }
            return Ok(());
        }
        Some(ModelToolSelection::Edit { remove, add }) => (remove.clone(), add.clone()),
        None => (None, None),
    };
    // Assigned whole; a document write of an equal value records no change.
    let remove: Vec<String> = remove
        .unwrap_or_default()
        .into_iter()
        .filter(|name| !is_added(name))
        .collect();
    let mut add = add.unwrap_or_default();
    for name in added {
        if !add.contains(name) {
            add.push(name.clone());
        }
    }
    let next = to_json(&ModelToolSelection::Edit {
        remove: (!remove.is_empty()).then_some(remove),
        add: Some(add),
    });
    let current = state.get("modelTools").map_err(AbortReason::error)?;
    if current.is_some_and(|current| current == next) {
        return Ok(());
    }
    state.set("modelTools", next).map_err(AbortReason::error)
}

/// `set(key, value)`: `None` changes nothing, `Some(None)` deletes the field, `Some(Some(value))` stores it.
fn set_field<V: Serialize>(
    state: &Draft,
    key: &str,
    value: Option<Option<V>>,
) -> Result<(), AbortReason> {
    match value {
        None => Ok(()),
        Some(None) => state.delete(key).map_err(AbortReason::error),
        Some(Some(value)) => state.set(key, to_json(&value)).map_err(AbortReason::error),
    }
}

fn apply_change(state: &Draft, change: &AgentChange) -> Result<(), AbortReason> {
    set_field(state, "model", change.model.clone())?;
    set_field(state, "thinkingLevel", change.thinking_level)?;
    let extensions = change.extensions.as_ref().map(|extensions| {
        extensions.as_ref().map(|extensions| match extensions {
            ExtensionsChange::Exactly(list) => ExtensionSelection::Exactly(extension_names(list)),
            ExtensionsChange::Edit { add, remove } => ExtensionSelection::Edit {
                add: add.as_deref().map(extension_names),
                remove: remove.as_deref().map(extension_names),
            },
        })
    });
    set_field(state, "extensions", extensions)?;
    let tools = change.tools.as_ref().map(|tools| {
        tools.as_ref().map(|tools| match tools {
            ToolsChange::Exactly(list) => ToolSelection::Exactly(tool_names(list)),
            ToolsChange::Remove(list) => ToolSelection::Remove {
                remove: tool_names(list),
            },
        })
    });
    set_field(state, "tools", tools)?;
    let model_tools = change.model_tools.as_ref().map(|model_tools| {
        model_tools.as_ref().map(|model_tools| match model_tools {
            ModelToolsChange::Exactly(list) => ModelToolSelection::Exactly(tool_names(list)),
            ModelToolsChange::Edit { remove, add } => ModelToolSelection::Edit {
                remove: remove.as_deref().map(tool_names),
                add: add.as_deref().map(tool_names),
            },
        })
    });
    set_field(state, "modelTools", model_tools)?;
    set_field(state, "instructions", change.instructions.clone())?;
    set_field(state, "cwd", change.cwd.clone())?;
    if let Some(Some(max_turns)) = change.max_turns
        && !(is_safe_integer(max_turns) && max_turns >= 1.0)
    {
        return Err(range_error(format!(
            "maxTurns must be an integer 1 or more, got {}",
            number_to_string(max_turns)
        )));
    }
    set_field(state, "maxTurns", change.max_turns)?;
    let compaction = match &change.compaction {
        None => None,
        Some(None) => Some(None),
        Some(Some(compaction)) => Some(Some(compaction_settings(compaction)?)),
    };
    set_field(state, "compaction", compaction)?;
    // Upstream throws a `RangeError` for a value other than `none`, `short` or `long`; `CacheRetention` holds only
    // those.
    set_field(state, "cacheRetention", change.cache_retention)
}

/// `Number.isSafeInteger(value)`.
fn is_safe_integer(value: f64) -> bool {
    value.is_finite() && value.fract() == 0.0 && value.abs() <= 9_007_199_254_740_991.0
}

/// A stored copy of a conversation's compaction settings, without undefined fields.
fn compaction_settings(settings: &CompactionSettings) -> Result<CompactionSettings, AbortReason> {
    // Upstream checks every override before the top-level policy, so an invalid override's error wins.
    let model_overrides = match &settings.model_overrides {
        None => None,
        Some(overrides) => Some(
            overrides
                .entries()
                .map(|(key, value)| Ok((key.clone(), compaction_fields(value)?)))
                .collect::<Result<IndexMap<_, _>, AbortReason>>()?
                .into(),
        ),
    };
    let policy = compaction_fields(&PartialCompactionPolicy {
        enabled: settings.enabled,
        reserve_tokens: settings.reserve_tokens,
        keep_recent_tokens: settings.keep_recent_tokens,
        background_tokens: settings.background_tokens,
        json: Default::default(),
    })?;
    Ok(CompactionSettings {
        enabled: policy.enabled,
        reserve_tokens: policy.reserve_tokens,
        keep_recent_tokens: policy.keep_recent_tokens,
        background_tokens: policy.background_tokens,
        model_overrides,
        json: Default::default(),
    })
}

/// The set fields of `policy`; fails with a `RangeError` for a token count that is not an integer `0` or more.
fn compaction_fields(
    policy: &PartialCompactionPolicy,
) -> Result<PartialCompactionPolicy, AbortReason> {
    let check = |key: &str, value: Option<f64>| -> Result<Option<f64>, AbortReason> {
        match value {
            Some(value) if !(is_safe_integer(value) && value >= 0.0) => Err(range_error(format!(
                "compaction.{key} must be an integer 0 or more, got {}",
                number_to_string(value)
            ))),
            value => Ok(value),
        }
    };
    Ok(PartialCompactionPolicy {
        enabled: policy.enabled,
        reserve_tokens: check("reserveTokens", policy.reserve_tokens)?,
        keep_recent_tokens: check("keepRecentTokens", policy.keep_recent_tokens)?,
        background_tokens: check("backgroundTokens", policy.background_tokens)?,
        json: Default::default(),
    })
}

fn extension_names(items: &[Arc<Extension>]) -> Vec<String> {
    items.iter().map(|item| item.name.clone()).collect()
}

fn tool_names<T: AsToolRegistration>(items: &[T]) -> Vec<String> {
    items
        .iter()
        .map(|item| item.registration().name.clone())
        .collect()
}

/// Built-in part of every Harness commit that creates or forks a conversation, for `pi.agent`: a fork keeps its
/// `asOf` copy; a new task-owned conversation copies the stored agent of its owner task's conversation; a new
/// ownerless one starts empty.
pub async fn create_agent(
    tx: &dyn Tx,
    conversation: &ConversationRecord,
) -> Result<(), AbortReason> {
    if conversation.parent.is_some() {
        return Ok(());
    }
    let agent = agent_doc(tx, conversation.id).await?;
    let Some(owner) = &conversation.owner else {
        return Ok(());
    };
    let owner = agent_doc(tx, owner.conversation_id).await?;
    let value = owner.value().map_err(AbortReason::error)?;
    if let Some(members) = value.as_object() {
        for (key, value) in members.iter() {
            agent
                .set(key.as_str(), value.clone())
                .map_err(AbortReason::error)?;
        }
    }
    Ok(())
}

/// One extension's hook handlers for a task name (`agentHooks()` lists them).
#[derive(Clone)]
pub struct AgentHook {
    pub extension: String,
    pub handlers: Arc<dyn std::any::Any + Send + Sync>,
}

/// Handlers of the selected extensions' hooks for a task name, in extension order.
pub fn agent_hooks<T: AsToolRegistration>(agent: &Agent<T>, task_name: &str) -> Vec<AgentHook> {
    let mut handlers = Vec::new();
    for extension in &agent.extensions {
        for hook in extension.hooks.iter().flatten() {
            if hook.task == task_name {
                handlers.push(AgentHook {
                    extension: extension.name.clone(),
                    handlers: hook.handlers.clone(),
                });
            }
        }
    }
    handlers
}

/// The extension whose code a section of `agent` runs: the last selected one that provides or wraps it.
pub fn section_extension<T: AsToolRegistration>(agent: &Agent<T>, key: &str) -> Option<String> {
    let mut found = None;
    for extension in &agent.extensions {
        let provides = extension
            .sections
            .iter()
            .flatten()
            .any(|section| section.key == key);
        let wraps = extension
            .wraps
            .iter()
            .flatten()
            .any(|wrap| matches!(wrap, Wrap::Section { section, .. } if section == key));
        if provides || wraps {
            found = Some(extension.name.clone());
        }
    }
    found
}

/// The extension whose code a tool of `agent` runs: the last selected one that provides or wraps it.
pub fn tool_extension<T: AsToolRegistration>(agent: &Agent<T>, name: &str) -> Option<String> {
    let mut found = None;
    for extension in &agent.extensions {
        let provides = extension
            .tools
            .iter()
            .flatten()
            .any(|tool| tool.registration().name == name);
        let wraps = extension
            .wraps
            .iter()
            .flatten()
            .any(|wrap| matches!(wrap, Wrap::Tool { tool, .. } if tool == name));
        if provides || wraps {
            found = Some(extension.name.clone());
        }
    }
    found
}

/// Resolve an agent from its stored state (absent: every field unset), a registry snapshot, and resolved settings. A
/// wrapper that throws or renames drops its target and is reported; a wrapper without a target does nothing.
/// `report` gets a wrapper's failure with the name of the wrapper's extension.
pub fn resolve_agent<T: AsToolRegistration>(
    state: Option<&AgentState>,
    snapshot: &dyn RegistrySnapshot<T>,
    settings: &Settings,
    report: &dyn Fn(AbortReason, &str),
) -> Agent<T> {
    let extensions = select_extensions(
        state.and_then(|state| state.extensions.as_ref()),
        snapshot,
        settings,
    );

    let mut composed: IndexMap<String, T> = IndexMap::new();
    for extension in &extensions {
        for tool in extension.tools.iter().flatten() {
            composed.insert(tool.registration().name.clone(), tool.clone());
        }
    }
    let mut sections: IndexMap<String, PromptSection<T>> = IndexMap::new();
    for extension in &extensions {
        for section in extension.sections.iter().flatten() {
            sections.insert(section.key.clone(), section.clone());
        }
    }
    for extension in &extensions {
        for wrap in extension.wraps.iter().flatten() {
            let wrap_report = |error: AbortReason| report(error, &extension.name);
            match wrap {
                Wrap::Tool { tool, wrap } => apply_wrap(
                    &mut composed,
                    tool,
                    |tool| wrap_composite(tool, &|base| wrap(base)),
                    |tool| tool.registration().name.clone(),
                    &wrap_report,
                ),
                Wrap::Section { section, wrap } => apply_wrap(
                    &mut sections,
                    section,
                    |section| wrap(section),
                    |section| section.key.clone(),
                    &wrap_report,
                ),
            }
        }
    }

    let enabled = filter_tools(
        composed.into_values().collect(),
        state.and_then(|state| state.tools.as_ref()),
    );
    let callable_by = |caller: ToolCaller| {
        move |tool: &&T| {
            tool.registration()
                .callers
                .as_ref()
                .is_none_or(|callers| callers.contains(&caller))
        }
    };
    let model_callable: Vec<T> = enabled
        .iter()
        .filter(callable_by(ToolCaller::Model))
        .cloned()
        .collect();
    let tools = offered_tools(
        &model_callable,
        state.and_then(|state| state.model_tools.as_ref()),
    );
    // Identity in upstream: the composed tools have one tool per name.
    let offered: HashSet<&str> = tools
        .iter()
        .map(|tool| tool.registration().name.as_str())
        .collect();
    let deferred: Vec<T> = model_callable
        .iter()
        .filter(|tool| {
            tool.registration().deferred && !offered.contains(tool.registration().name.as_str())
        })
        .cloned()
        .collect();
    let callable: Vec<T> = enabled
        .iter()
        .filter(callable_by(ToolCaller::Tools))
        .cloned()
        .collect();

    let instructions = state.and_then(|state| state.instructions.clone());
    let mut agent_sections: Vec<PromptSection<T>> = sections.into_values().collect();
    if let Some(instructions) = &instructions {
        let text = instructions.clone();
        agent_sections.push(PromptSection {
            key: INSTRUCTIONS_KEY.to_owned(),
            render: Arc::new(move |_, _| {
                let text = text.clone();
                async move { Ok(Some(text)) }.boxed()
            }),
            tag: None,
        });
    }

    Agent {
        model: state.and_then(|state| state.model.clone()),
        thinking_level: state
            .and_then(|state| state.thinking_level)
            .unwrap_or(ModelThinkingLevel::Off),
        extensions,
        tools,
        callable,
        deferred,
        sections: agent_sections,
        instructions,
        cwd: state.and_then(|state| state.cwd.clone()),
        max_turns: state.and_then(|state| state.max_turns),
        compaction: state.and_then(|state| state.compaction.clone()),
        cache_retention: state.and_then(|state| state.cache_retention),
    }
}

/// The tools of `tools` with the given names, each once, in the names' order.
fn select_by_name<T: AsToolRegistration>(tools: &[T], names: &[String]) -> Vec<T> {
    let by_name: IndexMap<&str, &T> = tools
        .iter()
        .map(|tool| (tool.registration().name.as_str(), tool))
        .collect();
    let mut seen = HashSet::new();
    names
        .iter()
        .filter(|name| seen.insert(name.as_str()))
        .filter_map(|name| by_name.get(name.as_str()).map(|tool| (*tool).clone()))
        .collect()
}

/// The tools offered to the model, as `AgentState.modelTools` describes.
fn offered_tools<T: AsToolRegistration>(
    tools: &[T],
    filter: Option<&ModelToolSelection>,
) -> Vec<T> {
    let (remove, add) = match filter {
        Some(ModelToolSelection::Exactly(names)) => return select_by_name(tools, names),
        Some(ModelToolSelection::Edit { remove, add }) => (remove.as_deref(), add.as_deref()),
        None => (None, None),
    };
    let removed: HashSet<&str> = remove
        .unwrap_or_default()
        .iter()
        .map(String::as_str)
        .collect();
    let mut offered: Vec<T> = tools
        .iter()
        .filter(|tool| {
            !tool.registration().deferred && !removed.contains(tool.registration().name.as_str())
        })
        .cloned()
        .collect();
    // Loaded deferred tools follow in load order, so loading one appends to the declared tools.
    let by_name: IndexMap<&str, &T> = tools
        .iter()
        .map(|tool| (tool.registration().name.as_str(), tool))
        .collect();
    let mut seen = HashSet::new();
    for name in add.unwrap_or_default() {
        if !seen.insert(name.as_str()) {
            continue;
        }
        if let Some(tool) = by_name.get(name.as_str())
            && tool.registration().deferred
            && !removed.contains(name.as_str())
        {
            offered.push((*tool).clone());
        }
    }
    offered
}

/// `tools` through a stored filter: an array selects exactly its names, in its order; `{ remove }` drops names.
fn filter_tools<T: AsToolRegistration>(tools: Vec<T>, filter: Option<&ToolSelection>) -> Vec<T> {
    match filter {
        None => tools,
        Some(ToolSelection::Exactly(names)) => select_by_name(&tools, names),
        Some(ToolSelection::Remove { remove }) => {
            let removed: HashSet<&str> = remove.iter().map(String::as_str).collect();
            tools
                .into_iter()
                .filter(|tool| !removed.contains(tool.registration().name.as_str()))
                .collect()
        }
    }
}

/// Selected installed extensions: the stored array, or the default selection edited by `{ add, remove }`.
fn select_extensions<T: AsToolRegistration>(
    stored: Option<&ExtensionSelection>,
    snapshot: &dyn RegistrySnapshot<T>,
    settings: &Settings,
) -> Vec<Arc<Extension<T>>> {
    let selected: Vec<String> = match stored {
        Some(ExtensionSelection::Exactly(names)) => names.clone(),
        edit => {
            let base: Vec<String> = match &settings.extensions {
                Some(extensions) => extension_names(extensions),
                None => snapshot
                    .installed()
                    .iter()
                    .map(|extension| extension.name.clone())
                    .collect(),
            };
            let (add, remove) = match edit {
                Some(ExtensionSelection::Edit { add, remove }) => {
                    (add.as_deref(), remove.as_deref())
                }
                _ => (None, None),
            };
            let removed: HashSet<&str> = remove
                .unwrap_or_default()
                .iter()
                .map(String::as_str)
                .collect();
            base.iter()
                .chain(add.unwrap_or_default())
                .filter(|name| !removed.contains(name.as_str()))
                .cloned()
                .collect()
        }
    };
    let mut seen = HashSet::new();
    selected
        .iter()
        .filter(|name| seen.insert(name.as_str()))
        .filter_map(|name| snapshot.extension(name))
        .collect()
}

fn apply_wrap<V: Clone>(
    items: &mut IndexMap<String, V>,
    target: &str,
    wrap: impl Fn(V) -> Result<V, AbortReason>,
    name_of: impl Fn(&V) -> String,
    report: &dyn Fn(AbortReason),
) {
    let Some(item) = items.get(target).cloned() else {
        return;
    };
    let result = wrap(item).and_then(|wrapped| {
        let name = name_of(&wrapped);
        if name == target {
            Ok(wrapped)
        } else {
            Err(AbortReason::error(PlainError {
                message: format!("Wrapper renamed {target} to {name}"),
            }))
        }
    });
    match result {
        Ok(wrapped) => {
            items.insert(target.to_owned(), wrapped);
        }
        Err(error) => {
            items.shift_remove(target);
            report(error);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use pretty_assertions::assert_eq;

    use pi_ai::types::CacheRetention;

    use super::*;
    use crate::harness::inbox::tests::{commit, session_with_root};
    use crate::harness::registry::create_registry;
    use crate::harness::types::{
        HookRegistration, ModelRef, PartialRetryPolicy, ToolRegistration, ToolReturn,
    };
    use crate::types::{ConversationOwner, ConversationOwnership, ROOT_CONVERSATION_ID, TaskId};

    fn tool(name: &str) -> ToolRegistration {
        ToolRegistration {
            name: name.into(),
            description: String::new(),
            parameters: serde_json::json!({ "type": "object" }),
            constrained_sampling: None,
            replay: None,
            execution_mode: None,
            prepare_arguments: None,
            structured_output_schema: None,
            callers: None,
            deferred: false,
            output_limits: None,
            execute: Arc::new(|_, _, _| {
                async { Ok(ToolReturn::Result(Default::default())) }.boxed()
            }),
            cancel: None,
        }
    }

    fn section(key: &str) -> PromptSection {
        PromptSection {
            key: key.into(),
            render: Arc::new(|_, _| async { Ok(None) }.boxed()),
            tag: None,
        }
    }

    fn names(tools: &[ToolRegistration]) -> Vec<&str> {
        tools.iter().map(|tool| tool.name.as_str()).collect()
    }

    async fn stored(
        session: &crate::session::session::SessionImpl,
        conversation_id: ConversationId,
    ) -> serde_json::Value {
        commit(session, move |tx| {
            async move {
                let state = agent_doc(tx, conversation_id).await?;
                Ok(state.value().map_err(AbortReason::error)?.to_value())
            }
            .boxed()
        })
        .await
        .unwrap()
    }

    #[test]
    fn resolve_settings_puts_every_field_over_its_default() {
        let settings = resolve_settings(None);
        assert_eq!(settings.retry, DEFAULT_RETRY_POLICY);
        assert_eq!(settings.progress, DEFAULT_PROGRESS_POLICY);
        assert_eq!(settings.compaction.reserve_tokens, 16384.0);
        assert_eq!(settings.tool_execution, ToolExecutionMode::Parallel);
        assert_eq!(settings.steering_mode, QueueMode::OneAtATime);
        assert_eq!(settings.context_retention_ms, 600_000.0);
        assert_eq!(settings.after_failed_run, AfterFailedRun::Keep);
        assert_eq!(settings.restart_limit, DEFAULT_RESTART_LIMIT);

        let settings = resolve_settings(Some(&HarnessSettings {
            retry: Some(PartialRetryPolicy {
                max_retries: Some(1.0),
                ..Default::default()
            }),
            compaction: Some(
                CompactionSettings {
                    background_tokens: Some(0.0),
                    ..Default::default()
                }
                .into(),
            ),
            restart_limit: Some(2.7),
            ..Default::default()
        }));
        assert_eq!(settings.retry.max_retries, 1.0);
        assert_eq!(settings.retry.base_delay_ms, 2000.0);
        assert_eq!(settings.compaction.background_tokens, 0.0);
        assert!(settings.compaction.enabled);
        assert_eq!(settings.restart_limit, 2.0);
        let infinite = resolve_settings(Some(&HarnessSettings {
            restart_limit: Some(f64::INFINITY),
            ..Default::default()
        }));
        assert_eq!(infinite.restart_limit, f64::INFINITY);
        let invalid = resolve_settings(Some(&HarnessSettings {
            restart_limit: Some(0.5),
            ..Default::default()
        }));
        assert_eq!(invalid.restart_limit, DEFAULT_RESTART_LIMIT);
    }

    #[tokio::test]
    async fn configure_sets_clears_and_checks_fields() {
        let session = session_with_root().await;
        commit(&session, |tx| {
            async move {
                configure(
                    tx,
                    ROOT_CONVERSATION_ID,
                    &AgentChange {
                        model: Some(Some(ModelRef::new("p", "m"))),
                        tools: Some(Some(ToolsChange::Remove(vec![tool("bash")]))),
                        instructions: Some(Some("Be brief.".into())),
                        max_turns: Some(Some(3.0)),
                        compaction: Some(Some(CompactionSettings {
                            reserve_tokens: Some(10.0),
                            model_overrides: Some(
                                IndexMap::from([(
                                    "p/m".to_owned(),
                                    PartialCompactionPolicy {
                                        enabled: Some(false),
                                        ..Default::default()
                                    },
                                )])
                                .into(),
                            ),
                            ..Default::default()
                        })),
                        ..Default::default()
                    },
                )
                .await?;
                configure(
                    tx,
                    ROOT_CONVERSATION_ID,
                    &AgentChange {
                        instructions: Some(None),
                        ..Default::default()
                    },
                )
                .await
            }
            .boxed()
        })
        .await
        .unwrap();
        assert_eq!(
            stored(&session, ROOT_CONVERSATION_ID).await,
            serde_json::json!({
                "model": { "provider": "p", "modelId": "m" },
                "tools": { "remove": ["bash"] },
                "maxTurns": 3,
                "compaction": { "reserveTokens": 10, "modelOverrides": { "p/m": { "enabled": false } } },
            })
        );
        let error = commit(&session, |tx| {
            async move {
                configure(
                    tx,
                    ROOT_CONVERSATION_ID,
                    &AgentChange {
                        max_turns: Some(Some(1.5)),
                        ..Default::default()
                    },
                )
                .await
            }
            .boxed()
        })
        .await
        .unwrap_err();
        assert_eq!(
            error.to_string(),
            "maxTurns must be an integer 1 or more, got 1.5"
        );
        let error = commit(&session, |tx| {
            async move {
                configure(
                    tx,
                    ROOT_CONVERSATION_ID,
                    &AgentChange {
                        compaction: Some(Some(CompactionSettings {
                            keep_recent_tokens: Some(-1.0),
                            ..Default::default()
                        })),
                        ..Default::default()
                    },
                )
                .await
            }
            .boxed()
        })
        .await
        .unwrap_err();
        assert_eq!(
            error.to_string(),
            "compaction.keepRecentTokens must be an integer 0 or more, got -1"
        );
        // Overrides are checked before the top-level policy, so an invalid override's error wins.
        let error = commit(&session, |tx| {
            async move {
                configure(
                    tx,
                    ROOT_CONVERSATION_ID,
                    &AgentChange {
                        compaction: Some(Some(CompactionSettings {
                            keep_recent_tokens: Some(-1.0),
                            model_overrides: Some(
                                IndexMap::from([(
                                    "faux/small".to_owned(),
                                    PartialCompactionPolicy {
                                        reserve_tokens: Some(0.5),
                                        ..Default::default()
                                    },
                                )])
                                .into(),
                            ),
                            ..Default::default()
                        })),
                        ..Default::default()
                    },
                )
                .await
            }
            .boxed()
        })
        .await
        .unwrap_err();
        assert_eq!(
            error.to_string(),
            "compaction.reserveTokens must be an integer 0 or more, got 0.5"
        );
    }

    /// The app's patch change 4, cache-retention (patches/README.md).
    #[tokio::test]
    async fn configure_sets_and_clears_the_cache_retention_and_resolve_agent_carries_it() {
        let session = session_with_root().await;
        let set = |change: AgentChange| {
            commit(&session, move |tx| {
                async move { configure(tx, ROOT_CONVERSATION_ID, &change).await }.boxed()
            })
        };
        set(AgentChange {
            max_turns: Some(Some(3.0)),
            cache_retention: Some(Some(CacheRetention::Long)),
            ..Default::default()
        })
        .await
        .unwrap();
        let value = stored(&session, ROOT_CONVERSATION_ID).await;
        assert_eq!(
            serde_json::to_string(&value).unwrap(),
            r#"{"maxTurns":3,"cacheRetention":"long"}"#
        );
        let state: AgentState = serde_json::from_value(value).unwrap();
        assert_eq!(state.cache_retention, Some(CacheRetention::Long));
        let agent = resolve_agent(
            Some(&state),
            create_registry::<ToolRegistration>().snapshot().as_ref(),
            &resolve_settings(None),
            &|_, _| panic!("no wrapper runs"),
        );
        assert_eq!(agent.cache_retention, Some(CacheRetention::Long));
        set(AgentChange {
            cache_retention: Some(None),
            ..Default::default()
        })
        .await
        .unwrap();
        assert_eq!(
            stored(&session, ROOT_CONVERSATION_ID).await,
            serde_json::json!({ "maxTurns": 3 })
        );
        let agent = resolve_agent(
            None,
            create_registry::<ToolRegistration>().snapshot().as_ref(),
            &resolve_settings(None),
            &|_, _| panic!("no wrapper runs"),
        );
        assert_eq!(agent.cache_retention, None);
    }

    #[tokio::test]
    async fn add_tools_appends_names_and_loads_them_into_model_tools() {
        let session = session_with_root().await;
        commit(&session, |tx| {
            async move {
                configure(
                    tx,
                    ROOT_CONVERSATION_ID,
                    &AgentChange {
                        tools: Some(Some(ToolsChange::Remove(vec![tool("a"), tool("b")]))),
                        model_tools: Some(Some(ModelToolsChange::Edit {
                            remove: Some(vec![tool("a")]),
                            add: Some(vec![tool("c")]),
                        })),
                        ..Default::default()
                    },
                )
                .await?;
                add_tools(tx, ROOT_CONVERSATION_ID, &["a".to_owned(), "d".to_owned()]).await
            }
            .boxed()
        })
        .await
        .unwrap();
        assert_eq!(
            stored(&session, ROOT_CONVERSATION_ID).await,
            serde_json::json!({
                "tools": { "remove": ["b"] },
                "modelTools": { "add": ["c", "a", "d"] },
            })
        );
        commit(&session, |tx| {
            async move {
                configure(
                    tx,
                    ROOT_CONVERSATION_ID,
                    &AgentChange {
                        tools: Some(Some(ToolsChange::Exactly(vec![tool("a")]))),
                        model_tools: Some(Some(ModelToolsChange::Exactly(vec![tool("a")]))),
                        ..Default::default()
                    },
                )
                .await?;
                add_tools(tx, ROOT_CONVERSATION_ID, &["a".to_owned(), "b".to_owned()]).await
            }
            .boxed()
        })
        .await
        .unwrap();
        assert_eq!(
            stored(&session, ROOT_CONVERSATION_ID).await,
            serde_json::json!({ "tools": ["a", "b"], "modelTools": ["a", "b"] })
        );
    }

    #[tokio::test]
    async fn create_agent_copies_the_owner_conversations_agent() {
        let session = session_with_root().await;
        let child = commit(&session, |tx| {
            async move {
                configure(
                    tx,
                    ROOT_CONVERSATION_ID,
                    &AgentChange {
                        cwd: Some(Some("/work".into())),
                        ..Default::default()
                    },
                )
                .await?;
                let child = tx
                    .create_conversation(ConversationOwnership::Ownerless)
                    .await?;
                create_agent(tx, &child).await?;
                let owned = ConversationRecord {
                    owner: Some(ConversationOwner {
                        conversation_id: ROOT_CONVERSATION_ID,
                        task_id: TaskId(1),
                    }),
                    ..child.clone()
                };
                create_agent(tx, &owned).await?;
                Ok(child.id)
            }
            .boxed()
        })
        .await
        .unwrap();
        assert_eq!(
            stored(&session, child).await,
            serde_json::json!({ "cwd": "/work" })
        );
    }

    #[test]
    fn resolve_agent_selects_extensions_tools_and_sections() {
        let registry = create_registry::<ToolRegistration>();
        let mut deferred = tool("search");
        deferred.deferred = true;
        let mut tools_only = tool("inner");
        tools_only.callers = Some(vec![ToolCaller::Tools]);
        let mut base = Extension::new("base");
        base.tools = Some(vec![tool("read"), tool("bash"), deferred, tools_only]);
        base.sections = Some(vec![section("intro"), section("rules")]);
        base.hooks = Some(vec![HookRegistration {
            task: "pi.generation".into(),
            handlers: Arc::new(()),
        }]);
        let mut extra = Extension::new("extra");
        extra.wraps = Some(vec![
            Wrap::Section {
                section: "rules".into(),
                wrap: Arc::new(|section| {
                    Ok(PromptSection {
                        key: "renamed".into(),
                        ..section
                    })
                }),
            },
            Wrap::Section {
                section: "intro".into(),
                wrap: Arc::new(|section| {
                    Ok(PromptSection {
                        tag: Some(false),
                        ..section
                    })
                }),
            },
            Wrap::Section {
                section: "missing".into(),
                wrap: Arc::new(|_| unreachable!("a wrapper without a target does nothing")),
            },
        ]);
        registry.install(Arc::new(base)).unwrap();
        registry.install(Arc::new(extra)).unwrap();
        let snapshot = registry.snapshot();
        let state = AgentState {
            tools: Some(ToolSelection::Remove {
                remove: vec!["bash".into()],
            }),
            model_tools: Some(ModelToolSelection::Edit {
                remove: None,
                add: Some(vec!["search".into(), "read".into()]),
            }),
            instructions: Some("Be brief.".into()),
            ..Default::default()
        };
        let reports = Mutex::new(Vec::new());
        let agent = resolve_agent(
            Some(&state),
            snapshot.as_ref(),
            &resolve_settings(None),
            &|error, extension| {
                reports
                    .lock()
                    .unwrap()
                    .push((error.to_string(), extension.to_owned()))
            },
        );
        assert_eq!(names(&agent.tools), ["read", "search"]);
        assert_eq!(names(&agent.deferred), Vec::<&str>::new());
        assert_eq!(names(&agent.callable), ["read", "search", "inner"]);
        let keys: Vec<&str> = agent.sections.iter().map(|s| s.key.as_str()).collect();
        assert_eq!(keys, ["intro", "instructions"]);
        assert_eq!(agent.sections[0].tag, Some(false));
        assert_eq!(agent.thinking_level, ModelThinkingLevel::Off);
        assert_eq!(
            reports.into_inner().unwrap(),
            [(
                "Wrapper renamed rules to renamed".to_owned(),
                "extra".to_owned()
            )]
        );
        assert_eq!(section_extension(&agent, "intro").as_deref(), Some("extra"));
        assert_eq!(section_extension(&agent, "other"), None);
        assert_eq!(tool_extension(&agent, "read").as_deref(), Some("base"));
        let hooks = agent_hooks(&agent, "pi.generation");
        assert_eq!(hooks.len(), 1);
        assert_eq!(hooks[0].extension, "base");

        // Unset `modelTools` offers no deferred tool; an exact extension list selects only those.
        let agent = resolve_agent(
            Some(&AgentState {
                extensions: Some(ExtensionSelection::Exactly(vec![
                    "base".into(),
                    "nope".into(),
                ])),
                ..Default::default()
            }),
            snapshot.as_ref(),
            &resolve_settings(None),
            &|_, _| panic!("no wrapper runs"),
        );
        assert_eq!(names(&agent.tools), ["read", "bash"]);
        assert_eq!(names(&agent.deferred), ["search"]);
        assert_eq!(agent.extensions.len(), 1);
        let keys: Vec<&str> = agent.sections.iter().map(|s| s.key.as_str()).collect();
        assert_eq!(keys, ["intro", "rules"]);
    }

    #[test]
    fn a_throwing_wrapper_drops_its_target_and_is_reported() {
        let registry = create_registry::<ToolRegistration>();
        let mut base = Extension::new("base");
        base.sections = Some(vec![section("intro")]);
        base.wraps = Some(vec![Wrap::Section {
            section: "intro".into(),
            wrap: Arc::new(|_| {
                Err(AbortReason::error(PlainError {
                    message: "boom".to_owned(),
                }))
            }),
        }]);
        registry.install(Arc::new(base)).unwrap();
        let reports = Mutex::new(Vec::new());
        let agent = resolve_agent(
            None,
            registry.snapshot().as_ref(),
            &resolve_settings(None),
            &|error, extension| {
                reports
                    .lock()
                    .unwrap()
                    .push((error.to_string(), extension.to_owned()))
            },
        );
        assert!(agent.sections.is_empty());
        assert_eq!(
            reports.into_inner().unwrap(),
            [("boom".to_owned(), "base".to_owned())]
        );
    }
}
