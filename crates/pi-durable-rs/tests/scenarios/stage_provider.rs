//! The provider check: for each request in `requests.jsonl`, the Rust faux provider, given the scenario's responses
//! and the recorded request, streams the recorded events.
//!
//! The check sets up the faux provider as the TypeScript runner did: one `createFauxCore` per
//! incarnation with `api: "faux"`, the scenario's `faux.tokenSize` and `faux.models`, queued with the incarnation's
//! initial responses (`responses` for incarnation 0, `crash.responses` for incarnation 1). It replays the
//! incarnation's recorded requests in order on that core, each with its recorded model, context and options, so the
//! simulated prompt cache sees the same request sequence. The streamed events, as `JSON.stringify` text, must equal
//! the recorded ones: kinds, order, every partial and the final message.
//!
//! The runner's `respond` steps append responses with `appendResponses` when they run, between requests, and the faux
//! core takes a request's response from its queue when the request is made. Each recorded request says how many of
//! its incarnation's `respond` steps had run then (`responded`), so before replaying it the check appends the
//! responses of the steps that ran since the previous request. A request made with the queue empty thus fails as it
//! did in the runner, even when a later `respond` step has responses.
//!
//! A response with `gate` waits for its gate before the faux core builds its message and estimates its usage, so its
//! request reads and writes the simulated prompt cache only then, after the requests made while it waited. The check
//! replays that order: such a request's stream starts in its place, so it takes its response from the queue as in the
//! runner, and waits at its gate. The gate opens before the first later request made with the gate open (its
//! `released` names it), or after the incarnation's last request, and the waiting requests finish then, in the order
//! they were made, before the check compares them.
//!
//! What the runner fixes and the check takes from the recording:
//! - The clock. TypeScript's runner fixes `Date.now()` to its virtual clock, which moves only when a timer fires, so
//!   every timestamp a request's events carry is the clock at the request. The check reads that clock from the first
//!   recorded event's message, gives it to each response as `fauxAssistantMessage` gets it at request time, and puts
//!   it in place of a timestamp the Rust provider read from the system clock (an error message it makes itself), as
//!   recognised by lying between the system clock before and after the replay.
//! - Chunk sizes. With `tokenSize.min` equal to `max` (the default 3) the chunks don't depend on `Math.random()`.
//!   A scenario with random chunk sizes can't be replayed, because Rust's generator is not the runner's mulberry32.
//! - The stream's timing. The runner records each event as the provider pushes it, before
//!   `AssistantMessageEventStream.push` gives the final message its `durationMs`. The faux provider never sets
//!   `durationMs` itself, so the check removes it from the streamed messages.
//! - Options. The faux provider reads `sessionId`, `cacheRetention` and `maxTokens` (as part of `StreamOptions`);
//!   `telemetry`, `identity` and `toolChoice` (a compaction's summary request sets `"none"`) don't change what it
//!   streams. Any other recorded option fails the check until it is
//!   mapped here, so a new option can't pass unread.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use futures::StreamExt;
use parking_lot::Mutex;
use pi_durable_rs_ai::types::{
    AssistantContent, CacheRetention, Context, Message, SimpleStreamOptions, StopReason,
};
use pi_durable_rs_ai::utils::transcript::normalize_context;
use pi_durable_rs_ai::{
    FauxAssistantContent, FauxAssistantMessageOptions, FauxCore, FauxResponseStep,
    RegisterFauxProviderOptions, create_faux_core, faux_assistant_message,
};
use serde_json::Value;

use crate::spec::{Response, ResponseContent, Step, StepAction};
use crate::{Outcome, Scenario};

/// Recorded options the faux provider doesn't read.
const IGNORED_OPTIONS: [&str; 3] = ["telemetry", "identity", "toolChoice"];

pub fn check(scenario: &Scenario) -> Outcome {
    match run(scenario) {
        Ok(None) => Outcome::Ok,
        Ok(Some(difference)) => Outcome::Differs(difference),
        Err(Problem::Unsupported(what)) => Outcome::Unsupported(what),
        Err(Problem::Failed(what)) => Outcome::Failed(what),
    }
}

pub(crate) enum Problem {
    /// The scenario uses something the check can't replay.
    Unsupported(String),
    /// The scenario or its recording is malformed.
    Failed(String),
}

fn failed(what: impl Into<String>) -> Problem {
    Problem::Failed(what.into())
}

/// The clock at the request that the response factories read, as the runner's `Date.now()`.
type Clock = Arc<Mutex<f64>>;

/// What a response factory reads as `Date.now()` when its request is made.
pub(crate) type Now = Arc<dyn Fn() -> f64 + Send + Sync>;

/// Replays every recorded request and returns the first difference.
fn run(scenario: &Scenario) -> Result<Option<String>, Problem> {
    let spec = &scenario.spec;
    let token_size = spec.faux.token_size();
    if token_size.min.is_none() || token_size.min != token_size.max {
        return Err(Problem::Unsupported(format!(
            "faux.tokenSize {:?} to {:?}: random chunk sizes need the runner's mulberry32",
            token_size.min, token_size.max
        )));
    }
    let models = spec.faux.model_definitions();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| failed(format!("tokio runtime: {error}")))?;

    let mut incarnations = Vec::from([(spec.responses.as_slice(), spec.steps.as_slice())]);
    if let Some(crash) = &spec.crash {
        incarnations.push((crash.responses.as_slice(), crash.steps.as_slice()));
    }
    for (incarnation, (responses, steps)) in incarnations.into_iter().enumerate() {
        let requests: Vec<&Value> = scenario
            .requests
            .iter()
            .filter(|request| request["incarnation"].as_u64() == Some(incarnation as u64))
            .collect();
        if requests.is_empty() {
            continue;
        }
        let clock: Clock = Arc::new(Mutex::new(0.0));
        let now: Now = {
            let clock = Arc::clone(&clock);
            Arc::new(move || *clock.lock())
        };
        let core = create_faux_core(RegisterFauxProviderOptions {
            api: Some("faux".into()),
            models: models.clone(),
            token_size: Some(token_size.clone()),
            ..RegisterFauxProviderOptions::default()
        });
        let gates = Arc::new(ReplayGates::default());
        core.set_responses(gated_responses(responses, &now, &gates));
        let mut respond_steps = respond_steps(steps).into_iter();
        let mut responded = 0;
        // The requests whose responses wait at a gate, in the order they were made.
        let mut waiting: Vec<(&Value, Started)> = Vec::new();
        for request in requests {
            for gate in released(request) {
                if let Some(difference) = runtime.block_on(open(&gates, &gate, &mut waiting))? {
                    return Ok(Some(difference));
                }
            }
            let request_responded = request["responded"]
                .as_u64()
                .ok_or_else(|| failed(format!("request {} has no responded", request["index"])))?;
            while responded < request_responded {
                let step = respond_steps.next().ok_or_else(|| {
                    failed(format!(
                        "request {} follows {request_responded} respond steps, the scenario has {responded}",
                        request["index"]
                    ))
                })?;
                core.append_responses(gated_responses(step, &now, &gates));
                responded += 1;
            }
            let started = runtime.block_on(start(&core, &clock, request, &gates))?;
            match started {
                Start::Waiting(started) => waiting.push((request, started)),
                Start::Done(started) => {
                    if let Some(difference) = runtime.block_on(finish(request, started))? {
                        return Ok(Some(difference));
                    }
                }
            }
        }
        // Gates the incarnation never saw open before a request: they opened after its last one.
        while let Some(gate) = waiting
            .first()
            .and_then(|(_, started)| started.gate.clone())
        {
            if let Some(difference) = runtime.block_on(open(&gates, &gate, &mut waiting))? {
                return Ok(Some(difference));
            }
        }
    }
    Ok(None)
}

/// `released` of a recorded request: the gates opened when it was made.
fn released(request: &Value) -> Vec<String> {
    request["released"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|gate| gate.as_str().map(str::to_owned))
        .collect()
}

/// The replay's gates: closed until the replay reaches the point where the runner opened them (module docs).
#[derive(Default)]
struct ReplayGates {
    gates: Mutex<HashMap<String, Arc<tokio::sync::watch::Sender<bool>>>>,
    opened: Mutex<HashSet<String>>,
    /// The gate the latest response to reach one waits at, counted so that each wait is seen once.
    waits: tokio::sync::watch::Sender<(u64, Option<String>)>,
}

impl ReplayGates {
    fn gate(&self, name: &str) -> Arc<tokio::sync::watch::Sender<bool>> {
        self.gates
            .lock()
            .entry(name.to_owned())
            .or_insert_with(|| Arc::new(tokio::sync::watch::Sender::new(false)))
            .clone()
    }

    /// Waits until the gate opens, and tells the replay that a response waits at it unless it is open.
    async fn wait(&self, name: &str) {
        if self.opened.lock().contains(name) {
            return;
        }
        let mut receiver = self.gate(name).subscribe();
        self.waits
            .send_modify(|(count, gate)| (*count, *gate) = (*count + 1, Some(name.to_owned())));
        let _ = receiver.wait_for(|open| *open).await;
    }

    fn open(&self, name: &str) {
        self.opened.lock().insert(name.to_owned());
        self.gate(name).send_replace(true);
    }
}

/// The scenario's responses as faux response steps, a response with `gate` waiting at the replay's gate before the
/// faux core builds its message.
fn gated_responses(
    responses: &[Response],
    now: &Now,
    gates: &Arc<ReplayGates>,
) -> Vec<FauxResponseStep> {
    responses
        .iter()
        .map(
            |response| match (response.gate(), faux_response(response, now)) {
                (Some(gate), FauxResponseStep::Factory(factory)) => {
                    let (gate, gates) = (gate.to_owned(), Arc::clone(gates));
                    FauxResponseStep::async_factory(move |context, options, state, model| {
                        let (context, options, state, model) = (
                            context.clone(),
                            options.cloned(),
                            state.clone(),
                            model.clone(),
                        );
                        let (factory, gate, gates) = (factory.clone(), gate.clone(), gates.clone());
                        async move {
                            gates.wait(&gate).await;
                            factory(&context, options.as_ref(), &state, &model).await
                        }
                    })
                }
                (_, step) => step,
            },
        )
        .collect()
}

/// Opens `gate` and finishes the requests that wait at it, in the order they were made.
async fn open(
    gates: &ReplayGates,
    gate: &str,
    waiting: &mut Vec<(&Value, Started)>,
) -> Result<Option<String>, Problem> {
    let (ready, rest): (Vec<_>, Vec<_>) = std::mem::take(waiting)
        .into_iter()
        .partition(|(_, started)| started.gate.as_deref() == Some(gate));
    *waiting = rest;
    if let Some((_, started)) = ready.first() {
        // The runner's clock when the gate opened, which the waiting responses read as they are built.
        *started.clock.lock() = started.request_clock;
    }
    gates.open(gate);
    for (request, started) in ready {
        if let Some(difference) = finish(request, started).await? {
            return Ok(Some(difference));
        }
    }
    Ok(None)
}

/// The response lists of an incarnation's `respond` steps, in the order the runner runs them.
pub(crate) fn respond_steps(steps: &[Step]) -> Vec<&[Response]> {
    steps
        .iter()
        .filter_map(|step| match &step.action {
            StepAction::Respond(responses) => Some(responses.as_slice()),
            _ => None,
        })
        .collect()
}

/// A step that builds its message when its request is made, so its timestamp is the clock then.
pub(crate) fn faux_response(response: &Response, now: &Now) -> FauxResponseStep {
    let (content, options) = match response {
        Response::Text(text) => (
            ResponseContent::Text(text.clone()),
            FauxAssistantMessageOptions::default(),
        ),
        Response::Message(message) => {
            let has_tool_call = matches!(&message.content, ResponseContent::Blocks(blocks)
                if blocks.iter().any(|block| matches!(block, AssistantContent::ToolCall(_))));
            let stop_reason = match message.stop_reason {
                Some(reason) => reason,
                None if has_tool_call => StopReason::ToolUse,
                None => StopReason::Stop,
            };
            let options = FauxAssistantMessageOptions {
                stop_reason: Some(stop_reason),
                error_message: message.error_message.clone(),
                response_id: message.response_id.clone(),
                ..FauxAssistantMessageOptions::default()
            };
            (message.content.clone(), options)
        }
    };
    let now = Arc::clone(now);
    FauxResponseStep::factory(move |_, _, _, _| {
        let content = match &content {
            ResponseContent::Text(text) => FauxAssistantContent::Text(text.clone()),
            ResponseContent::Blocks(blocks) => FauxAssistantContent::Blocks(blocks.clone()),
        };
        Ok(faux_assistant_message(
            content,
            FauxAssistantMessageOptions {
                timestamp: Some(now()),
                ..options.clone()
            },
        ))
    })
}

/// The events of a started request.
enum Events {
    Collected(Vec<Value>),
    /// A task still collects them.
    Streaming(tokio::task::JoinHandle<Vec<Value>>),
}

/// A request whose stream started: its events and what comparing them needs.
struct Started {
    events: Events,
    clock: Clock,
    request_clock: f64,
    /// The system clock when the stream started.
    before: f64,
    /// The gate its response waits at, if it does.
    gate: Option<String>,
}

enum Start {
    /// Its response is built, or failed; its events end without the replay going on.
    Done(Started),
    /// Its response waits at a gate.
    Waiting(Started),
}

/// Starts streaming one recorded request on `core`: it ends, or its response waits at a gate.
async fn start(
    core: &FauxCore,
    clock: &Clock,
    request: &Value,
    gates: &ReplayGates,
) -> Result<Start, Problem> {
    let recorded = request["events"]
        .as_array()
        .ok_or_else(|| failed("a request without events"))?;
    let request_clock = recorded
        .first()
        .and_then(event_message)
        .and_then(|message| message["timestamp"].as_f64())
        .ok_or_else(|| failed("a request whose first event has no message timestamp"))?;
    *clock.lock() = request_clock;

    let model_id = request["model"].as_str().unwrap_or("");
    let model = core
        .get_model_by_id(model_id)
        .ok_or_else(|| failed(format!("no faux model {model_id}")))?
        .clone();
    let messages: Vec<Message> = serde_json::from_value(request["context"]["messages"].clone())
        .map_err(|error| failed(format!("context messages: {error}")))?;
    if let Some(key) = request["context"]
        .as_object()
        .and_then(|context| context.keys().find(|key| *key != "messages"))
    {
        return Err(failed(format!("context key {key} is not replayed")));
    }
    let context = normalize_context(&Context {
        messages,
        ..Context::default()
    });
    let options = stream_options(&request["options"])?;

    let mut waits = gates.waits.subscribe();
    waits.mark_unchanged();
    let before = date_now();
    let stream = (core.stream_simple)(&model, &context, Some(options));
    let mut events = tokio::spawn(
        stream
            .iter()
            .map(|event| serde_json::to_value(&event).expect("an event serializes"))
            .collect::<Vec<Value>>(),
    );
    let started = |events, gate| Started {
        events,
        clock: Arc::clone(clock),
        request_clock,
        before,
        gate,
    };
    tokio::select! {
        biased;
        collected = &mut events => {
            let collected =
                collected.map_err(|error| failed(format!("the replay's stream task: {error}")))?;
            Ok(Start::Done(started(Events::Collected(collected), None)))
        }
        _ = waits.changed() => {
            let gate = waits.borrow().1.clone();
            Ok(Start::Waiting(started(Events::Streaming(events), gate)))
        }
    }
}

/// Compares the events of a started request with the recorded ones.
async fn finish(request: &Value, started: Started) -> Result<Option<String>, Problem> {
    let recorded = request["events"]
        .as_array()
        .ok_or_else(|| failed("a request without events"))?;
    let mut events = match started.events {
        Events::Collected(events) => events,
        Events::Streaming(task) => task
            .await
            .map_err(|error| failed(format!("the replay's stream task: {error}")))?,
    };
    let (before, request_clock) = (started.before, started.request_clock);
    let after = date_now();
    for event in &mut events {
        let Some(message) = event_message_mut(event) else {
            continue;
        };
        if let Some(timestamp) = message.get_mut("timestamp")
            && timestamp
                .as_f64()
                .is_some_and(|t| t >= before && t <= after)
        {
            *timestamp = Value::from(request_clock);
        }
        // The stream's timing, which the recording precedes (module docs).
        message.remove("durationMs");
    }
    Ok(first_difference(recorded, &events)
        .map(|difference| format!("request {}: {difference}", request["index"])))
}

/// The recorded options as the `SimpleStreamOptions` the faux provider reads (module docs).
fn stream_options(options: &Value) -> Result<SimpleStreamOptions, Problem> {
    let mut simple = SimpleStreamOptions::default();
    for (key, value) in options.as_object().into_iter().flatten() {
        match key.as_str() {
            "sessionId" => simple.base.session_id = value.as_str().map(str::to_owned),
            "cacheRetention" => {
                simple.base.cache_retention = Some(
                    serde_json::from_value::<CacheRetention>(value.clone())
                        .map_err(|error| failed(format!("option cacheRetention: {error}")))?,
                )
            }
            "maxTokens" => simple.base.max_tokens = value.as_f64(),
            key if IGNORED_OPTIONS.contains(&key) => {}
            key => {
                return Err(Problem::Unsupported(format!(
                    "option {key} is not replayed"
                )));
            }
        }
    }
    Ok(simple)
}

/// The message an event carries: `partial`, `message` or `error`.
fn event_message(event: &Value) -> Option<&Value> {
    ["partial", "message", "error"]
        .iter()
        .find_map(|key| event.get(*key))
}

pub(crate) fn event_message_mut(event: &mut Value) -> Option<&mut serde_json::Map<String, Value>> {
    let object = event.as_object_mut()?;
    let key = ["partial", "message", "error"]
        .into_iter()
        .find(|key| object.contains_key(*key))?;
    object.get_mut(key)?.as_object_mut()
}

/// `Date.now()` from the system clock.
fn date_now() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0.0, |since| since.as_millis() as f64)
}

/// The first event that differs, as its index and type and the first JSON path where the texts differ.
fn first_difference(recorded: &[Value], streamed: &[Value]) -> Option<String> {
    for (index, (expected, actual)) in recorded.iter().zip(streamed).enumerate() {
        if pi_durable_rs_js::stringify(expected) != pi_durable_rs_js::stringify(actual) {
            let kind = expected["type"].as_str().unwrap_or("?");
            let (path, expected, actual) = differing_path(expected, actual, String::new());
            return Some(format!(
                "event {index} ({kind}) differs at {path}: TypeScript {expected}, Rust {actual}"
            ));
        }
    }
    if recorded.len() != streamed.len() {
        let kinds = |events: &[Value]| {
            events
                .iter()
                .map(|event| event["type"].as_str().unwrap_or("?").to_owned())
                .collect::<Vec<_>>()
                .join(",")
        };
        return Some(format!(
            "{} events, TypeScript streamed {} [{}], Rust [{}]",
            streamed.len(),
            recorded.len(),
            kinds(recorded),
            kinds(streamed)
        ));
    }
    None
}

/// The first path where the `JSON.stringify` texts of two values differ, with both texts there, cut short.
pub(crate) fn differing_path(
    expected: &Value,
    actual: &Value,
    path: String,
) -> (String, String, String) {
    let short = |value: &Value| {
        let text = pi_durable_rs_js::stringify(value);
        if text.chars().count() > 200 {
            format!("{}...", text.chars().take(200).collect::<String>())
        } else {
            text
        }
    };
    match (expected, actual) {
        (Value::Object(a), Value::Object(b)) => {
            let keys_a: Vec<&String> = a.keys().collect();
            let keys_b: Vec<&String> = b.keys().collect();
            for (key_a, key_b) in keys_a.iter().zip(&keys_b) {
                if key_a != key_b {
                    return (
                        format!("{path} keys"),
                        format!("{keys_a:?}"),
                        format!("{keys_b:?}"),
                    );
                }
                if pi_durable_rs_js::stringify(&a[*key_a])
                    != pi_durable_rs_js::stringify(&b[*key_b])
                {
                    return differing_path(&a[*key_a], &b[*key_b], format!("{path}.{key_a}"));
                }
            }
            (
                format!("{path} keys"),
                format!("{keys_a:?}"),
                format!("{keys_b:?}"),
            )
        }
        (Value::Array(a), Value::Array(b)) if a.len() == b.len() => {
            for (index, (x, y)) in a.iter().zip(b).enumerate() {
                if pi_durable_rs_js::stringify(x) != pi_durable_rs_js::stringify(y) {
                    return differing_path(x, y, format!("{path}[{index}]"));
                }
            }
            (path, short(expected), short(actual))
        }
        _ => (path, short(expected), short(actual)),
    }
}
