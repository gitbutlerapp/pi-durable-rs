//! The provider check: for each request in `requests.jsonl`, the Rust faux provider, given the scenario's responses
//! and the recorded request, streams the recorded events.
//!
//! The check sets up the faux provider as `fauxSetup` in oracle/run-scenario.mjs does: one `createFauxCore` per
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
//!   `telemetry` and `identity` don't change what it streams. Any other recorded option fails the check until it is
//!   mapped here, so a new option can't pass unread.

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use futures::StreamExt;
use parking_lot::Mutex;
use pi_ai::types::{
    AssistantContent, CacheRetention, Context, Message, SimpleStreamOptions, StopReason,
};
use pi_ai::utils::transcript::normalize_context;
use pi_ai::{
    FauxAssistantContent, FauxAssistantMessageOptions, FauxCore, FauxModelDefinition,
    FauxResponseStep, FauxTokenSize, RegisterFauxProviderOptions, create_faux_core,
    faux_assistant_message,
};
use serde_json::Value;

use crate::{Outcome, Scenario};

/// Recorded options the faux provider doesn't read.
const IGNORED_OPTIONS: [&str; 2] = ["telemetry", "identity"];

pub fn check(scenario: &Scenario) -> Outcome {
    match run(scenario) {
        Ok(None) => Outcome::Ok,
        Ok(Some(difference)) => Outcome::Differs(difference),
        Err(Problem::NotYet(what)) => Outcome::NotYet(what),
        Err(Problem::Failed(what)) => Outcome::Failed(what),
    }
}

pub(crate) enum Problem {
    /// The scenario uses something the check can't replay.
    NotYet(String),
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
    let token_size = token_size(&spec["faux"]["tokenSize"])?;
    let models = model_definitions(&spec["faux"]["models"])?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| failed(format!("tokio runtime: {error}")))?;

    let incarnations = [
        (&spec["responses"], &spec["steps"]),
        (&spec["crash"]["responses"], &spec["crash"]["steps"]),
    ];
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
        core.set_responses(faux_responses(responses, &now)?);
        let mut respond_steps = respond_steps(steps).into_iter();
        let mut responded = 0;
        for request in requests {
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
                core.append_responses(faux_responses(step, &now)?);
                responded += 1;
            }
            let difference = runtime.block_on(replay(&core, &clock, request))?;
            if let Some(difference) = difference {
                return Ok(Some(format!("request {}: {difference}", request["index"])));
            }
        }
    }
    Ok(None)
}

/// `faux.tokenSize`, default `{min: 3, max: 3}`; the check needs `min` equal to `max` (module docs).
pub(crate) fn token_size(value: &Value) -> Result<FauxTokenSize, Problem> {
    if value.is_null() {
        return Ok(FauxTokenSize {
            min: Some(3.0),
            max: Some(3.0),
        });
    }
    let (min, max) = (value["min"].as_f64(), value["max"].as_f64());
    if min.is_none() || min != max {
        return Err(Problem::NotYet(format!(
            "faux.tokenSize {value}: random chunk sizes need the runner's mulberry32"
        )));
    }
    Ok(FauxTokenSize { min, max })
}

/// `faux.models` as `createFauxCore` takes them.
pub(crate) fn model_definitions(
    value: &Value,
) -> Result<Option<Vec<FauxModelDefinition>>, Problem> {
    if value.is_null() {
        return Ok(None);
    }
    let models = value
        .as_array()
        .ok_or_else(|| failed("faux.models is not a list"))?;
    models
        .iter()
        .map(|model| {
            for key in model
                .as_object()
                .into_iter()
                .flat_map(|object| object.keys())
            {
                if ![
                    "id",
                    "name",
                    "reasoning",
                    "input",
                    "inputLimits",
                    "cost",
                    "contextWindow",
                    "maxTokens",
                ]
                .contains(&key.as_str())
                {
                    return Err(failed(format!("faux.models: unknown field {key}")));
                }
            }
            Ok(FauxModelDefinition {
                id: model["id"]
                    .as_str()
                    .ok_or_else(|| failed("faux.models: a model without id"))?
                    .to_owned(),
                name: parse(model, "name")?,
                reasoning: parse(model, "reasoning")?,
                input: parse(model, "input")?,
                input_limits: parse(model, "inputLimits")?,
                cost: parse(model, "cost")?,
                context_window: parse(model, "contextWindow")?,
                max_tokens: parse(model, "maxTokens")?,
            })
        })
        .collect::<Result<Vec<_>, _>>()
        .map(Some)
}

/// A field of a model definition, absent when missing or null.
fn parse<T: serde::de::DeserializeOwned>(model: &Value, key: &str) -> Result<Option<T>, Problem> {
    match &model[key] {
        Value::Null => Ok(None),
        value => serde_json::from_value(value.clone())
            .map(Some)
            .map_err(|error| failed(format!("faux.models {key}: {error}"))),
    }
}

/// The response lists of an incarnation's `respond` steps, in the order the runner runs them.
pub(crate) fn respond_steps(steps: &Value) -> Vec<&Value> {
    steps
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|step| step.get("respond"))
        .collect()
}

/// A list of scenario responses as faux response steps, absent meaning none.
pub(crate) fn faux_responses(
    responses: &Value,
    now: &Now,
) -> Result<Vec<FauxResponseStep>, Problem> {
    responses
        .as_array()
        .into_iter()
        .flatten()
        .map(|response| faux_response(response, now))
        .collect()
}

/// `fauxResponse` in oracle/run-scenario.mjs: a step that builds its message when its request is made, so its
/// timestamp is the clock then.
fn faux_response(response: &Value, now: &Now) -> Result<FauxResponseStep, Problem> {
    let (content, options) = match response {
        Value::String(text) => (
            Content::Text(text.clone()),
            FauxAssistantMessageOptions::default(),
        ),
        Value::Object(object) => {
            let content = match &response["content"] {
                Value::String(text) => Content::Text(text.clone()),
                Value::Array(blocks) => Content::Blocks(
                    blocks
                        .iter()
                        .map(|block| {
                            serde_json::from_value::<AssistantContent>(block.clone())
                                .map_err(|error| failed(format!("response block {block}: {error}")))
                        })
                        .collect::<Result<_, _>>()?,
                ),
                other => return Err(failed(format!("response content {other}"))),
            };
            let has_tool_call = matches!(&content, Content::Blocks(blocks)
                if blocks.iter().any(|block| matches!(block, AssistantContent::ToolCall(_))));
            let stop_reason = match object.get("stopReason") {
                Some(reason) => serde_json::from_value(reason.clone())
                    .map_err(|error| failed(format!("response stopReason: {error}")))?,
                None if has_tool_call => StopReason::ToolUse,
                None => StopReason::Stop,
            };
            let string = |key: &str| object.get(key).and_then(Value::as_str).map(str::to_owned);
            let options = FauxAssistantMessageOptions {
                stop_reason: Some(stop_reason),
                error_message: string("errorMessage"),
                response_id: string("responseId"),
                ..FauxAssistantMessageOptions::default()
            };
            (content, options)
        }
        other => return Err(failed(format!("response {other}"))),
    };
    let now = Arc::clone(now);
    Ok(FauxResponseStep::factory(move |_, _, _, _| {
        let content = match &content {
            Content::Text(text) => FauxAssistantContent::Text(text.clone()),
            Content::Blocks(blocks) => FauxAssistantContent::Blocks(blocks.clone()),
        };
        Ok(faux_assistant_message(
            content,
            FauxAssistantMessageOptions {
                timestamp: Some(now()),
                ..options.clone()
            },
        ))
    }))
}

/// A response's content, kept to build a fresh message per request.
enum Content {
    Text(String),
    Blocks(Vec<AssistantContent>),
}

/// Streams one recorded request on `core` and compares the events.
async fn replay(
    core: &FauxCore,
    clock: &Clock,
    request: &Value,
) -> Result<Option<String>, Problem> {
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

    let before = date_now();
    let stream = (core.stream_simple)(&model, &context, Some(options));
    let events: Vec<Value> = stream
        .iter()
        .map(|event| serde_json::to_value(&event).expect("an event serializes"))
        .collect()
        .await;
    let after = date_now();

    let mut events = events;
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
    Ok(first_difference(recorded, &events))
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
            key => return Err(Problem::NotYet(format!("option {key} is not replayed"))),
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
        if pi_js::stringify(expected) != pi_js::stringify(actual) {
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
        let text = pi_js::stringify(value);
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
                if pi_js::stringify(&a[*key_a]) != pi_js::stringify(&b[*key_b]) {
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
                if pi_js::stringify(x) != pi_js::stringify(y) {
                    return differing_path(x, y, format!("{path}[{index}]"));
                }
            }
            (path, short(expected), short(actual))
        }
        _ => (path, short(expected), short(actual)),
    }
}
