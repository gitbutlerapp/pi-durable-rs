//! Latency of the generation loop between tool rounds, on file-backed SQLite (WAL, synchronous=NORMAL, as the agent
//! app opens it), with Harness settings of the agent app's shape.
//!
//! The app's live hour on the Rust server (chat 857220, 2026-12-07) measured, per tool round, 13 ms at p50 from a tool
//! task's end to its generation's end and 3 ms from that end to the next generation's start, against 1 ms and 0 ms in
//! Node. Neither gap waits for a wake: the generation wakes when its last child's terminal commit is published and
//! ends in the commit that creates the next generation, as upstream's does. The time went to the host settings. The
//! Harness reads them at each use, 94 times per tool round here and 89 in upstream at the pin (the same scenario on
//! a build of the pin), mostly the Session's `documentRetentionMs` and the scheduler's `contextRetentionMs`. The Node
//! app passes a plain object whose `compaction.modelOverrides` is a `Proxy` that looks up one model's window when
//! read, so each read costs nothing. The Rust app's settings function built the overrides from its whole catalog at
//! each read, and the Harness copied that map at each read of plain settings. With an override per built-in catalog
//! model (1,678 models), this scenario measured 16.2 ms (tool end to generation end) and 4.1 ms (generation end to
//! next start) at p50 with settings rebuilt at each read, the app's numbers, and 1.5 ms and 0.43 ms with plain
//! settings. `ModelOverrides` is now a map or a lookup, and clones without copying either.
//!
//! The run: one conversation through `ROUNDS` tool rounds with the faux provider and a tool that returns 4 KiB at
//! once, then the stored task records are read. The Harness clock has microsecond resolution, so `startedAt` and
//! `endedAt` show the gaps below a millisecond. Each test runs one conversation on its own Harness.

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use chord::context::{BACKGROUND_CONTEXT, Context};
use futures::FutureExt;
use parking_lot::Mutex;
use pi_ai::models::create_models;
use pi_ai::providers::all::{get_builtin_model, get_builtin_models, get_builtin_providers};
use pi_ai::providers::faux::{
    FauxAssistantMessageOptions, FauxModelDefinition, FauxResponseStep, FauxToolCallOptions,
    RegisterFauxProviderOptions, faux_assistant_message, faux_provider, faux_text, faux_tool_call,
};
use pi_ai::types::{Model, StopReason, TextContent, TextOrImageContent};
use pi_durable::harness::define::{define_extension, define_tool};
use pi_durable::harness::registry::create_registry;
use pi_durable::harness::types::{
    AgentChange, CompactionSettings, Extension, Harness, HarnessCompactionSettings, HarnessModels,
    HarnessOptions, HarnessSettings, HarnessSettingsSource, ModelOverrides, ModelRef,
    PartialCompactionPolicy, PartialRetryPolicy, RootOptions, SubmissionDraft, ToolExecutionResult,
    ToolRegistration, ToolReturn,
};
use pi_durable::storage::sqlite::node::open_node_sqlite_storage;
use pi_durable::types::{Storage, TaskQuery, TaskRecord};
use pi_schema::builders::{Property, obj};
use serde_json::json;

/// Tool rounds per run.
const ROUNDS: usize = 200;

/// One line of tool output; the tool returns 64 of them, 4 KiB.
const OUTPUT_LINE: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcde\n";

/// The agent app's context limits (agent-server/src/compaction.rs, `CONTEXT_LIMITS`): a model whose window outgrows
/// the first waits for a compaction from it, and compacts in the background from the second.
const WAITS_FOR_A_COMPACTION_FROM: f64 = 160_000.0;
const COMPACTS_IN_THE_BACKGROUND_FROM: f64 = 120_000.0;

/// The most a gap may take at p50 and p90, in ms. Node's are below 1 ms and 2 ms at p90 in this scenario and in the
/// app. A debug build spends more CPU in every phase, so its bounds are wider; they still fail settings that copy a
/// catalog-sized map at each read, which took 16 ms at p50 in release.
const P50_MS: f64 = if cfg!(debug_assertions) { 6.0 } else { 3.0 };
const P90_MS: f64 = if cfg!(debug_assertions) { 15.0 } else { 8.0 };

/// How much slower than with default settings a gap may be at p50 with the app's settings: a factor and a constant.
const OVER_BASELINE: f64 = 1.25;
const OVER_BASELINE_MS: f64 = 0.3;

/// Wall-clock milliseconds with microsecond resolution.
fn now_ms() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0.0, |elapsed| elapsed.as_secs_f64() * 1000.0)
}

fn context() -> Context {
    BACKGROUND_CONTEXT.clone()
}

fn noop() -> ToolRegistration {
    define_tool(ToolRegistration {
        name: "noop".to_owned(),
        description: "noop".to_owned(),
        parameters: obj(Vec::<(String, Property)>::new()).into_value(),
        constrained_sampling: None,
        replay: None,
        execution_mode: None,
        prepare_arguments: None,
        structured_output_schema: None,
        callers: None,
        deferred: false,
        output_limits: None,
        execute: Arc::new(|_, _, _| {
            async {
                Ok(ToolReturn::Result(ToolExecutionResult {
                    output: Some(
                        vec![TextOrImageContent::Text(TextContent::new(
                            OUTPUT_LINE.repeat(64),
                        ))]
                        .into(),
                    ),
                    ..ToolExecutionResult::default()
                }))
            }
            .boxed()
        }),
        cancel: None,
    })
}

fn call(round: usize) -> FauxResponseStep {
    faux_assistant_message(
        faux_tool_call(
            "noop",
            Default::default(),
            FauxToolCallOptions {
                id: Some(format!("c{round}")),
            },
        ),
        FauxAssistantMessageOptions {
            stop_reason: Some(StopReason::ToolUse),
            ..Default::default()
        },
    )
    .into()
}

/// A response step that records when the provider was asked, then answers with `step`.
fn timed(step: FauxResponseStep, requests: Arc<Mutex<Vec<f64>>>) -> FauxResponseStep {
    let FauxResponseStep::Message(message) = step else {
        unreachable!("a message step")
    };
    FauxResponseStep::Factory(Arc::new(move |_, _, _, _| {
        requests.lock().push(now_ms());
        let message = message.clone();
        async move { Ok(message) }.boxed()
    }))
}

/// The agent app's override for a model with this window (agent-server/src/compaction.rs, `override_within`).
fn override_within(window: f64) -> Option<PartialCompactionPolicy> {
    (window - 16_384.0 > WAITS_FOR_A_COMPACTION_FROM).then(|| PartialCompactionPolicy {
        reserve_tokens: Some(window - WAITS_FOR_A_COMPACTION_FROM),
        background_tokens: Some(WAITS_FOR_A_COMPACTION_FROM - COMPACTS_IN_THE_BACKGROUND_FROM),
        keep_recent_tokens: Some(20_000.0),
        ..PartialCompactionPolicy::default()
    })
}

/// Settings of the agent app's shape (agent-server/src/settings.rs) with the given compaction overrides.
fn app_settings(model_overrides: ModelOverrides) -> HarnessSettings {
    HarnessSettings {
        extensions: Some(Vec::new()),
        retry: Some(PartialRetryPolicy {
            enabled: Some(true),
            max_retries: Some(8.0),
            base_delay_ms: Some(2_000.0),
            max_agent_delay_ms: Some(60_000.0),
        }),
        compaction: Some(HarnessCompactionSettings {
            settings: CompactionSettings {
                model_overrides: Some(model_overrides),
                ..CompactionSettings::default()
            },
            instructions: Some("Keep what the work needs next.".to_owned()),
            summary_note: None,
        }),
        context_retention_bytes: Some(128.0 * 1024.0 * 1024.0),
        ..HarnessSettings::default()
    }
}

/// Every built-in catalog model, as the app's catalog lists them.
fn catalog() -> Vec<Model> {
    get_builtin_providers()
        .iter()
        .flat_map(|provider| get_builtin_models(provider))
        .collect()
}

/// p50, p90 and p99 of a gap, in milliseconds.
#[derive(Debug, Clone, Copy)]
struct Spread {
    p50: f64,
    p90: f64,
    p99: f64,
}

fn spread(mut values: Vec<f64>) -> Spread {
    assert!(!values.is_empty(), "no samples");
    values.sort_by(f64::total_cmp);
    let at = |q: f64| values[((q * values.len() as f64) as usize).min(values.len() - 1)];
    Spread {
        p50: at(0.5),
        p90: at(0.9),
        p99: at(0.99),
    }
}

/// The gaps of one run, per tool round.
struct Gaps {
    /// The tool task's end to its generation's end.
    tool_to_generation: Spread,
    /// The generation's end to the next generation's start.
    generation_to_next: Spread,
    /// The tool task's end to the next model request, for the report.
    tool_to_request: Spread,
}

async fn run(settings: HarnessSettingsSource) -> Gaps {
    let directory = tempfile::tempdir().expect("a temporary directory");
    let storage: Arc<dyn Storage> = Arc::new(
        open_node_sqlite_storage(directory.path().join("durable.sqlite"), Default::default())
            .await
            .expect("the storage opens"),
    );
    // A window large enough that 200 rounds of 4 KiB results never compact.
    let faux = faux_provider(RegisterFauxProviderOptions {
        models: Some(vec![FauxModelDefinition {
            context_window: Some(100_000_000.0),
            ..FauxModelDefinition::new("faux-1")
        }]),
        ..RegisterFauxProviderOptions::default()
    });
    let models = create_models(None);
    models.set_provider(faux.provider.clone());
    let registry = create_registry::<ToolRegistration>();
    let mut extension = Extension::new("latency");
    extension.tools = Some(vec![noop()]);
    registry
        .install(Arc::new(define_extension(extension)))
        .expect("the extension installs");
    let requests: Arc<Mutex<Vec<f64>>> = Arc::default();
    let mut responses: Vec<FauxResponseStep> = (0..ROUNDS)
        .map(|round| timed(call(round), requests.clone()))
        .collect();
    responses.push(timed(
        faux_assistant_message(faux_text("done"), FauxAssistantMessageOptions::default()).into(),
        requests.clone(),
    ));
    faux.set_responses(responses);

    let harness = <dyn Harness>::open(
        storage.clone(),
        HarnessOptions {
            telemetry: None,
            models: HarnessModels::Models(models),
            identity: None,
            registry,
            settings: Some(settings),
            env: None,
            conversation_created: None,
            now: Some(Arc::new(|| Ok(now_ms()))),
            set_timer: None,
            on_wake: None,
            on_report: None,
            read_only: None,
        },
        &context(),
    )
    .await
    .expect("the Harness opens");
    let root = harness
        .root(
            &context(),
            Some(RootOptions {
                agent: Some(AgentChange {
                    model: Some(Some(ModelRef::new("faux", "faux-1"))),
                    ..AgentChange::default()
                }),
                init: None,
            }),
        )
        .await
        .expect("the root opens");
    let draft: SubmissionDraft =
        serde_json::from_value(json!({ "type": "input", "content": "go" })).expect("a draft");
    root.submit(draft, &context())
        .await
        .expect("the input is admitted");
    harness
        .wait_for_idle(&context())
        .await
        .expect("the conversation goes idle");

    let mut tasks: Vec<TaskRecord> = Vec::new();
    let mut cursor = None;
    loop {
        let page = storage
            .scan_tasks(&TaskQuery::default(), 1000, cursor.as_ref(), &context())
            .await
            .expect("the tasks scan");
        tasks.extend(page.items);
        cursor = page.next;
        if cursor.is_none() {
            break;
        }
    }
    harness.close(&context()).await.expect("the Harness closes");
    storage.close(&context()).await.expect("the storage closes");

    let generations: Vec<&TaskRecord> = tasks
        .iter()
        .filter(|task| task.kind == "pi.generation")
        .collect();
    let tools: Vec<&TaskRecord> = tasks.iter().filter(|task| task.kind == "pi.tool").collect();
    assert_eq!(generations.len(), ROUNDS + 1, "one generation per request");
    assert_eq!(tools.len(), ROUNDS, "one tool task per round");
    let requests = requests.lock().clone();
    assert_eq!(requests.len(), ROUNDS + 1, "one request per generation");

    let mut tool_to_generation = Vec::new();
    let mut generation_to_next = Vec::new();
    let mut tool_to_request = Vec::new();
    for tool in &tools {
        let owner = tool.owner.expect("a tool task has its generation as owner");
        let index = generations
            .iter()
            .position(|generation| generation.id == owner)
            .expect("the owner is a generation");
        let tool_end = tool.ended_at.expect("the tool ended");
        let generation_end = generations[index].ended_at.expect("the generation ended");
        let next_start = generations[index + 1]
            .started_at
            .expect("the next generation started");
        tool_to_generation.push(generation_end - tool_end);
        generation_to_next.push(next_start - generation_end);
        tool_to_request.push(requests[index + 1] - tool_end);
    }
    Gaps {
        tool_to_generation: spread(tool_to_generation),
        generation_to_next: spread(generation_to_next),
        tool_to_request: spread(tool_to_request),
    }
}

/// Print the gaps and check the two the app measured: against [`P50_MS`] and [`P90_MS`], and at p50 against the
/// same run with default settings, at most [`OVER_BASELINE`] times its gap plus [`OVER_BASELINE_MS`]. The second
/// check holds on a loaded machine, where both runs slow down alike, and fails settings that cost a copy of the
/// catalog at each read: 1.5 ms against 0.5 ms at p50 in release, 4.1 ms against 1.5 ms in debug, before.
fn check(gaps: &Gaps, baseline: &Gaps) {
    eprintln!(
        "tool end to generation end: {:?} (default settings: {:?})\ngeneration end to next start: {:?} (default \
         settings: {:?})\ntool end to next request: {:?} (default settings: {:?})",
        gaps.tool_to_generation,
        baseline.tool_to_generation,
        gaps.generation_to_next,
        baseline.generation_to_next,
        gaps.tool_to_request,
        baseline.tool_to_request
    );
    for (name, gap, base) in [
        (
            "tool end to generation end",
            gaps.tool_to_generation,
            baseline.tool_to_generation,
        ),
        (
            "generation end to next start",
            gaps.generation_to_next,
            baseline.generation_to_next,
        ),
    ] {
        assert!(
            gap.p50 <= P50_MS && gap.p90 <= P90_MS,
            "{name}: p50 {:.2} ms, p90 {:.2} ms, p99 {:.2} ms; want p50 at most {P50_MS} ms and p90 at most \
             {P90_MS} ms",
            gap.p50,
            gap.p90,
            gap.p99
        );
        let bound = base.p50 * OVER_BASELINE + OVER_BASELINE_MS;
        assert!(
            gap.p50 <= bound,
            "{name}: p50 {:.2} ms against {:.2} ms with default settings; want at most {bound:.2} ms",
            gap.p50,
            base.p50
        );
    }
}

/// The run with default settings that [`check`] compares with.
async fn baseline() -> Gaps {
    run(HarnessSettingsSource::Settings(HarnessSettings::default())).await
}

/// Plain settings with an override per built-in catalog model: the Harness reads them at each use without copying
/// the map.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tool_round_with_plain_settings_and_an_override_per_catalog_model() {
    let overrides: ModelOverrides = catalog()
        .iter()
        .filter_map(|model| {
            Some((
                format!("{}/{}", model.provider, model.id),
                override_within(model.context_window)?,
            ))
        })
        .collect();
    let gaps = run(HarnessSettingsSource::Settings(app_settings(overrides))).await;
    check(&gaps, &baseline().await);
}

/// Settings that follow the model catalog, as the agent app's do: a function the Harness calls at each use, whose
/// overrides look up one model when read, as the Node app's `Proxy` does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tool_round_with_settings_that_follow_the_model_catalog() {
    let overrides = ModelOverrides::lookup(|key| {
        let (provider, id) = key.split_once('/')?;
        override_within(get_builtin_model(provider, id)?.context_window)
    });
    let settings =
        HarnessSettingsSource::Current(Arc::new(move || Some(app_settings(overrides.clone()))));
    let gaps = run(settings).await;
    check(&gaps, &baseline().await);
}

/// A lookup override applies to the model it names and to no other, and lists no entries.
#[test]
fn a_lookup_override_answers_by_key() {
    let overrides = ModelOverrides::lookup(|key| {
        (key == "p/m").then(|| PartialCompactionPolicy {
            reserve_tokens: Some(1.0),
            ..PartialCompactionPolicy::default()
        })
    });
    assert_eq!(
        overrides
            .get("p/m")
            .and_then(|policy| policy.reserve_tokens),
        Some(1.0)
    );
    assert_eq!(overrides.get("p/other"), None);
    assert_eq!(overrides.entries().count(), 0);
    assert_eq!(serde_json::to_value(&overrides).unwrap(), json!({}));
}
