//! Port of packages/telemetry/test/store-conformance.ts at upstream 0b251093e.
//!
//! Upstream's `telemetryStoreConformance(name, factory)` registers a `describe(name)` with one `it` per check. Rust
//! tests cannot be registered at runtime, so the checks are functions here and the
//! [`telemetry_store_conformance!`](crate::telemetry_store_conformance) macro writes the module of tests that call
//! them with a factory.
//!
//! `vi.spyOn(Date, "now")` and `vi.spyOn(performance, "now")` are [`spy_on_clock`], which replaces `pi_js::globals`
//! for the whole process; dropping the spy is `vi.restoreAllMocks()`. Vitest runs a test file's tests one at a time in
//! a fresh module, so `telemetryNow`'s anchor starts from the time origin and no other test reads the spied clock. Rust
//! runs a binary's tests at once in one process, so a test that spies on the clock first calls [`in_own_process`],
//! which runs it alone in a child process of the test binary.

use std::convert::Infallible;
use std::pin::pin;
use std::process::Command;
use std::sync::{Arc, LazyLock};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use futures::channel::oneshot;
use futures::future::BoxFuture;
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_js::globals::{Globals, set_globals};
use pi_telemetry::{
    AttributeValue, MetricQuery, SpanAttributes, SpanLink, SpanOptions, SpanStatus, StoredSpanLink,
    TelemetryCarrier, TelemetryContext, TelemetryContextExt, TelemetryStore, TraceQuery,
};

/// The environment variable that names the test a child process runs.
const OWN_PROCESS_VARIABLE: &str = "PI_TELEMETRY_TEST_IN_OWN_PROCESS";

/// Runs the test at `path` (`module_path!()` and the test's name) alone in a child process of this test binary.
/// Returns true in the child, where the caller goes on with the test. In this process it waits for the child, fails
/// unless the child ran the test and it passed, and returns false.
pub fn in_own_process(path: &str) -> bool {
    let test = path.split_once("::").map_or(path, |(_, test)| test);
    if std::env::var(OWN_PROCESS_VARIABLE).as_deref() == Ok(test) {
        return true;
    }
    let output = Command::new(std::env::current_exe().unwrap())
        .args([test, "--exact", "--test-threads=1", "--nocapture"])
        .env(OWN_PROCESS_VARIABLE, test)
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains("test result: ok. 1 passed"),
        "{test} failed in its own process:\n{stdout}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    false
}

/// The clock spy's replacement globals: a value set by a test, or the real clock.
#[derive(Default)]
struct SpiedGlobals {
    date_now: Mutex<Option<f64>>,
    performance_now: Mutex<Option<f64>>,
}

/// The origin of the real `performance.now()` while the globals are replaced.
static ORIGIN: LazyLock<Instant> = LazyLock::new(Instant::now);

impl Globals for SpiedGlobals {
    fn date_now(&self) -> f64 {
        self.date_now.lock().unwrap_or_else(|| {
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0.0, |elapsed| elapsed.as_millis() as f64)
        })
    }

    fn performance_now(&self) -> f64 {
        self.performance_now
            .lock()
            .unwrap_or_else(|| ORIGIN.elapsed().as_secs_f64() * 1000.0)
    }

    fn math_random(&self) -> f64 {
        rand::random::<f64>()
    }

    fn get_random_values(&self, bytes: &mut [u8]) {
        rand::fill(bytes);
    }
}

/// `vi.spyOn` on `Date.now` and `performance.now`; both read the real clock until the test sets them.
pub struct ClockSpy {
    globals: Arc<SpiedGlobals>,
}

impl ClockSpy {
    /// `vi.spyOn(Date, "now").mockReturnValue(value)`.
    pub fn date_now(&self, value: f64) {
        *self.globals.date_now.lock() = Some(value);
    }

    /// `vi.spyOn(performance, "now").mockReturnValue(value)`.
    pub fn performance_now(&self, value: f64) {
        *self.globals.performance_now.lock() = Some(value);
    }
}

impl Drop for ClockSpy {
    fn drop(&mut self) {
        set_globals(None);
    }
}

/// Spies on the clock. Call it only in a test that runs [`in_own_process`].
pub fn spy_on_clock() -> ClockSpy {
    let globals = Arc::new(SpiedGlobals::default());
    set_globals(Some(globals.clone()));
    ClockSpy { globals }
}

/// Upstream's `StoreFixture`: the context, whose `metrics` and `propagation` upstream's type requires, the store, and
/// `flush`. `[Symbol.asyncDispose]` is [`StoreFixture::async_dispose`].
pub trait StoreFixture: Send + Sync {
    fn context(&self) -> Arc<dyn TelemetryContext>;
    fn store(&self) -> &dyn TelemetryStore;
    fn flush(&self) -> BoxFuture<'_, ()>;
    fn async_dispose(&self) -> BoxFuture<'_, ()>;
}

pub type StoreFixtureFactory = fn() -> BoxFuture<'static, Box<dyn StoreFixture>>;

/// Upstream's `telemetryStoreConformance(name, factory)`: a module `$name` with one test per check.
#[macro_export]
macro_rules! telemetry_store_conformance {
    ($name:ident, $factory:expr) => {
        mod $name {
            use super::*;

            #[tokio::test]
            async fn returns_only_settled_traces_complete_span_snapshots_and_detached_results() {
                if $crate::store_conformance::in_own_process(concat!(module_path!(), "::returns_only_settled_traces_complete_span_snapshots_and_detached_results")) {
                    $crate::store_conformance::returns_only_settled_traces($factory).await;
                }
            }

            #[tokio::test]
            async fn filters_by_first_span_name_and_start_any_error_and_all_attributes_on_one_span() {
                if $crate::store_conformance::in_own_process(concat!(module_path!(), "::filters_by_first_span_name_and_start_any_error_and_all_attributes_on_one_span")) {
                    $crate::store_conformance::filters_traces($factory).await;
                }
            }

            #[tokio::test]
            async fn pages_complete_traces_without_duplicates_when_trace_starts_tie() {
                if $crate::store_conformance::in_own_process(concat!(module_path!(), "::pages_complete_traces_without_duplicates_when_trace_starts_tie")) {
                    $crate::store_conformance::pages_complete_traces($factory).await;
                }
            }

            #[tokio::test]
            async fn inherits_remote_trace_ids_and_preserves_remote_parents_and_cross_trace_links() {
                if $crate::store_conformance::in_own_process(concat!(module_path!(), "::inherits_remote_trace_ids_and_preserves_remote_parents_and_cross_trace_links")) {
                    $crate::store_conformance::inherits_remote_trace_ids($factory).await;
                }
            }

            #[tokio::test]
            async fn accepts_external_string_identities_without_imposing_an_id_format() {
                $crate::store_conformance::accepts_external_string_identities($factory).await;
            }

            #[tokio::test]
            async fn queries_metric_names_inclusive_interval_bounds_typed_attribute_equality_and_detached_values()
             {
                if $crate::store_conformance::in_own_process(concat!(module_path!(), "::queries_metric_names_inclusive_interval_bounds_typed_attribute_equality_and_detached_values")) {
                    $crate::store_conformance::queries_metrics($factory).await;
                }
            }
        }
    };
}

fn attributes<const N: usize>(entries: [(&str, AttributeValue); N]) -> SpanAttributes {
    entries
        .into_iter()
        .map(|(key, value)| (key.to_owned(), value))
        .collect()
}

fn query_attributes<const N: usize>(
    entries: [(&str, AttributeValue); N],
) -> Option<IndexMap<String, AttributeValue>> {
    Some(attributes(entries))
}

fn done<T>(value: T) -> Result<T, Infallible> {
    Ok(value)
}

/// `/^[0-9a-f-]{36}:[1-9][0-9]*$/`.
fn is_memory_span_id(id: &str) -> bool {
    let Some((scope, span)) = id.split_once(':') else {
        return false;
    };
    scope.len() == 36
        && scope
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f' | b'-'))
        && span
            .bytes()
            .next()
            .is_some_and(|byte| matches!(byte, b'1'..=b'9'))
        && span.bytes().all(|byte| byte.is_ascii_digit())
}

pub async fn returns_only_settled_traces(factory: StoreFixtureFactory) {
    let clock = spy_on_clock();
    clock.date_now(20_000.0);
    let f = factory().await;
    let (release, gate) = oneshot::channel::<()>();
    let context = f.context();
    let options = SpanOptions {
        attributes: Some(attributes([("tags", vec!["original"].into())])),
        ..SpanOptions::new("root")
    };
    let mut active = pin!(context.start_span(options, |root| async move {
        root.add_event(
            "event",
            Some(&attributes([("tags", vec!["original"].into())])),
        )
        .unwrap();
        let _ = gate.await;
        root.start_span(SpanOptions::new("child"), |_| async { done(()) })
            .await
    }));
    // A JavaScript promise starts at once: run the root up to its wait.
    let _ = futures::poll!(active.as_mut());
    f.flush().await;
    assert_eq!(
        f.store()
            .find_traces(&TraceQuery::default())
            .await
            .unwrap()
            .traces,
        []
    );
    assert_eq!(f.store().get_trace("missing").await.unwrap(), None);
    let _ = release.send(());
    active.await.unwrap();
    f.flush().await;
    let trace = f
        .store()
        .find_traces(&TraceQuery::default())
        .await
        .unwrap()
        .traces
        .remove(0);
    let mut root = trace
        .spans
        .iter()
        .find(|span| span.name == "root")
        .unwrap()
        .clone();
    let child = trace
        .spans
        .iter()
        .find(|span| span.name == "child")
        .unwrap();
    assert!(is_memory_span_id(&root.id), "{}", root.id);
    assert_eq!(root.trace_id, root.id);
    assert_eq!(root.parent_id, None);
    assert_eq!(child.parent_id.as_ref(), Some(&root.id));
    assert_eq!(child.trace_id, root.trace_id);
    assert_eq!(root.started_ms, 20_000.0);
    assert!(root.ended_ms >= root.started_ms);
    assert!(root.events[0].time_ms >= 0.0);
    root.attributes
        .insert("tags".to_owned(), vec!["changed"].into());
    root.events[0]
        .attributes
        .insert("tags".to_owned(), vec!["changed"].into());
    let fresh = f.store().get_trace(&trace.trace_id).await.unwrap();
    let fresh_root = fresh
        .as_ref()
        .and_then(|fresh| fresh.spans.iter().find(|span| span.id == root.id));
    assert_eq!(
        fresh_root.and_then(|span| span.attributes.get("tags")),
        Some(&vec!["original"].into())
    );
    assert_eq!(
        fresh_root.and_then(|span| span.events[0].attributes.get("tags")),
        Some(&vec!["original"].into())
    );
    f.async_dispose().await;
}

pub async fn filters_traces(factory: StoreFixtureFactory) {
    let now = spy_on_clock();
    now.date_now(10_000.0);
    let f = factory().await;
    let context = f.context();
    let now_ref = &now;
    context
        .start_span(SpanOptions::new("old"), |root| async move {
            now_ref.date_now(30_000.0);
            let options = SpanOptions {
                attributes: Some(attributes([("left", 1.into())])),
                ..SpanOptions::new("recent-child")
            };
            root.start_span(options, |_| async { done(()) })
                .await
                .unwrap();
            let options = SpanOptions {
                attributes: Some(attributes([("right", 2.into())])),
                ..SpanOptions::new("split")
            };
            root.start_span(options, |_| async { done(()) }).await
        })
        .await
        .unwrap();
    now.date_now(20_000.0);
    context
        .start_span(SpanOptions::new("wanted"), |root| async move {
            now_ref.date_now(20_001.0);
            let options = SpanOptions {
                attributes: Some(attributes([
                    ("left", 1.into()),
                    ("right", 2.into()),
                    ("valid", true.into()),
                    ("odd.\"key", "value".into()),
                ])),
                ..SpanOptions::new("failure")
            };
            root.start_span(options, |child| async move {
                child.set_status(&SpanStatus::Error { error: None });
                done(())
            })
            .await
        })
        .await
        .unwrap();
    now.date_now(40_000.0);
    let options = SpanOptions {
        attributes: Some(attributes([("valid", 1.into())])),
        ..SpanOptions::new("new")
    };
    context
        .start_span(options, |_| async { done(()) })
        .await
        .unwrap();
    f.flush().await;
    let store = f.store();
    let names = async |query: TraceQuery| -> Vec<String> {
        store
            .find_traces(&query)
            .await
            .unwrap()
            .traces
            .into_iter()
            .map(|trace| trace.spans[0].name.clone())
            .collect()
    };
    assert_eq!(
        names(TraceQuery {
            name: Some("wanted".to_owned()),
            attributes: query_attributes([("left", 1.into()), ("right", 2.into())]),
            errors: true,
            start_min: Some(20_000.0),
            start_max: Some(20_000.0),
            ..TraceQuery::default()
        })
        .await,
        ["wanted"]
    );
    assert_eq!(
        names(TraceQuery {
            name: Some("failure".to_owned()),
            ..TraceQuery::default()
        })
        .await,
        Vec::<String>::new()
    );
    assert_eq!(
        names(TraceQuery {
            attributes: query_attributes([("left", 1.into()), ("right", 2.into())]),
            ..TraceQuery::default()
        })
        .await,
        ["wanted"]
    );
    assert_eq!(
        names(TraceQuery {
            attributes: query_attributes([("valid", true.into()), ("odd.\"key", "value".into())]),
            ..TraceQuery::default()
        })
        .await,
        ["wanted"]
    );
    assert_eq!(
        names(TraceQuery {
            attributes: query_attributes([("valid", 1.into())]),
            ..TraceQuery::default()
        })
        .await,
        ["new"]
    );
    assert_eq!(
        names(TraceQuery {
            errors: true,
            ..TraceQuery::default()
        })
        .await,
        ["wanted"]
    );
    assert_eq!(
        names(TraceQuery {
            start_min: Some(20_000.0),
            ..TraceQuery::default()
        })
        .await,
        ["new", "wanted"]
    );
    assert_eq!(
        names(TraceQuery {
            start_max: Some(10_000.0),
            ..TraceQuery::default()
        })
        .await,
        ["old"]
    );
    f.async_dispose().await;
}

pub async fn pages_complete_traces(factory: StoreFixtureFactory) {
    let now = spy_on_clock();
    now.date_now(20_000.0);
    let f = factory().await;
    let context = f.context();
    let now_ref = &now;
    for index in 0..25 {
        now.date_now(20_000.0);
        let options = SpanOptions {
            attributes: Some(attributes([("index", index.into())])),
            ..SpanOptions::new("root")
        };
        context
            .start_span(options, |root| async move {
                now_ref.date_now(20_001.0);
                root.start_span(SpanOptions::new("child"), |_| async { done(()) })
                    .await
            })
            .await
            .unwrap();
    }
    f.flush().await;
    let store = f.store();
    let first = store.find_traces(&TraceQuery::default()).await.unwrap();
    assert_eq!(first.traces.len(), 20);
    assert!(first.cursor.is_some());
    let rest = store
        .find_traces(&TraceQuery {
            cursor: first.cursor.clone(),
            ..TraceQuery::default()
        })
        .await
        .unwrap();
    assert_eq!(rest.traces.len(), 5);
    assert_eq!(rest.cursor, None);
    let all = store
        .find_traces(&TraceQuery {
            limit: Some(100),
            ..TraceQuery::default()
        })
        .await
        .unwrap()
        .traces;
    assert_eq!([first.traces, rest.traces].concat(), all);
    assert!(all.iter().all(|trace| trace.spans.len() == 2));
    let mut ids: Vec<String> = Vec::new();
    let mut cursor: Option<String> = None;
    loop {
        let page = store
            .find_traces(&TraceQuery {
                name: Some("root".to_owned()),
                limit: Some(3),
                cursor: cursor.clone(),
                ..TraceQuery::default()
            })
            .await
            .unwrap();
        ids.extend(page.traces.iter().map(|trace| trace.trace_id.clone()));
        cursor = page.cursor;
        if cursor.is_none() {
            break;
        }
    }
    assert_eq!(
        ids,
        all.iter()
            .map(|trace| trace.trace_id.clone())
            .collect::<Vec<_>>()
    );
    f.async_dispose().await;
}

pub async fn inherits_remote_trace_ids(factory: StoreFixtureFactory) {
    let clock = spy_on_clock();
    clock.date_now(20_000.0);
    let sender = factory().await;
    let receiver = factory().await;
    let sender_context = sender.context();
    let sender_propagation = sender_context.propagation().unwrap();
    let sender_propagation_ref = &sender_propagation;
    let carrier: TelemetryCarrier = sender_context
        .start_span(SpanOptions::new("sender"), |span| async move {
            done(sender_propagation_ref.inject(&*span).unwrap())
        })
        .await
        .unwrap();
    sender.flush().await;
    let sent = sender
        .store()
        .find_traces(&TraceQuery::default())
        .await
        .unwrap()
        .traces
        .remove(0);
    let receiver_context = receiver.context();
    let receiver_propagation = receiver_context.propagation().unwrap();
    let wire: TelemetryCarrier =
        serde_json::from_str(&pi_js::to_string(&carrier).unwrap()).unwrap();
    let remote = receiver_propagation.extract(Some(&wire));
    remote
        .start_span(SpanOptions::new("receiver"), |_| async { done(()) })
        .await
        .unwrap();
    let options = SpanOptions {
        links: vec![SpanLink {
            context: remote.clone(),
            attributes: Some(attributes([("reason", "background".into())])),
        }],
        ..SpanOptions::new("linked")
    };
    receiver_context
        .start_span(options, |_| async { done(()) })
        .await
        .unwrap();
    receiver.flush().await;
    let continued = receiver
        .store()
        .get_trace(&sent.trace_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(continued.spans.len(), 1);
    assert_eq!(continued.spans[0].trace_id, sent.trace_id);
    assert_eq!(
        continued.spans[0].parent_id.as_ref(),
        Some(&sent.spans[0].id)
    );
    assert_eq!(continued.spans[0].name, "receiver");
    assert_ne!(continued.spans[0].id, sent.spans[0].id);
    let linked = receiver
        .store()
        .find_traces(&TraceQuery {
            name: Some("linked".to_owned()),
            ..TraceQuery::default()
        })
        .await
        .unwrap()
        .traces
        .remove(0);
    assert_ne!(linked.trace_id, sent.trace_id);
    assert_eq!(
        linked.spans[0].links,
        [StoredSpanLink {
            trace_id: sent.trace_id.clone(),
            span_id: sent.spans[0].id.clone(),
            attributes: Some(attributes([("reason", "background".into())])),
        }]
    );
    for key in carrier.keys() {
        let mut incomplete = carrier.clone();
        incomplete.shift_remove(key);
        receiver_propagation
            .extract(Some(&incomplete))
            .start_span(SpanOptions::new("fallback"), |_| async { done(()) })
            .await
            .unwrap();
        // `{ ...carrier, [key]: 42 }`: a carrier is string to string in Rust, so one with a number arrives as JSON
        // that does not read as a carrier, and the receiver has none to extract. Upstream's adapters read every key
        // of the carriers they inject and return their root for a field that is not a string (memory.ts `extract`,
        // chord's telemetry-ingest recorder), as for no carrier, so the spans and trace ids are the same.
        let mut non_string = serde_json::to_value(&carrier).unwrap();
        non_string[key] = serde_json::json!(42);
        let non_string = serde_json::from_value::<TelemetryCarrier>(non_string).ok();
        receiver_propagation
            .extract(non_string.as_ref())
            .start_span(SpanOptions::new("fallback"), |_| async { done(()) })
            .await
            .unwrap();
    }
    receiver.flush().await;
    let fallbacks = receiver
        .store()
        .find_traces(&TraceQuery {
            name: Some("fallback".to_owned()),
            ..TraceQuery::default()
        })
        .await
        .unwrap()
        .traces;
    assert_eq!(fallbacks.len(), carrier.len() * 2);
    assert!(fallbacks.iter().all(|trace| {
        trace.spans[0].parent_id.is_none() && trace.trace_id == trace.spans[0].id
    }));
    receiver.async_dispose().await;
    sender.async_dispose().await;
}

pub async fn accepts_external_string_identities(factory: StoreFixtureFactory) {
    let f = factory().await;
    let context = f.context();
    let propagation = context.propagation().unwrap();
    let propagation_ref = &propagation;
    let carrier: TelemetryCarrier = context
        .start_span(SpanOptions::new("source"), |span| async move {
            done(propagation_ref.inject(&*span).unwrap())
        })
        .await
        .unwrap();
    let external: TelemetryCarrier = carrier
        .keys()
        .map(|key| (key.clone(), format!("external-{key}")))
        .collect();
    let parent = propagation.extract(Some(&external));
    assert_eq!(propagation.inject(&*parent), Some(external.clone()));
    parent
        .start_span(SpanOptions::new("continued"), |_| async { done(()) })
        .await
        .unwrap();
    f.flush().await;
    let trace = f
        .store()
        .find_traces(&TraceQuery {
            name: Some("continued".to_owned()),
            ..TraceQuery::default()
        })
        .await
        .unwrap()
        .traces
        .remove(0);
    assert!(trace.trace_id.starts_with("external-"));
    assert!(
        trace.spans[0]
            .parent_id
            .as_ref()
            .is_some_and(|id| id.starts_with("external-"))
    );
    f.async_dispose().await;
}

pub async fn queries_metrics(factory: StoreFixtureFactory) {
    let now = spy_on_clock();
    now.date_now(20_001.0);
    let f = factory().await;
    let metrics = f.context().metrics().unwrap();
    let counter = metrics.counter(
        "hits",
        Some(&pi_telemetry::InstrumentOptions {
            description: None,
            unit: Some("By".to_owned()),
        }),
    );
    counter
        .add(
            2.0,
            Some(&attributes([
                ("method", "read".into()),
                ("valid", true.into()),
            ])),
        )
        .unwrap();
    counter
        .add(
            3.0,
            Some(&attributes([
                ("valid", true.into()),
                ("method", "read".into()),
            ])),
        )
        .unwrap();
    counter
        .add(
            11.0,
            Some(&attributes([
                ("method", "write".into()),
                ("valid", 1.into()),
            ])),
        )
        .unwrap();
    metrics
        .counter("other", None)
        .add(
            100.0,
            Some(&attributes([
                ("method", "read".into()),
                ("valid", true.into()),
            ])),
        )
        .unwrap();
    now.date_now(30_001.0);
    counter
        .add(
            7.0,
            Some(&attributes([
                ("method", "read".into()),
                ("valid", true.into()),
            ])),
        )
        .unwrap();
    now.date_now(40_001.0);
    f.flush().await;
    let query = MetricQuery {
        name: "hits".to_owned(),
        start_min: Some(20_000.0),
        start_max: Some(20_000.0),
        attributes: query_attributes([("method", "read".into()), ("valid", true.into())]),
    };
    let store = f.store();
    let mut rows = store.find_metrics(&query).await.unwrap();
    assert_eq!(rows.iter().map(|row| row.count).sum::<f64>(), 2.0);
    assert_eq!(rows.iter().map(|row| row.sum).sum::<f64>(), 5.0);
    assert_eq!(
        rows.iter().map(|row| row.min).fold(f64::INFINITY, f64::min),
        2.0
    );
    assert_eq!(
        rows.iter()
            .map(|row| row.max)
            .fold(f64::NEG_INFINITY, f64::max),
        3.0
    );
    assert!(rows.iter().all(|row| {
        row.kind == pi_telemetry::metrics::MetricKind::Counter
            && row.unit.as_deref() == Some("By")
            && row.interval_ms == 20_000.0
    }));
    rows[0]
        .attributes
        .insert("method".to_owned(), "changed".into());
    assert_eq!(
        store.find_metrics(&query).await.unwrap()[0]
            .attributes
            .get("method"),
        Some(&"read".into())
    );
    assert_eq!(
        store
            .find_metrics(&MetricQuery {
                name: "missing".to_owned(),
                ..MetricQuery::default()
            })
            .await
            .unwrap(),
        []
    );
    assert_eq!(
        store
            .find_metrics(&MetricQuery {
                name: "hits".to_owned(),
                attributes: query_attributes([("valid", 1.into())]),
                ..MetricQuery::default()
            })
            .await
            .unwrap()
            .iter()
            .map(|row| row.sum)
            .sum::<f64>(),
        11.0
    );
    assert_eq!(
        store
            .find_metrics(&MetricQuery {
                name: "hits".to_owned(),
                start_min: Some(30_000.0),
                ..MetricQuery::default()
            })
            .await
            .unwrap()
            .iter()
            .map(|row| row.sum)
            .sum::<f64>(),
        7.0
    );
    f.async_dispose().await;
}
