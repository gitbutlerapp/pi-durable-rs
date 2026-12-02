//! The stream and request fixtures of `fixtures/streams/`, run through upstream and Rust (crate docs).

use std::path::{Path, PathBuf};
use std::sync::{Arc, Once};

use base64::Engine;
use futures::{FutureExt, SinkExt, StreamExt};
use parking_lot::Mutex;
use pi_ai::api::{anthropic_messages, openai_codex_responses};
use pi_ai::providers::all::get_builtin_model;
use pi_ai::types::{
    AssistantMessageEventStream, Context, FetchFunction, Model, OnProviderStreamEvent,
    ProviderStreamOptions, SimpleStreamOptions, StreamOptions, WebSocketConnector,
    stub_global_web_socket,
};
use pi_ai::utils::transcript::normalize_context;
use pi_oracle::Oracle;
use serde_json::{Map, Value, json};

/// `Date.now()` on both sides: `FIXED_NOW` of oracle/adapters/ai-streams.mjs.
const FIXED_NOW: f64 = 1_767_225_600_000.0;

/// The clock both sides read, fixed; randomness stays real.
struct FixedGlobals;

impl pi_js::globals::Globals for FixedGlobals {
    fn date_now(&self) -> f64 {
        FIXED_NOW
    }

    fn performance_now(&self) -> f64 {
        0.0
    }

    fn math_random(&self) -> f64 {
        rand::random()
    }

    fn get_random_values(&self, bytes: &mut [u8]) {
        rand::fill(bytes);
    }
}

fn fix_clock() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        pi_js::globals::set_globals(Some(Arc::new(FixedGlobals)));
    });
}

fn fixtures_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/streams")
}

/// One response to a `fetch`: status, headers and the body's chunks.
#[derive(Clone, Debug)]
struct ResponseSpec {
    status: u16,
    headers: Vec<(String, String)>,
    chunks: Vec<Vec<u8>>,
    /// The body ends after its chunks; false keeps it open, as a server that never closes does.
    close: bool,
}

/// One run: what both sides get.
#[derive(Clone, Debug)]
struct Run {
    api: String,
    entry: String,
    model: Value,
    context: Value,
    options: Value,
    responses: Vec<ResponseSpec>,
    /// For WebSocket runs: the text frames answering each sent request.
    frames: Option<Vec<Vec<String>>>,
}

impl Run {
    fn to_wire(&self) -> Value {
        let b64 = base64::engine::general_purpose::STANDARD;
        let mut wire = json!({
            "api": self.api,
            "entry": self.entry,
            "model": self.model,
            "context": self.context,
            "options": self.options,
            "responses": self.responses.iter().map(|response| json!({
                "status": response.status,
                "headers": header_map(&response.headers),
                "chunks": response.chunks.iter().map(|chunk| b64.encode(chunk)).collect::<Vec<_>>(),
                "close": response.close,
            })).collect::<Vec<_>>(),
        });
        if let Some(frames) = &self.frames {
            wire["frames"] = json!(frames);
        }
        wire
    }
}

fn header_map(headers: &[(String, String)]) -> Map<String, Value> {
    headers
        .iter()
        .map(|(name, value)| (name.clone(), Value::String(value.clone())))
        .collect()
}

/// What upstream does with `run`, as oracle/adapters/ai-streams.mjs reports it.
fn upstream(run: &Run) -> Value {
    let text = pi_js::stringify(&run.to_wire());
    match Oracle::shared().call("./adapters/ai-streams.mjs", "run", &[json!(text)]) {
        Ok(Value::String(text)) => {
            serde_json::from_str(&lone_surrogates_replaced(&text)).expect("the adapter writes JSON")
        }
        Ok(other) => panic!("the adapter returned {other}"),
        Err(error) => panic!("oracle failed: {error}"),
    }
}

/// JSON text with every escaped lone surrogate (`"\ud83d"`, which `JSON.stringify` writes for a string that ends in
/// the middle of a pair) as `\ufffd`, as a Rust string holds it (PORTING.md, "Deviations from upstream").
fn lone_surrogates_replaced(text: &str) -> String {
    let unit = |s: &str, at: usize| -> Option<u16> {
        let hex = s.get(at..at + 6)?;
        hex.strip_prefix("\\u")
            .and_then(|hex| u16::from_str_radix(hex, 16).ok())
    };
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(at) = rest.find('\\') {
        out.push_str(&rest[..at]);
        let escape = &rest[at..];
        match unit(escape, 0) {
            Some(0xd800..=0xdbff) => match unit(escape, 6) {
                Some(0xdc00..=0xdfff) => {
                    out.push_str(&escape[..12]);
                    rest = &escape[12..];
                }
                _ => {
                    out.push_str("\\ufffd");
                    rest = &escape[6..];
                }
            },
            Some(0xdc00..=0xdfff) => {
                out.push_str("\\ufffd");
                rest = &escape[6..];
            }
            _ => {
                // Any other escape is two characters, or six for \uXXXX.
                let len = if escape[1..].starts_with('u') { 6 } else { 2 };
                out.push_str(&escape[..len]);
                rest = &escape[len..];
            }
        }
    }
    out.push_str(rest);
    out
}

/// A request body as `{json, text}`, or `{text}` when it is not JSON; a zstd body is decompressed first. The text
/// compares the key order and number format.
fn decode_body(bytes: Option<&[u8]>, encoding: Option<&str>) -> Value {
    let Some(bytes) = bytes else {
        return Value::Null;
    };
    let bytes = if encoding == Some("zstd") {
        zstd::decode_all(bytes).expect("a zstd body")
    } else {
        bytes.to_vec()
    };
    let text = String::from_utf8_lossy(&bytes).into_owned();
    match serde_json::from_str::<Value>(&text) {
        Ok(value) => json!({ "json": value, "text": text }),
        Err(_) => json!({ "text": text }),
    }
}

/// Headers as `new Headers(init).entries()` lists them: lower case names in order, repeated names joined with ", ".
fn header_entries<'a>(headers: impl Iterator<Item = (&'a str, &'a [u8])>) -> Vec<Value> {
    let mut entries: Vec<(String, String)> = Vec::new();
    for (name, value) in headers {
        let name = name.to_ascii_lowercase();
        let value = String::from_utf8_lossy(value).into_owned();
        match entries.iter_mut().find(|(existing, _)| *existing == name) {
            Some((_, existing)) => {
                existing.push_str(", ");
                existing.push_str(&value);
            }
            None => entries.push((name, value)),
        }
    }
    entries.sort_by(|(a, _), (b, _)| a.cmp(b));
    entries
        .into_iter()
        .map(|(name, value)| json!([name, value]))
        .collect()
}

fn response_of(spec: &ResponseSpec) -> reqwest::Response {
    let chunks: Vec<Result<bytes::Bytes, std::io::Error>> = spec
        .chunks
        .iter()
        .map(|chunk| Ok(bytes::Bytes::from(chunk.clone())))
        .collect();
    let body = futures::stream::iter(chunks);
    let body = if spec.close {
        reqwest::Body::wrap_stream(body)
    } else {
        reqwest::Body::wrap_stream(body.chain(futures::stream::pending()))
    };
    let mut builder = http::Response::builder().status(spec.status);
    for (name, value) in &spec.headers {
        builder = builder.header(name, value);
    }
    builder.body(body).unwrap().into()
}

/// `{...options, fetch, onProviderStreamEvent}` as Rust options: the shared stream options by name, the rest in
/// `extra` for `stream`; `reasoning`, `toolChoice` and `thinkingBudgets` for `streamSimple`.
fn stream_options(options: &Value) -> (StreamOptions, Map<String, Value>) {
    let mut base = StreamOptions::default();
    let mut extra = Map::new();
    fn parse<T: serde::de::DeserializeOwned>(value: &Value) -> T {
        serde_json::from_value(value.clone()).unwrap()
    }
    for (key, value) in options.as_object().into_iter().flatten() {
        match key.as_str() {
            "apiKey" => base.base.api_key = Some(parse(value)),
            "headers" => base.base.headers = Some(parse(value)),
            "env" => base.base.env = Some(parse(value)),
            "timeoutMs" => base.base.timeout_ms = Some(parse(value)),
            "maxRetries" => base.base.max_retries = Some(parse(value)),
            "maxRetryDelayMs" => base.base.max_retry_delay_ms = Some(parse(value)),
            "temperature" => base.temperature = Some(parse(value)),
            "samplingParams" => base.sampling_params = Some(parse(value)),
            "maxTokens" => base.max_tokens = Some(parse(value)),
            "transport" => base.transport = Some(parse(value)),
            "cacheRetention" => base.cache_retention = Some(parse(value)),
            "sessionId" => base.session_id = Some(parse(value)),
            "disableContinuation" => base.disable_continuation = Some(parse(value)),
            "websocketConnectTimeoutMs" => base.websocket_connect_timeout_ms = Some(parse(value)),
            "metadata" => base.metadata = Some(parse(value)),
            _ => {
                extra.insert(key.clone(), value.clone());
            }
        }
    }
    (base, extra)
}

/// What Rust does with `run`, in the adapter's form.
async fn rust(run: &Run) -> Value {
    let model: Model = match run.model.get("api") {
        Some(_) => serde_json::from_value(run.model.clone()).expect("a model"),
        None => {
            let provider = run.model["provider"].as_str().unwrap();
            let id = run.model["id"].as_str().unwrap();
            let model = get_builtin_model(provider, id)
                .unwrap_or_else(|| panic!("no model {provider}/{id}"));
            match run.model.get("patch").and_then(Value::as_object) {
                // `{ ...model, ...patch }`.
                Some(patch) => {
                    let mut value = serde_json::to_value(&model).unwrap();
                    for (key, field) in patch {
                        value[key] = field.clone();
                    }
                    serde_json::from_value(value).expect("a patched model")
                }
                None => model,
            }
        }
    };
    let context = normalize_context(
        &serde_json::from_value::<Context>(run.context.clone()).expect("a context"),
    );

    let requests = Arc::new(Mutex::new(Vec::<Value>::new()));
    let fetch: FetchFunction = {
        let requests = requests.clone();
        let responses = run.responses.clone();
        Arc::new(move |request: reqwest::Request| {
            let encoding = request
                .headers()
                .get("content-encoding")
                .and_then(|value| value.to_str().ok())
                .map(str::to_owned);
            let count = {
                let mut requests = requests.lock();
                requests.push(json!({
                    "method": request.method().as_str(),
                    "url": request.url().as_str(),
                    "headers": header_entries(
                        request.headers().iter().map(|(name, value)| (name.as_str(), value.as_bytes())),
                    ),
                    "body": decode_body(
                        request.body().and_then(|body| body.as_bytes()),
                        encoding.as_deref(),
                    ),
                }));
                requests.len()
            };
            let response = responses
                .get((count - 1).min(responses.len().saturating_sub(1)))
                .map(response_of);
            async move {
                Ok(response.unwrap_or_else(|| {
                    http::Response::builder()
                        .status(404)
                        .body("not found")
                        .unwrap()
                        .into()
                }))
            }
            .boxed()
        })
    };
    let provider_events = Arc::new(Mutex::new(Vec::<Value>::new()));
    let on_event: OnProviderStreamEvent = {
        let provider_events = provider_events.clone();
        Arc::new(move |event, _model| {
            provider_events.lock().push(event.into_inner());
            async { Ok(()) }.boxed()
        })
    };

    let websocket = run.frames.clone().map(MockWebSocket::stub);
    let (mut base, extra) = stream_options(&run.options);
    base.base.fetch = Some(fetch);
    base.on_provider_stream_event = Some(on_event);
    let stream: AssistantMessageEventStream = if run.entry == "streamSimple" {
        let mut options = SimpleStreamOptions {
            base,
            ..Default::default()
        };
        for (key, value) in &extra {
            let parse = || serde_json::from_value(value.clone()).unwrap();
            match key.as_str() {
                "reasoning" => options.reasoning = Some(parse()),
                "toolChoice" => {
                    options.tool_choice = Some(serde_json::from_value(value.clone()).unwrap());
                }
                "thinkingBudgets" => {
                    options.thinking_budgets = Some(serde_json::from_value(value.clone()).unwrap());
                }
                other => panic!("streamSimple option {other} is not mapped"),
            }
        }
        match run.api.as_str() {
            "anthropic-messages" => {
                anthropic_messages::stream_simple(&model, &context, Some(options))
            }
            "openai-codex-responses" => {
                openai_codex_responses::stream_simple(&model, &context, Some(options))
            }
            other => panic!("unknown api {other}"),
        }
    } else {
        let options = ProviderStreamOptions { base, extra };
        match run.api.as_str() {
            "anthropic-messages" => anthropic_messages::stream(&model, &context, Some(options)),
            "openai-codex-responses" => {
                openai_codex_responses::stream(&model, &context, Some(options))
            }
            other => panic!("unknown api {other}"),
        }
    };
    let mut events = Vec::new();
    let mut iter = stream.iter();
    while let Some(event) = iter.next().await {
        events.push(serde_json::to_value(&event).unwrap());
    }
    let result = stream.result().await;
    let mut output = json!({
        "requests": *requests.lock(),
        "providerEvents": *provider_events.lock(),
        "events": events,
        "result": serde_json::to_value(&result).unwrap(),
    });
    with_texts(&mut output);
    if let Some(websocket) = websocket {
        openai_codex_responses::close_open_ai_codex_web_socket_sessions(None);
        openai_codex_responses::reset_open_ai_codex_web_socket_debug_stats(None);
        // Lets the server tasks record what is still in flight.
        tokio::task::yield_now().await;
        output["websocket"] = websocket.record();
    }
    output
}

/// `globalThis.WebSocket` stubbed: each connection is served in memory, and the n-th request sent on any connection
/// is answered with `frames[n]`.
struct MockWebSocket {
    state: Arc<Mutex<WebSocketRecord>>,
    _stub: pi_ai::types::GlobalWebSocketStub,
}

#[derive(Default)]
struct WebSocketRecord {
    urls: Vec<Value>,
    headers: Vec<Value>,
    sent: Vec<Value>,
}

/// Headers of the WebSocket handshake itself, which upstream's `WebSocket` adds below the provider.
const HANDSHAKE_HEADERS: &[&str] = &[
    "host",
    "connection",
    "upgrade",
    "sec-websocket-key",
    "sec-websocket-version",
    "sec-websocket-extensions",
];

impl MockWebSocket {
    fn stub(frames: Vec<Vec<String>>) -> Self {
        let state = Arc::new(Mutex::new(WebSocketRecord::default()));
        let frames = Arc::new(frames);
        let connector: WebSocketConnector = {
            let state = state.clone();
            Arc::new(move |url| {
                let (client, server) = tokio::io::duplex(1 << 20);
                state.lock().urls.push(json!(url));
                tokio::spawn(serve(server, state.clone(), frames.clone()));
                client
            })
        };
        Self {
            state,
            _stub: stub_global_web_socket(connector),
        }
    }

    fn record(&self) -> Value {
        let state = self.state.lock();
        json!({ "urls": state.urls, "headers": state.headers, "sent": state.sent })
    }
}

async fn serve(
    stream: tokio::io::DuplexStream,
    state: Arc<Mutex<WebSocketRecord>>,
    frames: Arc<Vec<Vec<String>>>,
) {
    use tokio_tungstenite::tungstenite::Message;
    use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};

    let handshake_state = state.clone();
    let Ok(mut socket) = tokio_tungstenite::accept_hdr_async(
        stream,
        move |request: &Request, response: Response| {
            let headers = header_entries(
                request
                    .headers()
                    .iter()
                    .filter(|(name, _)| !HANDSHAKE_HEADERS.contains(&name.as_str()))
                    .map(|(name, value)| (name.as_str(), value.as_bytes())),
            );
            handshake_state.lock().headers.push(Value::Array(headers));
            Ok(response)
        },
    )
    .await
    else {
        return;
    };
    while let Some(message) = socket.next().await {
        match message {
            Ok(Message::Text(text)) => {
                let index = {
                    let mut state = state.lock();
                    state.sent.push(serde_json::from_str(&text).unwrap());
                    state.sent.len() - 1
                };
                for frame in frames.get(index).into_iter().flatten() {
                    if socket.send(Message::text(frame.clone())).await.is_err() {
                        return;
                    }
                }
            }
            Ok(Message::Close(_)) | Err(_) => return,
            Ok(_) => {}
        }
    }
}

// Fixtures.

/// A fixture file: the run's inputs, and the response as SSE events or WebSocket frames.
struct Fixture {
    name: String,
    json: Value,
}

impl Fixture {
    fn load(name: &str) -> Self {
        let path = fixtures_dir().join(format!("{name}.json"));
        let text = std::fs::read_to_string(&path)
            .unwrap_or_else(|error| panic!("{}: {error}", path.display()));
        Self {
            name: name.to_owned(),
            json: serde_json::from_str(&text)
                .unwrap_or_else(|error| panic!("{}: {error}", path.display())),
        }
    }

    /// The SSE body's events, each as its own text with the blank line that ends it; a fixture with a `body` text
    /// has that one event.
    fn sse_events(&self) -> Vec<String> {
        if let Some(body) = self.json["body"].as_str() {
            return vec![body.to_owned()];
        }
        let items = self.json["sse"].as_array().expect("sse events");
        let mut events: Vec<String> = items
            .iter()
            .map(|item| {
                let mut text = String::new();
                for line in item["lines"].as_array().into_iter().flatten() {
                    text.push_str(line.as_str().unwrap());
                    text.push('\n');
                }
                if let Some(event) = item["event"].as_str() {
                    text.push_str(&format!("event: {event}\n"));
                }
                let data = match (&item["raw"], &item["data"]) {
                    (Value::String(raw), _) => Some(raw.clone()),
                    (_, Value::Null) => None,
                    (_, data) => Some(pi_js::stringify(data)),
                };
                for line in data.iter().flat_map(|data| data.split('\n')) {
                    text.push_str(&format!("data: {line}\n"));
                }
                text.push('\n');
                text
            })
            .collect();
        if self.json["trailingBlankLine"] == json!(false)
            && let Some(last) = events.last_mut()
        {
            last.pop();
        }
        events
    }

    fn variants(&self) -> Vec<Variant> {
        match self.json["variants"].as_array() {
            Some(names) => names
                .iter()
                .map(|name| Variant::named(name.as_str().unwrap()))
                .collect(),
            None if self.json.get("frames").is_some() => vec![Variant::Whole],
            None => Variant::ALL.to_vec(),
        }
    }

    fn run(&self, variant: Variant) -> Run {
        let status = self.json["status"].as_u64().unwrap_or(200) as u16;
        let headers: Vec<(String, String)> = match self.json["responseHeaders"].as_object() {
            Some(headers) => headers
                .iter()
                .map(|(name, value)| (name.clone(), value.as_str().unwrap().to_owned()))
                .collect(),
            None => vec![("content-type".to_owned(), "text/event-stream".to_owned())],
        };
        let (responses, frames) = match self.json.get("frames") {
            Some(frames) => {
                let frames: Vec<Vec<String>> = frames
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|reply| {
                        reply
                            .as_array()
                            .unwrap()
                            .iter()
                            .map(|frame| match frame {
                                Value::String(raw) => raw.clone(),
                                other => pi_js::stringify(other),
                            })
                            .collect()
                    })
                    .collect();
                (Vec::new(), Some(frames))
            }
            None => {
                // Responses to earlier attempts, such as a retried error: {status, headers, body}.
                let mut responses: Vec<ResponseSpec> = self.json["before"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .map(|response| ResponseSpec {
                        status: response["status"].as_u64().unwrap() as u16,
                        headers: response["headers"]
                            .as_object()
                            .into_iter()
                            .flatten()
                            .map(|(name, value)| (name.clone(), value.as_str().unwrap().to_owned()))
                            .collect(),
                        chunks: vec![response["body"].as_str().unwrap().as_bytes().to_vec()],
                        close: true,
                    })
                    .collect();
                let (chunks, close) = variant.chunks(&self.sse_events());
                responses.push(ResponseSpec {
                    status,
                    headers,
                    chunks,
                    close: close && self.json["close"] != json!(false),
                });
                (responses, None)
            }
        };
        Run {
            api: self.json["api"].as_str().unwrap().to_owned(),
            entry: self.json["entry"].as_str().unwrap_or("stream").to_owned(),
            model: self.json["model"].clone(),
            context: self.json["context"].clone(),
            options: self.json["options"].clone(),
            responses,
            frames,
        }
    }
}

/// How a fixture's SSE body reaches the provider.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Variant {
    /// One chunk.
    Whole,
    /// A chunk per line.
    Lines,
    /// 7 byte chunks, which cut events, lines and UTF-8 sequences.
    Bytes7,
    /// 1 byte chunks.
    Bytes1,
    /// One chunk with every line ending in CRLF.
    Crlf,
    /// The first half of the events, then the body ends.
    CutEvents,
    /// The body ends in the middle of its middle event.
    CutMid,
}

impl Variant {
    const ALL: [Variant; 7] = [
        Variant::Whole,
        Variant::Lines,
        Variant::Bytes7,
        Variant::Bytes1,
        Variant::Crlf,
        Variant::CutEvents,
        Variant::CutMid,
    ];

    fn named(name: &str) -> Self {
        Self::ALL
            .into_iter()
            .find(|variant| format!("{variant:?}").eq_ignore_ascii_case(name))
            .unwrap_or_else(|| panic!("unknown variant {name}"))
    }

    /// The body's chunks, and whether the body closes after them.
    fn chunks(self, events: &[String]) -> (Vec<Vec<u8>>, bool) {
        let body: String = events.concat();
        let bytes = body.as_bytes();
        let fixed = |size: usize| bytes.chunks(size).map(<[u8]>::to_vec).collect();
        match self {
            Variant::Whole => (vec![bytes.to_vec()], true),
            Variant::Lines => (
                body.split_inclusive('\n')
                    .map(|line| line.as_bytes().to_vec())
                    .collect(),
                true,
            ),
            Variant::Bytes7 => (fixed(7), true),
            Variant::Bytes1 => (fixed(1), true),
            Variant::Crlf => (vec![body.replace('\n', "\r\n").into_bytes()], true),
            Variant::CutEvents => (vec![events[..events.len() / 2].concat().into_bytes()], true),
            Variant::CutMid => {
                let middle = events.len() / 2;
                let before = events[..middle].concat();
                let event = events[middle].as_bytes();
                let mut cut = before.into_bytes();
                cut.extend_from_slice(&event[..event.len() / 2]);
                (vec![cut], true)
            }
        }
    }
}

/// Runs every variant of a fixture on both sides and fails with each difference.
async fn check_fixture(name: &str) {
    fix_clock();
    let fixture = Fixture::load(name);
    let mut failures = Vec::new();
    for variant in fixture.variants() {
        let run = fixture.run(variant);
        let mut expected = known_deviations(upstream(&run));
        with_texts(&mut expected);
        if expected.get("websocket") == Some(&Value::Null) {
            expected.as_object_mut().unwrap().remove("websocket");
        }
        assert!(
            expected["events"]
                .as_array()
                .is_some_and(|events| !events.is_empty()),
            "{}/{variant:?}: upstream pushed no events: {expected}",
            fixture.name
        );
        let actual = random_ids_masked(rust(&run).await);
        let expected = random_ids_masked(expected);
        if std::env::var_os("PI_DIFF_DUMP").is_some() {
            eprintln!(
                "{}/{variant:?} TypeScript: {expected:#}\n\nRust: {actual:#}",
                fixture.name
            );
        }
        if let Some(difference) = first_difference(&expected, &actual) {
            failures.push(format!("{}/{variant:?}: {difference}", fixture.name));
        }
    }
    assert!(
        failures.is_empty(),
        "{} of {} variants differ from TypeScript:\n\n{}",
        failures.len(),
        fixture.variants().len(),
        failures.join("\n\n")
    );
}

/// Adds the final message and each event as JSON text, so their key order is compared too.
fn with_texts(output: &mut Value) {
    output["resultText"] = json!(pi_js::stringify(&output["result"]));
    let texts: Vec<Value> = output["events"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|event| json!(pi_js::stringify(event)))
        .collect();
    output["eventTexts"] = Value::Array(texts);
}

/// Upstream's output with the deviations the port documents made as Rust makes them: the `User-Agent` names the
/// runtime `rust` where upstream writes `node/<version>` (pi-ai utils/identity.rs).
fn known_deviations(mut output: Value) -> Value {
    static NODE_RUNTIME: std::sync::LazyLock<regex::Regex> =
        std::sync::LazyLock::new(|| regex::Regex::new(r"; node/[^;)]+;").unwrap());
    fn headers(list: &mut Value) {
        for entry in list.as_array_mut().into_iter().flatten() {
            if entry[0] == "user-agent"
                && let Some(value) = entry[1].as_str()
            {
                entry[1] = json!(NODE_RUNTIME.replace_all(value, "; rust;"));
            }
        }
    }
    for request in output["requests"].as_array_mut().into_iter().flatten() {
        headers(&mut request["headers"]);
    }
    if let Some(list) = output.pointer_mut("/websocket/headers") {
        for entry in list.as_array_mut().into_iter().flatten() {
            headers(entry);
        }
    }
    output
}

/// Every UUIDv7 with its random bits masked: the time and version stay, so a request id made at the fixed clock
/// still compares.
fn random_ids_masked(value: Value) -> Value {
    static UUID_V7: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
        regex::Regex::new(r"\b([0-9a-f]{8}-[0-9a-f]{4}-7)[0-9a-f]{3}-[0-9a-f]{4}-[0-9a-f]{12}\b")
            .unwrap()
    });
    match value {
        Value::String(text) => Value::String(
            UUID_V7
                .replace_all(&text, "${1}xxx-xxxx-xxxxxxxxxxxx")
                .into_owned(),
        ),
        Value::Array(items) => Value::Array(items.into_iter().map(random_ids_masked).collect()),
        Value::Object(map) => Value::Object(
            map.into_iter()
                .map(|(key, value)| (key, random_ids_masked(value)))
                .collect(),
        ),
        other => other,
    }
}

/// The first place where Rust's output differs from upstream's, with both values there.
fn first_difference(expected: &Value, actual: &Value) -> Option<String> {
    fn walk(path: &str, expected: &Value, actual: &Value) -> Option<String> {
        match (expected, actual) {
            (Value::Object(e), Value::Object(a)) => {
                for (key, value) in e {
                    let path = format!("{path}.{key}");
                    match a.get(key) {
                        Some(other) => {
                            if let Some(difference) = walk(&path, value, other) {
                                return Some(difference);
                            }
                        }
                        None => {
                            return Some(format!(
                                "{path}: missing in Rust, TypeScript has {value}"
                            ));
                        }
                    }
                }
                a.keys()
                    .find(|key| !e.contains_key(*key))
                    .map(|key| format!("{path}.{key}: only in Rust, {}", a[key]))
            }
            (Value::Array(e), Value::Array(a)) => {
                for (index, (value, other)) in e.iter().zip(a).enumerate() {
                    if let Some(difference) = walk(&format!("{path}[{index}]"), value, other) {
                        return Some(difference);
                    }
                }
                (e.len() != a.len()).then(|| {
                    format!(
                        "{path}: TypeScript has {} items, Rust {}; first extra: {}",
                        e.len(),
                        a.len(),
                        e.get(a.len()).or(a.get(e.len())).unwrap()
                    )
                })
            }
            (Value::Number(e), Value::Number(a)) if e.as_f64() == a.as_f64() => None,
            _ if expected == actual => None,
            _ => Some(format!(
                "{path}:\n  TypeScript: {expected}\n  Rust:       {actual}"
            )),
        }
    }
    walk("", expected, actual)
}

/// Every fixture file has a test below.
#[test]
fn every_fixture_has_a_test() {
    let source = include_str!("streams.rs");
    let mut missing = Vec::new();
    for group in ["anthropic", "codex", "requests"] {
        let dir = fixtures_dir().join(group);
        for entry in std::fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            if path.extension().is_some_and(|ext| ext == "json") {
                let name = format!("{group}/{}", path.file_stem().unwrap().to_str().unwrap());
                if !source.contains(&format!("\"{name}\"")) {
                    missing.push(name);
                }
            }
        }
    }
    assert!(missing.is_empty(), "fixtures without a test: {missing:?}");
}

macro_rules! fixtures {
    ($($test:ident => $name:literal,)*) => {
        $(
            #[tokio::test]
            async fn $test() {
                check_fixture($name).await;
            }
        )*
    };
}

mod anthropic {
    use super::check_fixture;

    fixtures! {
        cache_write_1h => "anthropic/cache-write-1h",
        comments_and_fields => "anthropic/comments-and-fields",
        delta_without_usage => "anthropic/delta-without-usage",
        error_event => "anthropic/error-event",
        fallback_after_output => "anthropic/fallback-after-output",
        fallback_model_cost => "anthropic/fallback-model-cost",
        http_error => "anthropic/http-error",
        initial_block_content => "anthropic/initial-block-content",
        input_transformations => "anthropic/input-transformations",
        malformed_tool_json => "anthropic/malformed-tool-json",
        minimal_text => "anthropic/minimal-text",
        no_trailing_blank_line => "anthropic/no-trailing-blank-line",
        openrouter_reported_cost => "anthropic/openrouter-reported-cost",
        overloaded_retry => "anthropic/overloaded-retry",
        pause_turn => "anthropic/pause-turn",
        redacted_thinking => "anthropic/redacted-thinking",
        refusal_stop_details => "anthropic/refusal-stop-details",
        relabelled_model_thinking => "anthropic/relabelled-model-thinking",
        retry_delay_exceeded => "anthropic/retry-delay-exceeded",
        sensitive_stop => "anthropic/sensitive-stop",
        server_tool_blocks => "anthropic/server-tool-blocks",
        thinking_text_tool_calls => "anthropic/thinking-text-tool-calls",
        unicode_text => "anthropic/unicode-text",
        unknown_events_after_stop => "anthropic/unknown-events-after-stop",
    }
}

mod codex {
    use super::check_fixture;

    fixtures! {
        done_marker_open_body => "codex/done-marker-open-body",
        error_event => "codex/error-event",
        hello => "codex/hello",
        incomplete => "codex/incomplete",
        input_transformations => "codex/input-transformations",
        no_trailing_blank_line => "codex/no-trailing-blank-line",
        reasoning_text_function_call => "codex/reasoning-text-function-call",
        refusal => "codex/refusal",
        response_failed => "codex/response-failed",
        retry_then_stream => "codex/retry-then-stream",
        unfinished_tool_call => "codex/unfinished-tool-call",
        unicode_text => "codex/unicode-text",
        usage_limit => "codex/usage-limit",
        websocket_cached => "codex/websocket-cached",
        websocket_failed => "codex/websocket-failed",
        websocket_text => "codex/websocket-text",
    }
}

mod requests {
    use super::check_fixture;

    fixtures! {
        anthropic_conversation => "requests/anthropic-conversation",
        anthropic_conversation_other_model => "requests/anthropic-conversation-other-model",
        anthropic_managed_betas => "requests/anthropic-managed-betas",
        anthropic_oauth => "requests/anthropic-oauth",
        anthropic_openrouter => "requests/anthropic-openrouter",
        anthropic_options => "requests/anthropic-options",
        anthropic_simple_reasoning_adaptive => "requests/anthropic-simple-reasoning-adaptive",
        anthropic_simple_reasoning_budget => "requests/anthropic-simple-reasoning-budget",
        codex_conversation => "requests/codex-conversation",
        codex_long_session_id => "requests/codex-long-session-id",
        codex_options => "requests/codex-options",
        codex_simple_reasoning => "requests/codex-simple-reasoning",
    }
}

// Random chunk borders.

/// `PROPTEST_CASES`, else 2000; `scripts/deep-diff.sh` runs 100,000.
fn cases() -> u32 {
    std::env::var("PROPTEST_CASES")
        .ok()
        .and_then(|cases| cases.parse().ok())
        .unwrap_or(2000)
}

/// Runs a fixture's whole body cut at the given fractions of its length, so chunk borders fall anywhere: inside
/// field names, escapes, UTF-8 sequences and the CRLF of an event's end.
fn check_random_chunks(name: &str, cuts: &[f64], crlf: bool) -> Result<(), String> {
    fix_clock();
    let fixture = Fixture::load(name);
    let mut run = fixture.run(Variant::Whole);
    let response = run.responses.last_mut().unwrap();
    let mut body = response.chunks.concat();
    if crlf {
        body = String::from_utf8(body)
            .unwrap()
            .replace('\n', "\r\n")
            .into_bytes();
    }
    let mut borders: Vec<usize> = cuts
        .iter()
        .map(|cut| ((cut * body.len() as f64) as usize).clamp(1, body.len()))
        .collect();
    borders.sort_unstable();
    borders.dedup();
    let mut chunks = Vec::new();
    let mut start = 0;
    for border in borders.into_iter().chain([body.len()]) {
        if border > start {
            chunks.push(body[start..border].to_vec());
            start = border;
        }
    }
    response.chunks = chunks;
    let mut expected = known_deviations(upstream(&run));
    with_texts(&mut expected);
    if expected.get("websocket") == Some(&Value::Null) {
        expected.as_object_mut().unwrap().remove("websocket");
    }
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let actual = random_ids_masked(runtime.block_on(rust(&run)));
    let expected = random_ids_masked(expected);
    match first_difference(&expected, &actual) {
        Some(difference) => Err(format!(
            "{name} cut at {cuts:?} (crlf: {crlf}): {difference}"
        )),
        None => Ok(()),
    }
}

mod random_chunks {
    use proptest::prelude::*;
    use proptest::test_runner::Config;

    use super::{cases, check_random_chunks};

    const ANTHROPIC: &[&str] = &[
        "anthropic/thinking-text-tool-calls",
        "anthropic/unicode-text",
        "anthropic/comments-and-fields",
        "anthropic/malformed-tool-json",
    ];
    const CODEX: &[&str] = &[
        "codex/reasoning-text-function-call",
        "codex/unicode-text",
        "codex/no-trailing-blank-line",
    ];

    fn config() -> Config {
        Config {
            cases: cases(),
            failure_persistence: None,
            ..Config::default()
        }
    }

    proptest! {
        #![proptest_config(config())]

        #[test]
        fn anthropic_streams_cut_anywhere(
            name in proptest::sample::select(ANTHROPIC),
            cuts in proptest::collection::vec(0.0f64..1.0, 0..24),
            crlf in any::<bool>(),
        ) {
            check_random_chunks(name, &cuts, crlf).map_err(TestCaseError::fail)?;
        }

        #[test]
        fn codex_streams_cut_anywhere(
            name in proptest::sample::select(CODEX),
            cuts in proptest::collection::vec(0.0f64..1.0, 0..24),
            crlf in any::<bool>(),
        ) {
            check_random_chunks(name, &cuts, crlf).map_err(TestCaseError::fail)?;
        }
    }
}
